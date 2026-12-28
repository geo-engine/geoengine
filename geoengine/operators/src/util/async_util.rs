use futures::stream::BoxStream;
use futures::{Future, FutureExt, StreamExt, future::BoxFuture};
use geoengine_datatypes::primitives::QueryRectangle;
use geoengine_error::classified_error;
use rayon::ThreadPool;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::task::AbortOnDropHandle;
use tracing::debug;
use tracing::{Instrument, Level, span};

use crate::{
    engine::{QueryAbortTrigger, QueryContext, QueryProcessor, QueryProcessorExt},
    error,
    util::Result,
};

/// How many finished items a query task may run ahead of its consumer: enough to keep both
/// busy, few enough to bound what a slow consumer holds in memory.
pub const QUERY_TASK_CHANNEL_CAPACITY: usize = 2;

/// Runs `work` as a task on `runtime`, so the caller's runtime, e.g. an HTTP worker, only awaits
/// the result. Dropping the returned future aborts the task; a panic becomes an error.
pub async fn spawn_query_task<T, F>(runtime: Handle, work: F) -> Result<T>
where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    AbortOnDropHandle::new(runtime.spawn(work.in_current_span()))
        .await
        .map_err(join_error)?
}

/// Runs a query as a task on the query context's processing runtime and streams its items
/// through a bounded channel. Dropping the stream aborts the task.
pub fn spawn_query<Q>(
    processor: Q,
    query: QueryRectangle<Q::SpatialBounds, Q::Selection>,
    query_ctx: Box<dyn QueryContext>,
) -> BoxStream<'static, Result<Q::Output>>
where
    Q: QueryProcessor + 'static,
    Q::Output: Send + 'static,
{
    spawn_stream(
        &query_ctx.as_ref().processing_runtime(),
        QUERY_TASK_CHANNEL_CAPACITY,
        processor.query_into_owned_boxed_stream(query, query_ctx),
    )
}

/// Builds a stream with `build` and drives it as a task on `runtime`, at most `capacity` items
/// ahead of the consumer: the task reads the next item only when the channel has room for it.
/// Work mapped onto the built stream, e.g. encoding, runs in the task too. Dropping the returned
/// stream aborts the task; a build error is the first item and a panic the last one.
pub fn spawn_stream<T, F>(
    runtime: &Handle,
    capacity: usize,
    build: F,
) -> BoxStream<'static, Result<T>>
where
    T: Send + 'static,
    F: Future<Output = Result<BoxStream<'static, Result<T>>>> + Send + 'static,
{
    let (sender, mut receiver) = tokio::sync::mpsc::channel(capacity);

    let task = AbortOnDropHandle::new(
        runtime.spawn(
            async move {
                let mut stream = match build.await {
                    Ok(stream) => stream,
                    Err(error) => {
                        sender.send(Err(error)).await.ok();
                        return;
                    }
                };
                // room first, then the item, so that no item waits outside of the channel
                while let Ok(permit) = sender.reserve().await {
                    match stream.next().await {
                        Some(item) => permit.send(item),
                        None => return,
                    }
                }
            }
            .in_current_span(),
        ),
    );

    let items = futures::stream::poll_fn(move |cx| receiver.poll_recv(cx));
    // a panicked task closes the channel early, so its error ends the stream instead
    let task_error = futures::stream::once(task)
        .filter_map(|outcome| async move { outcome.err().map(|error| Err(join_error(error))) });

    items.chain(task_error).boxed()
}

/// The error of a query task that did not deliver its result; the boundary logs it, and
/// [`SpawnedTaskError::TaskPanicked`] keeps the panic message.
fn join_error(error: JoinError) -> error::Error {
    SpawnedTaskError::of_join_error(error).into()
}

/// Why a task did not deliver its result.
#[classified_error(strict)]
pub enum SpawnedTaskError {
    /// The task panicked. `message` is the panic message if the panic payload is a string.
    #[error(
        internal,
        "The task panicked{}",
        message.as_ref().map_or_default(|message| format!(": {message}"))
    )]
    TaskPanicked { message: Option<String> },

    /// The task was aborted, or the runtime shut down before the task finished.
    #[error(cancelled, "The task was cancelled")]
    TaskCancelled,
}

impl SpawnedTaskError {
    /// The error of a task that did not deliver its result, with the panic message if it
    /// panicked with a string.
    pub fn of_join_error(error: JoinError) -> Self {
        match error.try_into_panic() {
            Ok(payload) => Self::TaskPanicked {
                message: payload
                    .downcast_ref::<&'static str>()
                    .map(|message| (*message).to_string())
                    .or_else(|| payload.downcast_ref::<String>().cloned()),
            },
            Err(_cancelled) => Self::TaskCancelled,
        }
    }
}

/// A blocking task of [`spawn_blocking`] or [`spawn_blocking_with_thread_pool`].
///
/// It resolves to the result of the task, or to a [`SpawnedTaskError`] if the task panicked or was
/// cancelled.
/// Like a [`JoinHandle`], dropping it detaches the task, which runs to its end;
/// [`BlockingTask::abort`] and [`BlockingTask::into_join_handle`] give the control of the
/// [`JoinHandle`].
#[derive(Debug)]
pub struct BlockingTask<R> {
    handle: JoinHandle<R>,
}

impl<R> BlockingTask<R> {
    /// Aborts the task if it has not started yet; a running blocking task cannot be aborted
    /// (see [`JoinHandle::abort`]).
    pub fn abort(&self) {
        self.handle.abort();
    }

    /// Whether the task has finished.
    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }

    /// The [`JoinHandle`] of the task, e.g. to put it into a `JoinSet` or an
    /// `AbortOnDropHandle`.
    pub fn into_join_handle(self) -> JoinHandle<R> {
        self.handle
    }
}

impl<R> Future for BlockingTask<R> {
    type Output = Result<R, SpawnedTaskError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.handle)
            .poll(cx)
            .map(|result| result.map_err(SpawnedTaskError::of_join_error))
    }
}

/// A wrapper around `tokio::task::spawn_blocking` that wraps the
/// function into the parent `Span` from `tracing`.
#[inline]
pub fn spawn_blocking<F, R>(f: F) -> BlockingTask<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    spawn_blocking_erased(Box::new(f))
}

/// tokio compiles its task code (task cell, harness, wakers) once for every closure type it is given. Our closures
/// sit in code that is generic over the pixel type, so that code existed per call site and pixel type, and with
/// rayon's `install` job it was a quarter of all code generated for this crate. With the closure boxed, it exists
/// once per result type. The price is one small allocation per task, next to the one tokio makes anyway.
fn spawn_blocking_erased<R: Send + 'static>(f: Box<dyn FnOnce() -> R + Send>) -> BlockingTask<R> {
    // `or_current`: without TRACE, the span is disabled and spans in `f` would lose their parent
    let current_span = span!(Level::TRACE, "spawn_blocking").or_current();

    BlockingTask {
        handle: tokio::task::spawn_blocking(move || {
            let _entered_span = current_span.enter();

            f()
        }),
    }
}

/// A wrapper around `tokio::task::spawn_blocking` that wraps the
/// function into the parent `Span` from `tracing`.
/// Additionally, it installs a Rayon thread pool.
#[inline]
pub fn spawn_blocking_with_thread_pool<F, R>(thread_pool: Arc<ThreadPool>, f: F) -> BlockingTask<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    spawn_blocking_with_thread_pool_erased(thread_pool, Box::new(f))
}

/// As `spawn_blocking_erased`: tokio's and rayon's task code is compiled per result type, not per closure.
fn spawn_blocking_with_thread_pool_erased<R: Send + 'static>(
    thread_pool: Arc<ThreadPool>,
    f: Box<dyn FnOnce() -> R + Send>,
) -> BlockingTask<R> {
    // `or_current`: without TRACE, the span is disabled and spans in `f` would lose their parent
    let current_span = span!(Level::TRACE, "spawn_blocking_with_thread_pool").or_current();

    BlockingTask {
        handle: tokio::task::spawn_blocking(move || {
            thread_pool.install(move || {
                let _entered_span = current_span.enter();

                f()
            })
        }),
    }
}

/// A wrapper around `tokio::task::spawn` that wraps the
/// function into the parent `Span` from `tracing`.
#[inline]
pub fn spawn<T>(future: T) -> JoinHandle<T::Output>
where
    T: Future + Send + 'static,
    T::Output: Send + 'static,
{
    // `or_current`: without TRACE, the span is disabled and spans in `future` would lose their parent
    let current_span = span!(Level::TRACE, "spawn").or_current();

    tokio::task::spawn(future.instrument(current_span))
}

/// execute a future that consumes a query and abort it using the trigger if the abort future completes
pub async fn abortable_query_execution<F: Future<Output = Result<T>> + Send, T>(
    execution: F,
    abort_future: BoxFuture<'_, ()>,
    abort_trigger: QueryAbortTrigger,
) -> F::Output {
    let execution: BoxFuture<F::Output> = Box::pin(execution);

    let (result, _, _) = futures::future::select_all([
        execution,
        Box::pin(abort_future.map(|()| Err(error::Error::QueryCanceled))),
    ])
    .await;

    if matches!(result, Err(error::Error::QueryCanceled)) {
        abort_trigger.abort();
        debug!("Query canceled");
        return Err(error::Error::QueryCanceled);
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{MockExecutionContext, RasterResultDescriptor, TimeDescriptor};
    use async_trait::async_trait;
    use geoengine_datatypes::primitives::{BandSelection, Coordinate2D, TimeInterval};
    use geoengine_datatypes::raster::{GeoTransform, GridBoundingBox2D, RasterDataType};
    use geoengine_datatypes::util::test::TestDefault;
    use geoengine_error::ClassifiedError;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn it_returns_the_result_of_a_blocking_task() {
        assert_eq!(spawn_blocking(|| 42_u8).await.unwrap(), 42);

        let pool = Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap());
        let tile = spawn_blocking_with_thread_pool(pool, || vec![1.5_f32; 3]);
        assert_eq!(tile.await.unwrap(), vec![1.5; 3]);
    }

    #[tokio::test]
    async fn it_reports_a_panic_of_a_blocking_task() {
        let error = spawn_blocking(|| -> u8 { panic!("oops") })
            .await
            .unwrap_err();
        assert!(
            matches!(error, SpawnedTaskError::TaskPanicked { message: Some(message) } if message == "oops")
        );

        let pool = Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap());
        let error = spawn_blocking_with_thread_pool(pool, || -> u8 { panic!("oops") })
            .await
            .unwrap_err();
        assert!(
            matches!(error, SpawnedTaskError::TaskPanicked { message: Some(message) } if message == "oops")
        );
    }

    /// Produces 0, 1, 2, … forever and counts what it produced.
    struct Counting {
        descriptor: RasterResultDescriptor,
        produced: Arc<AtomicUsize>,
        fail_at: Option<usize>,
        panic_at: Option<usize>,
    }

    impl Counting {
        fn new(fail_at: Option<usize>, panic_at: Option<usize>) -> Self {
            Self {
                descriptor: RasterResultDescriptor::with_datatype_and_num_bands(
                    RasterDataType::U8,
                    1,
                    GridBoundingBox2D::new([0, 0], [1, 1]).unwrap(),
                    GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
                    TimeDescriptor::new_irregular(None),
                ),
                produced: Arc::new(AtomicUsize::new(0)),
                fail_at,
                panic_at,
            }
        }
    }

    #[async_trait]
    impl QueryProcessor for Counting {
        type Output = usize;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            _query: QueryRectangle<GridBoundingBox2D, BandSelection>,
            _ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<usize>>> {
            Ok(futures::stream::iter(0..)
                .map(|i| {
                    self.produced.fetch_add(1, Ordering::SeqCst);
                    assert_ne!(Some(i), self.panic_at, "panic requested by the test");
                    if Some(i) == self.fail_at {
                        Err(error::Error::QueryProcessor)
                    } else {
                        Ok(i)
                    }
                })
                .boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }
    }

    fn query() -> QueryRectangle<GridBoundingBox2D, BandSelection> {
        QueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [1, 1]).unwrap(),
            TimeInterval::default(),
            BandSelection::first(),
        )
    }

    fn query_ctx() -> Box<dyn QueryContext> {
        Box::new(MockExecutionContext::test_default().mock_query_context_test_default())
    }

    #[test]
    fn it_leaves_the_span_of_a_spawned_task_while_the_task_waits() {
        // both tasks share the thread
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        tracing::subscriber::with_default(tracing_subscriber::registry(), || {
            runtime.block_on(async {
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();

                let task = tracing::error_span!("caller").in_scope(|| {
                    spawn(async move {
                        started_tx.send(tracing::Span::current()).unwrap();
                        finish_rx.await.unwrap();
                        tracing::Span::current()
                    })
                });

                let span_of_task = started_rx.await.unwrap();
                assert!(!span_of_task.is_none());
                assert!(
                    tracing::Span::current().is_none(),
                    "the span of the waiting task is still entered"
                );

                finish_tx.send(()).unwrap();
                assert_eq!(task.await.unwrap(), span_of_task);
            });
        });
    }

    #[tokio::test]
    async fn it_streams_items_in_order_and_forwards_errors() {
        let items: Vec<_> = spawn_query(Counting::new(Some(2), None), query(), query_ctx())
            .take(4)
            .collect()
            .await;

        assert!(matches!(items.first(), Some(Ok(0))));
        assert!(matches!(items.get(1), Some(Ok(1))));
        assert!(matches!(
            items.get(2),
            Some(Err(error::Error::QueryProcessor))
        ));
        assert!(matches!(items.get(3), Some(Ok(3))));
    }

    #[tokio::test]
    async fn it_stops_the_task_when_the_stream_is_dropped() {
        let processor = Counting::new(None, None);
        let produced = processor.produced.clone();
        let mut items = spawn_query(processor, query(), query_ctx());

        assert!(matches!(items.next().await, Some(Ok(0))));
        drop(items);

        tokio::time::sleep(Duration::from_millis(20)).await;
        let after_drop = produced.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            produced.load(Ordering::SeqCst),
            after_drop,
            "task kept running"
        );
        // the consumed item and the channel's capacity
        assert!(after_drop <= 1 + QUERY_TASK_CHANNEL_CAPACITY);
    }

    #[tokio::test]
    async fn it_reads_at_most_capacity_items_ahead() {
        let produced = Arc::new(AtomicUsize::new(0));
        let counted = produced.clone();
        let mut items = spawn_stream(&Handle::current(), 1, async move {
            Ok(futures::stream::iter(0..)
                .map(move |i| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok(i)
                })
                .boxed())
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(produced.load(Ordering::SeqCst), 1, "one item ahead");

        assert!(matches!(items.next().await, Some(Ok(0))));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(produced.load(Ordering::SeqCst), 2, "one item ahead again");
    }

    #[tokio::test]
    async fn it_runs_the_query_task_on_the_given_runtime() {
        let processing = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("processing-test")
            .build()
            .unwrap();

        let thread = spawn_query_task(processing.handle().clone(), async {
            Ok(std::thread::current().name().map(ToOwned::to_owned))
        })
        .await
        .unwrap();

        assert_eq!(thread.as_deref(), Some("processing-test"));
        processing.shutdown_background();
    }

    #[tokio::test]
    async fn it_aborts_the_query_task_when_its_future_is_dropped() {
        let ticks = Arc::new(AtomicUsize::new(0));
        let task_ticks = ticks.clone();
        let task = spawn_query_task(Handle::current(), async move {
            loop {
                task_ticks.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            #[allow(unreachable_code)]
            Ok(())
        });

        // drops the task's future after the timeout
        assert!(
            tokio::time::timeout(Duration::from_millis(20), task)
                .await
                .is_err()
        );

        tokio::time::sleep(Duration::from_millis(10)).await;
        let after_drop = ticks.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(after_drop > 0);
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            after_drop,
            "task kept running"
        );
    }

    #[tokio::test]
    async fn it_ends_with_an_error_when_the_task_panics() {
        let items: Vec<_> = spawn_query(Counting::new(None, Some(1)), query(), query_ctx())
            .collect()
            .await;

        assert_eq!(items.len(), 2);
        assert!(matches!(items.first(), Some(Ok(0))));
        assert!(matches!(
            items.get(1),
            Some(Err(error::Error::SpawnedTask {
                source: SpawnedTaskError::TaskPanicked { .. }
            }))
        ));
    }

    #[tokio::test]
    async fn it_keeps_the_message_of_a_panicked_blocking_task() {
        let error = spawn_blocking(|| -> () { panic!("broken tile") })
            .await
            .expect_err("the task should panic");

        assert!(
            matches!(&error, SpawnedTaskError::TaskPanicked { message: Some(message) } if message == "broken tile"),
            "{error:?}"
        );
        assert_eq!(error.to_string(), "The task panicked: broken tile");
        assert_eq!(error.kind(), geoengine_error::ErrorKind::Internal);
    }

    #[tokio::test]
    async fn it_keeps_a_formatted_panic_message() {
        let band = 3;
        let error = spawn_blocking_with_thread_pool(
            crate::util::create_rayon_thread_pool(1),
            move || -> () { panic!("band {band} is broken") },
        )
        .await
        .expect_err("the task should panic");

        assert!(
            matches!(&error, SpawnedTaskError::TaskPanicked { message: Some(message) } if message == "band 3 is broken"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn it_has_no_message_for_a_panic_without_a_string() {
        let error = spawn_blocking(|| std::panic::panic_any(42))
            .await
            .expect_err("the task should panic");

        assert!(
            matches!(error, SpawnedTaskError::TaskPanicked { message: None }),
            "{error:?}"
        );
        assert_eq!(error.to_string(), "The task panicked");
    }

    #[test]
    fn it_reports_a_cancelled_task_as_cancelled() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();

        let error = runtime.block_on(async {
            let (started_sender, started) = tokio::sync::oneshot::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            // occupies the only blocking thread, so that the next task cannot start
            let occupying = spawn_blocking(move || {
                started_sender.send(()).ok();
                released.recv().ok();
            });
            started.await.unwrap();

            // a blocking task can only be aborted before it starts
            let waiting = spawn_blocking(|| ());
            waiting.abort();

            release.send(()).unwrap();
            occupying.await.unwrap();
            waiting.await.expect_err("the task should be cancelled")
        });

        assert!(
            matches!(error, SpawnedTaskError::TaskCancelled),
            "{error:?}"
        );
        assert_eq!(error.kind(), geoengine_error::ErrorKind::Cancelled);
        assert!(!error.is_transient());
    }
}
