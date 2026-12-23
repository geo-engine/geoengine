use futures::stream::BoxStream;
use futures::{Future, FutureExt, StreamExt, future::BoxFuture};
use geoengine_datatypes::primitives::QueryRectangle;
use rayon::ThreadPool;
use std::any::Any;
use std::marker::PhantomData;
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

fn join_error(error: JoinError) -> error::Error {
    // the `Display` of a panicked task's error carries the panic message
    tracing::error!("query task failed: {error}");
    error.into()
}

/// The result of a blocking task's closure with its type erased.
type AnyResult = Box<dyn Any + Send>;

type ErasedClosure = Box<dyn FnOnce() -> AnyResult + Send>;

/// The handle of a blocking task. Awaiting it gives the closure's result, or a `JoinError` if the closure panicked,
/// as tokio's `JoinHandle` does; dropping it detaches the task.
///
/// Why not tokio's `JoinHandle<R>` itself: tokio and rayon compile their task code (task cell, harness, wakers,
/// `install` job) once for every closure and result type they are given. Our closures sit in code that is generic
/// over the pixel type, so that code was compiled for each call site and pixel type, and it was a quarter of all
/// code generated for this crate. Here, tokio and rayon only ever see one closure type and one result type, so
/// their task code exists once. The price is two small allocations per task, next to the one tokio makes anyway.
pub struct BlockingHandle<R> {
    handle: JoinHandle<AnyResult>,
    _result: PhantomData<fn() -> R>,
}

impl<R: Send + 'static> BlockingHandle<R> {
    /// Erases the types of `f` and starts it with `spawn`.
    ///
    /// This is the only place that creates a handle. It boxes a value of type `R` and names the handle after the
    /// same `R`, so the downcast in `poll` cannot meet another type.
    fn new<F>(f: F, spawn: impl FnOnce(ErasedClosure) -> JoinHandle<AnyResult>) -> Self
    where
        F: FnOnce() -> R + Send + 'static,
    {
        Self {
            handle: spawn(Box::new(move || Box::new(f()) as AnyResult)),
            _result: PhantomData,
        }
    }
}

impl<R: 'static> Future for BlockingHandle<R> {
    type Output = std::result::Result<R, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.handle).poll(cx).map(|result| {
            result.map(|value| {
                *value
                    .downcast::<R>()
                    .expect("`BlockingHandle::new` boxed a value of the handle's own type")
            })
        })
    }
}

/// A wrapper around `tokio::task::spawn_blocking` that wraps the
/// function into the parent `Span` from `tracing`.
#[inline]
pub fn spawn_blocking<F, R>(f: F) -> BlockingHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    BlockingHandle::new(f, spawn_blocking_erased)
}

fn spawn_blocking_erased(f: ErasedClosure) -> JoinHandle<AnyResult> {
    // `or_current`: without TRACE, the span is disabled and spans in `f` would lose their parent
    let current_span = span!(Level::TRACE, "spawn_blocking").or_current();

    tokio::task::spawn_blocking(move || {
        let _entered_span = current_span.enter();

        f()
    })
}

/// A wrapper around `tokio::task::spawn_blocking` that wraps the
/// function into the parent `Span` from `tracing`.
/// Additionally, it installs a Rayon thread pool.
#[inline]
pub fn spawn_blocking_with_thread_pool<F, R>(
    thread_pool: Arc<ThreadPool>,
    f: F,
) -> BlockingHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    BlockingHandle::new(f, |f| {
        spawn_blocking_with_thread_pool_erased(thread_pool, f)
    })
}

fn spawn_blocking_with_thread_pool_erased(
    thread_pool: Arc<ThreadPool>,
    f: ErasedClosure,
) -> JoinHandle<AnyResult> {
    // `or_current`: without TRACE, the span is disabled and spans in `f` would lose their parent
    let current_span = span!(Level::TRACE, "spawn_blocking_with_thread_pool").or_current();

    tokio::task::spawn_blocking(move || {
        thread_pool.install(move || {
            let _entered_span = current_span.enter();

            f()
        })
    })
}

/// A wrapper around `tokio::task::spawn` that wraps the
/// function into the parent `Span` from `tracing`.
#[inline]
pub fn spawn<T>(future: T) -> JoinHandle<T::Output>
where
    T: Future + Send + 'static,
    T::Output: Send + 'static,
{
    let current_span = span!(Level::TRACE, "spawn");

    tokio::task::spawn(async move {
        // TODO: check if we need to move a span into here
        let _entered_span = current_span.enter();

        future.await
    })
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
        assert!(error.is_panic());

        let pool = Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap());
        let error = spawn_blocking_with_thread_pool(pool, || -> u8 { panic!("oops") })
            .await
            .unwrap_err();
        assert!(error.is_panic());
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
            Some(Err(error::Error::TokioJoin { .. }))
        ));
    }
}
