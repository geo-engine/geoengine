//! Runs queries end to end (resolve the source, initialize, plan, query, encode) as one task on
//! the processing runtime. Handlers only parse requests, watch the connection and build responses.

use crate::contexts::SessionContext;
use crate::error::Error;
use futures::future::BoxFuture;
use geoengine_operators::util::spawn_query_task;
use std::future::Future;
use tokio::runtime::Handle;

pub mod footprints;
pub mod ogc_tile;
pub mod plot;
pub mod raster_grid;
pub mod read_status;
pub mod stream;
pub mod vector;

/// Runs `work` as a task on the processing runtime of `ctx`. If `cancel` resolves first, e.g. because
/// the client disconnected, the task is aborted and its query context's abort trigger dropped.
pub async fn run_query<C, T, E, F>(ctx: &C, cancel: BoxFuture<'static, ()>, work: F) -> Result<T, E>
where
    C: SessionContext,
    T: Send + 'static,
    E: From<Error> + Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    run_on(ctx.processing_runtime(), cancel, work).await
}

fn run_on<T, E, F>(
    runtime: Handle,
    cancel: BoxFuture<'static, ()>,
    work: F,
) -> impl Future<Output = Result<T, E>>
where
    T: Send + 'static,
    E: From<Error> + Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
{
    // boxed, so the handler's future does not embed the whole query
    let work = Box::pin(work);

    async move {
        let mut cancellation_log = CancellationLog::armed();
        let task = spawn_query_task(runtime, async move { Ok(work.await) });

        let result = tokio::select! {
            result = task => result,
            () = cancel => {
                tracing::debug!("Query canceled");
                Err(geoengine_operators::error::Error::QueryCanceled)
            }
        };
        cancellation_log.disarm();

        result.map_err(Error::from)?
    }
}

/// Logs `Query canceled` if the query is dropped before it finished, e.g. because the client went
/// away and hyper dropped the handler. Dropping the query aborts its task, so nobody awaits an
/// error that could be logged.
/// The line is logged in the span of the request, which is no longer entered when the handler is
/// dropped, so it carries the request id.
struct CancellationLog {
    armed: bool,
    span: tracing::Span,
}

impl CancellationLog {
    fn armed() -> Self {
        Self {
            armed: true,
            span: tracing::Span::current(),
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancellationLog {
    fn drop(&mut self) {
        if self.armed {
            self.span.in_scope(|| tracing::debug!("Query canceled"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contexts::{ApplicationContext, PostgresContext};
    use crate::ge_context;
    use crate::users::UserAuth;
    use futures::FutureExt;
    use std::time::Duration;
    use tokio_postgres::NoTls;

    #[ge_context::test]
    async fn it_runs_queries_on_the_processing_runtime_of_the_context(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session);
        let processing = ctx.processing_runtime().id();

        // like the HTTP runtime: another runtime than the processing runtime
        let (caller, ran_on) = tokio::task::spawn_blocking(move || {
            let caller = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let ran_on = caller
                .block_on(run_query(&ctx, futures::future::pending().boxed(), async {
                    Ok::<_, Error>(Handle::current().id())
                }))
                .unwrap();
            (caller.handle().id(), ran_on)
        })
        .await
        .unwrap();

        assert_eq!(ran_on, processing);
        assert_ne!(ran_on, caller);
    }

    #[test]
    fn it_runs_the_work_on_the_given_runtime() {
        let processing = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("processing")
            .build()
            .unwrap();
        let caller = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        let thread = caller
            .block_on(run_on(
                processing.handle().clone(),
                futures::future::pending().boxed(),
                async { Ok::<_, Error>(std::thread::current().name().map(ToOwned::to_owned)) },
            ))
            .unwrap();

        assert_eq!(thread.as_deref(), Some("processing"));
    }

    /// A query that counts how often it worked, until it is aborted.
    async fn counting_query(
        ticks: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> Result<(), Error> {
        loop {
            ticks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The whole chain of a request: when the client disconnects, hyper drops the handler, which
    /// drops the query and with it aborts its task on the processing runtime.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_stops_the_query_when_the_client_disconnects() {
        use std::sync::atomic::Ordering;
        use tokio::io::AsyncWriteExt;

        let processing = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let processing_handle = processing.handle().clone();
        let ticks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let query_ticks = ticks.clone();
        let app = axum::Router::new().route(
            "/query",
            axum::routing::get(move || {
                let work = counting_query(query_ticks.clone());
                let runtime = processing_handle.clone();
                async move {
                    run_on(runtime, futures::future::pending().boxed(), work)
                        .await
                        .map_err(|error| error.to_string())
                }
            }),
        );
        let address = crate::util::tests::spawn_test_server(app).await;

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET /query HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while ticks.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the query should start");
        drop(client);

        tokio::time::sleep(Duration::from_millis(200)).await;
        let after_disconnect = ticks.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            after_disconnect,
            "the query kept running after the client disconnected"
        );
        processing.shutdown_background();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_aborts_the_work_when_canceled() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let (mut alive_tx, alive_rx) = tokio::sync::oneshot::channel::<()>();

        let work = async move {
            let _alive = alive_rx; // dropped when the task is aborted
            started_tx.send(()).ok();
            futures::future::pending::<Result<(), Error>>().await
        };
        let cancel = async move {
            started_rx.await.ok();
        }
        .boxed();

        let result = run_on(tokio::runtime::Handle::current(), cancel, work).await;

        assert!(matches!(
            result,
            Err(Error::Operator {
                source: geoengine_operators::error::Error::QueryCanceled
            })
        ));
        let closed = tokio::time::timeout(Duration::from_secs(5), alive_tx.closed()).await;
        assert!(closed.is_ok(), "the task was not aborted");
    }
}
