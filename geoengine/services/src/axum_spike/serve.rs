//! Own accept loop instead of `axum::serve`, so every connection's socket fd is registered for
//! `socket_closed`, like actix' `on_connect(connection_init)`.

use axum::Router;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use std::future::Future;
use tokio::net::TcpListener;
use tower::ServiceExt;

/// Serves `app` on `listener` until `shutdown` resolves, then waits for open connections to finish.
///
/// # Errors
///
/// Does not fail at the moment, accept errors are logged and skipped.
pub async fn serve(
    listener: TcpListener,
    app: Router,
    shutdown: impl Future<Output = ()> + Send,
) -> std::io::Result<()> {
    let graceful = GracefulShutdown::new();
    let builder = Builder::new(TokioExecutor::new());
    tokio::pin!(shutdown);

    loop {
        let stream = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _remote)) => stream,
                Err(error) => {
                    tracing::warn!(%error, "failed to accept connection");
                    continue;
                }
            },
            () = &mut shutdown => break,
        };

        #[cfg(target_os = "linux")]
        let socket_fd = {
            use std::os::unix::prelude::AsRawFd;
            crate::util::server::register_connection_fd(stream.as_raw_fd())
        };

        let app = app.clone();
        let service =
            hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                #[cfg(target_os = "linux")]
                if let Some(socket_fd) = &socket_fd {
                    req.extensions_mut().insert(socket_fd.clone());
                }
                app.clone().oneshot(req.map(axum::body::Body::new))
            });

        let connection = builder
            .serve_connection_with_upgrades(TokioIo::new(stream), service)
            .into_owned();
        let connection = graceful.watch(connection);

        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!(%error, "connection error");
            }
        });
    }

    drop(listener);
    graceful.shutdown().await;

    Ok(())
}
