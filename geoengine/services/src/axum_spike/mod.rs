//! Spike: the Geo Engine HTTP API on axum instead of actix-web (RFC 24).
//!
//! The starting point of the migration: the ported routes run next to the actix server, only with
//! the `axum-spike` feature (set `GEOENGINE_AXUM_SPIKE_BIND`, e.g. `127.0.0.1:3031`, to start it).

pub mod error;
pub mod extractors;
pub mod router;
pub mod serve;
pub mod tasks;
pub mod ws;

#[cfg(test)]
pub mod test_util;

use crate::util::server::ServerInfo;

/// State shared by all handlers, replaces `web::Data<C>` and `web::Data<ServerInfo>`.
#[derive(Clone)]
pub struct AppState<C> {
    pub app_ctx: C,
    pub server_info: ServerInfo,
}

#[cfg(test)]
mod tests {
    use super::test_util::{TestResponse, assert_error_response, send_test_request};
    use crate::api::model::processing_graphs::{
        GdalSource, GdalSourceParameters, RasterOperator, TypedOperator,
    };
    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::{ApplicationContext, PostgresContext, Session, SessionContext};
    use crate::ge_context;
    use crate::processing_graphs::processing_graph::ProcessingGraph as ServicesProcessingGraph;
    use crate::processing_graphs::registry::ProcessingGraphRegistry;
    use crate::users::UserAuth;
    use crate::util::server::{SocketFd, socket_closed};
    use crate::util::tests::add_ndvi_to_datasets;
    use actix_http::header;
    use actix_web::test::TestRequest;
    use actix_web_httpauth::headers::authorization::Bearer;
    use futures::{SinkExt, StreamExt};
    use geoengine_datatypes::util::arrow::arrow_ipc_file_to_record_batches;
    use std::time::{Duration, Instant};
    use tokio_postgres::NoTls;
    use utoipa::OpenApi;

    /// The spike's `utoipa::path` attributes produce exactly the paths of the actix `ApiDoc`.
    #[test]
    fn it_generates_the_same_openapi_paths() {
        let actix = crate::api::apidoc::ApiDoc::openapi();
        let spike = [
            super::tasks::TasksApiDoc::openapi(),
            super::ws::WsApiDoc::openapi(),
        ];

        for doc in spike {
            for (path, item) in doc.paths.paths {
                let actix_item = actix
                    .paths
                    .paths
                    .get(&path)
                    .expect("path should exist in actix");
                assert_eq!(
                    serde_json::to_value(&item).unwrap(),
                    serde_json::to_value(actix_item).unwrap(),
                    "{path}"
                );
            }
        }
    }

    async fn actix_and_axum(
        app_ctx: &PostgresContext<NoTls>,
        req: impl Fn() -> TestRequest,
    ) -> ((u16, String), (u16, String)) {
        let actix = crate::util::tests::send_test_request(req(), app_ctx.clone()).await;
        let actix_status = actix.status().as_u16();
        let actix_body = crate::util::tests::read_body_string(actix).await;

        let axum: TestResponse = send_test_request(req(), app_ctx.clone()).await;
        let axum_status = axum.status().as_u16();
        let axum_body = super::test_util::read_body_string(axum).await;

        ((actix_status, actix_body), (axum_status, axum_body))
    }

    /// A named request for [`it_answers_errors_like_actix`].
    type ErrorCase = (&'static str, Box<dyn Fn() -> TestRequest>);

    /// Error responses are byte for byte the same as actix'.
    #[ge_context::test]
    async fn it_answers_errors_like_actix(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let token: &'static str = Box::leak(session.id().to_string().into_boxed_str());
        let auth = move || (header::AUTHORIZATION, Bearer::new(token));

        let cases: Vec<ErrorCase> = vec![
            (
                "unknown route",
                Box::new(|| TestRequest::get().uri("/doesNotExist")),
            ),
            (
                "wrong method",
                Box::new(move || TestRequest::post().uri("/tasks/list").append_header(auth())),
            ),
            (
                "invalid path parameter",
                Box::new(move || {
                    TestRequest::get()
                        .uri("/tasks/no-uuid/status")
                        .append_header(auth())
                }),
            ),
            (
                "unknown task",
                Box::new(move || {
                    TestRequest::get()
                        .uri("/tasks/4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11/status")
                        .append_header(auth())
                }),
            ),
            (
                "invalid query",
                Box::new(move || {
                    TestRequest::get()
                        .uri("/tasks/list?limit=abc")
                        .append_header(auth())
                }),
            ),
            (
                "invalid query values",
                Box::new(move || {
                    TestRequest::get()
                        .uri("/tasks/list?offset=0&limit=100000")
                        .append_header(auth())
                }),
            ),
            (
                "missing session",
                Box::new(|| TestRequest::get().uri("/tasks/list")),
            ),
            (
                "wrong auth scheme",
                Box::new(|| {
                    TestRequest::get()
                        .uri("/tasks/list")
                        .append_header((header::AUTHORIZATION, "Basic abc"))
                }),
            ),
            (
                "invalid session token",
                Box::new(|| {
                    TestRequest::get()
                        .uri("/tasks/list")
                        .append_header((header::AUTHORIZATION, "Bearer abc"))
                }),
            ),
            (
                "unknown session",
                Box::new(|| {
                    TestRequest::get().uri("/tasks/list").append_header((
                        header::AUTHORIZATION,
                        "Bearer 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11",
                    ))
                }),
            ),
        ];

        for (name, req) in cases {
            let (actix, axum) = actix_and_axum(&app_ctx, req).await;
            assert_eq!(actix, axum, "{name}");
        }
    }

    #[ge_context::test]
    async fn it_renders_404_for_unknown_routes(app_ctx: PostgresContext<NoTls>) {
        let res = send_test_request(TestRequest::get().uri("/doesNotExist"), app_ctx).await;
        assert_error_response(res, 404, "NotFound", "Not Found").await;
        let _ = ErrorResponse::assert; // the actix variant, for comparison
    }

    async fn spawn_server(app: axum::Router) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(super::serve::serve(
            listener,
            app,
            futures::future::pending(),
        ));
        address
    }

    /// What happens to a running handler when the client goes away.
    #[derive(Debug, PartialEq)]
    enum HandlerEnd {
        /// `socket_closed` resolved, so the fd monitoring noticed the close
        CloseDetected,
        /// hyper dropped the handler future before it finished
        Dropped,
    }

    struct DropGuard(
        Option<tokio::sync::mpsc::UnboundedSender<(HandlerEnd, Duration)>>,
        Instant,
    );

    impl Drop for DropGuard {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send((HandlerEnd::Dropped, self.1.elapsed()));
            }
        }
    }

    /// The accept loop hands the socket fd to the handlers. When the client goes away, hyper drops
    /// the handler future (HTTP/1.1), so queries are cancelled even before `socket_closed` notices.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_cancels_handlers_of_closed_connections() {
        use axum::extract::Extension;
        use tokio::io::AsyncWriteExt;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/wait",
            axum::routing::get(move |socket_fd: Option<Extension<SocketFd>>| {
                let tx = tx.clone();
                async move {
                    assert!(socket_fd.is_some(), "handler should get the socket fd");
                    let mut guard = DropGuard(Some(tx), Instant::now());
                    socket_closed(
                        socket_fd.as_ref().map(|Extension(fd)| fd),
                        Some(Duration::from_secs(10)),
                    )
                    .await;
                    let tx = guard.0.take().unwrap();
                    let _ = tx.send((HandlerEnd::CloseDetected, guard.1.elapsed()));
                    "done"
                }
            }),
        );
        let address = spawn_server(app).await;

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET /wait HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(client);

        let (end, elapsed) = tokio::time::timeout(Duration::from_secs(15), rx.recv())
            .await
            .expect("the handler should end")
            .unwrap();
        assert_eq!(end, HandlerEnd::Dropped);
        assert!(
            elapsed < Duration::from_secs(1),
            "dropped after {elapsed:?}"
        );
    }

    #[ge_context::test]
    async fn it_serves_raster_streams_via_websockets(app_ctx: PostgresContext<NoTls>) {
        use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest};

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let (_, dataset) = add_ndvi_to_datasets(&app_ctx).await;
        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
                r#type: Default::default(),
                params: GdalSourceParameters {
                    data: dataset.into(),
                },
            }))
            .try_into()
            .unwrap(),
        };
        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        let address = spawn_server(super::test_util::create_test_app(app_ctx.clone())).await;

        let mut request = format!(
            "ws://{address}/processingGraphs/{processing_graph_id}/rasterStream?spatialBounds=-180,-90,180,90&timeInterval=2014-03-01T00:00:00Z&attributes=0&resultType=arrow"
        )
        .into_client_request()
        .unwrap();
        request.headers_mut().insert(
            "authorization",
            format!("Bearer {}", session.id()).parse().unwrap(),
        );
        let (mut socket, response) = tokio_tungstenite::connect_async(request).await.unwrap();
        assert_eq!(response.status(), 101);

        for _ in 0..4 {
            socket.send(Message::text("NEXT")).await.unwrap();
            let Message::Binary(tile_bytes) = socket.next().await.unwrap().unwrap() else {
                panic!("expected a binary message");
            };
            let record_batches = arrow_ipc_file_to_record_batches(&tile_bytes).unwrap();
            assert_eq!(record_batches.len(), 1);
            assert_eq!(
                record_batches[0].schema().metadata()["spatialReference"],
                "EPSG:4326"
            );
        }

        // like the actix test: close after 4 tiles, the server answers with a close as well
        socket.send(Message::Close(None)).await.unwrap();
        let msg = socket.next().await.unwrap().unwrap();
        assert!(matches!(msg, Message::Close(_)), "{msg:?}");
    }
}
