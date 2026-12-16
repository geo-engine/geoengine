//! The parts of the HTTP API that are already ported from actix-web to axum (RFC 24).
//!
//! They move to their final modules while the migration goes on; the router in
//! `crate::server::app` serves them. Until the switch, the server itself still runs actix.

pub mod general;
pub mod ws;

#[cfg(test)]
mod tests {
    use crate::api::model::processing_graphs::{
        GdalSource, GdalSourceParameters, RasterOperator, TypedOperator,
    };
    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::{ApplicationContext, PostgresContext, Session, SessionContext};
    use crate::ge_context;
    use crate::processing_graphs::processing_graph::ProcessingGraph as ServicesProcessingGraph;
    use crate::processing_graphs::registry::ProcessingGraphRegistry;
    use crate::users::UserAuth;
    use crate::util::tests::{
        Bearer, TestRequest, add_ndvi_to_datasets, read_body_string, send_test_request,
    };
    use axum::http::header;
    use futures::{SinkExt, StreamExt};
    use geoengine_datatypes::util::arrow::arrow_ipc_file_to_record_batches;
    use std::time::{Duration, Instant};
    use tokio_postgres::NoTls;
    use utoipa::OpenApi;

    /// The spike's `utoipa::path` attributes produce exactly the paths of the actix `ApiDoc`.
    #[test]
    fn it_generates_the_same_openapi_paths() {
        let actix = crate::api::apidoc::ApiDoc::openapi();
        let spike = super::ws::WsApiDoc::openapi();

        for (path, item) in spike.paths.paths {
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

    /// An error case of [`it_answers_errors_like_actix`]: a request and the response actix gave.
    struct ErrorCase {
        name: &'static str,
        request: TestRequest,
        status: u16,
        body: &'static str,
    }

    /// Error responses are byte for byte the same as the ones of actix, recorded while both
    /// frameworks answered the same routes.
    #[ge_context::test]
    async fn it_answers_errors_like_actix(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let auth = (header::AUTHORIZATION, Bearer::new(session.id().to_string()));

        let cases = [
            ErrorCase {
                name: "unknown route",
                request: TestRequest::get().uri("/doesNotExist"),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "wrong method",
                request: TestRequest::post()
                    .uri("/tasks/list")
                    .append_header(auth.clone()),
                status: 405,
                body: r#"{"error":"MethodNotAllowed","message":"HTTP method not allowed."}"#,
            },
            ErrorCase {
                name: "invalid path parameter",
                request: TestRequest::get()
                    .uri("/tasks/no-uuid/status")
                    .append_header(auth.clone()),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "invalid path parameter before missing session",
                request: TestRequest::get().uri("/wms/no-uuid?request=GetMap"),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "unknown task",
                request: TestRequest::get()
                    .uri("/tasks/4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11/status")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"Task","message":"TaskError: Task not found with id: 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11"}"#,
            },
            ErrorCase {
                name: "invalid query",
                request: TestRequest::get()
                    .uri("/tasks/list?limit=abc")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"UnableToParseQueryString","message":"Unable to parse query string: invalid digit found in string"}"#,
            },
            ErrorCase {
                name: "invalid query values",
                request: TestRequest::get()
                    .uri("/tasks/list?offset=0&limit=100000")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"ValidationError","message":"limit: invalid limit (too large)\n"}"#,
            },
            ErrorCase {
                name: "missing session",
                request: TestRequest::get().uri("/tasks/list"),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Header with authorization token not provided."}"#,
            },
            ErrorCase {
                name: "wrong auth scheme",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Basic abc")),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Authentication scheme must be Bearer."}"#,
            },
            ErrorCase {
                name: "invalid session token",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Bearer abc")),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Identifier does not have the right format."}"#,
            },
            ErrorCase {
                name: "unknown session",
                request: TestRequest::get().uri("/tasks/list").append_header((
                    header::AUTHORIZATION,
                    "Bearer 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11",
                )),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: The session id is invalid."}"#,
            },
        ];

        for case in cases {
            let response = send_test_request(case.request, app_ctx.clone()).await;
            let status = response.status().as_u16();
            let body = read_body_string(response).await;
            assert_eq!(
                (status, body.as_str()),
                (case.status, case.body),
                "{}",
                case.name
            );
        }
    }

    #[ge_context::test]
    async fn it_renders_404_for_unknown_routes(app_ctx: PostgresContext<NoTls>) {
        let res = send_test_request(TestRequest::get().uri("/doesNotExist"), app_ctx).await;
        ErrorResponse::assert(res, 404, "NotFound", "Not Found").await;
    }

    async fn spawn_server<S>(app: S) -> std::net::SocketAddr
    where
        S: tower::Service<
                axum::extract::Request,
                Response = axum::response::Response,
                Error = std::convert::Infallible,
            > + Clone
            + Send
            + 'static,
        S::Future: Send,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = axum::ServiceExt::<axum::extract::Request>::into_make_service(app);
        tokio::spawn(async move { axum::serve(listener, app).await });
        address
    }

    /// Reports how long the handler ran when it is dropped.
    struct DropGuard(tokio::sync::mpsc::UnboundedSender<Duration>, Instant);

    impl Drop for DropGuard {
        fn drop(&mut self) {
            let _ = self.0.send(self.1.elapsed());
        }
    }

    /// When the client goes away, hyper drops the handler future (HTTP/1.1), and with it the query
    /// that `run_query` runs for the handler. This replaces the former monitoring of socket fds.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_cancels_handlers_of_closed_connections() {
        use tokio::io::AsyncWriteExt;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/wait",
            axum::routing::get(move || {
                let guard = DropGuard(tx.clone(), Instant::now());
                async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    drop(guard);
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

        let elapsed = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the handler should be dropped before it finishes")
            .unwrap();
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

        let address = spawn_server(crate::util::tests::create_test_app(app_ctx.clone())).await;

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
