//! The parts of the HTTP API that are already ported from actix-web to axum (RFC 24).
//!
//! They move to their final modules while the migration goes on; the router in
//! `crate::server::app` serves them. Until the switch, the server itself still runs actix.

pub mod general;

#[cfg(test)]
mod tests {

    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::{PostgresContext, Session};
    use crate::ge_context;

    use crate::users::UserAuth;
    use crate::util::tests::{
        Bearer, TestRequest, read_body_string, send_test_request, spawn_test_server,
    };
    use axum::http::header;
    use std::time::{Duration, Instant};
    use tokio_postgres::NoTls;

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
        let address = spawn_test_server(app).await;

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
}
