//! Compatibility layer so that the existing actix tests run against the axum router with only
//! their imports changed: it takes the actix `TestRequest` the tests already build, converts it into
//! an http 1.x request and calls the router with `tower::ServiceExt::oneshot`.

use crate::api::model::responses::ErrorResponse;
use crate::contexts::PostgresContext;
use crate::util::server::AppState;
use crate::util::server::ServerInfo;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::Response;
use futures::StreamExt;
use http_body_util::BodyExt;
use tokio_postgres::NoTls;
use tower::ServiceExt;

pub const TEST_SERVER_INFO: ServerInfo = ServerInfo {
    build_date: "test",
    commit_hash: "test",
    version: "test",
    features: "test",
};

pub fn create_test_app(app_ctx: PostgresContext<NoTls>) -> axum::Router {
    crate::server::app(
        "",
        AppState {
            app_ctx,
            server_info: TEST_SERVER_INFO,
        },
    )
}

/// Response with the parts of actix' `ServiceResponse` API the tests use.
pub struct TestResponse(Response);

impl TestResponse {
    pub fn status(&self) -> StatusCode {
        self.0.status()
    }

    pub fn headers(&self) -> &HeaderMap {
        self.0.headers()
    }

    /// `ServiceResponse::response()`, only for `res.response().error()` in assertion messages
    pub fn response(&self) -> &Self {
        self
    }

    /// axum responses carry no error, the body is in the response
    #[allow(clippy::unused_self)] // mirrors `ServiceResponse::error`
    pub fn error(&self) -> Option<()> {
        None
    }

    /// # Panics
    ///
    /// Panics if the body cannot be read.
    pub async fn into_bytes(self) -> axum::body::Bytes {
        self.0
            .into_body()
            .collect()
            .await
            .expect("body should be readable")
            .to_bytes()
    }
}

/// # Panics
///
/// Panics if the actix request cannot be converted.
pub async fn send_test_request(
    req: actix_web::test::TestRequest,
    app_ctx: PostgresContext<NoTls>,
) -> TestResponse {
    let req = actix_request_to_http(req).await;
    let response = create_test_app(app_ctx)
        .oneshot(req)
        .await
        .expect("router is infallible");
    TestResponse(response)
}

/// # Panics
///
/// Panics if the actix request cannot be converted.
pub async fn actix_request_to_http(req: actix_web::test::TestRequest) -> Request<Body> {
    let mut actix_req = req.to_request();

    let mut builder = Request::builder()
        .method(actix_req.method().as_str())
        .uri(actix_req.uri().to_string());
    for (name, value) in actix_web::HttpMessage::headers(&actix_req) {
        builder = builder.header(name.as_str(), value.as_bytes());
    }

    let mut payload = actix_req.take_payload();
    let mut body = Vec::new();
    while let Some(chunk) = payload.next().await {
        body.extend_from_slice(&chunk.expect("test payload should be readable"));
    }

    builder
        .body(Body::from(body))
        .expect("actix request should be a valid http request")
}

/// # Panics
///
/// Panics if response string is not valid utf8
pub async fn read_body_string(res: TestResponse) -> String {
    String::from_utf8(res.into_bytes().await.to_vec()).expect("Body is utf 8 string")
}

/// # Panics
///
/// Panics if response body is not valid json.
pub async fn read_body_json(res: TestResponse) -> serde_json::Value {
    serde_json::from_str(&read_body_string(res).await).expect("Body is valid json")
}

/// `ErrorResponse::assert`
///
/// # Panics
///
/// Panics if `status` or `error` do not match.
pub async fn assert_error_response(res: TestResponse, status: u16, error: &str, message: &str) {
    assert_eq!(res.status(), status);

    let body: ErrorResponse =
        serde_json::from_slice(&res.into_bytes().await).expect("body should be an ErrorResponse");
    assert_eq!(
        body,
        ErrorResponse {
            error: error.to_string(),
            message: message.to_string(),
        }
    );
}
