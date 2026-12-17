use crate::util::problem::{Problem, ProblemFormat, log_request_error};
use axum::body::HttpBody;
use axum::http::{HeaderValue, header};
use axum::response::IntoResponse;
use ogcapi_types::common::Exception;

/// The header that carries the request id of a failed request.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

/// The id of a request, attached to every request by [`error_boundary`].
#[derive(Clone, Copy, Debug)]
pub struct RequestId(uuid::Uuid);

impl Default for RequestId {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestId {
    /// A new, random request id.
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    /// The id as a UUID.
    pub fn uuid(self) -> uuid::Uuid {
        self.0
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Answers `HEAD` requests with `405`. axum would answer them with the `GET` handler, which
/// computes the whole response, e.g. a map tile, only to drop its body. Routes with a cheap
/// `HEAD` handler of their own are registered outside of this layer.
pub async fn reject_head_requests(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if request.method() == axum::http::Method::HEAD {
        return axum::http::StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    next.run(request).await
}

/// Runs requests that may change state (all but `GET`, `HEAD`, `OPTIONS` and `TRACE`) in a task of
/// their own, so they finish even if the client disconnects. hyper drops the handler of a closed
/// connection, which would stop a handler between two writes, e.g. after removing a task from the
/// registry but before updating its status. Queries use `GET`, so they are still canceled.
pub async fn finish_write_requests(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use tracing::Instrument;

    if request.method().is_safe() {
        return next.run(request).await;
    }
    tokio::spawn(next.run(request).in_current_span())
        .await
        .unwrap_or_else(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// The boundary of the REST API for errors: every request and every failed (non-success) response
/// passes it.
///
/// - It attaches a [`RequestId`] to the request, which
///   [`request_span`](crate::util::server::request_span) logs.
/// - It sends the request id in the `x-request-id` header of every failed response, independent of
///   the log levels.
/// - It renders the body of an error response as problem details with the request id, from
///   the [`Problem`] that [`Problem::into_response`] stored in the extensions of the response.
///   An empty error response without a problem, e.g. a `404` of an unknown route, a `405` of a
///   method that a route does not allow or a `415` of the decompression layer, gets one
///   ([`Problem::unclassified`]).
///   An error response with a body of its own, e.g. a `ServiceExceptionReport` of WMS, keeps it.
/// - It logs the error with its full cause chain ([`log_request_error`]).
pub async fn error_boundary(
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let request_id = RequestId::new();
    request.extensions_mut().insert(request_id);

    let mut response = next.run(request).await;

    let status = response.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return response;
    }

    insert_request_id_header(&mut response, request_id);

    let problem = match response.extensions_mut().remove::<Problem>() {
        Some(problem) => problem,
        None if response.body().size_hint().exact() == Some(0) => Problem::unclassified(status),
        // a handler answered with an error status and a body of its own
        None => return response,
    };

    log_request_error(&problem, request_id.uuid());

    let (mut parts, _body) = response.into_parts();
    parts.status = problem.status();
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(crate::util::problem::PROBLEM_JSON),
    );
    axum::response::Response::from_parts(parts, render_problem(&problem, request_id).into())
}

fn insert_request_id_header(response: &mut axum::response::Response, request_id: RequestId) {
    // the text of a UUID is always a valid header value
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }
}

/// The JSON body of `problem` in its format.
fn render_problem(problem: &Problem, request_id: RequestId) -> String {
    let details = problem.details(request_id.uuid());
    let body = match problem.format() {
        ProblemFormat::ProblemDetails => serde_json::to_string(&details),
        ProblemFormat::OgcApiException => serde_json::to_string(&Exception::from(details)),
    };
    // serializing strings, numbers and booleans cannot fail
    body.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::model::responses::ProblemDetails,
        contexts::{PostgresContext, Session},
        ge_context,
        users::UserAuth,
        util::{
            problem::PROBLEM_JSON,
            tests::{Bearer, TestRequest, TestResponse, send_test_request},
        },
    };
    use tokio_postgres::NoTls;

    fn request_id_header(res: &TestResponse) -> Option<String> {
        res.headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string)
    }

    #[ge_context::test]
    async fn it_sends_the_request_id_of_failed_requests(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::get().uri("/asdf1234_notfound");

        let res = send_test_request(req, app_ctx).await;

        assert!(!res.status().is_success());
        assert!(res.headers().get(REQUEST_ID_HEADER).is_some());
    }

    #[ge_context::test]
    async fn it_hides_the_request_id_of_successful_requests(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::get().uri("/available");

        let res = send_test_request(req, app_ctx).await;

        assert!(res.status().is_success());
        assert!(res.headers().get(REQUEST_ID_HEADER).is_none());
    }

    #[ge_context::test]
    async fn it_answers_unknown_routes_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::get().uri("/asdf1234_notfound");

        let res = send_test_request(req, app_ctx).await;

        let header_request_id = request_id_header(&res);
        let problem = ProblemDetails::assert(
            res,
            404,
            "route-not-found",
            "The requested route does not exist",
        )
        .await;
        assert_eq!(Some(problem.request_id.to_string()), header_request_id);
        assert!(!problem.retryable);
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn it_answers_disallowed_methods_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::get().uri("/anonymous");

        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            405,
            "method-not-allowed",
            "The HTTP method is not allowed for this route",
        )
        .await;
    }

    #[ge_context::test]
    async fn it_answers_malformed_json_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload("{\"email\": \"foo@example.com\",");

        let res = send_test_request(req, app_ctx).await;

        let header_request_id = request_id_header(&res);
        let problem = ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["EOF while parsing a value at line 1 column 28"],
        )
        .await;
        assert_eq!(Some(problem.request_id.to_string()), header_request_id);
    }

    #[ge_context::test]
    async fn it_answers_a_wrong_content_type_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_TYPE, "text/plain"))
            .set_payload("{}");

        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The content type of the request body must be `application/json`",
        )
        .await;
    }

    #[ge_context::test]
    async fn it_answers_an_unsupported_content_encoding_with_problem_details(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let req = TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_TYPE, "application/json"))
            .append_header((header::CONTENT_ENCODING, "unknown"))
            .set_payload("{}");

        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The request is invalid.",
        )
        .await;
    }

    #[ge_context::test]
    async fn it_answers_malformed_queries_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let req = TestRequest::get()
            .uri("/datasets?offset=abc&limit=10&order=NameAsc")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-query",
            "The query string is invalid",
            &["invalid digit found in string"],
        )
        .await;
    }

    #[ge_context::test]
    async fn it_answers_unknown_ids_with_not_found(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let req = TestRequest::get()
            .uri("/processingGraphs/1bbc5d75-5bd0-49d4-8b3d-7fd2bbb4fca5")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some(PROBLEM_JSON)
        );
        let header_request_id = request_id_header(&res);
        let problem = ProblemDetails::assert(
            res,
            404,
            "no-processing-graph-for-given-id",
            "No processing graph for given id",
        )
        .await;
        assert_eq!(Some(problem.request_id.to_string()), header_request_id);
    }
}
