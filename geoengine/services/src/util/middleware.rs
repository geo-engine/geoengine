use std::future::{Ready, ready};

use crate::util::problem::{Problem, ProblemFormat, log_request_error, request_id};
use actix_web::{
    Error, HttpResponse,
    body::{BodySize, BoxBody, EitherBody, MessageBody},
    dev::{Service, ServiceRequest, ServiceResponse, Transform, forward_ready},
    error::InternalError,
    http::header::{HeaderName, HeaderValue},
};
use futures_util::future::LocalBoxFuture;
use ogcapi_types::common::Exception;
use uuid::Uuid;

/// The header that carries the request id of a failed request.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

/// The boundary of the REST API for errors: every failed (non-success) response passes it.
///
/// - It sends the request id in the `x-request-id` header.
/// - It renders the body of an error response as problem details with the request id, from
///   the [`Problem`] that [`Problem::into_response`] stored in the extensions of the response.
///   An error response without a problem, e.g. a `404` of an unknown route, a `405` of a
///   method that a route does not allow or an error of `actix-web` itself, gets one
///   ([`Problem::unclassified`]), unless a handler gave it a body of its own.
/// - It logs the error with its full cause chain ([`log_request_error`]).
///
/// It must be wrapped by `TracingLogger`, which creates the request id and the request span.
pub struct ErrorBoundary;

impl<S, B> Transform<S, ServiceRequest> for ErrorBoundary
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
    S::Future: 'static,
    B: MessageBody + 'static,
{
    type Response = ServiceResponse<EitherBody<B>>;
    type Error = Error;
    type InitError = ();
    type Transform = ErrorBoundaryMiddleware<S>;
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(ErrorBoundaryMiddleware { service }))
    }
}

pub struct ErrorBoundaryMiddleware<S> {
    service: S,
}

impl<S, B> Service<ServiceRequest> for ErrorBoundaryMiddleware<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
    S::Future: 'static,
    B: MessageBody + 'static,
{
    type Response = ServiceResponse<EitherBody<B>>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let request_id = request_id(req.request());

        let fut = self.service.call(req);

        Box::pin(async move {
            let response = match fut.await {
                Ok(response) => response,
                // an error that a middleware returned instead of a response, which carries no
                // request any more: `actix-web` answers with the rendered response
                Err(error) => {
                    let message = error.to_string();
                    let response =
                        finish_error_response(HttpResponse::from_error(error), request_id);
                    return Err(InternalError::from_response(message, response).into());
                }
            };

            let status = response.status();
            if !(status.is_client_error() || status.is_server_error()) {
                return Ok(response.map_into_left_body());
            }

            let has_problem = response.response().extensions().contains::<Problem>();
            let has_own_body = !matches!(
                response.response().body().size(),
                BodySize::None | BodySize::Sized(0)
            );
            if !has_problem && has_own_body && response.response().error().is_none() {
                // a handler answered with an error status and a body of its own
                return Ok(with_request_id_header(response, request_id).map_into_left_body());
            }

            let (request, response) = response.map_into_boxed_body().into_parts();
            let response = finish_error_response(response, request_id);
            Ok(ServiceResponse::new(request, response).map_into_right_body())
        })
    }
}

/// Renders the problem of an error response with the request id, and logs it.
fn finish_error_response(mut response: HttpResponse, request_id: Uuid) -> HttpResponse {
    let stored = response.extensions_mut().remove::<Problem>();
    let problem =
        stored.unwrap_or_else(|| Problem::unclassified(response.status(), response.error()));

    log_request_error(&problem, request_id);

    let body = render_problem(&problem, request_id);
    let mut response = response.set_body(BoxBody::new(body));
    *response.status_mut() = problem.status();
    let headers = response.headers_mut();
    headers.insert(
        actix_web::http::header::CONTENT_TYPE,
        HeaderValue::from_static(crate::util::problem::PROBLEM_JSON),
    );
    // the text of a UUID is always a valid header value
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        headers.insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }
    response
}

/// The JSON body of `problem` in its format.
fn render_problem(problem: &Problem, request_id: Uuid) -> String {
    let details = problem.details(request_id);
    let body = match problem.format() {
        ProblemFormat::ProblemDetails => serde_json::to_string(&details),
        ProblemFormat::OgcApiException => serde_json::to_string(&Exception::from(details)),
    };
    // serializing strings, numbers and booleans cannot fail
    body.unwrap_or_default()
}

fn with_request_id_header<B>(
    mut response: ServiceResponse<B>,
    request_id: Uuid,
) -> ServiceResponse<B> {
    // the text of a UUID is always a valid header value
    if let Ok(value) = HeaderValue::from_str(&request_id.to_string()) {
        response
            .headers_mut()
            .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::model::responses::ProblemDetails,
        contexts::{PostgresContext, Session},
        ge_context,
        users::UserAuth,
        util::{problem::PROBLEM_JSON, tests::send_test_request},
    };
    use actix_web::{http::header, test};
    use actix_web_httpauth::headers::authorization::Bearer;
    use tokio_postgres::NoTls;

    fn request_id_header(res: &ServiceResponse) -> Option<String> {
        res.headers()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string)
    }

    #[ge_context::test]
    async fn it_sends_request_id_on_error(app_ctx: PostgresContext<NoTls>) {
        let req = test::TestRequest::get().uri("/asdf1234_notfound");

        let res = send_test_request(req, app_ctx.clone()).await;

        assert!(!res.status().is_success());
        assert!(res.headers().get(REQUEST_ID_HEADER).is_some());
    }

    #[ge_context::test]
    async fn it_hides_request_id_on_success(app_ctx: PostgresContext<NoTls>) {
        let req = test::TestRequest::get().uri("/dummy");

        let res = send_test_request(req, app_ctx.clone()).await;

        assert!(res.status().is_success());
        assert!(res.headers().get(REQUEST_ID_HEADER).is_none());
    }

    #[ge_context::test]
    async fn it_answers_unknown_routes_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let req = test::TestRequest::get().uri("/asdf1234_notfound");

        let res = send_test_request(req, app_ctx.clone()).await;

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
        let req = test::TestRequest::get().uri("/anonymous");

        let res = send_test_request(req, app_ctx.clone()).await;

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
        let req = test::TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload("{\"email\": \"foo@example.com\",");

        let res = send_test_request(req, app_ctx.clone()).await;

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
        let req = test::TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_TYPE, "text/plain"))
            .set_payload("{}");

        let res = send_test_request(req, app_ctx.clone()).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The content type of the request body must be `application/json`",
        )
        .await;
    }

    #[ge_context::test]
    async fn it_answers_malformed_queries_with_problem_details(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let req = test::TestRequest::get()
            .uri("/datasets?offset=abc&limit=10&order=NameAsc")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx.clone()).await;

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
        let req = test::TestRequest::get()
            .uri("/processingGraphs/1bbc5d75-5bd0-49d4-8b3d-7fd2bbb4fca5")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx.clone()).await;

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
