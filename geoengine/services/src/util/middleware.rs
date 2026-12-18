use crate::util::server::{RequestErrorReport, log_request_error};
use axum::response::IntoResponse;

const REQUEST_ID_HEADER: &str = "x-request-id";

/// The id of a request, attached to every request by [`output_request_id`].
#[derive(Clone, Copy, Debug)]
pub struct RequestId(uuid::Uuid);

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

/// Attaches a [`RequestId`] to the request, which [`request_span`](crate::util::server::request_span)
/// logs, and sends it in the `x-request-id` header of every unsuccessful response, independent of
/// the log levels.
/// Responses that carry the report of their error are logged as "Request failed" with it, see
/// [`log_request_error`].
///
/// # Panics
///
/// Never: a uuid is always a valid header value.
pub async fn output_request_id(
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let request_id = RequestId(uuid::Uuid::new_v4());
    request.extensions_mut().insert(request_id);

    let mut response = next.run(request).await;

    if !response.status().is_success() {
        response.headers_mut().insert(
            REQUEST_ID_HEADER,
            axum::http::HeaderValue::from_str(&request_id.to_string())
                .expect("uuid is always a valid header value"),
        );
    }
    if let Some(report) = response.extensions().get::<RequestErrorReport>() {
        log_request_error(report, response.status(), request_id);
    }

    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        contexts::PostgresContext,
        ge_context,
        util::tests::{TestRequest, send_test_request},
    };
    use tokio_postgres::NoTls;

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
}
