use crate::{api::model::responses::ErrorResponse, config::get_config_element, error::Result};
use actix_http::{
    HttpMessage,
    body::{BoxBody, EitherBody, MessageBody},
    header::{HeaderName, HeaderValue},
    uri::PathAndQuery,
};
use actix_web::{
    HttpResponse,
    dev::{ServiceFactory, ServiceRequest, ServiceResponse},
    error::{InternalError, JsonPayloadError, QueryPayloadError},
    http, middleware, web,
};
use axum::extract::State;
use futures::future::BoxFuture;
use geoengine_datatypes::primitives::CacheHint;
use std::{fmt::Write, num::NonZeroUsize, time::Duration};
use tracing::{Span, debug, info};
use tracing_actix_web::{RequestId, RootSpanBuilder};
use url::Url;
use utoipa::{ToSchema, openapi::OpenApi};

/// Custom root span for web requests that paste a request id to all logs.
pub struct CustomRootSpanBuilder;

impl RootSpanBuilder for CustomRootSpanBuilder {
    fn on_request_start(request: &ServiceRequest) -> Span {
        // TODO: rethink this error handling
        let request_id = request
            .extensions()
            .get::<RequestId>()
            .copied()
            .expect("it should not run without the `RequestId` extension");

        let span = tracing::info_span!("Request", request_id = %request_id);

        // Emit HTTP request at the beginng of the span.
        {
            let _entered = span.enter();

            let head = request.head();
            let http_method = head.method.as_str();

            let http_route: std::borrow::Cow<'static, str> = request
                .match_pattern()
                .map_or_else(|| "default".into(), Into::into);

            let http_target = request
                .uri()
                .path_and_query()
                .map_or("", PathAndQuery::as_str);

            tracing::info!(
                target: "HTTP request",
                method = %http_method,
                route = %http_route,
                target = %http_target,
            );
        }

        span
    }

    fn on_request_end<B>(_span: Span, _outcome: &Result<ServiceResponse<B>, actix_web::Error>) {}
}

/// State shared by all handlers: the application context and the build information.
#[derive(Clone)]
pub struct AppState<C> {
    pub app_ctx: C,
    pub server_info: ServerInfo,
}

/// The root span of a request: carries the request id, so every log line of the request has it,
/// and logs the request at its start.
pub fn request_span(request: &axum::extract::Request) -> Span {
    let request_id = request
        .extensions()
        .get::<crate::util::middleware::RequestId>()
        .map_or_else(String::new, ToString::to_string);
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or("default", axum::extract::MatchedPath::as_str);

    let span = tracing::info_span!("Request", request_id = %request_id);
    span.in_scope(|| {
        tracing::info!(
            target: "HTTP request",
            method = %request.method(),
            route = %route,
            target = %request.uri().path_and_query().map_or("", |p| p.as_str()),
        );
    });
    span
}

/// The fallback for unknown routes. Its body is replaced by [`render_404_405`] anyway.
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub async fn not_found_handler() -> axum::http::StatusCode {
    axum::http::StatusCode::NOT_FOUND
}

/// The JSON bodies of 404 and 405 responses. Like actix' `ErrorHandlers` did, they replace the
/// body of **every** 404/405 response, including ones a handler created itself.
#[allow(clippy::unused_async)] // `axum::middleware::map_response` requires an async fn
pub async fn render_404_405(response: axum::response::Response) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;

    let (error, message) = match response.status() {
        StatusCode::NOT_FOUND => ("NotFound", "Not Found"),
        StatusCode::METHOD_NOT_ALLOWED => ("MethodNotAllowed", "HTTP method not allowed."),
        _ => return response,
    };

    let (mut parts, _body) = response.into_parts();
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    let body = axum::Json(ErrorResponse {
        error: error.to_string(),
        message: message.to_string(),
    })
    .into_response()
    .into_body();

    axum::response::Response::from_parts(parts, body)
}

/// Calculate maximum number of blocking threads **per worker** for `workers` workers, `0` for
/// actix' default.
///
/// By default set to 512 / workers.
///
/// TODO: use blocking threads globally instead of per worker.
///
pub(crate) fn calculate_max_blocking_threads_per_worker(workers: usize) -> usize {
    const MIN_BLOCKING_THREADS_PER_WORKER: usize = 32;

    // Taken from `actix_server::ServerBuilder`.
    // By default, server uses number of available logical CPU as thread count.
    let number_of_workers = if workers > 0 {
        workers
    } else {
        std::thread::available_parallelism().map_or(1, NonZeroUsize::get)
    };

    // Taken from `actix_server::ServerWorkerConfig`.
    let max_blocking_threads = std::cmp::max(512 / number_of_workers, 1);

    std::cmp::max(max_blocking_threads, MIN_BLOCKING_THREADS_PER_WORKER)
}

pub(crate) fn configure_extractors(cfg: &mut web::ServiceConfig) {
    cfg.app_data(
        web::JsonConfig::default().error_handler(|err, _req| handle_json_payload_error(err)),
    );
    cfg.app_data(web::QueryConfig::default().error_handler(|err, _req| {
        match err {
            QueryPayloadError::Deserialize(err) => ErrorResponse {
                error: "UnableToParseQueryString".to_string(),
                message: format!("Unable to parse query string: {err}"),
            }
            .into(),
            _ => {
                debug!("Unknown QueryPayloadError variant");
                ErrorResponse {
                    error: "UnknownError".to_string(),
                    message: "Unknown Error".to_string(),
                }
                .into()
            }
        }
    }));
}

pub fn handle_json_payload_error(err: actix_web::error::JsonPayloadError) -> actix_web::Error {
    match err {
        JsonPayloadError::ContentType => InternalError::from_response(
            err,
            HttpResponse::UnsupportedMediaType().json(ErrorResponse {
                error: "UnsupportedMediaType".to_string(),
                message: "Unsupported content type header.".to_string(),
            }),
        )
        .into(),
        JsonPayloadError::Overflow { limit } => InternalError::from_response(
            err,
            HttpResponse::PayloadTooLarge().json(ErrorResponse {
                error: "Overflow".to_string(),
                message: format!("JSON payload has exceeded limit ({limit} bytes)."),
            }),
        )
        .into(),
        JsonPayloadError::OverflowKnownLength { length, limit } => InternalError::from_response(
            err,
            HttpResponse::PayloadTooLarge().json(ErrorResponse {
                error: "Overflow".to_string(),
                message: format!(
                    "JSON payload ({length} bytes) is larger than allowed (limit: {limit} bytes)."
                ),
            }),
        )
        .into(),
        JsonPayloadError::Payload(err) => ErrorResponse {
            error: "Payload".to_string(),
            message: err.to_string(),
        }
        .into(),
        JsonPayloadError::Deserialize(err) => ErrorResponse {
            error: "BodyDeserializeError".to_string(),
            message: format!("Error in user input: {err}"),
        }
        .into(),
        JsonPayloadError::Serialize(err) => ErrorResponse {
            error: "BodySerializeError".to_string(),
            message: err.to_string(),
        }
        .into(),
        _ => {
            debug!("Unknown JsonPayloadError variant");
            ErrorResponse {
                error: "UnknownError".to_string(),
                message: "Unknown Error".to_string(),
            }
            .into()
        }
    }
}

// passed in by the binary, so build info changing on every commit does not recompile this library
#[derive(Debug, Clone, Copy, serde::Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub build_date: &'static str,
    pub commit_hash: &'static str,
    pub version: &'static str,
    pub features: &'static str,
}

/// Shows information about the server software version.
#[utoipa::path(
    tag = "General",
    get,
    path = "/info",
    responses(
        (status = 200, description = "Server software information", body = ServerInfo,
            example = json!({
                "buildDate": "2022-09-29",
                "commitHash": "555dc6d84d3682c37490a145d53c5097d0b81b27",
                "version": "0.7.0",
                "features": "default"
              }))
    )
)]
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn server_info_handler<C>(
    State(AppState { server_info, .. }): State<AppState<C>>,
) -> axum::Json<ServerInfo> {
    axum::Json(server_info)
}

/// Server availablity check.
#[utoipa::path(
    tag = "General",
    get,
    path = "/available",
    responses(
        (status = 204, description = "Server availablity check")
    )
)]
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn available_handler() -> axum::http::StatusCode {
    axum::http::StatusCode::NO_CONTENT
}

#[allow(clippy::unnecessary_wraps)]
pub(crate) fn render_404(
    mut response: ServiceResponse,
) -> actix_web::Result<middleware::ErrorHandlerResponse<BoxBody>> {
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::header::HeaderValue::from_static("application/json"),
    );

    let response_json_string = serde_json::to_string(&ErrorResponse {
        error: "NotFound".to_string(),
        message: "Not Found".to_string(),
    })
    .expect("Serialization of fixed ErrorResponse must not fail");

    let response = response.map_body(|_, _| EitherBody::new(response_json_string.boxed()));

    Ok(middleware::ErrorHandlerResponse::Response(response))
}

#[allow(clippy::unnecessary_wraps)]
pub(crate) fn render_405(
    mut response: ServiceResponse,
) -> actix_web::Result<middleware::ErrorHandlerResponse<BoxBody>> {
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::header::HeaderValue::from_static("application/json"),
    );

    let response_json_string = serde_json::to_string(&ErrorResponse {
        error: "MethodNotAllowed".to_string(),
        message: "HTTP method not allowed.".to_string(),
    })
    .expect("Serialization of fixed ErrorResponse must not fail");

    let response = response.map_body(|_, _| EitherBody::new(response_json_string.boxed()));

    Ok(middleware::ErrorHandlerResponse::Response(response))
}

// this is a workaround to be able to serve swagger UI and the openapi.json behind a proxy (/api)
// TODO: remove this when utoipa allows configuring the paths to serve the openapi.json and to include it in the swagger UI separately
pub fn serve_openapi_json<
    T: ServiceFactory<ServiceRequest, Config = (), Error = actix_web::Error, InitError = ()>,
>(
    app: actix_web::Scope<T>,
    api_urls: &mut Vec<(utoipa_swagger_ui::Url, OpenApi)>,
    name: &'static str,
    ui_url: &'static str,
    serve_url: &str,
    openapi: OpenApi,
) -> actix_web::Scope<T> {
    api_urls.push((utoipa_swagger_ui::Url::new(name, ui_url), openapi.clone()));
    app.route(
        serve_url,
        web::get().to(move || {
            let openapi = openapi.clone();
            async move { web::Json(openapi) }
        }),
    )
}

pub(crate) fn log_server_info(version: &ServerInfo) -> Result<()> {
    fn enabled_disabled(enabled: bool) -> &'static str {
        if enabled { "enabled" } else { "disabled" }
    }

    let cache_config: crate::config::Cache = get_config_element()?;
    let oidc_config: crate::config::Oidc = get_config_element()?;
    let open_telemetry: crate::config::OpenTelemetry = get_config_element()?;
    let postgres_config: crate::config::Postgres = get_config_element()?;
    let quota_config: crate::config::Quota = get_config_element()?;
    let session_config: crate::config::Session = get_config_element()?;
    let user_config: crate::config::User = get_config_element()?;
    let web_config: crate::config::Web = get_config_element()?;

    let external_address = web_config.api_url()?;
    let local_address = Url::parse(&format!(
        "http://{}{}",
        web_config.bind_address, web_config.api_prefix
    ))?;
    let swagger_url = external_address.join("swagger-ui/")?;

    let mut cache_enabled = enabled_disabled(cache_config.enabled).to_string();
    if cache_config.enabled {
        let _ = write!(cache_enabled, " ({} MB)", cache_config.size_in_mb);
    }

    info!(
        "Version" = %version.version,
        "Commit" = %version.commit_hash,
        "Build Date" = %version.build_date,
        "Build Features" = Some(version.features).filter(|s| !s.trim().is_empty()),
        "Local Address" = %local_address,
        "External Address" = %external_address,
        "Swagger URL" = %swagger_url,
        "Clear DB on Start" = postgres_config.clear_database_on_start,
        "Anonymous Access" = enabled_disabled(session_config.anonymous_access),
        "User Registration" = enabled_disabled(user_config.registration),
        "OIDC" = enabled_disabled(oidc_config.enabled),
        "OpenTelemetry Tracing" = enabled_disabled(open_telemetry.enabled),
        "OpenTelemetry Tracing Endpoint" = open_telemetry.enabled.then_some(open_telemetry.endpoint.as_str()),
        "Cache" = enabled_disabled(cache_config.enabled),
        "Cache Size" = cache_config.enabled.then(|| format!("{} MB", cache_config.size_in_mb)),
        "Quota Tracking" = ?quota_config.mode,
        "Server starting with configuration",
    );

    Ok(())
}

/// Resolves after `timeout`, or never without one. Pass it as `cancel` to
/// [`run_query`](crate::queries::run_query): a closed connection needs no extra signal, since the
/// server drops the handler future and with it the query.
pub fn request_timeout(timeout: Option<Duration>) -> BoxFuture<'static, ()> {
    match timeout {
        Some(timeout) => Box::pin(tokio::time::sleep(timeout)),
        None => Box::pin(futures::future::pending()),
    }
}

pub trait CacheControlHeader {
    /// The `Cache-Control` header.
    fn cache_control(&self) -> (axum::http::HeaderName, axum::http::HeaderValue);

    /// The `Cache-Control` header for actix responses.
    fn cache_control_header(&self) -> (HeaderName, HeaderValue);
}

impl CacheControlHeader for CacheHint {
    fn cache_control(&self) -> (axum::http::HeaderName, axum::http::HeaderValue) {
        (
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_str(&cache_control_value(self))
                .expect("should be a valid header value according to the HTTP standard"),
        )
    }

    fn cache_control_header(&self) -> (HeaderName, HeaderValue) {
        (
            actix_http::header::CACHE_CONTROL,
            HeaderValue::from_str(&cache_control_value(self))
                .expect("should be a valid header value according to the HTTP standard"),
        )
    }
}

fn cache_control_value(cache_hint: &CacheHint) -> String {
    match cache_hint.expires().seconds_to_expiration() {
        // RFC 2616:
        // "To mark a response as "never expires," an origin server sends an Expires date approximately one year
        // from the time the response is sent. HTTP/1.1 servers SHOULD NOT send Expires dates more than one year in the future."
        s if s > 31_536_000 => "private, max-age=31536000".to_string(),
        0 => "no-cache".to_string(),
        s => format!("private, max-age={s}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_splits_512_blocking_threads_over_the_workers_with_a_minimum_of_32() {
        let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        assert_eq!(
            calculate_max_blocking_threads_per_worker(0),
            calculate_max_blocking_threads_per_worker(cores)
        );
        assert_eq!(calculate_max_blocking_threads_per_worker(4), 128);
        assert_eq!(calculate_max_blocking_threads_per_worker(64), 32);
    }

    #[tokio::test]
    async fn it_serves_the_server_info_passed_in_by_the_binary() {
        use tower::ServiceExt;

        let server_info = ServerInfo {
            build_date: "2026-11-10",
            commit_hash: "abc123",
            version: "1.2.3",
            features: "feature-a,feature-b",
        };
        let app = axum::Router::new()
            .route("/info", axum::routing::get(server_info_handler::<()>))
            .with_state(AppState {
                app_ctx: (),
                server_info,
            });

        let response = app
            .oneshot(
                crate::util::tests::TestRequest::get()
                    .uri("/info")
                    .into_request(),
            )
            .await
            .unwrap();
        let response: serde_json::Value =
            crate::util::tests::read_body_json_as(crate::util::tests::TestResponse::new(response))
                .await;

        assert_eq!(
            response,
            serde_json::json!({
                "buildDate": "2026-11-10",
                "commitHash": "abc123",
                "version": "1.2.3",
                "features": "feature-a,feature-b",
            })
        );
    }
}
