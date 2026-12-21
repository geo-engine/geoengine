use crate::util::route_filter::{RouteFilter, routes_of};
use crate::{
    api::model::responses::ErrorResponse, config::get_config_element, error::Result,
    util::middleware::RequestId,
};
use axum::{extract::State, http::StatusCode};
use futures::future::BoxFuture;
use geoengine_datatypes::{error::ErrorReport, primitives::CacheHint};
use serde::Serialize;
use std::{fmt::Write, time::Duration};
use tracing::{Level, Span, info};
use url::Url;
use utoipa::ToSchema;

/// State shared by all handlers: the application context and the build information.
#[derive(Clone)]
pub struct AppState<C> {
    pub app_ctx: C,
    pub server_info: ServerInfo,
}

/// The report of the error behind a failed response, which [`error_response`] attaches to the
/// response and [`output_request_id`](crate::util::middleware::output_request_id) logs.
#[derive(Clone, Debug)]
pub struct RequestErrorReport(ErrorReport);

/// A JSON error response with `status` and `body`, which carries the report of `error` for the
/// request log.
/// The report is only built if its log event is enabled, see [`log_request_error`].
pub fn error_response(
    status: StatusCode,
    body: &impl Serialize,
    error: &dyn std::error::Error,
) -> axum::response::Response {
    let mut response = axum::response::IntoResponse::into_response((status, axum::Json(body)));
    let logged = if status.is_server_error() {
        tracing::enabled!(Level::ERROR)
    } else {
        tracing::enabled!(Level::WARN)
    };
    if logged {
        response
            .extensions_mut()
            .insert(RequestErrorReport(ErrorReport::new(error)));
    }
    response
}

/// An error of only a message, for error responses that are no [`std::error::Error`], e.g.
/// extractor rejections.
pub struct MessageError<'m>(pub &'m dyn std::fmt::Display);

impl std::fmt::Debug for MessageError<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MessageError({})", self.0)
    }
}

impl std::fmt::Display for MessageError<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for MessageError<'_> {}

/// Logs a failed request with its status and the full cause chain of its error:
/// server errors at `ERROR` and all other statuses at `WARN` level.
///
/// The `request_id` is a field of the event itself, since the request span may be disabled
/// at the event's level.
pub fn log_request_error(report: &RequestErrorReport, status: StatusCode, request_id: RequestId) {
    let status_code = status.as_u16();
    let report = &report.0;
    if status.is_server_error() {
        tracing::error!(
            status = status_code,
            %request_id,
            "Request failed: {report}"
        );
    } else {
        // TODO: log client errors at `DEBUG` once errors are classified, because today many
        // server-side faults are still reported as `400 Bad Request`
        tracing::warn!(
            status = status_code,
            %request_id,
            "Request failed: {report}"
        );
    }
}

/// Registers handlers with their route and OpenAPI path, both taken from their `#[utoipa::path]`
/// attribute, if the [`RouteFilter`] of the deployment lets their route through, e.g.
///
/// ```ignore
/// routes!(OpenApiRouter::new(), filter,
///     list_datasets_handler,
///     create_dataset_handler,
///     collections_handler: also_with_trailing_slash,
///     landing_page_handler: also_without_trailing_slash + head(landing_page_head_handler),
/// )
/// ```
///
/// The options after a handler are the methods of [`RouteOptions`], joined with `+`.
///
/// Each handler goes to [`utoipa_axum::routes!`] on its own, since that macro needs all handlers of
/// one call to share a path. The router merges the methods of the same path into one route.
/// Generic handlers are listed without `::<C>`; axum infers it from the state of the router.
macro_rules! routes {
    ($router:expr, $filter:expr, $(
        $handler:path $(: $option:ident $(($argument:path))? $(+ $options:ident $(($arguments:path))?)*)?
    ),* $(,)?) => {{
        let filter: &$crate::util::route_filter::RouteFilter = $filter;
        let router = $router;
        $(let router = $crate::util::server::add_routes(
            router,
            filter,
            utoipa_axum::routes!($handler),
            $crate::util::server::RouteOptions::new()
                $(.$option($($argument)?) $(.$options($($arguments)?))*)?,
        );)*
        router
    }};
}
pub(crate) use routes;

/// How a handler is served besides its documented route: options of [`routes!`]. Neither the
/// extra path nor `HEAD` is part of the spec.
pub struct RouteOptions<S> {
    extra_path: Option<ExtraPath>,
    head: Option<axum::routing::MethodRouter<S>>,
}

/// A path the handler is served under besides its documented one.
#[derive(Debug, Clone, Copy)]
enum ExtraPath {
    WithTrailingSlash,
    WithoutTrailingSlash,
}

impl ExtraPath {
    fn of(self, path: &str) -> String {
        match self {
            Self::WithTrailingSlash => format!("{path}/"),
            Self::WithoutTrailingSlash => path.strip_suffix('/').unwrap_or(path).to_owned(),
        }
    }
}

impl<S> Default for RouteOptions<S> {
    fn default() -> Self {
        Self {
            extra_path: None,
            head: None,
        }
    }
}

impl<S> RouteOptions<S>
where
    S: Clone + Send + Sync + 'static,
{
    pub fn new() -> Self {
        Self::default()
    }

    /// Also serves the handler under its path with a trailing slash, which some OGC clients request.
    #[must_use]
    pub fn also_with_trailing_slash(mut self) -> Self {
        self.extra_path = Some(ExtraPath::WithTrailingSlash);
        self
    }

    /// Also serves the handler under its path without the trailing slash it is documented with.
    #[must_use]
    pub fn also_without_trailing_slash(mut self) -> Self {
        self.extra_path = Some(ExtraPath::WithoutTrailingSlash);
        self
    }

    /// Answers `HEAD` with `handler`, instead of `405`.
    #[must_use]
    pub fn head<H, T>(mut self, handler: H) -> Self
    where
        H: axum::handler::Handler<T, S>,
        T: 'static,
    {
        self.head = Some(axum::routing::head(handler));
        self
    }
}

/// Adds a handler, which `utoipa_axum::routes!` turned into a route and its OpenAPI path, to
/// `router`, as the `routes!` macro does.
///
/// If `filter` does not let its route through, the handler is left out and the route, with its
/// extra path and `HEAD`, answers `404` (see [`add_switched_off_routes`]).
///
/// A `GET` route answers `HEAD` with `405`, unless [`RouteOptions::head`] gives it a handler:
/// axum would answer `HEAD` with the `GET` handler, which computes the whole response, e.g. a map
/// tile, only to drop its body.
pub fn add_routes<S>(
    router: utoipa_axum::router::OpenApiRouter<S>,
    filter: &RouteFilter,
    (schemas, paths, method_router): utoipa_axum::router::UtoipaMethodRouter<S>,
    options: RouteOptions<S>,
) -> utoipa_axum::router::OpenApiRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    let extra_paths = options.extra_path.map_or_else(Vec::new, |extra_path| {
        paths
            .paths
            .keys()
            .map(|path| extra_path.of(path))
            .collect::<Vec<_>>()
    });

    if !routes_of(&paths).all(|route| filter.is_active(&route)) {
        return add_switched_off_routes(router, &paths, &extra_paths);
    }

    let serves_get = paths.paths.values().any(|item| item.get.is_some());
    let method_router = match options.head {
        Some(head) => method_router.merge(head),
        None if serves_get => method_router.head(method_not_allowed),
        None => method_router,
    };

    extra_paths.into_iter().fold(
        router.routes((schemas, paths, method_router.clone())),
        |router, path| router.route(&path, method_router.clone()),
    )
}

/// Answers the routes of `paths`, also under `extra_paths`, with `404`, outside the spec. Without
/// them, a request to a switched-off route could reach the handler of another route, e.g.
/// `GET /dataset/volumes` the one of `GET /dataset/{dataset}`, or get a `405` from a route on the
/// same path with another method.
fn add_switched_off_routes<S>(
    router: utoipa_axum::router::OpenApiRouter<S>,
    paths: &utoipa::openapi::path::Paths,
    extra_paths: &[String],
) -> utoipa_axum::router::OpenApiRouter<S>
where
    S: Clone + Send + Sync + 'static,
{
    let methods = routes_of(paths)
        .map(|route| switched_off_methods(route.method))
        .reduce(axum::routing::MethodFilter::or);
    let Some(methods) = methods else {
        return router;
    };

    paths
        .paths
        .keys()
        .chain(extra_paths)
        .fold(router, |router, path| {
            router.route(path, axum::routing::on(methods, not_found_handler))
        })
}

/// The methods a switched-off route with `method` answers with `404`: a `GET` route also `HEAD`,
/// which [`add_routes`] gives every `GET` route.
fn switched_off_methods(method: &axum::http::Method) -> axum::routing::MethodFilter {
    let methods = axum::routing::MethodFilter::try_from(method.clone())
        .expect("the spec only has methods that axum can route");
    if method == axum::http::Method::GET {
        methods.or(axum::routing::MethodFilter::HEAD)
    } else {
        methods
    }
}

async fn method_not_allowed() -> axum::http::StatusCode {
    axum::http::StatusCode::METHOD_NOT_ALLOWED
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

/// The fallback for unknown routes. Its body is replaced by [`render_framework_errors`] anyway.
pub async fn not_found_handler() -> axum::http::StatusCode {
    axum::http::StatusCode::NOT_FOUND
}

/// JSON bodies for the error responses of the router and the decompression layer, which have none.
/// They replace the body of **every** 404/405 response, including ones a handler created itself,
/// so clients always get the same JSON, and the body of empty 415 responses for an unsupported
/// `Content-Encoding`.
pub async fn render_framework_errors(
    response: axum::response::Response,
) -> axum::response::Response {
    use axum::body::HttpBody;
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;

    let (error, message) = match response.status() {
        StatusCode::NOT_FOUND => ("NotFound", "Not Found"),
        StatusCode::METHOD_NOT_ALLOWED => ("MethodNotAllowed", "HTTP method not allowed."),
        // only the empty ones of the decompression layer; the extractors answer with a JSON body
        StatusCode::UNSUPPORTED_MEDIA_TYPE if response.body().size_hint().exact() == Some(0) => (
            "UnsupportedMediaType",
            "Unsupported content encoding of the request body.",
        ),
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
pub(crate) async fn available_handler() -> axum::http::StatusCode {
    axum::http::StatusCode::NO_CONTENT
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
}

impl CacheControlHeader for CacheHint {
    fn cache_control(&self) -> (axum::http::HeaderName, axum::http::HeaderValue) {
        (
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_str(&cache_control_value(self))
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
    use indoc::indoc;

    /// The report that [`error_response`] attached to `response`.
    fn attached_report(response: &axum::response::Response) -> String {
        response
            .extensions()
            .get::<RequestErrorReport>()
            .expect("the response should carry the report of its error")
            .0
            .to_string()
    }

    #[test]
    fn it_reports_the_cause_chain_of_request_errors() {
        let error = crate::error::Error::WebServer {
            source: crate::server::WebServerError::BindAddress {
                address: ([127, 0, 0, 1], 3030).into(),
                source: std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    "Address already in use",
                ),
            },
        };

        let response = {
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_max_level(Level::WARN)
                    .finish(),
            );
            axum::response::IntoResponse::into_response(error)
        };

        assert_eq!(
            attached_report(&response),
            indoc! {"
                The web server failed
                  1: Could not bind to address 127.0.0.1:3030
                  2: Address already in use"}
        );
    }

    #[test]
    fn it_reports_the_display_text_of_errors_without_a_cause_chain() {
        let response = {
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_max_level(Level::WARN)
                    .finish(),
            );
            axum::response::IntoResponse::into_response(ErrorResponse {
                error: "InvalidInput".to_string(),
                message: "Invalid input".to_string(),
            })
        };

        assert_eq!(attached_report(&response), "InvalidInput: Invalid input");
    }

    #[test]
    fn it_skips_the_report_if_failed_requests_are_not_logged() {
        let response = {
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::fmt()
                    .with_max_level(Level::ERROR)
                    .finish(),
            );
            error_response(
                StatusCode::BAD_REQUEST,
                &serde_json::json!({}),
                &MessageError(&"ignored"),
            )
        };

        assert!(response.extensions().get::<RequestErrorReport>().is_none());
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
        let response: serde_json::Value = crate::util::tests::read_body_json_as(response).await;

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
