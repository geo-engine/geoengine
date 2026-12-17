use crate::{config::get_config_element, error::Result, util::join_server_url};
use axum::extract::State;
use futures::future::BoxFuture;
use geoengine_datatypes::primitives::CacheHint;
use std::{fmt::Write, time::Duration};
use tracing::{Span, info};
use utoipa::ToSchema;

/// State shared by all handlers: the application context and the build information.
#[derive(Clone)]
pub struct AppState<C> {
    pub app_ctx: C,
    pub server_info: ServerInfo,
}

/// Builds the routes of a router, one line per method and path, e.g.
///
/// ```ignore
/// routes!(Router::new(),
///     GET "/datasets" -> list_datasets_handler::<C>,
///     POST "/dataset" -> create_dataset_handler::<C>,
/// )
/// ```
///
/// The methods of the same path are merged into one route, like `get(a).post(b)`.
/// With `prefix = "/…"` after the router, every path starts with it.
macro_rules! routes {
    ($router:expr, prefix = $prefix:literal, $($method:ident $path:literal -> $handler:expr),* $(,)?) => {
        $router$(.route(
            concat!($prefix, $path),
            paste::paste!(axum::routing::[<$method:lower>]($handler)),
        ))*
    };
    ($router:expr, $($method:ident $path:literal -> $handler:expr),* $(,)?) => {
        $crate::util::server::routes!($router, prefix = "", $($method $path -> $handler),*)
    };
}
pub(crate) use routes;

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

/// The fallback for unknown routes. The [`error_boundary`](crate::util::middleware::error_boundary)
/// renders its problem.
pub async fn not_found_handler() -> axum::http::StatusCode {
    axum::http::StatusCode::NOT_FOUND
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
    let local_address = format!(
        "http://{}{}",
        web_config.bind_address, web_config.api_prefix
    );
    let swagger_url = join_server_url(&external_address, "swagger-ui/")?;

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
    use crate::util::problem::Problem;
    use indoc::indoc;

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

        let response = axum::response::IntoResponse::into_response(error);
        let problem = response
            .extensions()
            .get::<Problem>()
            .expect("the response should carry the problem of its error");

        assert_eq!(
            problem.report().to_string(),
            indoc! {"
                The web server failed
                  1: Could not bind to address 127.0.0.1:3030
                  2: Address already in use"}
        );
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
