//! The router, i.e. `App::new()…` in `crate::server::start`.

use super::AppState;
use super::extractors::render_404_405;
use crate::api::model::responses::ErrorResponse;
use crate::contexts::ApplicationContext;
use crate::util::server::ServerInfo;
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{Next, map_response};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use tower_http::trace::TraceLayer;
use tracing::Span;

/// Same as `tracing_actix_web::RequestId`, attached to every request.
#[derive(Clone, Copy, Debug)]
pub struct RequestId(pub uuid::Uuid);

/// `OutputRequestId`: the request id goes into the request span and, for unsuccessful
/// responses, into the `x-request-id` header.
async fn request_id(mut req: Request, next: Next) -> Response {
    let request_id = RequestId(uuid::Uuid::new_v4());
    req.extensions_mut().insert(request_id);

    let mut response = next.run(req).await;

    if !response.status().is_success() {
        response.headers_mut().insert(
            "x-request-id",
            HeaderValue::from_str(&request_id.0.to_string()).expect("uuid is always valid"),
        );
    }

    response
}

/// `CustomRootSpanBuilder`
fn request_span(req: &Request) -> Span {
    let request_id = req
        .extensions()
        .get::<RequestId>()
        .map_or_else(String::new, |id| id.0.to_string());
    let route = req
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or("default", axum::extract::MatchedPath::as_str);

    let span = tracing::info_span!("Request", request_id = %request_id);
    span.in_scope(|| {
        tracing::info!(
            target: "HTTP request",
            method = %req.method(),
            route = %route,
            target = %req.uri().path_and_query().map_or("", |p| p.as_str()),
        );
    });
    span
}

async fn available_handler() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn server_info_handler<C: Clone>(State(state): State<AppState<C>>) -> Json<ServerInfo> {
    Json(state.server_info)
}

async fn not_found() -> impl IntoResponse {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorResponse {
            error: "NotFound".to_string(),
            message: "Not Found".to_string(),
        }),
    )
}

/// The API routes without prefix and middleware, so tests can use them as well.
pub fn api_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    Router::new()
        .merge(super::tasks::init_task_routes::<C>())
        .merge(super::ws::init_ws_routes::<C>())
        .route("/available", get(available_handler))
        .route("/info", get(server_info_handler::<C>))
}

/// The whole app with middleware, nested under `api_prefix`.
pub fn app<C>(api_prefix: &str, state: AppState<C>) -> Router
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    let api = api_routes::<C>();
    let api = if api_prefix.is_empty() || api_prefix == "/" {
        api
    } else {
        Router::new().nest(api_prefix, api)
    };

    api.fallback(not_found)
        .with_state(state)
        .layer(map_response(render_404_405))
        .layer(TraceLayer::new_for_http().make_span_with(request_span))
        .layer(axum::middleware::from_fn(request_id))
}
