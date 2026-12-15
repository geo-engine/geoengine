//! `crate::util::server::{available_handler, server_info_handler}` on axum. The `utoipa::path`
//! attributes stay at the actix handlers until they are removed.

use crate::util::server::{AppState, ServerInfo};
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;

/// Server availablity check.
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn available_handler() -> StatusCode {
    StatusCode::NO_CONTENT
}

/// Shows information about the server software version.
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn server_info_handler<C: Clone>(
    State(state): State<AppState<C>>,
) -> Json<ServerInfo> {
    Json(state.server_info)
}
