use crate::api::model::responses::ErrorResponse;
use crate::error::Error;
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Mirrors `impl actix_web::ResponseError for Error` in `crate::error`.
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match self {
            Error::Unauthorized { source: _ } => StatusCode::UNAUTHORIZED,
            Error::Duplicate { reason: _ } => StatusCode::CONFLICT,
            _ => StatusCode::BAD_REQUEST,
        };

        (status, Json(ErrorResponse::from_service_error(&self))).into_response()
    }
}

/// An [`ErrorResponse`] with a status code, the rejection type of the spike's extractors.
pub struct ErrorRejection {
    pub status: StatusCode,
    pub error: &'static str,
    pub message: String,
}

impl ErrorRejection {
    pub fn bad_request(error: &'static str, message: String) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error,
            message,
        }
    }
}

impl IntoResponse for ErrorRejection {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorResponse {
                error: self.error.to_string(),
                message: self.message,
            }),
        )
            .into_response()
    }
}
