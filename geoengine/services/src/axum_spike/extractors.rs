//! axum versions of the extractors in `crate::util::extractors` and `crate::users::session`, with the
//! same error responses as their actix counterparts and `configure_extractors`.

use super::AppState;
use super::error::ErrorRejection;
use crate::api::model::responses::ErrorResponse;
use crate::contexts::{ApplicationContext, PostgresContext, SessionId};
use crate::error::{Error, Result};
use crate::users::UserSession;
use crate::util::extractors::validation_errors_to_string;
use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use serde::de::DeserializeOwned;
use std::str::FromStr;
use tokio_postgres::NoTls;
use validator::Validate;

/// Same as `crate::api::handlers::get_token`, but on an http 1.x `HeaderMap`.
pub fn get_token(headers: &HeaderMap) -> Result<SessionId> {
    let header = headers
        .get(header::AUTHORIZATION)
        .ok_or(Error::Unauthorized {
            source: Box::new(Error::MissingAuthorizationHeader),
        })?;

    // `actix_web_httpauth::Bearer::parse`: scheme `Bearer`, one space, a non-empty token
    let token = header
        .to_str()
        .ok()
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, token)| *scheme == "Bearer" && !token.is_empty())
        .map(|(_, token)| token.trim())
        .ok_or(Error::Unauthorized {
            source: Box::new(Error::InvalidAuthorizationScheme),
        })?;

    SessionId::from_str(token).map_err(|_err| Error::Unauthorized {
        source: Box::new(Error::InvalidUuid),
    })
}

impl FromRequestParts<AppState<PostgresContext<NoTls>>> for UserSession {
    type Rejection = Error;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState<PostgresContext<NoTls>>,
    ) -> Result<Self> {
        let token = get_token(&parts.headers)?;
        state.app_ctx.session_by_id(token).await
    }
}

/// `web::Query` with the error handler of `configure_extractors`.
pub struct Query<T>(pub T);

fn parse_query<T: DeserializeOwned>(parts: &Parts) -> Result<T, ErrorRejection> {
    // actix uses `serde_urlencoded` as well, so the error messages are the same
    serde_urlencoded::from_str(parts.uri.query().unwrap_or_default()).map_err(|err| {
        ErrorRejection::bad_request(
            "UnableToParseQueryString",
            format!("Unable to parse query string: {err}"),
        )
    })
}

impl<T: DeserializeOwned, S: Sync> FromRequestParts<S> for Query<T> {
    type Rejection = ErrorRejection;

    #[allow(clippy::unused_async_trait_impl)] // the trait requires an async fn
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, ErrorRejection> {
        parse_query(parts).map(Query)
    }
}

/// `crate::util::extractors::ValidatedQuery`
pub struct ValidatedQuery<T>(pub T);

impl<T> ValidatedQuery<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

fn validate<T: Validate>(value: T) -> Result<T, ErrorRejection> {
    value.validate().map(|()| value).map_err(|errors| {
        ErrorRejection::bad_request("ValidationError", validation_errors_to_string(&errors))
    })
}

impl<T: DeserializeOwned + Validate, S: Sync> FromRequestParts<S> for ValidatedQuery<T> {
    type Rejection = ErrorRejection;

    #[allow(clippy::unused_async_trait_impl)] // the trait requires an async fn
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, ErrorRejection> {
        parse_query(parts).and_then(validate).map(ValidatedQuery)
    }
}

/// `web::Path`: actix answers a path that does not deserialize with `404`, which the 404 handler
/// turns into the `NotFound` JSON.
pub struct Path<T>(pub T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for Path<T> {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, StatusCode> {
        axum::extract::Path::<T>::from_request_parts(parts, state)
            .await
            .map(|axum::extract::Path(value)| Path(value))
            .map_err(|_| StatusCode::NOT_FOUND)
    }
}

/// actix' default `JsonConfig` limit
const JSON_LIMIT: usize = 2_097_152;

/// `web::Json` with the error handler of `configure_extractors` (`handle_json_payload_error`).
pub struct Json<T>(pub T);

fn is_json_content_type(headers: &HeaderMap) -> bool {
    // actix: `application/json` or any `+json` suffix
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
        .is_some_and(|mime| {
            mime.subtype() == mime::JSON || mime.suffix().is_some_and(|s| s == mime::JSON)
        })
}

impl<T: DeserializeOwned, S: Send + Sync> FromRequest<S> for Json<T> {
    type Rejection = ErrorRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, ErrorRejection> {
        if !is_json_content_type(req.headers()) {
            return Err(ErrorRejection {
                status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
                error: "UnsupportedMediaType",
                message: "Unsupported content type header.".to_string(),
            });
        }

        let content_length = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<usize>().ok());
        if let Some(length) = content_length.filter(|length| *length > JSON_LIMIT) {
            return Err(ErrorRejection {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                error: "Overflow",
                message: format!(
                    "JSON payload ({length} bytes) is larger than allowed (limit: {JSON_LIMIT} bytes)."
                ),
            });
        }

        let req =
            req.map(|body| axum::body::Body::new(http_body_util::Limited::new(body, JSON_LIMIT)));
        let bytes = Bytes::from_request(req, state)
            .await
            .map_err(|_| ErrorRejection {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                error: "Overflow",
                message: format!("JSON payload has exceeded limit ({JSON_LIMIT} bytes)."),
            })?;

        serde_json::from_slice(&bytes).map(Json).map_err(|err| {
            ErrorRejection::bad_request(
                "BodyDeserializeError",
                format!("Error in user input: {err}"),
            )
        })
    }
}

/// `crate::util::extractors::ValidatedJson`
pub struct ValidatedJson<T>(pub T);

impl<T: DeserializeOwned + Validate, S: Send + Sync> FromRequest<S> for ValidatedJson<T> {
    type Rejection = ErrorRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, ErrorRejection> {
        let Json(value) = Json::<T>::from_request(req, state).await?;
        validate(value).map(ValidatedJson)
    }
}

/// The 404 and 405 bodies of `render_404` and `render_405`. Like actix' `ErrorHandlers`, they
/// replace the body of **every** 404/405 response, including ones a handler created itself.
pub async fn render_404_405(response: axum::response::Response) -> axum::response::Response {
    use axum::response::IntoResponse;

    let (error, message) = match response.status() {
        StatusCode::NOT_FOUND => ("NotFound", "Not Found"),
        StatusCode::METHOD_NOT_ALLOWED => ("MethodNotAllowed", "HTTP method not allowed."),
        _ => return response,
    };

    let (mut parts, _body) = response.into_parts();
    parts.headers.remove(header::CONTENT_LENGTH);
    let body = axum::Json(ErrorResponse {
        error: error.to_string(),
        message: message.to_string(),
    })
    .into_response()
    .into_body();
    parts.headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    axum::response::Response::from_parts(parts, body)
}
