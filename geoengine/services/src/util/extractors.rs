use std::fmt;

use actix_http::Payload;
use actix_web::{FromRequest, HttpRequest, web};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::de::DeserializeOwned;
use validator::Validate;

use crate::api::model::responses::{ErrorResponse, json_response};
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};

/// A Json extractor that validates the content after deserialization
#[derive(Debug)]
pub struct ValidatedJson<T>(pub T);

impl<T> ValidatedJson<T> {
    /// Deconstruct to an inner value
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> AsRef<T> for ValidatedJson<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::Deref for ValidatedJson<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> FromRequest for ValidatedJson<T>
where
    T: DeserializeOwned + Validate + 'static,
{
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<'static, Result<Self, Self::Error>>;

    #[inline]
    fn from_request(req: &HttpRequest, payload: &mut Payload) -> Self::Future {
        web::Json::<T>::from_request(req, payload)
            .map(|res: Result<web::Json<T>, _>| match res {
                Ok(data) => data
                    .validate()
                    .map(|()| ValidatedJson(data.into_inner()))
                    .map_err(|validation_errors| {
                        ErrorResponse {
                            error: "ValidationError".to_string(),
                            message: validation_errors_to_string(&validation_errors),
                        }
                        .into()
                    }),
                Err(e) => Err(e),
            })
            .boxed_local()
    }
}

/// A Query extractor that validates the content after deserialization
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub struct ValidatedQuery<T>(pub T);

impl<T> AsRef<T> for ValidatedQuery<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::Deref for ValidatedQuery<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for ValidatedQuery<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for ValidatedQuery<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T: fmt::Display> fmt::Display for ValidatedQuery<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T> ValidatedQuery<T>
where
    T: Validate,
{
    /// Deconstruct to an inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> FromRequest for ValidatedQuery<T>
where
    T: DeserializeOwned + Validate + 'static,
{
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<'static, Result<Self, Self::Error>>;

    #[inline]
    fn from_request(
        req: &actix_web::HttpRequest,
        payload: &mut actix_web::dev::Payload,
    ) -> Self::Future {
        web::Query::<T>::from_request(req, payload)
            .map(|res: Result<web::Query<T>, _>| match res {
                Ok(data) => data
                    .validate()
                    .map(|()| ValidatedQuery(data.into_inner()))
                    .map_err(|validation_errors| {
                        ErrorResponse {
                            error: "ValidationError".to_string(),
                            message: validation_errors_to_string(&validation_errors),
                        }
                        .into()
                    }),
                Err(e) => Err(e),
            })
            .boxed_local()
    }
}

impl<T: DeserializeOwned + Validate, S: Send + Sync> axum::extract::FromRequest<S>
    for ValidatedJson<T>
{
    type Rejection = ErrorRejection;

    async fn from_request(
        request: axum::extract::Request,
        state: &S,
    ) -> Result<Self, ErrorRejection> {
        let Json(value) =
            <Json<T> as axum::extract::FromRequest<S>>::from_request(request, state).await?;
        validate(value).map(ValidatedJson)
    }
}

impl<T: DeserializeOwned + Validate, S: Sync> FromRequestParts<S> for ValidatedQuery<T> {
    type Rejection = ErrorRejection;

    #[allow(clippy::unused_async_trait_impl)] // the trait requires an async fn
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, ErrorRejection> {
        parse_query(parts).and_then(validate).map(ValidatedQuery)
    }
}

// TODO: Validated Extractors for Path and Form

/// An [`ErrorResponse`] with a status code, the rejection of the extractors in this module.
#[derive(Debug)]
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
        json_response(
            self.status,
            &ErrorResponse {
                error: self.error.to_string(),
                message: self.message,
            },
        )
    }
}

fn validate<T: Validate>(value: T) -> Result<T, ErrorRejection> {
    value.validate().map(|()| value).map_err(|errors| {
        ErrorRejection::bad_request("ValidationError", validation_errors_to_string(&errors))
    })
}

fn parse_query<T: DeserializeOwned>(parts: &Parts) -> Result<T, ErrorRejection> {
    // actix used `serde_urlencoded` as well, so the error messages stay the same
    serde_urlencoded::from_str(parts.uri.query().unwrap_or_default()).map_err(|err| {
        ErrorRejection::bad_request(
            "UnableToParseQueryString",
            format!("Unable to parse query string: {err}"),
        )
    })
}

/// A query string extractor that answers errors with an [`ErrorResponse`].
pub struct Query<T>(pub T);

impl<T: DeserializeOwned, S: Sync> FromRequestParts<S> for Query<T> {
    type Rejection = ErrorRejection;

    #[allow(clippy::unused_async_trait_impl)] // the trait requires an async fn
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, ErrorRejection> {
        parse_query(parts).map(Query)
    }
}

/// A path extractor that answers a path that does not deserialize with `404`, like actix did.
/// The 404 rendering turns it into the `NotFound` JSON.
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

/// The maximum size of a JSON body, actix' default
const JSON_LIMIT: usize = 2_097_152;

/// A maximum size of JSON bodies other than [`JSON_LIMIT`] for the routes of a router, set as
/// `router.layer(axum::Extension(JsonLimit(bytes)))`.
#[derive(Debug, Clone, Copy)]
pub struct JsonLimit(pub usize);

/// A JSON body extractor that answers errors with an [`ErrorResponse`].
pub struct Json<T>(pub T);

/// `application/json` or any `+json` suffix
fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
        .is_some_and(|mime| {
            mime.subtype() == mime::JSON || mime.suffix().is_some_and(|s| s == mime::JSON)
        })
}

/// A body that is larger than `limit` is an `Overflow`, any other read error a `Payload` error.
fn body_rejection(error: &(dyn std::error::Error + 'static), limit: usize) -> ErrorRejection {
    if error.is::<http_body_util::LengthLimitError>() {
        return ErrorRejection {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            error: "Overflow",
            message: format!("JSON payload has exceeded limit ({limit} bytes)."),
        };
    }
    ErrorRejection::bad_request("Payload", "Failed to buffer the request body".to_string())
}

impl<T: DeserializeOwned, S: Send + Sync> axum::extract::FromRequest<S> for Json<T> {
    type Rejection = ErrorRejection;

    async fn from_request(
        request: axum::extract::Request,
        _state: &S,
    ) -> Result<Self, ErrorRejection> {
        if !is_json_content_type(request.headers()) {
            return Err(ErrorRejection {
                status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
                error: "UnsupportedMediaType",
                message: "Unsupported content type header.".to_string(),
            });
        }

        let limit = request
            .extensions()
            .get::<JsonLimit>()
            .map_or(JSON_LIMIT, |JsonLimit(limit)| *limit);
        let content_length = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<usize>().ok());
        if let Some(length) = content_length.filter(|length| *length > limit) {
            return Err(ErrorRejection {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                error: "Overflow",
                message: format!(
                    "JSON payload ({length} bytes) is larger than allowed (limit: {limit} bytes)."
                ),
            });
        }

        // not axum's `Bytes` extractor: it would apply axum's own default limit of 2 MiB first
        let bytes = http_body_util::BodyExt::collect(http_body_util::Limited::new(
            request.into_body(),
            limit,
        ))
        .await
        .map_err(|error| body_rejection(error.as_ref(), limit))?
        .to_bytes();

        serde_json::from_slice(&bytes).map(Json).map_err(|err| {
            ErrorRejection::bad_request(
                "BodyDeserializeError",
                format!("Error in user input: {err}"),
            )
        })
    }
}

/// `Option<Json<T>>` is `None` for a missing or invalid body, like actix' `Option<web::Json<T>>`.
impl<T: DeserializeOwned, S: Send + Sync> axum::extract::OptionalFromRequest<S> for Json<T> {
    type Rejection = std::convert::Infallible;

    async fn from_request(
        request: axum::extract::Request,
        state: &S,
    ) -> Result<Option<Self>, std::convert::Infallible> {
        Ok(
            <Self as axum::extract::FromRequest<S>>::from_request(request, state)
                .await
                .ok(),
        )
    }
}

pub(crate) fn validation_errors_to_string(
    validation_errors: &validator::ValidationErrors,
) -> String {
    // TODO: display struct, and list level errors
    validation_errors
        .field_errors()
        .iter()
        .map(|(field, errors)| {
            let error_string = errors
                .iter()
                .map(|e| e.code.to_string())
                .collect::<Vec<String>>()
                .join(", ");
            format!("{field}: invalid {error_string}\n")
        })
        .collect::<Vec<String>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::responses::ErrorResponse;
    use axum::body::Body;
    use axum::extract::FromRequest;
    use http_body_util::BodyExt;

    #[derive(Debug, serde::Deserialize, Validate)]
    struct Payload {
        #[validate(range(min = 1))]
        value: u32,
    }

    fn json_request(content_type: &str, body: impl Into<Body>) -> axum::extract::Request {
        axum::extract::Request::builder()
            .header(header::CONTENT_TYPE, content_type)
            .body(body.into())
            .expect("the test request should be valid")
    }

    async fn rejection<T: DeserializeOwned + Validate>(
        request: axum::extract::Request,
    ) -> (StatusCode, ErrorResponse) {
        let Err(rejection) = ValidatedJson::<T>::from_request(request, &()).await else {
            panic!("the request should be rejected");
        };
        let response = rejection.into_response();
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("the body should be readable")
            .to_bytes();
        let body = serde_json::from_slice(&body).expect("the body should be an ErrorResponse");
        (status, body)
    }

    fn error(error: &str, message: &str) -> ErrorResponse {
        ErrorResponse {
            error: error.to_string(),
            message: message.to_string(),
        }
    }

    #[tokio::test]
    async fn it_extracts_valid_json() {
        let ValidatedJson(payload) = ValidatedJson::<Payload>::from_request(
            json_request("application/json", r#"{"value":1}"#),
            &(),
        )
        .await
        .expect("the request should be accepted");
        assert_eq!(payload.value, 1);
    }

    #[tokio::test]
    async fn it_accepts_json_suffix_content_types() {
        let request = json_request("application/geo+json", r#"{"value":1}"#);
        assert!(Json::<Payload>::from_request(request, &()).await.is_ok());
    }

    #[tokio::test]
    async fn it_answers_json_errors_like_actix() {
        assert_eq!(
            rejection::<Payload>(json_request("text/plain", r#"{"value":1}"#)).await,
            (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                error("UnsupportedMediaType", "Unsupported content type header.")
            )
        );

        assert_eq!(
            rejection::<Payload>(json_request("application/json", r#"{"value":"a"}"#)).await,
            (
                StatusCode::BAD_REQUEST,
                error(
                    "BodyDeserializeError",
                    "Error in user input: invalid type: string \"a\", expected u32 at line 1 column 12"
                )
            )
        );

        assert_eq!(
            rejection::<Payload>(json_request("application/json", r#"{"value":0}"#)).await,
            (
                StatusCode::BAD_REQUEST,
                error("ValidationError", "value: invalid range\n")
            )
        );
    }

    #[tokio::test]
    async fn it_rejects_json_over_the_limit() {
        let too_large = vec![b' '; JSON_LIMIT + 1];

        let mut request = json_request("application/json", too_large.clone());
        request
            .headers_mut()
            .insert(header::CONTENT_LENGTH, too_large.len().into());
        assert_eq!(
            rejection::<Payload>(request).await,
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                error(
                    "Overflow",
                    "JSON payload (2097153 bytes) is larger than allowed (limit: 2097152 bytes)."
                )
            )
        );

        // without a `Content-Length`, the limit applies while reading the body
        let stream = futures::stream::iter([Ok::<_, std::io::Error>(too_large)]);
        assert_eq!(
            rejection::<Payload>(json_request("application/json", Body::from_stream(stream))).await,
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                error(
                    "Overflow",
                    "JSON payload has exceeded limit (2097152 bytes)."
                )
            )
        );
    }

    #[tokio::test]
    async fn it_applies_the_json_limit_of_the_router() {
        let body = r#"{"value":1}"#;
        let mut request = json_request("application/json", body);
        request
            .headers_mut()
            .insert(header::CONTENT_LENGTH, body.len().into());
        request.extensions_mut().insert(JsonLimit(body.len() - 1));

        assert_eq!(
            rejection::<Payload>(request).await,
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                error(
                    "Overflow",
                    "JSON payload (11 bytes) is larger than allowed (limit: 10 bytes)."
                )
            )
        );
    }

    #[tokio::test]
    async fn it_extracts_an_optional_json_body_like_actix() {
        async fn optional(request: axum::extract::Request) -> Option<u32> {
            let Ok(json) =
                <Option<Json<Payload>> as FromRequest<()>>::from_request(request, &()).await;
            json.map(|Json(payload)| payload.value)
        }

        assert_eq!(
            optional(json_request("application/json", r#"{"value":1}"#)).await,
            Some(1)
        );
        assert_eq!(
            optional(json_request("text/plain", r#"{"value":1}"#)).await,
            None
        );
        assert_eq!(optional(json_request("application/json", "")).await, None);
    }
}
