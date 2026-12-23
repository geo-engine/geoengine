use serde::de::DeserializeOwned;
use validator::Validate;

use crate::util::problem::{InputRejection, RequestError};
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{HeaderMap, header};

/// A Json extractor that validates the content after deserialization
#[derive(Debug)]
pub struct ValidatedJson<T>(pub T);

/// A Query extractor that validates the content after deserialization
#[derive(Debug)]
pub struct ValidatedQuery<T>(pub T);

impl<T: DeserializeOwned + Validate, S: Send + Sync> axum::extract::FromRequest<S>
    for ValidatedJson<T>
{
    type Rejection = RequestError;

    async fn from_request(
        request: axum::extract::Request,
        state: &S,
    ) -> Result<Self, RequestError> {
        let Json(value) =
            <Json<T> as axum::extract::FromRequest<S>>::from_request(request, state).await?;
        validate(value).map(ValidatedJson)
    }
}

impl<T: DeserializeOwned + Validate, S: Sync> FromRequestParts<S> for ValidatedQuery<T> {
    type Rejection = RequestError;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the trait requires an async fn"
    )]
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, RequestError> {
        parse_query(parts).and_then(validate).map(ValidatedQuery)
    }
}

fn validate<T: Validate>(value: T) -> Result<T, RequestError> {
    value
        .validate()
        .map(|()| value)
        .map_err(|errors| RequestError::ValidationFailed {
            details: validation_errors_to_string(&errors),
        })
}

fn parse_query<T: DeserializeOwned>(parts: &Parts) -> Result<T, RequestError> {
    serde_urlencoded::from_str(parts.uri.query().unwrap_or_default()).map_err(|err| {
        RequestError::InvalidQuery {
            source: InputRejection::new(err),
        }
    })
}

/// A query string extractor that answers errors with a [`RequestError::InvalidQuery`].
pub struct Query<T>(pub T);

impl<T: DeserializeOwned, S: Sync> FromRequestParts<S> for Query<T> {
    type Rejection = RequestError;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the trait requires an async fn"
    )]
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, RequestError> {
        parse_query(parts).map(Query)
    }
}

/// A path extractor that answers a path that does not deserialize with a
/// [`RequestError::InvalidPath`].
pub struct Path<T>(pub T);

impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequestParts<S> for Path<T> {
    type Rejection = RequestError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, RequestError> {
        axum::extract::Path::<T>::from_request_parts(parts, state)
            .await
            .map(|axum::extract::Path(value)| Path(value))
            .map_err(|rejection| RequestError::InvalidPath {
                source: InputRejection::new(rejection),
            })
    }
}

/// The maximum size of a JSON body (2 MiB), unless a route sets its own [`JsonLimit`]
const JSON_LIMIT: usize = 2_097_152;

/// A maximum size of JSON bodies other than the default of 2 MiB for the routes of a router, set as
/// `router.layer(axum::Extension(JsonLimit(bytes)))`.
#[derive(Debug, Clone, Copy)]
pub struct JsonLimit(pub usize);

/// A JSON body extractor that answers errors with a [`RequestError`].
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

/// A body that is larger than `limit` is too large, any other read error makes it unreadable.
fn body_rejection(error: Box<dyn std::error::Error + Send + Sync>, limit: usize) -> RequestError {
    if error.is::<http_body_util::LengthLimitError>() {
        return RequestError::PayloadTooLarge { limit: Some(limit) };
    }
    RequestError::UnreadablePayload {
        source: axum::Error::new(error),
    }
}

impl<T: DeserializeOwned, S: Send + Sync> axum::extract::FromRequest<S> for Json<T> {
    type Rejection = RequestError;

    async fn from_request(
        request: axum::extract::Request,
        _state: &S,
    ) -> Result<Self, RequestError> {
        if !is_json_content_type(request.headers()) {
            return Err(RequestError::UnsupportedMediaType);
        }

        let limit = request
            .extensions()
            .get::<JsonLimit>()
            .map_or(JSON_LIMIT, |JsonLimit(limit)| *limit);
        let content_length = request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()?.parse::<usize>().ok());
        if content_length.is_some_and(|length| length > limit) {
            return Err(RequestError::PayloadTooLarge { limit: Some(limit) });
        }

        // not axum's `Bytes` extractor: it would apply axum's own default limit of 2 MiB first
        let bytes = http_body_util::BodyExt::collect(http_body_util::Limited::new(
            request.into_body(),
            limit,
        ))
        .await
        .map_err(|error| body_rejection(error, limit))?
        .to_bytes();

        serde_json::from_slice(&bytes)
            .map(Json)
            .map_err(|err| RequestError::InvalidBody {
                source: InputRejection::new(err),
            })
    }
}

/// `Option<Json<T>>` is `None` for a missing or invalid body.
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
    use axum::body::Body;
    use axum::extract::FromRequest;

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

    /// The status, the problem type and the detail and causes of the rejection of `request`.
    async fn rejection<T: DeserializeOwned + Validate>(
        request: axum::extract::Request,
    ) -> (u16, String, String, Vec<String>) {
        let Err(rejection) = ValidatedJson::<T>::from_request(request, &()).await else {
            panic!("the request should be rejected");
        };
        let details = rejection.problem().details(uuid::Uuid::nil());
        let problem_type = details
            .r#type
            .strip_prefix(crate::util::problem::PROBLEM_TYPE_BASE_URI)
            .unwrap_or_default()
            .to_string();
        (details.status, problem_type, details.detail, details.causes)
    }

    fn problem(
        status: u16,
        problem_type: &str,
        detail: &str,
        causes: &[&str],
    ) -> (u16, String, String, Vec<String>) {
        (
            status,
            problem_type.to_string(),
            detail.to_string(),
            causes.iter().map(ToString::to_string).collect(),
        )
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
    async fn it_answers_json_errors_with_problems() {
        assert_eq!(
            rejection::<Payload>(json_request("text/plain", r#"{"value":1}"#)).await,
            problem(
                415,
                "unsupported-media-type",
                "The content type of the request body must be `application/json`",
                &[]
            )
        );

        assert_eq!(
            rejection::<Payload>(json_request("application/json", r#"{"value":"a"}"#)).await,
            problem(
                400,
                "invalid-body",
                "The request body is invalid",
                &["invalid type: string \"a\", expected u32 at line 1 column 12"]
            )
        );

        assert_eq!(
            rejection::<Payload>(json_request("application/json", r#"{"value":0}"#)).await,
            problem(
                400,
                "validation-failed",
                "The request is invalid: value: invalid range",
                &[]
            )
        );
    }

    #[tokio::test]
    async fn it_rejects_json_over_the_limit() {
        let too_large = vec![b' '; JSON_LIMIT + 1];
        let expected = problem(
            413,
            "payload-too-large",
            "The request body is larger than allowed (limit: 2097152 bytes)",
            &[],
        );

        let mut request = json_request("application/json", too_large.clone());
        request
            .headers_mut()
            .insert(header::CONTENT_LENGTH, too_large.len().into());
        assert_eq!(rejection::<Payload>(request).await, expected);

        // without a `Content-Length`, the limit applies while reading the body
        let stream = futures::stream::iter([Ok::<_, std::io::Error>(too_large)]);
        assert_eq!(
            rejection::<Payload>(json_request("application/json", Body::from_stream(stream))).await,
            expected
        );
    }

    #[tokio::test]
    async fn it_answers_an_unreadable_body_with_400() {
        let stream =
            futures::stream::iter([Err::<Vec<u8>, _>(std::io::Error::other("connection reset"))]);

        let (status, problem_type, _, _) =
            rejection::<Payload>(json_request("application/json", Body::from_stream(stream))).await;

        assert_eq!(status, 400);
        assert_eq!(problem_type, "unreadable-payload");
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
            problem(
                413,
                "payload-too-large",
                "The request body is larger than allowed (limit: 10 bytes)",
                &[]
            )
        );
    }

    #[tokio::test]
    async fn it_extracts_an_optional_json_body() {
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
