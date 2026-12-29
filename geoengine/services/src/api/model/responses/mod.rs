pub mod datasets;
pub mod ml_models;

use serde::{Deserialize, Serialize};
use std::fmt;
use utoipa::{ToResponse, ToSchema, openapi::schema::SchemaType};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
pub struct IdResponse<T> {
    pub id: T,
}

impl<T> From<T> for IdResponse<T> {
    fn from(id: T) -> Self {
        Self { id }
    }
}

// ToResponse needs to be manually implemented, because
// otherwiese type of T can't be set to string/uuid.
impl<'a, T> ToResponse<'a> for IdResponse<T> {
    fn response() -> (
        &'a str,
        utoipa::openapi::RefOr<utoipa::openapi::response::Response>,
    ) {
        use utoipa::openapi::*;
        (
            "IdResponse",
            ResponseBuilder::new()
                .description("Id of generated resource")
                .content(
                    "application/json",
                    ContentBuilder::new()
                        .schema(Some(
                            ObjectBuilder::new()
                                .title(Some("IdResponse"))
                                .property(
                                    "id",
                                    ObjectBuilder::new()
                                        .schema_type(SchemaType::Type(Type::String))
                                        .format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid))),
                                )
                                .required("id"),
                        ))
                        .example(Some(serde_json::json!({
                            "id": "36574dc3-560a-4b09-9d22-d5945f2b8093"
                        })))
                        .build(),
                )
                .into(),
        )
    }
}

/// An error response of the API: a problem details object of
/// [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457), sent with the content type
/// `application/problem+json`.
///
/// Only messages that may be shown to API users reach `detail` and `causes`; the full cause
/// chain of the error is in the server log, under the `requestId`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(example = json!({
    "type": "https://geoengine.io/errors/#unknown-dataset-name",
    "title": "Unknown dataset name",
    "status": 404,
    "detail": "Dataset with name 'ndvi' does not exist or is not accessible",
    "retryable": false,
    "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d",
    "operator": {
        "name": "GdalSource",
        "ancestors": [
            { "name": "RasterTypeConversion" },
            { "name": "RasterStacker" }
        ],
        "input": 2
    }
}))]
pub struct ProblemDetails {
    /// A URI that identifies the type of the problem, e.g.
    /// `https://geoengine.io/errors/#unknown-dataset-name`.
    #[serde(rename = "type")]
    #[schema(format = Uri)]
    pub r#type: String,
    /// A short summary of the type of the problem.
    pub title: String,
    /// The HTTP status code of the response.
    pub status: u16,
    /// What went wrong in this occurrence of the problem.
    pub detail: String,
    /// The causes of `detail`, the most direct cause first.
    /// Omitted if there are none that may be shown.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causes: Vec<String>,
    /// Whether retrying the same request may succeed, e.g. after a timeout.
    pub retryable: bool,
    /// The id of the request, also sent in the `x-request-id` header.
    /// Report it to the administrator to find the request in the server log.
    pub request_id: Uuid,
    /// The operator of the processing graph that failed, if the error occurred in one.
    /// It always refers to the submitted processing graph, so it is missing if the error occurred
    /// in an operator that the server added to it or in a graph that the server optimized.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<FailedOperator>,
}

/// The operator of the submitted processing graph in which an error occurred.
///
/// A human-readable form names the operators from the root operator down to it, e.g.
/// `RasterTypeConversion → RasterStacker → GdalSource (input 2)`, where an operator whose name is
/// not unique among the inputs of its parent is followed by the number of its input.
/// So the names and numbers identify the operator in the graph.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
#[schema(example = json!({
    "name": "GdalSource",
    "ancestors": [
        { "name": "RasterTypeConversion" },
        { "name": "RasterStacker" }
    ],
    "input": 2
}))]
pub struct FailedOperator {
    /// The name of the operator, its `type` in the processing graph, e.g. `GdalSource`.
    pub name: String,
    /// The 1-based number of the input of its parent at which the operator is, in the order in
    /// which the inputs are written. Only present if another input of the parent has an operator
    /// of the same name, so that the name alone does not tell which input failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1)]
    pub input: Option<u32>,
    /// The operators from the root operator down to the parent of the operator, empty for the
    /// root operator.
    pub ancestors: Vec<OperatorAncestor>,
}

/// An operator on the way from the root operator of a processing graph to the operator that
/// failed.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OperatorAncestor {
    /// The name of the operator, its `type` in the processing graph, e.g. `RasterStacker`.
    pub name: String,
    /// The 1-based number of the input of its parent at which the operator is. Only present if
    /// another input of the parent has an operator of the same name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 1)]
    pub input: Option<u32>,
}

impl ProblemDetails {
    /// Asserts that `res` is a problem details response with `status`, the problem type
    /// `https://geoengine.io/errors/#<problem_type>` and `detail`, and returns the problem
    /// details for further assertions.
    ///
    /// # Panics
    /// Panics if the response does not match.
    pub async fn assert(
        res: crate::util::tests::TestResponse,
        status: u16,
        problem_type: &str,
        detail: &str,
    ) -> Self {
        let problem = Self::read(res, status, problem_type).await;
        assert_eq!(problem.detail, detail, "unexpected detail of {problem:?}");
        problem
    }

    /// Asserts that `res` is a problem details response with `status`, the problem type
    /// `https://geoengine.io/errors/#<problem_type>`, `detail` and `causes`, and returns the
    /// problem details for further assertions.
    ///
    /// # Panics
    /// Panics if the response does not match.
    pub async fn assert_with_causes(
        res: crate::util::tests::TestResponse,
        status: u16,
        problem_type: &str,
        detail: &str,
        causes: &[&str],
    ) -> Self {
        let problem = Self::assert(res, status, problem_type, detail).await;
        assert_eq!(problem.causes, causes, "unexpected causes of {problem:?}");
        problem
    }

    /// Asserts that `res` is a problem details response with `status`, the problem type
    /// `https://geoengine.io/errors/#<problem_type>` and a `detail` that starts with `detail`,
    /// and returns the problem details for further assertions.
    ///
    /// # Panics
    /// Panics if the response does not match.
    pub async fn assert_detail_starts_with(
        res: crate::util::tests::TestResponse,
        status: u16,
        problem_type: &str,
        detail: &str,
    ) -> Self {
        let problem = Self::read(res, status, problem_type).await;
        assert!(
            problem.detail.starts_with(detail),
            "the detail of {problem:?} should start with {detail:?}"
        );
        problem
    }

    /// Asserts that `res` is a problem details response with `status` and the problem type
    /// `https://geoengine.io/errors/#<problem_type>`, and returns the problem details for further
    /// assertions.
    ///
    /// # Panics
    /// Panics if the response does not match.
    pub async fn read(
        res: crate::util::tests::TestResponse,
        status: u16,
        problem_type: &str,
    ) -> Self {
        let response_status = res.status();
        let content_type = res
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(ToString::to_string);
        let body = crate::util::tests::read_body(res).await;
        let problem: Self = serde_json::from_slice(&body).unwrap_or_else(|error| {
            panic!(
                "the body should be problem details ({error}): {}",
                String::from_utf8_lossy(&body)
            )
        });

        assert_eq!(response_status, status, "unexpected status of {problem:?}");
        assert_eq!(
            content_type.as_deref(),
            Some(crate::util::problem::PROBLEM_JSON),
        );
        assert_eq!(
            problem.r#type,
            format!(
                "{}{problem_type}",
                crate::util::problem::PROBLEM_TYPE_BASE_URI
            ),
            "unexpected type of {problem:?}"
        );
        assert_eq!(problem.status, status);
        problem
    }
}

impl fmt::Display for ProblemDetails {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}: {}", self.title, self.detail)?;
        for cause in &self.causes {
            write!(f, ": {cause}")?;
        }
        Ok(())
    }
}

#[derive(ToResponse)]
#[response(description = "Media type of application/json is expected", content_type = "application/problem+json", example = json!({
    "type": "https://geoengine.io/errors/#unsupported-media-type",
    "title": "Unsupported media type",
    "status": 415,
    "detail": "The content type of the request body must be `application/json`",
    "retryable": false,
    "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
}))]
#[expect(
    dead_code,
    reason = "only describes the response in the OpenAPI specification"
)]
pub struct UnsupportedMediaTypeForJsonResponse(ProblemDetails);

#[derive(ToResponse)]
#[response(description = "Payload too large", content_type = "application/problem+json", example = json!({
    "type": "https://geoengine.io/errors/#payload-too-large",
    "title": "Payload too large",
    "status": 413,
    "detail": "The request body is larger than allowed (limit: 2097152 bytes)",
    "retryable": false,
    "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
}))]
#[expect(
    dead_code,
    reason = "only describes the response in the OpenAPI specification"
)]
pub struct PayloadTooLargeResponse(ProblemDetails);

#[derive(ToResponse)]
#[response(description = "Authorization failed", content_type = "application/problem+json", examples(
    ("Authorization Header is missing" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Header with authorization token not provided.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Authorization Scheme other than Bearer is used" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Authentication scheme must be Bearer.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Provided auth token has an invalid format" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Identifier does not have the right format.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Session id is invalid" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "The session id is invalid.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Auth token does not correspond to an admin" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Invalid admin token",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    })))
))]
#[expect(
    dead_code,
    reason = "only describes the response in the OpenAPI specification"
)]
pub struct UnauthorizedAdminResponse(ProblemDetails);

#[derive(ToResponse)]
#[response(description = "Authorization failed", content_type = "application/problem+json", examples(
    ("Authorization Header is missing" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Header with authorization token not provided.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Authorization Scheme other than Bearer is used" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Authentication scheme must be Bearer.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Provided auth token has an invalid format" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "Identifier does not have the right format.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Session id is invalid" = (value = json!({
        "type": "https://geoengine.io/errors/#unauthorized",
        "title": "Unauthorized",
        "status": 401,
        "detail": "The session id is invalid.",
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    })))
))]
#[expect(
    dead_code,
    reason = "only describes the response in the OpenAPI specification"
)]
pub struct UnauthorizedUserResponse(ProblemDetails);

#[derive(ToResponse)]
#[response(description = "Bad request", content_type = "application/problem+json", examples(
    ("Missing field in query string" = (value = json!({
        "type": "https://geoengine.io/errors/#invalid-query",
        "title": "Invalid query",
        "status": 400,
        "detail": "The query string is invalid",
        "causes": ["missing field `offset`"],
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    }))),
    ("Number in query string contains letters" = (value = json!({
        "type": "https://geoengine.io/errors/#invalid-query",
        "title": "Invalid query",
        "status": 400,
        "detail": "The query string is invalid",
        "causes": ["invalid digit found in string"],
        "retryable": false,
        "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
    })))
))]
#[expect(
    dead_code,
    reason = "only describes the response in the OpenAPI specification"
)]
pub struct BadRequestQueryResponse(ProblemDetails);

// #[derive(ToResponse)]
// #[response(description = "ZIP Archive", content_type = "application/zip", example = json!("zip bytes"))]
pub struct ZipResponse(pub Vec<u8>);

// #[derive(ToResponse)]
// #[response(description = "PNG Image", content_type = "image/png", example = json!("image bytes"))]
pub struct PngResponse(pub Vec<u8>);

// #[derive(ToResponse)]
// #[response(description = "GeoTIFF Image", content_type = "image/tiff; application=geotiff", example = json!("image bytes"))]
pub struct GeoTiffResponse(pub Vec<u8>);

// OpenAPI 3.1 allows empty schemas for known content types.
// However, …
//  …utoipa generates an array of i32 which is bad and
//  …the openapi generator generates garbage.
// TODO: change, when utoipa and openapi-generator are fixed.
//       cf. https://github.com/juhaku/utoipa/issues/1146
mod bytes_fix {
    use super::*;
    use std::marker::PhantomData;
    use utoipa::{
        PartialSchema,
        openapi::{ContentBuilder, RefOr, Response, ResponseBuilder},
    };

    #[derive(ToSchema)]
    #[schema(value_type = String, format = Binary)]
    struct BinaryFile(PhantomData<Vec<u8>>);

    impl<'r> ToResponse<'r> for PngResponse {
        fn response() -> (&'r str, RefOr<Response>) {
            let response = ResponseBuilder::new()
                .description("PNG Image")
                .content(
                    "image/png",
                    ContentBuilder::new()
                        .schema(Some(BinaryFile::schema()))
                        .build(),
                )
                .into();

            ("PngResponse", response)
        }
    }

    impl<'r> ToResponse<'r> for GeoTiffResponse {
        fn response() -> (&'r str, RefOr<Response>) {
            let response = ResponseBuilder::new()
                .description("GeoTIFF Image")
                .content(
                    "image/tiff; application=geotiff",
                    ContentBuilder::new()
                        .schema(Some(BinaryFile::schema()))
                        .build(),
                )
                .into();

            ("GeoTiffResponse", response)
        }
    }

    impl<'r> ToResponse<'r> for ZipResponse {
        fn response() -> (&'r str, RefOr<Response>) {
            let response = ResponseBuilder::new()
                .description("ZIP Archive")
                .content(
                    "application/zip",
                    ContentBuilder::new()
                        .schema(Some(BinaryFile::schema()))
                        .build(),
                )
                .into();

            ("ZipResponse", response)
        }
    }
}
