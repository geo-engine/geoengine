use crate::api::model::datatypes::{
    DataProviderId, LayerId, SpatialReference, SpatialReferenceAuthority,
};
use crate::api::model::responses::ProblemDetails;
use crate::util::problem::problem_response_error;
use geoengine_error::ClassifiedError;
use geoengine_error::ErrorSource;
use ogcapi_types::common::Exception;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)), // disables default `Snafu` suffix
)]
pub enum OgcApiError {
    #[snafu(transparent)]
    #[classify(wrapping)]
    Service { source: crate::error::Error },

    #[snafu(display("Invalid processing graph: Expected `raster`, found `{found}`"))]
    #[classify(invalid_input)]
    ExpectedRaster { found: String },

    #[snafu(display("Layer `{layer_id}` does not exist in provider `{data_connector_id}`"))]
    #[classify(not_found, caused_by)]
    LayerNotFound {
        data_connector_id: DataProviderId,
        layer_id: LayerId,
        source: crate::error::Error,
    },

    #[snafu(display("Collection `{collection_id}` does not exist"))]
    #[classify(not_found)]
    CollectionNotFound { collection_id: LayerId },

    #[snafu(display("Tile matrix set `{tile_matrix_set_id}` does not exist"))]
    #[classify(not_found)]
    TileMatrixSetNotFound { tile_matrix_set_id: String },

    #[snafu(display(
        "Tile matrix set `{tile_matrix_set_id}` definition is not available: {reason}"
    ))]
    #[classify(internal)]
    TileMatrixSetDefinitionNotAvailable {
        tile_matrix_set_id: String,
        reason: String,
    },

    #[snafu(display("Tile matrix `{tile_matrix}` does not exist"))]
    #[classify(not_found)]
    TileMatrixNotFound { tile_matrix: String },

    #[snafu(display("Invalid tile coordinates: matrix={matrix}, row={row}, col={col}"))]
    #[classify(invalid_input)]
    InvalidTileCoordinates { matrix: String, row: u32, col: u32 },

    #[snafu(display(
        "Tile grid bounding box computation failed for matrix={matrix}, row={row}, col={col}"
    ))]
    #[classify(invalid_input)]
    TileGridBboxComputationFailed { matrix: String, row: u32, col: u32 },

    #[snafu(display(
        "Tile coordinates exceed bounds for matrix={matrix}: row {row} >= max_row, col {col} >= max_col"
    ))]
    #[classify(invalid_input)]
    TileCoordinatesOutOfBounds { matrix: String, row: u32, col: u32 },

    #[snafu(display("Received 3D bounding box, but only 2D is supported."))]
    #[classify(invalid_input)]
    Unsupported3DBoundingBox { coords: [f64; 6] },

    #[snafu(display("Invalid bounding box: {source}"))]
    #[classify(invalid_input, internal_message)]
    InvalidBoundingBox { source: Box<dyn ErrorSource> },

    #[snafu(display("Error while initializing processing graph: {source}"))]
    #[classify(
        wrapping,
        recover(geoengine_operators::error::Error),
        fallback(internal)
    )]
    InitializingProcessingGraph { source: Box<dyn ErrorSource> },

    #[snafu(display("Missing spatial reference in result descriptor"))]
    #[classify(invalid_input)]
    MissingSpatialReference,

    #[snafu(display("Missing time in query"))]
    #[classify(invalid_input)]
    MissingTime,

    #[snafu(display("Unknown field `{field}`, available fields are: {available}"))]
    #[classify(invalid_input)]
    UnknownField { field: String, available: String },

    #[snafu(display("Field `{field}` is selected more than once"))]
    #[classify(invalid_input)]
    DuplicateField { field: String },

    #[snafu(display(
        "The `properties` and `exclude-properties` query parameters are mutually exclusive"
    ))]
    #[classify(invalid_input)]
    ConflictingFieldSelection,

    #[snafu(display("The field selection does not select any field"))]
    #[classify(invalid_input)]
    EmptyFieldSelection,

    #[snafu(display("Unsupported spatial reference authority: {from}"))]
    #[classify(internal)]
    UnsupportedSpatialReferenceAuthority { from: SpatialReferenceAuthority },

    #[snafu(display("Unknown info `{info}` for spatial reference authority: {from}"))]
    #[classify(internal, caused_by, recover(geoengine_datatypes::error::Error))]
    UnknownSpatialReferenceInfo {
        source: Box<dyn ErrorSource>,
        from: SpatialReference,
        info: String,
    },
}

/// The `Exception` of OGC API is a problem details object of RFC 9457, too: the standard
/// members are the same, the extension members (`causes`, `retryable`, `requestId` and the failed
/// `operator`) are additional properties, so that its JSON equals the one of [`ProblemDetails`].
impl From<ProblemDetails> for Exception {
    fn from(details: ProblemDetails) -> Self {
        let ProblemDetails {
            r#type,
            title,
            status,
            detail,
            causes,
            retryable,
            request_id,
            operator,
        } = details;

        let mut exception = Exception::new(r#type)
            .title(title)
            .status(status)
            .detail(detail);

        let properties = &mut exception.additional_properties;
        if !causes.is_empty() {
            properties.insert("causes".to_string(), causes.into());
        }
        properties.insert("retryable".to_string(), retryable.into());
        properties.insert("requestId".to_string(), request_id.to_string().into());
        if let Some(operator) = operator {
            properties.insert("operator".to_string(), serde_json::json!(operator));
        }

        exception
    }
}

problem_response_error!(OgcApiError => OgcApiException);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::responses::{FailedOperator, OperatorAncestor};
    use crate::util::problem::Problem;
    use actix_web::ResponseError;
    use actix_web::http::StatusCode;
    use uuid::Uuid;

    #[test]
    fn it_derives_the_status_of_ogc_api_errors_from_their_kind() {
        assert_eq!(
            OgcApiError::CollectionNotFound {
                collection_id: LayerId("test_collection".into()),
            }
            .status_code(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            OgcApiError::ExpectedRaster {
                found: "vector".to_string(),
            }
            .status_code(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            OgcApiError::Service {
                source: crate::error::Error::InvalidUuid,
            }
            .status_code(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            OgcApiError::UnsupportedSpatialReferenceAuthority {
                from: SpatialReferenceAuthority::Epsg,
            }
            .status_code(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn it_serializes_an_exception_like_the_problem_details() {
        let error = OgcApiError::TileMatrixSetNotFound {
            tile_matrix_set_id: "TestTMS".to_string(),
        };
        let details = Problem::from_error(&error).details(Uuid::nil());

        let problem_json = serde_json::to_value(&details).unwrap();
        let exception_json = serde_json::to_value(Exception::from(details)).unwrap();

        assert_eq!(exception_json, problem_json);
        assert_eq!(
            exception_json,
            serde_json::json!({
                "type": "https://geoengine.io/errors/tile-matrix-set-not-found",
                "title": "Tile matrix set not found",
                "status": 404,
                "detail": "Tile matrix set `TestTMS` does not exist",
                "retryable": false,
                "requestId": "00000000-0000-0000-0000-000000000000",
            })
        );
    }

    #[test]
    fn it_keeps_all_extension_members_in_an_exception() {
        let details = ProblemDetails {
            r#type: "https://geoengine.io/errors/unknown-band".to_string(),
            title: "Unknown band".to_string(),
            status: 400,
            detail: "Could not initialize the operator".to_string(),
            causes: vec!["Band 3 does not exist".to_string()],
            retryable: true,
            request_id: Uuid::nil(),
            operator: Some(FailedOperator {
                name: "GdalSource".to_string(),
                input: Some(2),
                path: vec![0, 1],
                ancestors: vec![
                    OperatorAncestor {
                        name: "RasterTypeConversion".to_string(),
                        input: None,
                    },
                    OperatorAncestor {
                        name: "RasterStacker".to_string(),
                        input: None,
                    },
                ],
            }),
        };

        assert_eq!(
            serde_json::to_value(Exception::from(details.clone())).unwrap(),
            serde_json::to_value(details).unwrap()
        );
    }

    #[test]
    fn it_answers_ogc_api_errors_with_a_problem() {
        let error = OgcApiError::TileMatrixSetNotFound {
            tile_matrix_set_id: "TestTMS".to_string(),
        };

        let response = error.error_response();

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let problem = response.extensions().get::<Problem>().cloned();
        assert_eq!(
            problem.map(|problem| problem.format()),
            Some(crate::util::problem::ProblemFormat::OgcApiException)
        );
    }
}
