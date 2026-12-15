use crate::api::model::responses::{ErrorResponse, actix_status, json_response};
use crate::error;
use actix_web::{HttpResponse, ResponseError};
use axum::http::StatusCode;
use geoengine_datatypes::util::helpers::ge_report;
use snafu::prelude::*;
use std::fmt;
use strum::IntoStaticStr;

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum CreateDatasetError {
    UploadNotFound {
        source: error::Error,
    },
    OnlyAdminsCanCreateDatasetFromVolume,
    AdminsCannotCreateDatasetFromUpload,
    CannotResolveUploadFilePath {
        source: error::Error,
    },
    #[snafu(display("Cannot create dataset: {source}"))]
    CannotCreateDataset {
        source: error::Error,
    },
    JsonValidationFailed {
        source: error::Error,
    },
    DatabaseAccessError {
        source: error::Error,
    },
    CannotAccessConfig {
        source: error::Error,
    },
    UnknownVolume,
}

impl CreateDatasetError {
    /// The HTTP status code of the error response.
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::DatabaseAccessError { .. } | Self::CannotAccessConfig { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            _ => StatusCode::BAD_REQUEST,
        }
    }
}

impl axum::response::IntoResponse for CreateDatasetError {
    fn into_response(self) -> axum::response::Response {
        json_response(self.status_code(), &ErrorResponse::from(&self))
    }
}

impl ResponseError for CreateDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(ResponseError::status_code(self)).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> actix_http::StatusCode {
        actix_status(self.status_code())
    }
}

impl fmt::Debug for CreateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ge_report(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum GetDatasetError {
    CannotLoadDataset { source: error::Error },
}

impl GetDatasetError {
    /// The HTTP status code of the error response.
    #[allow(clippy::unused_self)] // every error type of the API has this method
    pub fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl axum::response::IntoResponse for GetDatasetError {
    fn into_response(self) -> axum::response::Response {
        json_response(self.status_code(), &ErrorResponse::from(&self))
    }
}

impl ResponseError for GetDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(ResponseError::status_code(self)).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> actix_http::StatusCode {
        actix_status(self.status_code())
    }
}

impl fmt::Debug for GetDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ge_report(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum UpdateDatasetError {
    #[snafu(display("Cannot load dataset for update"))]
    CannotLoadDatasetForUpdate { source: error::Error },
    #[snafu(display("Cannot update dataset"))]
    CannotUpdateDataset { source: error::Error },
}

impl UpdateDatasetError {
    /// The HTTP status code of the error response.
    #[allow(clippy::unused_self)] // every error type of the API has this method
    pub fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl axum::response::IntoResponse for UpdateDatasetError {
    fn into_response(self) -> axum::response::Response {
        json_response(self.status_code(), &ErrorResponse::from(&self))
    }
}

impl ResponseError for UpdateDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(ResponseError::status_code(self)).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> actix_http::StatusCode {
        actix_status(self.status_code())
    }
}

impl fmt::Debug for UpdateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ge_report(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum AddDatasetTilesError {
    #[snafu(display("Cannot load dataset for adding tiles"))]
    CannotLoadDatasetForAddingTiles {
        source: error::Error,
    },
    #[snafu(display("Cannot add tiles to dataset: {source}"))]
    CannotAddTilesToDataset {
        source: error::Error,
    },
    #[snafu(display("Cannot add tiles to dataset that is not a GdalMultiBand"))]
    DatasetIsNotGdalMultiBand,
    #[snafu(display("Tile file path does not exist: {file_path}"))]
    TileFilePathDoesNotExist {
        file_path: String,
        absolute_path: String,
    },
    DatasetIsMissingDataPath,
    TileFilePathNotRelative {
        file_path: String,
    },
    TileFileMustBeExternalPath {
        file_path: String,
    },
    CannotOpenTileFile {
        source: geoengine_operators::source::GdalProcessPoolError,
        file_path: String,
    },
    TileFileDataTypeMismatch {
        expected: geoengine_datatypes::raster::RasterDataType,
        found: geoengine_datatypes::raster::RasterDataType,
        file_path: String,
    },
    TileFileSpatialReferenceMismatch {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        file_path: String,
    },
    TileFileBandDoesNotExist {
        band_count: u32,
        found: u32,
        file_path: String,
    },
    TileFileGeoTransformMismatch {
        expected: geoengine_datatypes::raster::GeoTransform,
        found: geoengine_datatypes::raster::GeoTransform,
        file_path: String,
    },
    #[snafu(display(
        "Tile file {file_path} has no overview level {overview_level}, but the dataset declares it"
    ))]
    TileFileMissingOverviewLevel {
        overview_level: u32,
        file_path: String,
    },
}

impl AddDatasetTilesError {
    /// The HTTP status code of the error response.
    #[allow(clippy::unused_self)] // every error type of the API has this method
    pub fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl axum::response::IntoResponse for AddDatasetTilesError {
    fn into_response(self) -> axum::response::Response {
        json_response(self.status_code(), &ErrorResponse::from(&self))
    }
}

impl ResponseError for AddDatasetTilesError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(ResponseError::status_code(self)).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> actix_http::StatusCode {
        actix_status(self.status_code())
    }
}

impl fmt::Debug for AddDatasetTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ge_report(self))
    }
}
