use crate::api::model::responses::ErrorResponse;
use crate::error;
use actix_web::http::StatusCode;
use actix_web::{HttpResponse, ResponseError};
use geoengine_datatypes::error::ErrorReport;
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
    #[snafu(display("An MD dataset must declare at least one variable"))]
    MdDatasetWithoutVariables,
    #[snafu(display(
        "An MD dataset needs one variable per band, found {variables} variables for {bands} bands"
    ))]
    MdVariableCountMismatch {
        variables: usize,
        bands: usize,
    },
    #[snafu(display("MD variable '{variable}' has an invalid axis mapping: {details}"))]
    MdVariableAxisMappingInvalid {
        variable: String,
        details: String,
    },
}

impl ResponseError for CreateDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> StatusCode {
        match self {
            Self::DatabaseAccessError { .. } | Self::CannotAccessConfig { .. } => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
            _ => StatusCode::BAD_REQUEST,
        }
    }
}

impl fmt::Debug for CreateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum GetDatasetError {
    CannotLoadDataset { source: error::Error },
}

impl ResponseError for GetDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl fmt::Debug for GetDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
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

impl ResponseError for UpdateDatasetError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl fmt::Debug for UpdateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum AddDatasetTilesError {
    #[snafu(display("Cannot load dataset for adding tiles"))]
    CannotLoadDatasetForAddingTiles { source: error::Error },
    #[snafu(display("Cannot add tiles to dataset: {source}"))]
    CannotAddTilesToDataset { source: error::Error },
    #[snafu(display("Cannot add tiles to dataset that is not a GdalMultiBand"))]
    DatasetIsNotGdalMultiBand,
    #[snafu(display("Tile file path does not exist: {file_path}"))]
    TileFilePathDoesNotExist {
        file_path: String,
        absolute_path: String,
    },
    #[snafu(display("Dataset is missing a data path"))]
    DatasetIsMissingDataPath,
    #[snafu(display("Tile file path must be relative to the data path: {file_path}"))]
    TileFilePathNotRelative { file_path: String },
    #[snafu(display(
        "Tile file path of an external dataset must be a remote URL or GDAL VSI path: {file_path}"
    ))]
    TileFileMustBeExternalPath { file_path: String },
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

impl ResponseError for AddDatasetTilesError {
    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(ErrorResponse::from(self))
    }

    fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl fmt::Debug for AddDatasetTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
pub enum AddDatasetMdTilesError {
    #[snafu(display("Cannot load dataset for adding MD tiles"))]
    CannotLoadDatasetForAddingMdTiles { source: error::Error },
    #[snafu(display("Cannot add MD tiles to dataset"))]
    CannotAddMdTilesToDataset { source: error::Error },
    #[snafu(display("Cannot add MD tiles to dataset that is not an MultiDimensionalGdalSource"))]
    DatasetIsNotMdGdal,
    #[snafu(display("Dataset is missing a data path"))]
    MdDatasetIsMissingDataPath,
    #[snafu(display("MD tile '{file_path}' has an invalid file path"))]
    InvalidMdTileFile {
        source: AddDatasetTilesError,
        file_path: String,
    },
    #[snafu(display("MD array '{array}' of '{file_path}' cannot be opened"))]
    CannotOpenMdTileFile {
        source: geoengine_operators::source::GdalProcessPoolError,
        file_path: String,
        /// `group/name`, or just `name` for an array in the root group
        array: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' declares band {found}, but the dataset has {band_count} bands"
    ))]
    MdTileBandDoesNotExist {
        band_count: u32,
        found: u32,
        file_path: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' has the geo transform {found:?}, but the dataset declares {expected:?}"
    ))]
    MdTileGeoTransformMismatch {
        expected: geoengine_datatypes::raster::GeoTransform,
        found: geoengine_datatypes::raster::GeoTransform,
        file_path: String,
    },
    #[snafu(display("MD tile '{file_path}' cannot be presented with the dataset's wrap setting"))]
    MdTileUnpresentable {
        source: geoengine_operators::source::MultiDimensionalGdalSourceError,
        file_path: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' declares {expected} time steps, but its array has {found} z slices"
    ))]
    MdTileSliceCountMismatch {
        expected: usize,
        found: usize,
        file_path: String,
    },
    #[snafu(display("MD tile '{file_path}' has an invalid axis mapping: {details}"))]
    MdTileAxisMappingInvalid { details: String, file_path: String },
    #[snafu(display(
        "MD tile '{file_path}' declares an (x, y) size of {declared:?}, but its array has {found:?}"
    ))]
    MdTileArraySizeMismatch {
        declared: (usize, usize),
        found: (usize, usize),
        file_path: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' expects {expected} on the {axis} axis, but the file has {found}"
    ))]
    MdTileCoordinateMismatch {
        axis: String,
        expected: String,
        found: String,
        file_path: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' declares the CRS {found}, but the dataset declares {declared}"
    ))]
    MdTileCrsMismatch {
        declared: String,
        found: String,
        file_path: String,
    },
    #[snafu(display(
        "MD tile '{file_path}' declares no time steps; one interval per z slice is required"
    ))]
    MdTileMissingTimeSteps { file_path: String },
    #[snafu(display(
        "MD tile '{file_path}' declares time steps with a gap or an inverted step; a file's \
         slices must be consecutive, since the reader maps a requested time step to a slice by \
         offset"
    ))]
    MdTileTimeAxisHoles { file_path: String },
}

impl ResponseError for AddDatasetMdTilesError {
    fn error_response(&self) -> HttpResponse {
        // the display texts describe only their own level, so the message carries the chain
        let mut response = ErrorResponse::from(self);
        response.message = ErrorReport::new(self).single_line().to_string();
        HttpResponse::build(self.status_code()).json(response)
    }

    fn status_code(&self) -> StatusCode {
        StatusCode::BAD_REQUEST
    }
}

impl fmt::Debug for AddDatasetMdTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}
