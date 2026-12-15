use crate::error;
use crate::util::problem::problem_response_error;
use geoengine_error::ErrorReport;
use geoengine_error::{Classification, ClassifiedError, ErrorLevel};
use geoengine_operators::source::GdalProcessPoolError;
use snafu::prelude::*;
use std::fmt;
use strum::IntoStaticStr;

#[derive(Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum CreateDatasetError {
    #[classify(not_found, caused_by)]
    UploadNotFound { source: error::Error },
    #[classify(permission_denied)]
    OnlyAdminsCanCreateDatasetFromVolume,
    #[classify(invalid_input)]
    AdminsCannotCreateDatasetFromUpload,
    #[classify(wrapping)]
    CannotResolveUploadFilePath { source: error::Error },
    #[snafu(display("Cannot create dataset: {source}"))]
    #[classify(wrapping)]
    CannotCreateDataset { source: error::Error },
    #[classify(invalid_input, caused_by)]
    JsonValidationFailed { source: error::Error },
    #[classify(internal, caused_by)]
    DatabaseAccessError { source: error::Error },
    #[classify(internal, caused_by)]
    CannotAccessConfig { source: error::Error },
    #[classify(not_found)]
    UnknownVolume,
}

problem_response_error!(CreateDatasetError);

impl fmt::Debug for CreateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum GetDatasetError {
    #[classify(wrapping)]
    CannotLoadDataset { source: error::Error },
}

problem_response_error!(GetDatasetError);

impl fmt::Debug for GetDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr, ClassifiedError)]
#[classify(strict)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum UpdateDatasetError {
    #[snafu(display("Cannot load dataset for update"))]
    #[classify(wrapping)]
    CannotLoadDatasetForUpdate { source: error::Error },
    #[snafu(display("Cannot update dataset"))]
    #[classify(wrapping)]
    CannotUpdateDataset { source: error::Error },
}

problem_response_error!(UpdateDatasetError);

impl fmt::Debug for UpdateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[derive(Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum AddDatasetTilesError {
    #[snafu(display("Cannot load dataset for adding tiles"))]
    #[classify(wrapping)]
    CannotLoadDatasetForAddingTiles { source: error::Error },
    #[snafu(display("Cannot add tiles to dataset: {source}"))]
    #[classify(wrapping)]
    CannotAddTilesToDataset { source: error::Error },
    #[snafu(display("Cannot add tiles to dataset that is not a GdalMultiBand"))]
    #[classify(invalid_input)]
    DatasetIsNotGdalMultiBand,
    #[snafu(display("Tile file path does not exist: {file_path}"))]
    #[classify(invalid_input)]
    TileFilePathDoesNotExist {
        file_path: String,
        absolute_path: String,
    },
    #[classify(internal)]
    DatasetIsMissingDataPath,
    #[classify(invalid_input)]
    TileFilePathNotRelative { file_path: String },
    #[classify(invalid_input)]
    TileFileMustBeExternalPath { file_path: String },
    #[classify(with = tile_file_classification)]
    CannotOpenTileFile {
        source: geoengine_operators::source::GdalProcessPoolError,
        file_path: String,
    },
    #[classify(invalid_input)]
    TileFileDataTypeMismatch {
        expected: geoengine_datatypes::raster::RasterDataType,
        found: geoengine_datatypes::raster::RasterDataType,
        file_path: String,
    },
    #[classify(invalid_input)]
    TileFileSpatialReferenceMismatch {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        file_path: String,
    },
    #[classify(invalid_input)]
    TileFileBandDoesNotExist {
        band_count: u32,
        found: u32,
        file_path: String,
    },
    #[classify(invalid_input)]
    TileFileGeoTransformMismatch {
        expected: geoengine_datatypes::raster::GeoTransform,
        found: geoengine_datatypes::raster::GeoTransform,
        file_path: String,
    },
    #[snafu(display(
        "Tile file {file_path} has no overview level {overview_level}, but the dataset declares it"
    ))]
    #[classify(invalid_input)]
    TileFileMissingOverviewLevel {
        overview_level: u32,
        file_path: String,
    },
}

/// A tile file that cannot be opened because it is missing, not accessible or not a valid
/// dataset is invalid input, which the request is to blame for; other errors are a failure of the
/// worker pool.
fn tile_file_classification(source: &GdalProcessPoolError) -> ErrorLevel<'_> {
    if source.is_unopenable_file() {
        Classification::invalid_input().caused_by(source)
    } else {
        ErrorLevel::wrapping(source)
    }
}

problem_response_error!(AddDatasetTilesError);

impl fmt::Debug for AddDatasetTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}
