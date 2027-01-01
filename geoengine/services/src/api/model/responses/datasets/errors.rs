use crate::error;
use crate::util::problem::problem_response_error;
use geoengine_error::ErrorReport;
use geoengine_error::{Classification, ErrorLevel, classified_error};
use geoengine_operators::source::GdalProcessPoolError;
use geoengine_operators::source::gdal_worker_process::process_common::{
    IpcProcessError, IpcProcessGdalErrorKind,
};
use std::fmt;
use strum::IntoStaticStr;

#[classified_error(debug = false)]
#[derive(IntoStaticStr)]
pub enum CreateDatasetError {
    #[error(wrapping)]
    CannotLoadUpload { source: error::Error },
    #[error(permission_denied)]
    OnlyAdminsCanCreateDatasetFromVolume,
    #[error(invalid_input)]
    AdminsCannotCreateDatasetFromUpload,
    #[error(wrapping)]
    CannotResolveUploadFilePath { source: error::Error },
    #[error(wrapping, "Cannot create dataset: {source}")]
    CannotCreateDataset { source: error::Error },
    #[error(invalid_input, caused_by)]
    JsonValidationFailed { source: error::Error },
    #[error(internal, caused_by)]
    DatabaseAccessError { source: error::Error },
    #[error(internal, caused_by)]
    CannotAccessConfig { source: error::Error },
    #[error(not_found)]
    UnknownVolume,
    #[error(invalid_input, "An MD dataset must declare at least one variable")]
    MdDatasetWithoutVariables,
    #[error(
        invalid_input,
        "An MD dataset needs one variable per band, found {variables} variables for {bands} bands"
    )]
    MdVariableCountMismatch { variables: usize, bands: usize },
    #[error(
        invalid_input,
        caused_by,
        "MD variable '{variable}' has an invalid axis mapping"
    )]
    MdVariableAxisMappingInvalid {
        variable: String,
        source: geoengine_operators::source::MdAxisMappingError,
    },
    #[error(
        invalid_input,
        caused_by,
        "The variables of the MD dataset cannot be queried together"
    )]
    MdVariablesInvalid {
        source: geoengine_operators::source::MdVariablesError,
    },
    #[error(
        invalid_input,
        "The grid of the MD dataset is out of range, its indices or coordinates are too large"
    )]
    MdGridOutOfRange,
}

problem_response_error!(CreateDatasetError);

impl fmt::Debug for CreateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[classified_error(debug = false)]
#[derive(IntoStaticStr)]
pub enum GetDatasetError {
    #[error(label, "Cannot load dataset")]
    CannotLoadDataset { source: error::Error },
}

problem_response_error!(GetDatasetError);

impl fmt::Debug for GetDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[classified_error(debug = false, strict)]
#[derive(IntoStaticStr)]
pub enum UpdateDatasetError {
    #[error(wrapping, "Cannot load dataset for update")]
    CannotLoadDatasetForUpdate { source: error::Error },
    #[error(wrapping, "Cannot update dataset")]
    CannotUpdateDataset { source: error::Error },
}

problem_response_error!(UpdateDatasetError);

impl fmt::Debug for UpdateDatasetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[classified_error(debug = false)]
#[derive(IntoStaticStr)]
pub enum AddDatasetTilesError {
    #[error(wrapping, "Cannot load dataset for adding tiles")]
    CannotLoadDatasetForAddingTiles { source: error::Error },
    #[error(wrapping, "Cannot add tiles to dataset: {source}")]
    CannotAddTilesToDataset { source: error::Error },
    #[error(
        invalid_input,
        "Cannot add tiles to dataset that is not a GdalMultiBand"
    )]
    DatasetIsNotGdalMultiBand,
    #[error(invalid_input, "Tile file path does not exist: {file_path}")]
    TileFilePathDoesNotExist {
        file_path: String,
        absolute_path: String,
    },
    #[error(internal, "Dataset is missing a data path")]
    DatasetIsMissingDataPath,
    #[error(
        invalid_input,
        "Tile file path must be relative to the data path: {file_path}"
    )]
    TileFilePathNotRelative { file_path: String },
    #[error(
        invalid_input,
        "Tile file path of an external dataset must be a remote URL or GDAL VSI path: {file_path}"
    )]
    TileFileMustBeExternalPath { file_path: String },
    #[error(with = tile_file_classification)]
    CannotOpenTileFile {
        source: geoengine_operators::source::GdalProcessPoolError,
        file_path: String,
    },
    #[error(invalid_input)]
    TileFileDataTypeMismatch {
        expected: geoengine_datatypes::raster::RasterDataType,
        found: geoengine_datatypes::raster::RasterDataType,
        file_path: String,
    },
    #[error(invalid_input)]
    TileFileSpatialReferenceMismatch {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        file_path: String,
    },
    #[error(invalid_input)]
    TileFileBandDoesNotExist {
        band_count: u32,
        found: u32,
        file_path: String,
    },
    #[error(invalid_input)]
    TileFileGeoTransformMismatch {
        expected: geoengine_datatypes::raster::GeoTransform,
        found: geoengine_datatypes::raster::GeoTransform,
        file_path: String,
    },
    #[error(
        invalid_input,
        "Tile file {file_path} has no overview level {overview_level}, but the dataset declares it"
    )]
    TileFileMissingOverviewLevel {
        overview_level: u32,
        file_path: String,
    },
}

/// A tile file that cannot be opened is invalid input if the file is to blame (see
/// [`is_bad_tile_file`]), and a failure of the worker pool otherwise.
fn tile_file_classification(source: &GdalProcessPoolError) -> ErrorLevel<'_> {
    if is_bad_tile_file(source) {
        Classification::invalid_input().caused_by(source)
    } else {
        ErrorLevel::wrapping(source)
    }
}

/// Whether the GDAL worker could not open a tile file because the file is missing, not
/// accessible or not a valid dataset, which the request is to blame for, in contrast to a failure
/// of the worker pool itself.
fn is_bad_tile_file(error: &GdalProcessPoolError) -> bool {
    match error {
        GdalProcessPoolError::IpcProcessError { source } => {
            let source = match source {
                IpcProcessError::OpenMdGroup { source, .. } => source,
                source => source,
            };
            source.is_file_not_found()
                || matches!(
                    source,
                    IpcProcessError::GdalError {
                        kind: IpcProcessGdalErrorKind::AccessDenied
                            | IpcProcessGdalErrorKind::InvalidDataset,
                        ..
                    } | IpcProcessError::NonFiniteMdCoordinate { .. }
                        | IpcProcessError::TooManyMdCoordinates { .. }
                        | IpcProcessError::DataType { .. }
                )
        }
        GdalProcessPoolError::IpcError { .. }
        | GdalProcessPoolError::WorkerPanic
        | GdalProcessPoolError::CacheClearTimeout => false,
    }
}

problem_response_error!(AddDatasetTilesError);

impl fmt::Debug for AddDatasetTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[classified_error(debug = false, strict)]
#[derive(IntoStaticStr)]
pub enum AddDatasetMdTilesError {
    #[error(wrapping, "Cannot load dataset for adding MD tiles")]
    CannotLoadDatasetForAddingMdTiles { source: error::Error },
    #[error(wrapping, "Cannot add MD tiles to dataset")]
    CannotAddMdTilesToDataset { source: error::Error },
    #[error(
        invalid_input,
        "Cannot add MD tiles to dataset that is not an MultiDimensionalGdalSource"
    )]
    DatasetIsNotMdGdal,
    #[error(internal, "Dataset is missing a data path")]
    MdDatasetIsMissingDataPath,
    #[error(wrapping, "MD tile '{file_path}' has an invalid file path")]
    InvalidMdTileFile {
        source: AddDatasetTilesError,
        file_path: String,
    },
    #[error(with = tile_file_classification, "MD array '{array}' of '{file_path}' cannot be opened")]
    CannotOpenMdTileFile {
        source: geoengine_operators::source::GdalProcessPoolError,
        file_path: String,
        /// `group/name`, or just `name` for an array in the root group
        array: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares band {found}, but the dataset has {band_count} bands"
    )]
    MdTileBandDoesNotExist {
        band_count: u32,
        found: u32,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' has the geo transform {found:?}, but the dataset declares {expected:?}"
    )]
    MdTileGeoTransformMismatch {
        expected: geoengine_datatypes::raster::GeoTransform,
        found: geoengine_datatypes::raster::GeoTransform,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares the spatial partition {declared:?}, but its geo transform and size give {expected:?}, in the file's own coordinates"
    )]
    MdTileSpatialPartitionMismatch {
        declared: geoengine_datatypes::primitives::SpatialPartition2D,
        expected: geoengine_datatypes::primitives::SpatialPartition2D,
        file_path: String,
    },
    #[error(
        wrapping,
        "MD tile '{file_path}' does not fit the `presentation` of the dataset"
    )]
    MdTileUnpresentable {
        source: geoengine_operators::source::MultiDimensionalGdalSourceError,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' has an array of type {found:?}, but the dataset declares {expected:?}"
    )]
    MdTileDataTypeMismatch {
        expected: geoengine_datatypes::raster::RasterDataType,
        found: geoengine_datatypes::raster::RasterDataType,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares {expected} time steps, but its array has {found} z slices"
    )]
    MdTileSliceCountMismatch {
        expected: usize,
        found: usize,
        file_path: String,
    },
    #[error(
        invalid_input,
        caused_by,
        "MD tile '{file_path}' does not fit the axis mapping of its variable"
    )]
    MdTileAxisMappingInvalid {
        source: geoengine_operators::source::MdAxisMappingError,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares an (x, y) size of {declared:?}, but its array has {found:?}"
    )]
    MdTileArraySizeMismatch {
        declared: (usize, usize),
        found: (usize, usize),
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' expects {expected} on the {axis} axis, but the file has {found}"
    )]
    MdTileCoordinateMismatch {
        axis: String,
        expected: String,
        found: String,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares the CRS {found}, but the dataset declares {declared}"
    )]
    MdTileCrsMismatch {
        declared: String,
        found: String,
        file_path: String,
    },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares no time steps; one interval per z slice is required"
    )]
    MdTileMissingTimeSteps { file_path: String },
    #[error(
        invalid_input,
        "MD tile '{file_path}' declares time steps with a gap, or an inverted or empty step; a file's \
         slices must be consecutive, since the reader maps a requested time step to a slice by \
         offset"
    )]
    MdTileTimeAxisHoles { file_path: String },
}

problem_response_error!(AddDatasetMdTilesError);

impl fmt::Debug for AddDatasetMdTilesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;

    #[test]
    fn it_reports_an_upload_as_not_found_only_if_it_is() {
        let unknown = CreateDatasetError::CannotLoadUpload {
            source: error::Error::UnknownUploadId,
        };
        assert_eq!(unknown.into_response().status(), StatusCode::NOT_FOUND);

        let unavailable = CreateDatasetError::CannotLoadUpload {
            source: error::Error::Io {
                source: std::io::Error::other("connection timed out"),
            },
        };
        assert_eq!(
            unavailable.into_response().status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
