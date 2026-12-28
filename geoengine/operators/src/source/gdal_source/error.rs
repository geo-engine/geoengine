use geoengine_error::classified_error;
use std::io;

use crate::source::level_reader::LevelReadError;
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use ipc_channel::IpcError;

use crate::source::gdal_worker_process::{GdalProcessPoolError, process_common::IpcProcessError};

#[classified_error]
pub enum GdalSourceError {
    #[error(internal, "Unsupported raster type: {raster_type:?}")]
    UnsupportedRasterType { raster_type: RasterDataType },

    #[error(internal, "Unsupported spatial query: {spatial_query:?}")]
    IncompatibleSpatialQuery { spatial_query: GridBoundingBox2D },

    #[error(internal, "GdalProcess with an unknown error: {error}")]
    UnknownErrorHappenedWhileReading { error: String },

    #[error(internal, "Encountered a poisoned ProcessData Mutex")]
    ProcessLockPoisoned { error: String },

    #[error(internal, "Error while sending data through ipc_channel: {error}")]
    IpcSendError { error: IpcError },

    #[error(internal, "Error while receiving data through ipc_channel: {error}")]
    IpcReceiveError { error: IpcError },

    #[error(
        internal,
        "Error while setting up the GdalSource reading process: {reason}"
    )]
    ProcessSetupFailed { reason: io::Error },

    #[error(wrapping, "Error in the GdalSource reading process: {source}")]
    IpcProcessError { source: IpcProcessError },

    #[error(internal)]
    PoolInitializationError,

    #[error(internal)]
    WorkerPanic,

    #[error(label)]
    GdalProcessPoolError { source: GdalProcessPoolError },

    /// A raster file was not read, by the GDAL workers or by the native reader.
    #[error(wrapping, "{source}")]
    RasterRead { source: LevelReadError },
}

impl From<GdalProcessPoolError> for GdalSourceError {
    fn from(source: GdalProcessPoolError) -> Self {
        GdalSourceError::GdalProcessPoolError { source }
    }
}

/// An error of the workers keeps its own variant; one of another source is a read error.
impl From<LevelReadError> for GdalSourceError {
    fn from(source: LevelReadError) -> Self {
        match source {
            LevelReadError::Workers { source } => source.into(),
            source => GdalSourceError::RasterRead { source },
        }
    }
}
