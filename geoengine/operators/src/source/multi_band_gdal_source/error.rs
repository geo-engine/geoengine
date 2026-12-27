use crate::source::gdal_worker_process::{GdalProcessPoolError, process_common::IpcProcessError};
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use geoengine_error::classified_error;

#[classified_error]
pub enum GdalSourceError {
    #[error(internal, "Unsupported raster type: {raster_type:?}")]
    UnsupportedRasterType { raster_type: RasterDataType },

    #[error(internal, "Unsupported spatial query: {spatial_query:?}")]
    IncompatibleSpatialQuery { spatial_query: GridBoundingBox2D },

    #[error(wrapping, "Error in the GdalSource reading process: {source}")]
    IpcProcessError { source: IpcProcessError },

    #[error(label)]
    GdalProcessPoolError { source: GdalProcessPoolError },
}

impl From<GdalProcessPoolError> for GdalSourceError {
    fn from(source: GdalProcessPoolError) -> Self {
        GdalSourceError::GdalProcessPoolError { source }
    }
}
