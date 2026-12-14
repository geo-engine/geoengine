use crate::source::gdal_worker_process::{GdalProcessPoolError, process_common::IpcProcessError};
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum GdalSourceError {
    #[snafu(display("Unsupported raster type: {raster_type:?}"))]
    #[classify(internal)]
    UnsupportedRasterType { raster_type: RasterDataType },

    #[snafu(display("Unsupported spatial query: {spatial_query:?}"))]
    #[classify(internal)]
    IncompatibleSpatialQuery { spatial_query: GridBoundingBox2D },

    #[snafu(display("Error in the GdalSource reading process: {source}"))]
    #[classify(wrapping)]
    IpcProcessError { source: IpcProcessError },

    #[classify(label)]
    GdalProcessPoolError { source: GdalProcessPoolError },
}

impl From<GdalProcessPoolError> for GdalSourceError {
    fn from(source: GdalProcessPoolError) -> Self {
        GdalSourceError::GdalProcessPoolError { source }
    }
}
