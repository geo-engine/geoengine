use crate::source::gdal_worker_process::{GdalProcessPoolError, process_common::IpcProcessError};
use crate::source::level_source::LevelReadError;
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum GdalSourceError {
    #[snafu(display("Unsupported raster type: {raster_type:?}"))]
    UnsupportedRasterType {
        raster_type: RasterDataType,
    },

    #[snafu(display("Unsupported spatial query: {spatial_query:?}"))]
    IncompatibleSpatialQuery {
        spatial_query: GridBoundingBox2D,
    },

    #[snafu(display("Error in the GdalSource reading process: {source}"))]
    IpcProcessError {
        source: IpcProcessError,
    },

    GdalProcessPoolError {
        source: GdalProcessPoolError,
    },

    /// A raster file was not read, by the GDAL workers or by the native reader.
    #[snafu(display("{source}"))]
    RasterRead {
        source: LevelReadError,
    },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_keeps_errors_of_the_workers_and_names_other_read_errors_as_such() {
        let of_workers = LevelReadError::from(GdalProcessPoolError::WorkerPanic);
        assert!(matches!(
            GdalSourceError::from(of_workers),
            GdalSourceError::GdalProcessPoolError {
                source: GdalProcessPoolError::WorkerPanic
            }
        ));

        let of_another_source = LevelReadError::Failed {
            file: "a.tif".to_string(),
            source: Box::<dyn std::error::Error + Send + Sync>::from("broken").into(),
        };
        let error = GdalSourceError::from(of_another_source);
        assert!(matches!(error, GdalSourceError::RasterRead { .. }));
        assert_eq!(error.to_string(), "Reading a.tif failed: broken");
    }
}
