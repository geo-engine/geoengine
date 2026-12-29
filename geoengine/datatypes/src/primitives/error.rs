use crate::error::Error;
use geoengine_error::classified_error;

use super::{BoundingBox2D, TimeInstance};

#[classified_error]
pub enum PrimitivesError {
    #[error(invalid_input)]
    UnallowedEmpty,
    #[error(invalid_input)]
    UnclosedPolygonRing,
    #[error(invalid_input)]
    InvalidSpatialResolution { value: f64 },
    #[error(internal)]
    InvalidConversion,

    #[error(internal, "Cannot create a GDAL geometry of the bounding box {bbox}")]
    CannotCreateGdalBboxGeometry {
        bbox: BoundingBox2D,
        source: gdal::errors::GdalError,
    },

    #[error(
        invalid_input,
        "Time instance must be between {} and {}, but is {}",
        min.inner(),
        max.inner(),
        is
    )]
    InvalidTimeInstance {
        min: TimeInstance,
        max: TimeInstance,
        is: i64,
    },
}

impl From<PrimitivesError> for Error {
    fn from(error: PrimitivesError) -> Self {
        Error::Primitives { source: error }
    }
}
