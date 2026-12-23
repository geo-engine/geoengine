use crate::error::Error;
use arrow::error::ArrowError;
use geoengine_error::classified_error;

use super::TimeInstance;

#[classified_error]
pub enum PrimitivesError {
    #[error(invalid_input)]
    UnallowedEmpty,
    #[error(invalid_input)]
    UnclosedPolygonRing,
    #[error(invalid_input)]
    InvalidSpatialResolution { value: f64 },
    #[error(internal, "Arrow internal error: {:?}", source)]
    ArrowInternal { source: ArrowError },
    #[error(internal)]
    InvalidConversion,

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

impl From<ArrowError> for PrimitivesError {
    fn from(source: ArrowError) -> Self {
        PrimitivesError::ArrowInternal { source }
    }
}
