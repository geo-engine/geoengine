use crate::error::Error;
use arrow::error::ArrowError;
use geoengine_error::ClassifiedError;
use snafu::prelude::*;

use super::TimeInstance;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum PrimitivesError {
    #[classify(invalid_input)]
    UnallowedEmpty,
    #[classify(invalid_input)]
    UnclosedPolygonRing,
    #[classify(invalid_input)]
    InvalidSpatialResolution { value: f64 },
    #[snafu(display("Arrow internal error: {:?}", source))]
    #[classify(internal)]
    ArrowInternal { source: ArrowError },
    #[classify(internal)]
    InvalidConversion,

    #[snafu(display("Time instance must be between {} and {}, but is {}", min.inner(), max.inner(), is))]
    #[classify(invalid_input)]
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
