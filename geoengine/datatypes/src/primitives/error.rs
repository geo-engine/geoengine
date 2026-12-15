use crate::error::Error;
use geoengine_error::ClassifiedError;
use snafu::prelude::*;

use super::{BoundingBox2D, TimeInstance};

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
    #[classify(internal)]
    InvalidConversion,

    #[snafu(display("Cannot create a GDAL geometry of the bounding box {bbox}"))]
    #[classify(internal)]
    CannotCreateGdalBboxGeometry {
        bbox: BoundingBox2D,
        source: gdal::errors::GdalError,
    },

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
