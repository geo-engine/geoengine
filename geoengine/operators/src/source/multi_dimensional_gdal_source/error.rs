use crate::source::gdal_worker_process::GdalProcessPoolError;
use geoengine_error::classified_error;

#[classified_error(strict)]
pub enum MultiDimensionalGdalSourceError {
    #[error(wrapping, "Cannot read an MD tile from the GDAL worker processes")]
    ReadTile { source: GdalProcessPoolError },

    #[error(
        internal,
        "MD time steps {first} and {second} overlap without being equal, e.g. as two bands have different steps, so the dataset has no common time axis"
    )]
    OverlappingTimeSteps {
        first: geoengine_datatypes::primitives::TimeInterval,
        second: geoengine_datatypes::primitives::TimeInterval,
    },

    #[error(internal, "MD dataset variable name `{name}` is used more than once")]
    DuplicateVariableName { name: String },

    #[error(
        internal,
        "MD file refers to variable index {index}, but the dataset has {count} variables"
    )]
    UnknownVariable { index: u32, count: usize },

    #[error(
        internal,
        "MD dataset mixes variables with and without a time axis; all variables must share one time axis"
    )]
    MixedZAxisKinds,

    #[error(invalid_input, "MD grid cannot be presented as wrapped: {message}")]
    UnpresentableGrid { message: String },
}
