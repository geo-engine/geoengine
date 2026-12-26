use crate::source::gdal_worker_process::GdalProcessPoolError;
use geoengine_error::classified_error;

/// Why the variables of an MD dataset cannot be queried together.
#[classified_error(strict)]
pub enum MdVariablesError {
    #[error(invalid_input, "The variable name '{name}' is used more than once")]
    DuplicateVariableName { name: String },

    #[error(
        invalid_input,
        "Some variables have a time axis and some have none, but all variables must share one time axis"
    )]
    MixedZAxisKinds,
}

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

    #[error(internal, caused_by, "The MD dataset has invalid variables")]
    InvalidVariables { source: MdVariablesError },

    #[error(
        internal,
        "MD file refers to variable index {index}, but the dataset has {count} variables"
    )]
    UnknownVariable { index: u32, count: usize },

    #[error(invalid_input, "MD grid cannot be presented as wrapped: {message}")]
    UnpresentableGrid { message: String },
}
