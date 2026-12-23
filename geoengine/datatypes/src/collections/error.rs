use arrow::error::ArrowError;

use crate::error::Error;
use crate::primitives::PrimitivesError;
use geoengine_error::classified_error;

#[classified_error]
pub enum FeatureCollectionError {
    #[error(internal, "Arrow internal error: {:?}", source)]
    ArrowInternal { source: ArrowError },

    #[error(invalid_input)]
    CannotAccessReservedColumn { name: String },

    #[error(invalid_input)]
    ColumnDoesNotExist { name: String },

    #[error(invalid_input)]
    ColumnAlreadyExists { name: String },

    #[error(invalid_input)]
    ColumnDuplicate { name: String },

    #[error(internal)]
    EmptyPredicate,

    #[error(label)]
    Primitives { source: PrimitivesError },

    #[error(internal)]
    UnmatchedLength { a: usize, b: usize },

    #[error(internal)]
    UnmatchedSchema { a: Vec<String>, b: Vec<String> },

    #[error(internal)]
    WrongDataType,

    #[error(internal)]
    MissingColumnArray,

    #[error(internal)]
    MissingTime,
    #[error(internal)]
    MissingGeo,
}

impl From<FeatureCollectionError> for Error {
    fn from(error: FeatureCollectionError) -> Self {
        Error::FeatureCollection { source: error }
    }
}

impl From<ArrowError> for FeatureCollectionError {
    fn from(source: ArrowError) -> Self {
        FeatureCollectionError::ArrowInternal { source }
    }
}

impl From<PrimitivesError> for FeatureCollectionError {
    fn from(source: PrimitivesError) -> Self {
        FeatureCollectionError::Primitives { source }
    }
}
