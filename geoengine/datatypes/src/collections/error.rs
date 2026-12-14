use arrow::error::ArrowError;
use snafu::prelude::*;

use crate::error::Error;
use crate::primitives::PrimitivesError;
use geoengine_error::ClassifiedError;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum FeatureCollectionError {
    #[snafu(display("Arrow internal error: {:?}", source))]
    #[classify(internal)]
    ArrowInternal { source: ArrowError },

    #[classify(invalid_input)]
    CannotAccessReservedColumn { name: String },

    #[classify(invalid_input)]
    ColumnDoesNotExist { name: String },

    #[classify(invalid_input)]
    ColumnAlreadyExists { name: String },

    #[classify(invalid_input)]
    ColumnDuplicate { name: String },

    #[classify(internal)]
    EmptyPredicate,

    #[classify(label)]
    Primitives { source: PrimitivesError },

    #[classify(internal)]
    UnmatchedLength { a: usize, b: usize },

    #[classify(internal)]
    UnmatchedSchema { a: Vec<String>, b: Vec<String> },

    #[classify(internal)]
    WrongDataType,

    #[classify(internal)]
    MissingColumnArray,

    #[classify(internal)]
    MissingTime,
    #[classify(internal)]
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
