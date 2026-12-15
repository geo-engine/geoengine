use arrow::error::ArrowError;
use snafu::prelude::*;

use crate::error::Error;
use crate::primitives::PrimitivesError;
use geoengine_error::ClassifiedError;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum FeatureCollectionError {
    #[snafu(display("Cannot assemble a feature collection from the columns {columns:?}"))]
    #[classify(internal)]
    CreateTable {
        columns: Vec<String>,
        source: ArrowError,
    },

    #[snafu(display("Cannot create the array of the column '{column}'"))]
    #[classify(internal)]
    CreateColumn { column: String, source: ArrowError },

    #[snafu(display("Cannot filter the column '{column}'"))]
    #[classify(internal)]
    FilterColumn { column: String, source: ArrowError },

    #[snafu(display("Cannot evaluate the range filter on the column '{column}'"))]
    #[classify(internal)]
    EvaluateRangeFilter { column: String, source: ArrowError },

    #[snafu(display("Cannot concatenate the column '{column}' of two feature collections"))]
    #[classify(internal)]
    ConcatenateColumn { column: String, source: ArrowError },

    #[snafu(display("Cannot sort the features by time"))]
    #[classify(internal)]
    SortByTime { source: ArrowError },

    #[snafu(display("Cannot read the table of a serialized feature collection"))]
    #[classify(internal)]
    DeserializeTable { source: ArrowError },

    #[snafu(display("Cannot create an Arrow record batch of the feature collection"))]
    #[classify(internal)]
    CreateRecordBatch { source: ArrowError },

    #[snafu(display("Cannot write the feature collection as an Arrow IPC file"))]
    #[classify(internal)]
    WriteIpcFile { source: ArrowError },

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

impl From<PrimitivesError> for FeatureCollectionError {
    fn from(source: PrimitivesError) -> Self {
        FeatureCollectionError::Primitives { source }
    }
}
