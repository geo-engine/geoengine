use arrow::error::ArrowError;

use crate::error::Error;
use crate::primitives::PrimitivesError;
use geoengine_error::classified_error;

#[classified_error]
pub enum FeatureCollectionError {
    #[error(
        internal,
        "Cannot assemble a feature collection from the columns {columns:?}"
    )]
    CreateTable {
        columns: Vec<String>,
        source: ArrowError,
    },

    #[error(internal, "Cannot create the array of the column '{column}'")]
    CreateColumn { column: String, source: ArrowError },

    #[error(internal, "Cannot filter the column '{column}'")]
    FilterColumn { column: String, source: ArrowError },

    #[error(internal, "Cannot evaluate the range filter on the column '{column}'")]
    EvaluateRangeFilter { column: String, source: ArrowError },

    #[error(
        internal,
        "Cannot concatenate the column '{column}' of two feature collections"
    )]
    ConcatenateColumn { column: String, source: ArrowError },

    #[error(internal, "Cannot sort the features by time")]
    SortByTime { source: ArrowError },

    #[error(internal, "Cannot read the table of a serialized feature collection")]
    DeserializeTable { source: ArrowError },

    #[error(
        internal,
        "Cannot create an Arrow record batch of the feature collection"
    )]
    CreateRecordBatch { source: ArrowError },

    #[error(internal, "Cannot write the feature collection as an Arrow IPC file")]
    WriteIpcFile { source: ArrowError },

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

impl From<PrimitivesError> for FeatureCollectionError {
    fn from(source: PrimitivesError) -> Self {
        FeatureCollectionError::Primitives { source }
    }
}
