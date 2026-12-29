use geoengine_error::classified_error;
use geoengine_expression::error::{ExpressionExecutionError, ExpressionParserError};
use std::sync::Arc;

#[classified_error(module = raster)]
pub enum RasterExpressionError {
    #[error(label, no_context, "Cannot parse expression")]
    Parser { source: ExpressionParserError },

    #[error(wrapping, no_context, "Could not execute parsing task")]
    ParserTask {
        source: crate::util::SpawnedTaskError,
    },

    #[error(wrapping, no_context, "{}", source)]
    Link { source: Arc<LinkExpressionError> },

    #[error(wrapping, no_context, "{}", source)]
    Execution { source: ExpressionExecutionError },
}

#[classified_error(module = vector)]
pub enum VectorExpressionError {
    #[error(invalid_input, "Input column `{name}` does not exist.")]
    InputColumnNotExisting { name: String },

    #[error(invalid_input, "Input column `{name}` is not numeric.")]
    InputColumnNotNumeric { name: String },

    #[error(
        invalid_input,
        "Found {found} columns, but only up to {max} are allowed."
    )]
    TooManyInputColumns { max: usize, found: usize },

    #[error(invalid_input, "The column `{name}` contains special characters.")]
    ColumnNameContainsSpecialCharacters { name: String },

    #[error(invalid_input, "Output column `{name}` already exists.")]
    OutputColumnCollision { name: String },

    #[error(internal, "Cannot create `DataCollection`.")]
    CannotGenerateDataOutput,

    #[error(label, no_context, "Cannot parse expression")]
    Parsing { source: ExpressionParserError },

    #[error(wrapping, no_context, "Could not execute parsing task")]
    ParsingTask {
        source: crate::util::SpawnedTaskError,
    },

    #[error(wrapping, no_context, "{}", source)]
    Link { source: Arc<LinkExpressionError> },

    #[error(wrapping, no_context, "Cannot call expression function")]
    Executing {
        source: geoengine_expression::error::ExpressionExecutionError,
    },

    #[error(wrapping, "Cannot add column {name}.")]
    AddColumn {
        name: String,
        source: geoengine_datatypes::error::Error,
    },

    #[error(wrapping, "Could not replace geometries.")]
    ReplaceGeometries {
        source: geoengine_datatypes::error::Error,
    },

    #[error(wrapping, "Cannot filter collection for empty output geometries.")]
    FilterEmptyGeometries {
        source: geoengine_datatypes::error::Error,
    },
}

#[classified_error(visibility = pub)]
pub enum LinkExpressionError {
    #[error(wrapping, no_context, "Could not compile expression: {source}")]
    Compilation { source: ExpressionExecutionError },

    #[error(wrapping, no_context, "Could not execute compilation task")]
    Task {
        source: crate::util::SpawnedTaskError,
    },

    #[error(internal, no_context, "Could not wait for a free compilation slot")]
    CompilationSlot { source: tokio::sync::AcquireError },
}

/// This module only ensures that the error types are `Send` and `Sync`.
mod send_sync_ensurance {
    use super::*;

    #[expect(dead_code, reason = "only checks the bounds at compile time")]
    trait SendSyncEnsurance: Send + Sync {}

    impl SendSyncEnsurance for RasterExpressionError {}

    impl SendSyncEnsurance for VectorExpressionError {}

    impl SendSyncEnsurance for LinkExpressionError {}
}
