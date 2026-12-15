use geoengine_error::ClassifiedError;
use geoengine_expression::error::{ExpressionExecutionError, ExpressionParserError};
use snafu::Snafu;
use std::sync::Arc;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)), // disables default `Snafu` suffix
    module(raster))
]
#[allow(clippy::large_enum_variant)]
pub enum RasterExpressionError {
    #[snafu(display("Cannot parse expression"), context(false))]
    #[classify(label)]
    Parser { source: ExpressionParserError },

    #[snafu(display("Could not execute parsing task"), context(false))]
    #[classify(wrapping)]
    ParserTask {
        source: crate::util::SpawnedTaskError,
    },

    #[snafu(display("{}", source), context(false))]
    #[classify(wrapping)]
    Link { source: Arc<LinkExpressionError> },

    #[snafu(display("{}", source), context(false))]
    #[classify(wrapping)]
    Execution { source: ExpressionExecutionError },
}

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)), // disables default `Snafu` suffix
    module(vector))
]
pub enum VectorExpressionError {
    #[snafu(display("Input column `{name}` does not exist."))]
    #[classify(invalid_input)]
    InputColumnNotExisting { name: String },

    #[snafu(display("Input column `{name}` is not numeric."))]
    #[classify(invalid_input)]
    InputColumnNotNumeric { name: String },

    #[snafu(display("Found {found} columns, but only up to {max} are allowed."))]
    #[classify(invalid_input)]
    TooManyInputColumns { max: usize, found: usize },

    #[snafu(display("The column `{name}` contains special characters."))]
    #[classify(invalid_input)]
    ColumnNameContainsSpecialCharacters { name: String },

    #[snafu(display("Output column `{name}` already exists."))]
    #[classify(invalid_input)]
    OutputColumnCollision { name: String },

    #[snafu(display("Cannot create `DataCollection`."))]
    #[classify(internal)]
    CannotGenerateDataOutput,

    #[snafu(display("Cannot parse expression"), context(false))]
    #[classify(label)]
    Parsing { source: ExpressionParserError },

    #[snafu(display("Could not execute parsing task"), context(false))]
    #[classify(wrapping)]
    ParsingTask {
        source: crate::util::SpawnedTaskError,
    },

    #[snafu(display("{}", source), context(false))]
    #[classify(wrapping)]
    Link { source: Arc<LinkExpressionError> },

    #[snafu(display("Cannot call expression function"), context(false))]
    #[classify(wrapping)]
    Executing {
        source: geoengine_expression::error::ExpressionExecutionError,
    },

    #[snafu(display("Cannot add column {name}."))]
    #[classify(wrapping)]
    AddColumn {
        name: String,
        source: geoengine_datatypes::error::Error,
    },

    #[snafu(display("Could not replace geometries."))]
    #[classify(wrapping)]
    ReplaceGeometries {
        source: geoengine_datatypes::error::Error,
    },

    #[snafu(display("Cannot filter collection for empty output geometries."))]
    #[classify(wrapping)]
    FilterEmptyGeometries {
        source: geoengine_datatypes::error::Error,
    },
}

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub), context(suffix(false)))]
pub enum LinkExpressionError {
    #[snafu(display("Could not compile expression: {source}"), context(false))]
    #[classify(wrapping)]
    Compilation { source: ExpressionExecutionError },

    #[snafu(display("Could not execute compilation task"), context(false))]
    #[classify(wrapping)]
    Task {
        source: crate::util::SpawnedTaskError,
    },

    #[snafu(display("Could not wait for a free compilation slot"), context(false))]
    #[classify(internal)]
    CompilationSlot { source: tokio::sync::AcquireError },
}

/// This module only ensures that the error types are `Send` and `Sync`.
mod send_sync_ensurance {
    use super::*;

    #[allow(dead_code)]
    trait SendSyncEnsurance: Send + Sync {}

    impl SendSyncEnsurance for RasterExpressionError {}

    impl SendSyncEnsurance for VectorExpressionError {}

    impl SendSyncEnsurance for LinkExpressionError {}
}
