use geoengine_error::ClassifiedError;
use snafu::Snafu;

/// Errors of the conversion between a processing graph of the API and one of the engine.
///
/// Both directions are answered as invalid input, since a processing graph that cannot be
/// converted cannot be used through the API.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(
    context(suffix(false)),
    visibility(pub(crate)),
    module(conversion_error)
)]
#[classify(strict)]
pub enum ProcessingGraphConversionError {
    #[snafu(display("The spatial bounds of the processing graph are invalid"))]
    #[classify(invalid_input, caused_by)]
    InvalidSpatialBounds {
        source: geoengine_datatypes::error::Error,
    },

    #[snafu(display("The operator {operator} has no counterpart in the API"))]
    #[classify(invalid_input)]
    OperatorNotInApi { operator: &'static str },

    #[snafu(display(
        "The processing graph reads overview level {overview_level} of `{data}`, which the API cannot express"
    ))]
    #[classify(invalid_input)]
    OverviewLevelNotInApi {
        data: geoengine_datatypes::dataset::NamedData,
        overview_level: std::num::NonZeroU32,
    },

    #[snafu(display("The attribute selection of the operator {operator} is invalid"))]
    #[classify(invalid_input, caused_by)]
    InvalidAttributeSelection {
        operator: &'static str,
        source: crate::api::model::datatypes::NonEmptyUniqueVecError,
    },

    #[snafu(display("The {bound} bound {value} of the histogram is not a number"))]
    #[classify(invalid_input)]
    HistogramBoundIsNaN {
        bound: HistogramBound,
        value: f64,
        source: typed_floats::InvalidNumber,
    },
}

/// A bound of the value range of a histogram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramBound {
    Min,
    Max,
}

impl std::fmt::Display for HistogramBound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Min => f.write_str("min"),
            Self::Max => f.write_str("max"),
        }
    }
}
