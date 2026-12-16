use geoengine_error::classified_error;

/// Errors of the conversion between a processing graph of the API and one of the engine.
///
/// Both directions are answered as invalid input, since a processing graph that cannot be
/// converted cannot be used through the API.
#[classified_error(module = conversion_error, strict)]
pub enum ProcessingGraphConversionError {
    #[error(
        invalid_input,
        caused_by,
        "The spatial bounds of the processing graph are invalid"
    )]
    InvalidSpatialBounds {
        source: geoengine_datatypes::error::Error,
    },

    #[error(invalid_input, "The operator {operator} has no counterpart in the API")]
    OperatorNotInApi { operator: &'static str },

    #[error(
        invalid_input,
        "The processing graph reads overview level {overview_level} of `{data}`, which the API cannot express"
    )]
    OverviewLevelNotInApi {
        data: geoengine_datatypes::dataset::NamedData,
        overview_level: std::num::NonZeroU32,
    },

    #[error(
        invalid_input,
        caused_by,
        "The attribute selection of the operator {operator} is invalid"
    )]
    InvalidAttributeSelection {
        operator: &'static str,
        source: crate::api::model::datatypes::NonEmptyUniqueVecError,
    },

    #[error(
        invalid_input,
        "The {bound} bound {value} of the histogram is not a number"
    )]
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
