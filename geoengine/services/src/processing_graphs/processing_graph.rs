use crate::identifier;
use geoengine_operators::engine::TypedOperator as OperatorsTypedOperator;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

identifier!(ProcessingGraphId);

impl ProcessingGraphId {
    #[allow(clippy::missing_panics_doc)]
    pub fn from_hash(processing_graph: &ProcessingGraph) -> Self {
        Self(Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            serde_json::to_string(processing_graph)
                .expect("It is always possible to create a processing graph id from a processing graph.")
                .as_bytes(),
        ))
    }
}

/// A processing graph: a root operator and the parameters that a request can bind.
///
/// The `parameters` are left out of the serialization when they are empty,
/// so a graph without parameters has the same JSON and id as before parameters existed.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessingGraph {
    #[serde(flatten)]
    pub operator: OperatorsTypedOperator,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameters: Vec<ParameterDeclaration>,
}

impl ProcessingGraph {
    /// Creates a processing graph without parameters.
    pub fn new(operator: OperatorsTypedOperator) -> Self {
        Self {
            operator,
            parameters: Vec::new(),
        }
    }
}

impl From<OperatorsTypedOperator> for ProcessingGraph {
    fn from(operator: OperatorsTypedOperator) -> Self {
        Self::new(operator)
    }
}

impl PartialEq for ProcessingGraph {
    fn eq(&self, other: &Self) -> bool {
        match (serde_json::to_string(self), serde_json::to_string(other)) {
            (Ok(a), Ok(b)) => a == b,
            _ => false,
        }
    }
}

/// A named parameter of a processing graph.
///
/// A request binds a value to the parameter by its `name`.
/// The value is written at every `targets` path of the graph.
/// The value that stands at the targets in the graph is the default.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParameterDeclaration {
    /// The name, unique in the graph and made of letters, digits and underscores.
    pub name: String,
    /// The type of the value.
    pub r#type: ParameterType,
    /// JSON Pointers (RFC 6901) into the API form of the graph, e.g. `/operator/params/expression`.
    pub targets: Vec<String>,
    /// A short title for clients that render a control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// A description for clients that render a control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// If `true`, a full binding fails without a value for this parameter.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
    /// The smallest allowed value of a `number` or `integer` parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    /// The largest allowed value of a `number` or `integer` parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    /// The allowed values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#enum: Option<Vec<ParameterValue>>,
}

/// The type of a parameter value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ParameterType {
    Number,
    Integer,
    String,
    Boolean,
}

impl ParameterType {
    /// The name of the type as it appears in JSON.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Number => "number",
            Self::Integer => "integer",
            Self::String => "string",
            Self::Boolean => "boolean",
        }
    }

    /// The name of the type with its indefinite article, e.g. `an integer`.
    pub fn with_article(self) -> &'static str {
        match self {
            Self::Number => "a number",
            Self::Integer => "an integer",
            Self::String => "a string",
            Self::Boolean => "a boolean",
        }
    }
}

impl std::fmt::Display for ParameterType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A scalar parameter value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ParameterValue {
    Boolean(bool),
    Integer(i64),
    Number(f64),
    String(String),
}

impl ParameterValue {
    /// The largest magnitude below which every whole `f64` is exactly an integer (2^53).
    pub const MAX_SAFE_INTEGER_F64: f64 = 9_007_199_254_740_992.0;

    /// Returns the whole number `v` as an integer if it is exactly representable, i.e. |v| < 2^53.
    #[allow(clippy::cast_possible_truncation)] // only whole numbers below 2^53 are converted
    pub fn whole_number_as_integer(v: f64) -> Option<i64> {
        (v.fract() == 0.0 && v.abs() < Self::MAX_SAFE_INTEGER_F64).then_some(v as i64)
    }

    /// Normalizes the value for a parameter of type `parameter_type`:
    /// a whole number (e.g. `1.0`, which clients that only know floats send) becomes an integer
    /// for an `integer` parameter, by the same rule as a bound value.
    #[must_use]
    pub fn normalized_for(self, parameter_type: ParameterType) -> Self {
        match (parameter_type, self) {
            (ParameterType::Integer, Self::Number(v)) => {
                Self::whole_number_as_integer(v).map_or(Self::Number(v), Self::Integer)
            }
            (_, value) => value,
        }
    }
}

impl std::fmt::Display for ParameterValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Boolean(v) => write!(f, "{v}"),
            Self::Integer(v) => write!(f, "{v}"),
            Self::Number(v) => write!(f, "{v}"),
            Self::String(v) => write!(f, "{v:?}"),
        }
    }
}
