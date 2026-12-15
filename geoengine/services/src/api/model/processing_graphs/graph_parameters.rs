use crate::processing_graphs::bind::Bindings;
use crate::processing_graphs::processing_graph::{
    ParameterDeclaration as ServicesParameterDeclaration, ParameterType as ServicesParameterType,
    ParameterValue as ServicesParameterValue,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use utoipa::ToSchema;

/// A named parameter of a processing graph.
///
/// A request binds a value to the parameter by its `name`.
/// The value is written at every path in `targets`.
/// The value that stands at the targets in the graph is the default,
/// so the graph without bindings is the graph with all defaults bound.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProcessingGraphParameter {
    /// The name of the parameter, unique in the graph.
    /// It consists of letters, digits and underscores, so it is safe in a query string.
    #[schema(pattern = "^[A-Za-z0-9_]+$", example = "threshold")]
    pub name: String,
    /// The type of the value. It decides how a value from a query string is parsed.
    pub r#type: ProcessingGraphParameterType,
    /// JSON Pointers (RFC 6901) into the processing graph as the API serializes it,
    /// e.g. `/operator/params/expression`.
    /// The value is written at each of them, and all of them must hold the same default value.
    /// A parameter has at most 64 targets.
    #[schema(min_items = 1, max_items = 64, example = json!(["/operator/params/expression"]))]
    pub targets: Vec<String>,
    /// A short title for clients that render a control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// A description for clients that render a control.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// If `true`, a data query without a binding for this parameter fails.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[schema(default = false)]
    pub required: bool,
    /// The smallest allowed value of a `number` or `integer` parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum: Option<f64>,
    /// The largest allowed value of a `number` or `integer` parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maximum: Option<f64>,
    /// The allowed values. Each must be of the parameter's type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#enum: Option<Vec<ProcessingGraphParameterValue>>,
}

/// The type of a processing graph parameter.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum ProcessingGraphParameterType {
    Number,
    Integer,
    String,
    Boolean,
}

/// A scalar value of a processing graph parameter.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(untagged)]
pub enum ProcessingGraphParameterValue {
    Boolean(bool),
    #[schema(value_type = f64)]
    Number(serde_json::Number),
    String(String),
}

/// Values for the parameters of a processing graph, by parameter name, e.g. `{"threshold": 5}`.
///
/// A value is parsed by the declared type of its parameter; a string is converted, e.g. `"5"` for an integer.
/// A string value is at most 4096 bytes long.
/// A name that the graph does not declare is rejected. Unbound parameters keep their defaults.
#[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq, ToSchema)]
#[serde(transparent)]
#[schema(example = json!({"threshold": 5}))]
pub struct ProcessingGraphBindings(pub BTreeMap<String, ProcessingGraphParameterValue>);

impl From<ProcessingGraphBindings> for Bindings {
    fn from(value: ProcessingGraphBindings) -> Self {
        Bindings::from_json_object(
            value
                .0
                .into_iter()
                .map(|(name, value)| {
                    let value = match value {
                        ProcessingGraphParameterValue::Boolean(v) => serde_json::Value::Bool(v),
                        ProcessingGraphParameterValue::Number(v) => serde_json::Value::Number(v),
                        ProcessingGraphParameterValue::String(v) => serde_json::Value::String(v),
                    };
                    (name, value)
                })
                .collect(),
        )
    }
}

impl From<ProcessingGraphParameterType> for ServicesParameterType {
    fn from(value: ProcessingGraphParameterType) -> Self {
        match value {
            ProcessingGraphParameterType::Number => Self::Number,
            ProcessingGraphParameterType::Integer => Self::Integer,
            ProcessingGraphParameterType::String => Self::String,
            ProcessingGraphParameterType::Boolean => Self::Boolean,
        }
    }
}

impl From<ServicesParameterType> for ProcessingGraphParameterType {
    fn from(value: ServicesParameterType) -> Self {
        match value {
            ServicesParameterType::Number => Self::Number,
            ServicesParameterType::Integer => Self::Integer,
            ServicesParameterType::String => Self::String,
            ServicesParameterType::Boolean => Self::Boolean,
        }
    }
}

impl TryFrom<ProcessingGraphParameterValue> for ServicesParameterValue {
    type Error = anyhow::Error;

    fn try_from(value: ProcessingGraphParameterValue) -> Result<Self, Self::Error> {
        Ok(match value {
            ProcessingGraphParameterValue::Boolean(v) => Self::Boolean(v),
            ProcessingGraphParameterValue::Number(v) => {
                if let Some(i) = v.as_i64() {
                    Self::Integer(i)
                } else if let Some(f) = v.as_f64() {
                    Self::Number(f)
                } else {
                    anyhow::bail!("parameter value {v} is not a valid number");
                }
            }
            ProcessingGraphParameterValue::String(v) => Self::String(v),
        })
    }
}

impl TryFrom<ServicesParameterValue> for ProcessingGraphParameterValue {
    type Error = anyhow::Error;

    fn try_from(value: ServicesParameterValue) -> Result<Self, Self::Error> {
        Ok(match value {
            ServicesParameterValue::Boolean(v) => Self::Boolean(v),
            ServicesParameterValue::Integer(v) => Self::Number(v.into()),
            ServicesParameterValue::Number(v) => Self::Number(
                serde_json::Number::from_f64(v)
                    .ok_or_else(|| anyhow::anyhow!("parameter value {v} is not a finite number"))?,
            ),
            ServicesParameterValue::String(v) => Self::String(v),
        })
    }
}

impl TryFrom<ProcessingGraphParameter> for ServicesParameterDeclaration {
    type Error = anyhow::Error;

    fn try_from(value: ProcessingGraphParameter) -> Result<Self, Self::Error> {
        let r#type: ServicesParameterType = value.r#type.into();
        Ok(Self {
            name: value.name,
            r#type,
            targets: value.targets,
            title: value.title,
            description: value.description,
            required: value.required,
            minimum: value.minimum,
            maximum: value.maximum,
            r#enum: value
                .r#enum
                .map(|values| {
                    values
                        .into_iter()
                        .map(|v| {
                            ServicesParameterValue::try_from(v).map(|v| v.normalized_for(r#type))
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?,
        })
    }
}

impl TryFrom<&ServicesParameterDeclaration> for ProcessingGraphParameter {
    type Error = anyhow::Error;

    fn try_from(value: &ServicesParameterDeclaration) -> Result<Self, Self::Error> {
        Ok(Self {
            name: value.name.clone(),
            r#type: value.r#type.into(),
            targets: value.targets.clone(),
            title: value.title.clone(),
            description: value.description.clone(),
            required: value.required,
            minimum: value.minimum,
            maximum: value.maximum,
            r#enum: value
                .r#enum
                .as_ref()
                .map(|values| {
                    values
                        .iter()
                        .cloned()
                        .map(TryInto::try_into)
                        .collect::<Result<Vec<_>, _>>()
                })
                .transpose()?,
        })
    }
}

/// Converts API parameter declarations into services parameter declarations.
pub(crate) fn parameters_from_api(
    parameters: Vec<ProcessingGraphParameter>,
) -> anyhow::Result<Vec<ServicesParameterDeclaration>> {
    parameters.into_iter().map(TryInto::try_into).collect()
}

/// Converts services parameter declarations into API parameter declarations.
///
/// # Errors
/// Fails if a value is no finite number.
pub fn parameters_to_api(
    parameters: &[ServicesParameterDeclaration],
) -> anyhow::Result<Vec<ProcessingGraphParameter>> {
    parameters.iter().map(TryInto::try_into).collect()
}
