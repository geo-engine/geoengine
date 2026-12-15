//! Binding values to a processing graph.
//!
//! [`bind`] sets named values in a processing graph, like the bound values of an SQL statement.
//! The result is an ordinary processing graph with its own id, so nothing that takes a processing
//! graph or its id needs to know about bindings.
//!
//! The operators are boxed trait objects that only offer a read-only traversal
//! ([`geoengine_operators::engine::OperatorData`]), so the graph is bound on its JSON: every
//! operator is a JSON object with a `type` tag, wherever it is nested (under raster, vector and
//! plot operators alike). The bound JSON is deserialized again, which validates it and normalizes
//! it the same way as any other graph, e.g., an item filter that filters nothing is dropped.

use crate::processing_graphs::processing_graph::ProcessingGraph;
use geoengine_datatypes::dataset::NamedData;
use geoengine_operators::source::Percent;
use serde_json::{Map, Value};
use snafu::{ResultExt, Snafu, ensure};
use std::collections::HashSet;

/// The binding that sets the maximum cloud cover of the item filter of `MultiBandGdalSource`s.
pub const MAX_CLOUD_COVER: &str = "maxCloudCover";

/// A value to set in a processing graph, and the data of the sources it is set on.
#[derive(Debug, Clone, PartialEq)]
pub struct Binding {
    /// The name of the binding, e.g., [`MAX_CLOUD_COVER`].
    pub name: String,
    /// The value, whose type depends on the binding.
    pub value: Value,
    /// The data of the sources that take the value. Each of them must be in the graph.
    pub data: Vec<NamedData>,
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum BindError {
    #[snafu(display("Unknown binding `{name}`"))]
    UnknownBinding { name: String },

    #[snafu(display("Invalid value for the binding `{name}`: {source}"))]
    InvalidBindingValue {
        name: String,
        source: serde_json::Error,
    },

    #[snafu(display(
        "The binding `{name}` names data that no source of the processing graph reads: {}",
        data.iter().map(|d| format!("`{d}`")).collect::<Vec<_>>().join(", ")
    ))]
    BoundDataNotInGraph { name: String, data: Vec<NamedData> },

    #[snafu(display("The layer does not declare the parameter `{name}`"))]
    UndeclaredParameter { name: String },

    #[snafu(display(
        "The declaration `{key}` of the layer is invalid, it must be a non-empty JSON array of data names: {reason}"
    ))]
    InvalidParameterDeclaration { key: String, reason: String },

    #[snafu(display("Unable to bind the processing graph: {source}"))]
    BindingGraphJson { source: serde_json::Error },
}

impl BindError {
    /// Whether the client caused the error (e.g. by an undeclared parameter or an invalid value)
    /// and not the definition of the layer.
    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::UnknownBinding { .. }
                | Self::InvalidBindingValue { .. }
                | Self::UndeclaredParameter { .. }
        )
    }
}

/// Sets the values of `bindings` in `graph`.
///
/// - [`MAX_CLOUD_COVER`] (a [`Percent`]) sets `params.itemFilter.maxCloudCover` of every
///   `MultiBandGdalSource` whose `data` is one of the binding's data and leaves all other sources
///   alone. It replaces a cloud cover filter that the graph already has. 100 means no cloud cover
///   filter, so for a graph without one it gives the unbound graph.
///
/// Without bindings, the graph is returned unchanged.
///
/// # Errors
///
/// If a binding is unknown, its value is invalid, or one of its data is not read by any source
/// it binds.
pub fn bind(graph: ProcessingGraph, bindings: &[Binding]) -> Result<ProcessingGraph, BindError> {
    if bindings.is_empty() {
        return Ok(graph);
    }

    let mut json = serde_json::to_value(&graph).context(BindingGraphJsonSnafu)?;

    for binding in bindings {
        match binding.name.as_str() {
            MAX_CLOUD_COVER => bind_max_cloud_cover(&mut json, binding)?,
            name => return UnknownBindingSnafu { name }.fail(),
        }
    }

    // deserializing normalizes the graph, e.g., an item filter of 100 % is no item filter
    serde_json::from_value(json).context(BindingGraphJsonSnafu)
}

fn bind_max_cloud_cover(json: &mut Value, binding: &Binding) -> Result<(), BindError> {
    let max_cloud_cover: Percent =
        serde_json::from_value(binding.value.clone()).context(InvalidBindingValueSnafu {
            name: &binding.name,
        })?;

    let mut bound = HashSet::new();

    for_each_operator(json, &mut |operator| {
        if operator.get("type").and_then(Value::as_str) != Some("MultiBandGdalSource") {
            return;
        }
        let Some(params) = operator.get_mut("params").and_then(Value::as_object_mut) else {
            return;
        };
        let Some(data) = params
            .get("data")
            .and_then(|data| serde_json::from_value::<NamedData>(data.clone()).ok())
        else {
            return;
        };
        if !binding.data.contains(&data) {
            return;
        }
        bound.insert(data);

        let item_filter = params
            .entry("itemFilter")
            .or_insert_with(|| Value::Object(Map::new()));
        if !item_filter.is_object() {
            *item_filter = Value::Object(Map::new());
        }
        if let Value::Object(item_filter) = item_filter {
            item_filter.insert(
                "maxCloudCover".to_string(),
                serde_json::json!(max_cloud_cover.value()),
            );
        }
    });

    let unbound: Vec<NamedData> = binding
        .data
        .iter()
        .filter(|data| !bound.contains(*data))
        .cloned()
        .collect();
    ensure!(
        unbound.is_empty(),
        BoundDataNotInGraphSnafu {
            name: &binding.name,
            data: unbound,
        }
    );

    Ok(())
}

/// Calls `f` on every JSON object with a `type` tag in `json`, i.e., on every operator, however
/// deeply it is nested.
fn for_each_operator(json: &mut Value, f: &mut impl FnMut(&mut Map<String, Value>)) {
    match json {
        Value::Object(object) => {
            if object.contains_key("type") {
                f(object);
            }
            for value in object.values_mut() {
                for_each_operator(value, f);
            }
        }
        Value::Array(values) => {
            for value in values {
                for_each_operator(value, f);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processing_graphs::processing_graph::ProcessingGraphId;
    use serde_json::json;

    const OPTICAL: &str = "_:5a0a3b8c-0000-4000-8000-000000000001:`dataset/epsg32632_u16_10`";
    const RADAR: &str = "_:5a0a3b8c-0000-4000-8000-000000000001:`radar/epsg32632_f32_10`";

    fn named(data: &str) -> NamedData {
        serde_json::from_value(json!(data)).unwrap()
    }

    fn source(data: &str) -> Value {
        json!({
            "type": "MultiBandGdalSource",
            "params": { "data": data }
        })
    }

    /// An optical and a radar source, stacked, below a plot
    fn graph() -> ProcessingGraph {
        serde_json::from_value(json!({
            "type": "Plot",
            "operator": {
                "type": "Statistics",
                "params": { "columnNames": ["optical", "radar"] },
                "sources": {
                    "source": {
                        "type": "RasterStacker",
                        "params": {
                            "renameBands": { "type": "rename", "values": ["optical", "radar"] }
                        },
                        "sources": {
                            "rasters": [source(OPTICAL), source(RADAR)]
                        }
                    }
                }
            }
        }))
        .unwrap()
    }

    fn max_cloud_cover(value: Value, data: &[&str]) -> Binding {
        Binding {
            name: MAX_CLOUD_COVER.to_string(),
            value,
            data: data.iter().map(|d| named(d)).collect(),
        }
    }

    fn item_filters(graph: &ProcessingGraph) -> Vec<(String, Option<Value>)> {
        let mut json = serde_json::to_value(graph).unwrap();
        let mut filters = vec![];
        for_each_operator(&mut json, &mut |operator| {
            if operator["type"] == "MultiBandGdalSource" {
                filters.push((
                    operator["params"]["data"].as_str().unwrap().to_string(),
                    operator["params"].get("itemFilter").cloned(),
                ));
            }
        });
        filters
    }

    #[test]
    fn it_binds_only_the_declared_sources() {
        let bound = bind(graph(), &[max_cloud_cover(json!(20.5), &[OPTICAL])]).unwrap();

        assert_eq!(
            item_filters(&bound),
            vec![
                (OPTICAL.to_string(), Some(json!({ "maxCloudCover": 20.5 }))),
                (RADAR.to_string(), None),
            ]
        );

        let both = bind(graph(), &[max_cloud_cover(json!(20), &[OPTICAL, RADAR])]).unwrap();
        assert_eq!(
            item_filters(&both),
            vec![
                (OPTICAL.to_string(), Some(json!({ "maxCloudCover": 20.0 }))),
                (RADAR.to_string(), Some(json!({ "maxCloudCover": 20.0 }))),
            ]
        );
    }

    #[test]
    fn it_gives_the_unbound_graph_for_no_bindings_and_100_percent() {
        let unbound = ProcessingGraphId::from_hash(&graph());

        assert_eq!(
            ProcessingGraphId::from_hash(&bind(graph(), &[]).unwrap()),
            unbound
        );
        assert_eq!(
            ProcessingGraphId::from_hash(
                &bind(graph(), &[max_cloud_cover(json!(100), &[OPTICAL])]).unwrap()
            ),
            unbound
        );
    }

    #[test]
    fn it_gives_the_same_id_for_the_same_value_and_different_ids_for_different_values() {
        let id = |value: Value| {
            ProcessingGraphId::from_hash(
                &bind(graph(), &[max_cloud_cover(value, &[OPTICAL])]).unwrap(),
            )
        };

        assert_eq!(id(json!(20)), id(json!(20.0)));
        assert_ne!(id(json!(20)), id(json!(30)));
        assert_ne!(id(json!(20)), ProcessingGraphId::from_hash(&graph()));
    }

    #[test]
    fn it_replaces_an_existing_item_filter() {
        let bound = bind(graph(), &[max_cloud_cover(json!(20), &[OPTICAL])]).unwrap();
        let rebound = bind(bound, &[max_cloud_cover(json!(40), &[OPTICAL])]).unwrap();

        assert_eq!(
            item_filters(&rebound)[0],
            (OPTICAL.to_string(), Some(json!({ "maxCloudCover": 40.0 })))
        );

        let unbound = bind(rebound, &[max_cloud_cover(json!(100), &[OPTICAL])]).unwrap();
        assert_eq!(
            ProcessingGraphId::from_hash(&unbound),
            ProcessingGraphId::from_hash(&graph())
        );
    }

    #[test]
    fn it_fails_for_data_that_is_not_in_the_graph() {
        let other = "_:5a0a3b8c-0000-4000-8000-000000000001:`dataset/other`";
        let error = bind(graph(), &[max_cloud_cover(json!(20), &[OPTICAL, other])]).unwrap_err();

        assert!(
            matches!(&error, BindError::BoundDataNotInGraph { data, .. } if data == &vec![named(other)]),
            "{error}"
        );
        assert!(!error.is_client_error());
    }

    #[test]
    fn it_fails_for_unknown_bindings_and_invalid_values() {
        let error = bind(
            graph(),
            &[Binding {
                name: "maxSnowCover".to_string(),
                value: json!(20),
                data: vec![named(OPTICAL)],
            }],
        )
        .unwrap_err();
        assert!(matches!(error, BindError::UnknownBinding { .. }), "{error}");

        for value in [json!(101), json!(-1), json!("20"), json!(null)] {
            let error = bind(graph(), &[max_cloud_cover(value.clone(), &[OPTICAL])]).unwrap_err();
            assert!(
                matches!(error, BindError::InvalidBindingValue { .. }),
                "{value}: {error}"
            );
        }
    }
}
