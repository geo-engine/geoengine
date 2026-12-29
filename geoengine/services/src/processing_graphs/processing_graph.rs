use crate::error::Result;
use crate::identifier;
use geoengine_error::classified_error;
use geoengine_operators::engine::TypedOperator as OperatorsTypedOperator;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use uuid::Uuid;

identifier!(ProcessingGraphId);

/// Errors while a processing graph is converted to or from the JSON that the database stores.
#[classified_error(module = processing_graph_json_error, strict)]
pub enum ProcessingGraphJsonError {
    #[error(internal, "Cannot serialize the processing graph to JSON")]
    SerializeProcessingGraph { source: serde_json::Error },

    #[error(
        internal,
        "Cannot deserialize the stored processing graph {id} from JSON"
    )]
    DeserializeProcessingGraph {
        id: ProcessingGraphId,
        source: serde_json::Error,
    },
}

impl crate::util::postgres::DbDomainError for ProcessingGraphJsonError {}

impl ProcessingGraphId {
    #[expect(
        clippy::missing_panics_doc,
        reason = "every processing graph can be serialized"
    )]
    pub fn from_hash(processing_graph: &ProcessingGraph) -> Self {
        Self(Uuid::new_v5(
            &Uuid::NAMESPACE_OID,
            serde_json::to_string(processing_graph)
                .expect("It is always possible to create a processing graph id from a processing graph.")
                .as_bytes(),
        ))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProcessingGraph {
    #[serde(flatten)]
    pub operator: OperatorsTypedOperator,
}

impl ProcessingGraph {
    /// The processing graph as JSON, as the database stores it.
    ///
    /// # Errors
    /// Returns an error if the processing graph cannot be serialized.
    pub fn to_db_json(&self) -> Result<serde_json::Value, ProcessingGraphJsonError> {
        serde_json::to_value(self).context(processing_graph_json_error::SerializeProcessingGraph)
    }

    /// The processing graph `id` from `json`, as the database stores it.
    ///
    /// # Errors
    /// Returns an error if `json` is not a processing graph.
    pub fn from_db_json(
        id: ProcessingGraphId,
        json: serde_json::Value,
    ) -> Result<Self, ProcessingGraphJsonError> {
        serde_json::from_value(json)
            .context(processing_graph_json_error::DeserializeProcessingGraph { id })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::Identifier;

    #[test]
    fn it_names_the_processing_graph_that_cannot_be_deserialized() {
        let id = ProcessingGraphId::new();

        let error = ProcessingGraph::from_db_json(id, serde_json::json!({"type": "NoOperator"}))
            .expect_err("the JSON should not be a processing graph");

        assert_eq!(
            error.to_string(),
            format!("Cannot deserialize the stored processing graph {id} from JSON")
        );
    }
}
