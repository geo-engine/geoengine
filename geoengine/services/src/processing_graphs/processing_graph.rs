use crate::error::Result;
use crate::identifier;
use crate::util::problem::InputRejection;
use geoengine_error::classified_error;
use geoengine_operators::engine::TypedOperator as OperatorsTypedOperator;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use uuid::Uuid;

identifier!(ProcessingGraphId);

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

/// A stored processing graph can no longer be deserialized, e.g. since it uses an operator, or a
/// parameter of an operator, that was removed since it was stored.
#[classified_error(strict)]
#[error(
    conflict,
    caused_by,
    "The stored processing graph {id} is not valid in this version of Geo Engine"
)]
pub struct InvalidStoredProcessingGraph {
    id: ProcessingGraphId,
    source: InputRejection,
}

impl ProcessingGraph {
    /// Deserializes the processing graph that is stored under `id`.
    pub fn from_stored(
        id: ProcessingGraphId,
        stored: serde_json::Value,
    ) -> Result<Self, InvalidStoredProcessingGraph> {
        serde_json::from_value(stored)
            .map_err(InputRejection::new)
            .context(InvalidStoredProcessingGraphContext { id })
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
