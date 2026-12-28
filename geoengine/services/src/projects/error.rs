use geoengine_error::ErrorSource;
use geoengine_error::classified_error;

use super::{ProjectId, ProjectVersionId};
use crate::processing_graphs::processing_graph::{InvalidStoredProcessingGraph, ProcessingGraphId};
use geoengine_datatypes::dataset::LayerId;

#[classified_error]
pub enum ProjectDbError {
    #[error(not_found, "Project {project} does not exist")]
    ProjectNotFound { project: ProjectId },
    #[error(not_found, "Version {version} of project {project} does not exist")]
    ProjectVersionNotFound {
        project: ProjectId,
        version: ProjectVersionId,
    },
    #[error(invalid_input, "Updating project {project} failed")]
    ProjectUpdateFailed { project: ProjectId },
    #[error(not_found, "Layer {layer} is not part of project {project}")]
    UnknownLayer { project: ProjectId, layer: LayerId },
    #[error(
        invalid_input,
        "Layer {layer} appears more than once in project {project}"
    )]
    DuplicateLayer { project: ProjectId, layer: LayerId },
    #[error(invalid_input, "Layer id {layer} is not a valid UUID")]
    InvalidLayerId { layer: LayerId },
    #[error(not_found, "Processing graph {processing_graph} does not exist")]
    ProcessingGraphNotFound { processing_graph: ProcessingGraphId },
    #[error(
        internal,
        "The processing graph of a project layer is invalid: {source}"
    )]
    InvalidProcessingGraph { source: serde_json::Error },
    #[error(transparent)]
    InvalidStoredProcessingGraph {
        source: InvalidStoredProcessingGraph,
    },
    #[error(not_found, "Layer {layer} does not exist or is not accessible")]
    LayerNotFound { layer: LayerId },
    #[error(
        wrapping,
        recover(crate::permissions::PermissionDbError),
        fallback(permission_denied, internal_message),
        "Accessing project {project} failed: {source}"
    )]
    AccessFailed {
        project: ProjectId,
        source: Box<dyn ErrorSource>,
    },
    #[error(internal, "An unexpected database error occurred.")]
    Postgres { source: tokio_postgres::Error },
    #[error(with = crate::error::bb8_classification, "An unexpected database error occurred.")]
    Bb8 {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
}
