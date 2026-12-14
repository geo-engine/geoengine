use geoengine_error::ClassifiedError;
use geoengine_error::ErrorSource;
use snafu::prelude::*;

use super::{ProjectId, ProjectVersionId};
use crate::processing_graphs::processing_graph::ProcessingGraphId;
use geoengine_datatypes::dataset::LayerId;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(ProjectDbError)))]
pub enum ProjectDbError {
    #[snafu(display("Project {project} does not exist"))]
    #[classify(not_found)]
    ProjectNotFound { project: ProjectId },
    #[snafu(display("Version {version} of project {project} does not exist"))]
    #[classify(not_found)]
    ProjectVersionNotFound {
        project: ProjectId,
        version: ProjectVersionId,
    },
    #[snafu(display("Updating project {project} failed"))]
    #[classify(invalid_input)]
    ProjectUpdateFailed { project: ProjectId },
    #[snafu(display("Layer {layer} is not part of project {project}"))]
    #[classify(not_found)]
    UnknownLayer { project: ProjectId, layer: LayerId },
    #[snafu(display("Layer {layer} appears more than once in project {project}"))]
    #[classify(invalid_input)]
    DuplicateLayer { project: ProjectId, layer: LayerId },
    #[snafu(display("Layer id {layer} is not a valid UUID"))]
    #[classify(invalid_input)]
    InvalidLayerId { layer: LayerId },
    #[snafu(display("Processing graph {processing_graph} does not exist"))]
    #[classify(not_found)]
    ProcessingGraphNotFound { processing_graph: ProcessingGraphId },
    #[snafu(display("The processing graph of a project layer is invalid: {source}"))]
    #[classify(internal)]
    InvalidProcessingGraph { source: serde_json::Error },
    #[snafu(display("Layer {layer} does not exist or is not accessible"))]
    #[classify(not_found)]
    LayerNotFound { layer: LayerId },
    #[snafu(display("Accessing project {project} failed: {source}"))]
    #[classify(
        wrapping,
        recover(crate::permissions::PermissionDbError),
        fallback(permission_denied, internal_message)
    )]
    AccessFailed {
        project: ProjectId,
        source: Box<dyn ErrorSource>,
    },
    #[snafu(display("An unexpected database error occurred."))]
    #[classify(internal)]
    Postgres { source: tokio_postgres::Error },
    #[snafu(display("An unexpected database error occurred."))]
    #[classify(with = crate::error::bb8_classification)]
    Bb8 {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
}
