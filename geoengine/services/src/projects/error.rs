use geoengine_error::ClassifiedError;
use snafu::prelude::*;

use super::{LoadVersion, ProjectId, ProjectVersionId};
use crate::processing_graphs::processing_graph::ProcessingGraphId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::LayerId;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)), module(project_error))]
#[classify(strict)]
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
    #[snafu(display("The stored processing graph of a project layer is invalid"))]
    #[classify(internal)]
    InvalidProcessingGraph { source: serde_json::Error },
    #[snafu(display("Layer {layer} does not exist or is not accessible"))]
    #[classify(not_found)]
    LayerNotFound { layer: LayerId },
    #[snafu(display("Accessing project {project} failed"))]
    #[classify(wrapping)]
    AccessFailed {
        project: ProjectId,
        source: crate::permissions::PermissionDbError,
    },
    #[snafu(display("Cannot list the projects of user {user}"))]
    #[classify(wrapping)]
    ListProjects { user: UserId, source: DbError },
    #[snafu(display("Cannot create a project for user {user}"))]
    #[classify(wrapping)]
    CreateProject { user: UserId, source: DbError },
    #[snafu(display("Cannot update project {project}"))]
    #[classify(wrapping)]
    UpdateProject { project: ProjectId, source: DbError },
    #[snafu(display("Cannot delete project {project}"))]
    #[classify(wrapping)]
    DeleteProject { project: ProjectId, source: DbError },
    #[snafu(display("Cannot load {version} of project {project}"))]
    #[classify(wrapping)]
    LoadProjectVersion {
        project: ProjectId,
        version: LoadVersion,
        source: DbError,
    },
    #[snafu(display("Cannot load the project layer {layer}"))]
    #[classify(wrapping)]
    LoadProjectLayer { layer: LayerId, source: DbError },
    #[snafu(display("Cannot list the versions of project {project}"))]
    #[classify(wrapping)]
    ListProjectVersions { project: ProjectId, source: DbError },
}

impl DbDomainError for ProjectDbError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::postgres::{DbResult, DbResultExt};
    use geoengine_error::{ErrorKind, ErrorReport};

    #[test]
    fn it_names_the_db_action_that_failed() {
        let user = UserId::from_u128(123);
        let result: DbResult<(), ProjectDbError> =
            Err(bb8_postgres::bb8::RunError::TimedOut.into());

        let error = result
            .db_context(project_error::ListProjects { user })
            .expect_err("the pool should have timed out");

        assert_eq!(
            ErrorReport::new(&error).to_string(),
            indoc::indoc! {"
                Cannot list the projects of user 00000000-0000-0000-0000-00000000007b
                  1: Cannot get a connection from the database pool
                  2: Timed out in bb8"}
        );
        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_passes_errors_of_the_projects_unchanged_through_db_actions() {
        let project = ProjectId::from_u128(1);
        let result: DbResult<(), ProjectDbError> =
            Err(ProjectDbError::ProjectNotFound { project }.into());

        let error = result
            .db_context(project_error::DeleteProject { project })
            .expect_err("the project should not exist");

        assert!(matches!(error, ProjectDbError::ProjectNotFound { .. }));
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }
}
