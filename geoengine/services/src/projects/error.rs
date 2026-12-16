use geoengine_error::classified_error;

use super::{LoadVersion, ProjectId, ProjectVersionId};
use crate::processing_graphs::processing_graph::ProcessingGraphId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::LayerId;

#[classified_error(module = project_error, strict)]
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
    #[error(internal, "The stored processing graph of a project layer is invalid")]
    InvalidProcessingGraph { source: serde_json::Error },
    #[error(not_found, "Layer {layer} does not exist or is not accessible")]
    LayerNotFound { layer: LayerId },
    #[error(wrapping, "Accessing project {project} failed")]
    AccessFailed {
        project: ProjectId,
        source: crate::permissions::PermissionDbError,
    },
    #[error(wrapping, "Cannot list the projects of user {user}")]
    ListProjects { user: UserId, source: DbError },
    #[error(wrapping, "Cannot create a project for user {user}")]
    CreateProject { user: UserId, source: DbError },
    #[error(wrapping, "Cannot update project {project}")]
    UpdateProject { project: ProjectId, source: DbError },
    #[error(wrapping, "Cannot delete project {project}")]
    DeleteProject { project: ProjectId, source: DbError },
    #[error(wrapping, "Cannot load {version} of project {project}")]
    LoadProjectVersion {
        project: ProjectId,
        version: LoadVersion,
        source: DbError,
    },
    #[error(wrapping, "Cannot load the project layer {layer}")]
    LoadProjectLayer { layer: LayerId, source: DbError },
    #[error(wrapping, "Cannot list the versions of project {project}")]
    ListProjectVersions { project: ProjectId, source: DbError },
}

impl DbDomainError for ProjectDbError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::postgres::{DbResult, DbResultExt};
    use geoengine_error::ClassifiedError;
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
