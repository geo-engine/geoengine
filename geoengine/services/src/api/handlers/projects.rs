use crate::api::model::projects::{Project, UpdateProject};
use crate::api::model::responses::IdResponse;
use crate::contexts::{ApplicationContext, SessionContext};
use crate::error::Result;
use crate::projects::error::ProjectDbError;
use crate::projects::{
    CreateProject, LoadVersion, ProjectDb, ProjectId, ProjectListOptions, ProjectListing,
    ProjectVersion, ProjectVersionId,
};
use crate::util::extractors::{Path, ValidatedJson, ValidatedQuery};
use crate::util::route_filter::RouteFilter;
use crate::util::server::AppState;
use crate::util::server::routes;
use axum::extract::{FromRequestParts, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use geoengine_error::ErrorReport;
use geoengine_error::classified_error;
use snafu::ResultExt;
use std::fmt;
use strum::IntoStaticStr;
use utoipa_axum::router::OpenApiRouter;

pub(crate) fn init_project_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(
        OpenApiRouter::new(),
        filter,
        list_projects_handler,
        create_project_handler,
        load_project_latest_handler,
        update_project_handler,
        delete_project_handler,
        project_versions_handler,
        load_project_version_handler,
    )
}

#[classified_error(module = error, debug = false)]
#[derive(IntoStaticStr)]
pub enum ProjectHandlerError {
    #[error(wrapping, "Could not create project: {source}")]
    CreateProject { source: ProjectDbError },
    #[error(wrapping, "Could not list projects: {source}")]
    ListProjects { source: ProjectDbError },
    #[error(wrapping, "Could not update project: {source}")]
    UpdateProject { source: ProjectDbError },
    #[error(wrapping, "Could not delete project: {source}")]
    DeleteProject { source: ProjectDbError },
    #[error(wrapping, "Could not load project version: {source}")]
    LoadProjectVersion { source: ProjectDbError },
    #[error(wrapping, "Could not load latest project version: {source}")]
    LoadLatestProjectVersion { source: ProjectDbError },
    #[error(wrapping, "Could not list project versions: {source}")]
    ListProjectVersions { source: ProjectDbError },
}

impl ProjectHandlerError {
    pub fn source(&self) -> &ProjectDbError {
        match self {
            ProjectHandlerError::CreateProject { source }
            | ProjectHandlerError::ListProjects { source }
            | ProjectHandlerError::UpdateProject { source }
            | ProjectHandlerError::DeleteProject { source }
            | ProjectHandlerError::LoadProjectVersion { source }
            | ProjectHandlerError::LoadLatestProjectVersion { source }
            | ProjectHandlerError::ListProjectVersions { source } => source,
        }
    }
}

crate::util::problem::problem_response_error!(ProjectHandlerError);

impl fmt::Debug for ProjectHandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

/// Create a new project for the user.
#[utoipa::path(
    tag = "Projects",
    post,
    path = "/project",
    request_body = CreateProject,
    responses(
        (status = 200, response = IdResponse::<ProjectId>)
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn create_project_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(create): ValidatedJson<CreateProject>,
) -> Result<axum::Json<IdResponse<ProjectId>>, ProjectHandlerError> {
    let id = app_ctx
        .session_context(session)
        .db()
        .create_project(create)
        .await
        .context(error::CreateProject)?;
    Ok(axum::Json(IdResponse::from(id)))
}

/// List all projects accessible to the user that match the selected criteria.
#[utoipa::path(
    tag = "Projects",
    get,
    path = "/projects",
    responses(
        (status = 200, description = "List of projects the user can access", body = [ProjectListing],
            example = json!([
                {
                    "id": "df4ad02e-0d61-4e29-90eb-dc1259c1f5b9",
                    "name": "Test",
                    "description": "Foo",
                    "layerNames": [],
                    "plotNames": [],
                    "changed": "2021-04-26T14:03:51.984537900Z"
                }
            ])
        )
    ),
    params(ProjectListOptions),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn list_projects_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedQuery(options): ValidatedQuery<ProjectListOptions>,
) -> Result<axum::Json<Vec<ProjectListing>>, ProjectHandlerError> {
    let listing = app_ctx
        .session_context(session)
        .db()
        .list_projects(options)
        .await
        .context(error::ListProjects)?;
    Ok(axum::Json(listing))
}

/// Updates a project.
/// This will create a new version.
#[utoipa::path(
    tag = "Projects",
    patch,
    path = "/project/{project}",
    request_body = UpdateProject,
    responses(
        (status = 200, description = "The updated project", body = Project)
    ),
    params(
        ("project" = ProjectId, description = "Project id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn update_project_handler<C: ApplicationContext>(
    Path(project): Path<ProjectId>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(update): ValidatedJson<UpdateProject>,
) -> Result<impl IntoResponse, ProjectHandlerError> {
    let mut update: crate::projects::UpdateProject = update.into();
    update.id = project; // TODO: avoid passing project id in path AND body
    let project = app_ctx
        .session_context(session)
        .db()
        .update_project(update)
        .await
        .context(error::UpdateProject)?;
    Ok(axum::Json(Project::from(project)))
}

/// Deletes a project.
#[utoipa::path(
    tag = "Projects",
    delete,
    path = "/project/{project}",
    responses(
        (status = 200, description = "OK")
    ),
    params(
        ("project" = ProjectId, description = "Project id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn delete_project_handler<C: ApplicationContext>(
    Path(project): Path<ProjectId>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<StatusCode, ProjectHandlerError> {
    app_ctx
        .session_context(session)
        .db()
        .delete_project(project)
        .await
        .context(error::DeleteProject)?;
    Ok(StatusCode::OK)
}

/// Retrieves details about the given version of a project.
#[utoipa::path(
    tag = "Projects",
    get,
    path = "/project/{project}/{version}",
    responses(
        (status = 200, description = "Project loaded from database", body = Project,
            example = json!({
                "id": "df4ad02e-0d61-4e29-90eb-dc1259c1f5b9",
                "version": {
                    "id": "8f4b8683-f92c-4129-a16f-818aeeee484e",
                    "changed": "2021-04-26T14:05:39.677390600Z",
                    "author": "5b4466d2-8bab-4ed8-a182-722af3c80958"
                },
                "name": "Test",
                "description": "Foo",
                "layers": [],
                "plots": [],
                "bounds": {
                    "spatialReference": "EPSG:4326",
                    "boundingBox": {
                        "lowerLeftCoordinate": {
                            "x": 0.0,
                            "y": 0.0
                        },
                        "upperRightCoordinate": {
                            "x": 1.0,
                            "y": 1.0
                        }
                    },
                    "timeInterval": {
                        "start": 0,
                        "end": 1
                    }
                },
                "timeStep": {
                    "granularity": "months",
                    "step": 1
                }
            })
        )
    ),
    params(
        ("project" = ProjectId, description = "Project id"),
        ("version" = ProjectVersionId, description = "Version id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn load_project_version_handler<C: ApplicationContext>(
    Path((project, version)): Path<(ProjectId, ProjectVersionId)>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<axum::Json<Project>, ProjectHandlerError> {
    let id = app_ctx
        .session_context(session)
        .db()
        .load_project_version(project, LoadVersion::Version(version))
        .await
        .context(error::LoadProjectVersion)?;
    Ok(axum::Json(Project::from(id)))
}

/// Retrieves details about the latest version of a project.
#[utoipa::path(
    tag = "Projects",
    get,
    path = "/project/{project}",
    responses(
        (status = 200, description = "Project loaded from database", body = Project,
            example = json!({
                "id": "df4ad02e-0d61-4e29-90eb-dc1259c1f5b9",
                "version": {
                    "id": "8f4b8683-f92c-4129-a16f-818aeeee484e",
                    "changed": "2021-04-26T14:05:39.677390600Z",
                    "author": "5b4466d2-8bab-4ed8-a182-722af3c80958"
                },
                "name": "Test",
                "description": "Foo",
                "layers": [],
                "plots": [],
                "bounds": {
                    "spatialReference": "EPSG:4326",
                    "boundingBox": {
                        "lowerLeftCoordinate": {
                            "x": 0.0,
                            "y": 0.0
                        },
                        "upperRightCoordinate": {
                            "x": 1.0,
                            "y": 1.0
                        }
                    },
                    "timeInterval": {
                        "start": 0,
                        "end": 1
                    }
                },
                "timeStep": {
                    "granularity": "months",
                    "step": 1
                }
            })
        )
    ),
    params(
        ("project" = ProjectId, description = "Project id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn load_project_latest_handler<C: ApplicationContext>(
    Path(project): Path<ProjectId>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<axum::Json<Project>, ProjectHandlerError> {
    let id = app_ctx
        .session_context(session)
        .db()
        .load_project_version(project, LoadVersion::Latest)
        .await
        .context(error::LoadLatestProjectVersion)?;
    Ok(axum::Json(Project::from(id)))
}

/// Lists all available versions of a project.
#[utoipa::path(
    tag = "Projects",
    get,
    path = "/project/{project}/versions",
    responses(
        (status = 200, description = "OK", body = [ProjectVersion],
            example = json!([
                {
                    "id": "8f4b8683-f92c-4129-a16f-818aeeee484e",
                    "changed": "2021-04-26T14:05:39.677390600Z",
                    "author": "5b4466d2-8bab-4ed8-a182-722af3c80958"
                },
                {
                    "id": "ced041c7-4b1d-4d13-b076-94596be6a36a",
                    "changed": "2021-04-26T14:13:10.901912700Z",
                    "author": "5b4466d2-8bab-4ed8-a182-722af3c80958"
                }
            ])
        )
    ),
    params(
        ("project" = ProjectId, description = "Project id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn project_versions_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(project): Path<ProjectId>,
) -> Result<axum::Json<Vec<ProjectVersion>>, ProjectHandlerError> {
    let versions = app_ctx
        .session_context(session)
        .db()
        .list_project_versions(project)
        .await
        .context(error::ListProjectVersions)?;
    Ok(axum::Json(versions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::projects::ProjectLayer;
    use crate::api::model::responses::ProblemDetails;
    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::ge_context;
    use crate::layers::layer::ProviderLayerId;
    use crate::permissions::{Permission, PermissionDb};
    use crate::processing_graphs::processing_graph::ProcessingGraphId;
    use crate::projects::{
        LayerVisibility, ProjectId, ProjectListing, RasterSymbology, STRectangle, Symbology,
    };
    use crate::users::{UserAuth, UserSession};
    use crate::util::Identifier;
    use crate::util::tests::{Bearer, TestRequest, TestResponse, read_body_json_as};
    use crate::util::tests::{
        check_allowed_http_methods, create_project_helper,
        register_project_layer_processing_graph_helper, send_test_request, store_removed_operator,
        update_project_helper,
    };
    use axum::http::{Method, header};
    use geoengine_datatypes::dataset::{DataProviderId, LayerId};
    use geoengine_datatypes::operations::image::{Colorizer, RasterColorizer};
    use geoengine_datatypes::primitives::{TimeGranularity, TimeStep};
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;
    use serde_json::json;
    use tokio_postgres::NoTls;

    async fn create_test_helper(app_ctx: PostgresContext<NoTls>, method: Method) -> TestResponse {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let create = CreateProject {
            name: "Test".to_string(),
            description: "Foo".to_string(),
            bounds: STRectangle::new(SpatialReference::epsg_4326(), 0., 0., 1., 1., 0, 1).unwrap(),
            time_step: Some(TimeStep {
                step: 1,
                granularity: TimeGranularity::Months,
            }),
        };

        let req = TestRequest::default()
            .method(method)
            .uri("/project")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(&create);
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn create(app_ctx: PostgresContext<NoTls>) {
        let res = create_test_helper(app_ctx, Method::POST).await;

        assert_eq!(res.status(), 200);

        let _project: IdResponse<ProjectId> = read_body_json_as(res).await;
    }

    #[ge_context::test]
    async fn create_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| create_test_helper(app_ctx.clone(), method),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn create_invalid_body(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let req = TestRequest::post()
            .uri("/project")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_payload("no json");
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The content type of the request body must be `application/json`",
        )
        .await;
    }

    #[ge_context::test]
    async fn create_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let create = json!({
            "description": "Foo".to_string(),
            "bounds": STRectangle::new(SpatialReference::epsg_4326(), 0., 0., 1., 1., 0, 1).unwrap(),
        });

        let req = TestRequest::post()
            .uri("/project")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(&create);
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["missing field `name` at line 1 column 195"],
        )
        .await;
    }

    #[ge_context::test]
    async fn create_missing_header(app_ctx: PostgresContext<NoTls>) {
        let create = json!({
            "description": "Foo".to_string(),
            "bounds": STRectangle::new(SpatialReference::epsg_4326(), 0., 0., 1., 1., 0, 1).unwrap(),
        });

        let req = TestRequest::post().uri("/project").set_json(&create);
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Header with authorization token not provided.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    async fn list_test_helper(app_ctx: PostgresContext<NoTls>, method: Method) -> TestResponse {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let _ = create_project_helper(&ctx).await;

        let req = TestRequest::default()
            .method(method)
            .uri(&format!(
                "/projects?{}",
                serde_urlencoded::to_string([
                    (
                        "permissions",
                        serde_json::json! {["Read", "Write", "Owner"]}
                            .to_string()
                            .as_str()
                    ),
                    // omitted ("filter", "None"),
                    ("order", "NameDesc"),
                    ("offset", "0"),
                    ("limit", "2"),
                ])
                .unwrap()
            ))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn list(app_ctx: PostgresContext<NoTls>) {
        let res = list_test_helper(app_ctx, Method::GET).await;

        assert_eq!(res.status(), 200);

        let result: Vec<ProjectListing> = read_body_json_as(res).await;
        assert_eq!(result.len(), 1);
    }

    #[ge_context::test]
    async fn list_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| list_test_helper(app_ctx.clone(), method),
            &[Method::GET],
        )
        .await;
    }

    #[ge_context::test]
    async fn list_missing_header(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        create_project_helper(&ctx).await;

        let req = TestRequest::get()
            .uri(&format!(
                "/projects?{}",
                serde_urlencoded::to_string([
                    (
                        "permissions",
                        serde_json::json! {["Read", "Write", "Owner"]}
                            .to_string()
                            .as_str()
                    ),
                    // omitted ("filter", "None"),
                    ("order", "NameDesc"),
                    ("offset", "0"),
                    ("limit", "2"),
                ])
                .unwrap()
            ))
            .append_header((header::CONTENT_LENGTH, 0));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Header with authorization token not provided.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    async fn load_test_helper(app_ctx: PostgresContext<NoTls>, method: Method) -> TestResponse {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;

        let req = TestRequest::default()
            .method(method)
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn load(app_ctx: PostgresContext<NoTls>) {
        let res = load_test_helper(app_ctx, Method::GET).await;

        assert_eq!(res.status(), 200);

        let _project: Project = read_body_json_as(res).await;
    }

    #[ge_context::test]
    async fn load_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| load_test_helper(app_ctx.clone(), method),
            &[Method::GET, Method::PATCH, Method::DELETE],
        )
        .await;
    }

    #[ge_context::test]
    async fn load_missing_header(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let project = create_project_helper(&ctx).await;

        let req = TestRequest::get()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Header with authorization token not provided.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn it_names_the_invalid_stored_processing_graph_of_a_layer(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let project = create_project_helper(&ctx).await;
        let processing_graph_id = register_project_layer_processing_graph_helper(&ctx.db()).await;
        let layers = update_and_load_latest(
            &app_ctx,
            &session,
            project,
            "layers",
            json!([{
                "name": "L1",
                "description": "D1",
                "processingGraph": processing_graph_id,
                "properties": [],
                "metadata": {},
            }]),
        )
        .await;
        assert_eq!(layers.len(), 1);
        store_removed_operator(&app_ctx, processing_graph_id).await;

        let req = TestRequest::get()
            .uri(&format!("/project/{project}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            409,
            "invalid-stored-processing-graph",
            "Could not load latest project version",
        )
        .await;
        assert_eq!(problem.causes.len(), 2);
        assert_eq!(
            problem.causes[0],
            format!(
                "The stored processing graph {processing_graph_id} is not valid in this version of Geo Engine"
            )
        );
        assert!(
            problem.causes[1].starts_with("unknown variant `RemovedOperator`, expected one of ")
        );
    }

    #[ge_context::test]
    async fn load_not_found(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let req = TestRequest::get()
            .uri("/project")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            405,
            "method-not-allowed",
            "The HTTP method is not allowed for this route",
        )
        .await;
    }

    async fn update_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
    ) -> (UserSession, ProjectId, TestResponse) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;
        let processing_graph = register_project_layer_processing_graph_helper(&ctx.db()).await;

        let update = json!({
            "id": project,
            "name": "TestUpdate",
            "layers": [{
                "name": "L1",
                "processingGraph": processing_graph,
            }],
        });

        let req = TestRequest::default()
            .method(method)
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(&update);
        let res = send_test_request(req, app_ctx.clone()).await;

        (session, project, res)
    }

    #[ge_context::test]
    async fn update(app_ctx: PostgresContext<NoTls>) {
        let (session, project, res) = update_test_helper(app_ctx.clone(), Method::PATCH).await;

        assert_eq!(res.status(), 200);

        let updated: Project = read_body_json_as(res).await;

        let loaded = app_ctx
            .session_context(session)
            .db()
            .load_project(project)
            .await
            .unwrap();
        assert_eq!(loaded.name, "TestUpdate");
        assert_eq!(loaded.layers.len(), 1);
        // compare the JSON, because it has a lower precision for the version timestamp
        assert_eq!(
            serde_json::to_value(updated).unwrap(),
            serde_json::to_value(Project::from(loaded)).unwrap()
        );
    }

    #[ge_context::test]
    async fn update_invalid_body(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;

        let req = TestRequest::patch()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_payload("no json");
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["expected ident at line 1 column 2"],
        )
        .await;
    }

    #[ge_context::test]
    async fn update_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;

        let req = TestRequest::patch()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_payload(r#"{"name":"TestUpdate"}"#);
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["missing field `id` at line 1 column 21"],
        )
        .await;
    }

    /// Sends a layer or plot update (`field` is `layers` or `plots`) and returns the layers or
    /// plots of the response, after checking that they match the stored project.
    async fn send_layer_update(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
        project_id: ProjectId,
        field: &str,
        updates: serde_json::Value,
    ) -> TestResponse {
        let req = TestRequest::patch()
            .uri(&format!("/project/{project_id}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(json!({
                "id": project_id,
                field: updates,
            }));
        send_test_request(req, app_ctx.clone()).await
    }

    async fn update_and_load_latest(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
        project_id: ProjectId,
        field: &str,
        updates: serde_json::Value,
    ) -> Vec<ProjectLayer> {
        let res = send_layer_update(app_ctx, session, project_id, field, updates).await;
        assert_eq!(res.status(), 200);
        let updated: Project = read_body_json_as(res).await;

        let loaded = Project::from(
            app_ctx
                .session_context(session.clone())
                .db()
                .load_project(project_id)
                .await
                .unwrap(),
        );
        // compare the JSON, because it has a lower precision for the version timestamp
        assert_eq!(
            serde_json::to_value(&updated).unwrap(),
            serde_json::to_value(&loaded).unwrap()
        );

        if field == "layers" {
            loaded.layers
        } else {
            loaded.plots
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn check_layer_updates(app_ctx: PostgresContext<NoTls>, field: &str) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;
        let processing_graph = register_project_layer_processing_graph_helper(&ctx.db()).await;

        let symbology = (field == "layers").then(|| {
            Symbology::Raster(RasterSymbology {
                r#type: Default::default(),
                opacity: 1.0,
                raster_colorizer: RasterColorizer::SingleBand {
                    band: 0,
                    band_colorizer: Colorizer::test_default(),
                },
            })
        });

        let source = ProviderLayerId {
            provider_id: DataProviderId::new(),
            layer_id: LayerId("catalog-layer".to_string()),
        };

        // add first layer, the server assigns the id
        let layers = update_and_load_latest(
            &app_ctx,
            &session,
            project,
            field,
            json!([{
                "name": "L1",
                "description": "D1",
                "processingGraph": processing_graph,
                "symbology": symbology,
                "properties": [["key", "value"]],
                "metadata": {"key": "value"},
                "source": source,
            }]),
        )
        .await;
        assert_eq!(layers.len(), 1);
        let layer_1 = layers[0].clone();
        assert_eq!(layer_1.name, "L1");
        assert_eq!(layer_1.description, "D1");
        assert_eq!(layer_1.processing_graph, processing_graph.into());
        assert_eq!(layer_1.symbology, symbology);
        assert_eq!(
            layer_1.properties,
            vec![("key".to_string(), "value".to_string()).into()]
        );
        assert_eq!(
            layer_1.metadata,
            [("key".to_string(), "value".to_string())].into()
        );
        assert_eq!(layer_1.visibility, LayerVisibility::default());
        assert_eq!(layer_1.source, Some(source));

        // add second layer, the first one keeps its id
        let layers = update_and_load_latest(
            &app_ctx,
            &session,
            project,
            field,
            json!([
                "none",
                {
                    "name": "L2",
                    "processingGraph": processing_graph,
                    "visibility": {"data": false, "legend": true},
                },
            ]),
        )
        .await;
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[0], layer_1);
        let layer_2 = layers[1].clone();
        assert_ne!(layer_2.id, layer_1.id);
        assert_eq!(
            layer_2.visibility,
            LayerVisibility {
                data: false,
                legend: true
            }
        );

        // swap the layers and rename the first one, both keep their ids
        let layers = update_and_load_latest(
            &app_ctx,
            &session,
            project,
            field,
            json!([
                {
                    "id": layer_2.id,
                    "name": "L2",
                    "processingGraph": processing_graph,
                    "visibility": {"data": false, "legend": true},
                },
                {
                    "id": layer_1.id,
                    "name": "L1 renamed",
                    "description": "D1",
                    "processingGraph": processing_graph,
                    "symbology": symbology,
                },
            ]),
        )
        .await;
        assert_eq!(layers[0], layer_2);
        assert_eq!(layers[1].id, layer_1.id);
        assert_eq!(layers[1].name, "L1 renamed");
        assert_eq!(layers[1].source, None);
        let layer_1 = layers[1].clone();

        // unknown ids are rejected
        let res = send_layer_update(
            &app_ctx,
            &session,
            project,
            field,
            json!([{
                "id": "6c8e9d61-0d7b-4f5b-9a8a-3f1f9e3b2a10",
                "name": "L3",
                "processingGraph": processing_graph,
            }]),
        )
        .await;
        let problem =
            ProblemDetails::assert(res, 404, "unknown-layer", "Could not update project").await;
        assert_eq!(
            problem.causes,
            [format!(
                "Layer 6c8e9d61-0d7b-4f5b-9a8a-3f1f9e3b2a10 is not part of project {project}"
            )]
        );

        // duplicate ids are rejected
        let res = send_layer_update(
            &app_ctx,
            &session,
            project,
            field,
            json!([
                "none",
                {
                    "id": layer_2.id,
                    "name": "L2",
                    "processingGraph": processing_graph,
                },
            ]),
        )
        .await;
        assert_eq!(res.status(), 400);

        // unknown processing graphs are rejected
        let res = send_layer_update(
            &app_ctx,
            &session,
            project,
            field,
            json!([{
                "name": "L3",
                "processingGraph": ProcessingGraphId::new(),
            }]),
        )
        .await;
        ProblemDetails::assert(
            res,
            404,
            "processing-graph-not-found",
            "Could not update project",
        )
        .await;

        // remove first layer
        assert_eq!(
            update_and_load_latest(
                &app_ctx,
                &session,
                project,
                field,
                json!(["delete", "none"])
            )
            .await,
            vec![layer_1]
        );

        // clear layers
        assert_eq!(
            update_and_load_latest(&app_ctx, &session, project, field, json!([])).await,
            vec![]
        );
    }

    #[ge_context::test]
    async fn update_layers(app_ctx: PostgresContext<NoTls>) {
        check_layer_updates(app_ctx, "layers").await;
    }

    #[ge_context::test]
    async fn update_plots(app_ctx: PostgresContext<NoTls>) {
        check_layer_updates(app_ctx, "plots").await;
    }

    #[ge_context::test]
    async fn it_loads_shared_projects_with_read_permission(app_ctx: PostgresContext<NoTls>) {
        let owner_session = app_ctx.create_anonymous_session().await.unwrap();
        let owner_ctx = app_ctx.session_context(owner_session.clone());
        let project = create_project_helper(&owner_ctx).await;

        let reader_session = app_ctx.create_anonymous_session().await.unwrap();

        let load = |session: UserSession| {
            let app_ctx = app_ctx.clone();
            async move {
                let req = TestRequest::get()
                    .uri(&format!("/project/{project}"))
                    .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
                send_test_request(req, app_ctx).await
            }
        };

        let problem = ProblemDetails::assert(
            load(reader_session.clone()).await,
            404,
            "resource-not-found",
            "Could not load latest project version",
        )
        .await;
        assert_eq!(
            problem.causes,
            [
                format!("Accessing project {project} failed"),
                format!("Resource project:{project} does not exist or is not accessible."),
            ]
        );

        owner_ctx
            .db()
            .add_permission(reader_session.user.id.into(), project, Permission::Read)
            .await
            .unwrap();

        assert_eq!(load(reader_session.clone()).await.status(), 200);

        // who may read the project learns that the permission to delete it is missing
        let req = TestRequest::delete()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(reader_session.id().to_string()),
            ));
        let problem = ProblemDetails::assert(
            send_test_request(req, app_ctx.clone()).await,
            403,
            "permission-denied",
            "Could not delete project",
        )
        .await;
        assert_eq!(
            problem.causes,
            [
                format!("Accessing project {project} failed"),
                format!("Permission Owner for resource project:{project} denied."),
            ]
        );
    }

    #[ge_context::test]
    async fn it_answers_inaccessible_projects_like_unknown_ones(app_ctx: PostgresContext<NoTls>) {
        let owner_session = app_ctx.create_anonymous_session().await.unwrap();
        let owner_ctx = app_ctx.session_context(owner_session.clone());
        let project = create_project_helper(&owner_ctx).await;
        let unknown_project = ProjectId::new();

        let other_session = app_ctx.create_anonymous_session().await.unwrap();

        let problem = |project: ProjectId| {
            let app_ctx = app_ctx.clone();
            let session_id = other_session.id();
            async move {
                let req = TestRequest::get()
                    .uri(&format!("/project/{project}"))
                    .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
                let res = send_test_request(req, app_ctx).await;
                let mut problem = ProblemDetails::assert(
                    res,
                    404,
                    "resource-not-found",
                    "Could not load latest project version",
                )
                .await;
                problem.request_id = uuid::Uuid::nil();
                // the id is the one of the request
                problem.causes = problem
                    .causes
                    .iter()
                    .map(|cause| cause.replace(&project.to_string(), "<id>"))
                    .collect();
                problem
            }
        };

        assert_eq!(problem(project).await, problem(unknown_project).await);
    }

    #[ge_context::test]
    async fn delete(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let project = create_project_helper(&ctx).await;

        let req = TestRequest::delete()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        assert!(ctx.db().load_project(project).await.is_err());

        let req = TestRequest::delete()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        let problem =
            ProblemDetails::assert(res, 404, "resource-not-found", "Could not delete project")
                .await;
        assert_eq!(
            problem.causes,
            [
                format!("Accessing project {project} failed"),
                format!("Resource project:{project} does not exist or is not accessible."),
            ]
        );
    }

    #[ge_context::test]
    async fn load_version(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session = ctx.session().clone();
        let project = create_project_helper(&ctx).await;

        let db = ctx.db();

        let processing_graph = register_project_layer_processing_graph_helper(&db).await;
        db.update_project(update_project_helper(project, processing_graph))
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri(&format!("/project/{project}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let body: Project = read_body_json_as(res).await;

        assert_eq!(body.name, "TestUpdate");

        let versions = db.list_project_versions(project).await.unwrap();
        let version_id = versions.first().unwrap().id;

        let req = TestRequest::get()
            .uri(&format!("/project/{project}/{version_id}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let body: Project = read_body_json_as(res).await;
        assert_eq!(body.name, "TestUpdate");
    }

    #[ge_context::test]
    async fn load_version_not_found(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let project = create_project_helper(&ctx).await;

        let req = TestRequest::get()
            .uri(&format!(
                "/project/{project}/00000000-0000-0000-0000-000000000000"
            ))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            404,
            "project-version-not-found",
            "Could not load project version",
        )
        .await;
        assert_eq!(problem.causes.len(), 1);
    }

    #[ge_context::test]
    async fn list_versions(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let project = create_project_helper(&ctx).await;

        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let processing_graph = register_project_layer_processing_graph_helper(&db).await;
        db.update_project(update_project_helper(project, processing_graph))
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri(&format!("/project/{project}/versions"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        send_test_request(req, app_ctx).await;
    }
}
