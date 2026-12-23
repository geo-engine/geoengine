use crate::util::route_filter::RouteFilter;
use crate::util::server::routes;
use crate::{
    api::model::{
        processing_graphs::ProcessingGraphId, quota::ComputationQuota, responses::IdResponse,
    },
    config,
    contexts::{ApplicationContext, SessionContext},
    error::{self, Result},
    permissions::{RoleDescription, RoleId},
    projects::{ProjectId, STRectangle},
    quota::{ComputationId, DataUsage, DataUsageSummary, OperatorQuota},
    users::{
        AuthCodeRequestURL, AuthCodeResponse, RoleDb, UserAuth, UserCredentials, UserDb, UserId,
        UserRegistration, UserSession,
    },
    util::extractors::{Json, Path, Query, ValidatedJson},
    util::server::AppState,
};
use axum::extract::{FromRequestParts, State};
use axum::http::{StatusCode, Uri};
use axum::response::IntoResponse;
use geoengine_datatypes::error::BoxedResultExt;
use geoengine_datatypes::util::NonNegativeFiniteF64;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use std::num::NonZeroU64;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;

pub(crate) fn init_user_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(
        OpenApiRouter::new(),
        filter,
        register_user_handler,
        anonymous_handler,
        login_handler,
        logout_handler,
        session_handler,
        session_project_handler,
        session_view_handler,
        read_status_handler,
        quota_handler,
        computations_quota_handler,
        computation_quota_handler,
        data_usage_handler,
        data_usage_summary_handler,
        get_user_quota_handler,
        update_user_quota_handler,
        oidc_init,
        oidc_login,
        add_role_handler,
        get_role_by_name_handler,
        remove_role_handler,
        assign_role_handler,
        revoke_role_handler,
        get_role_descriptions,
    )
}

/// Registers a user.
#[utoipa::path(
    tag = "Session",
    post,
    path = "/user",
    request_body = UserRegistration,
    responses(
        (status = 200, description = "The id of the created user", body = UserId,
            example = json!({
                "id": "5b4466d2-8bab-4ed8-a182-722af3c80958"
            })
        )
    ))]
pub(crate) async fn register_user_handler<C: ApplicationContext + UserAuth>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(user): ValidatedJson<UserRegistration>,
) -> Result<impl IntoResponse> {
    ensure!(
        config::get_config_element::<crate::config::User>()?.registration,
        error::UserRegistrationDisabled
    );

    let id = app_ctx.register_user(user).await?;
    Ok(axum::Json(IdResponse::from(id)))
}

/// Creates a session by providing user credentials. The session's id serves as a Bearer token for requests.
#[utoipa::path(
tag = "Session",
post,
path = "/login",
request_body = UserCredentials,
responses(
    (status = 200, description = "The created session", body = UserSession,
        example = json!({
            "id": "208fa24e-7a92-4f57-a3fe-d1177d9f18ad",
            "user": {
                "id": "5b4466d2-8bab-4ed8-a182-722af3c80958",
                "email": "foo@example.com",
                "realName": "Foo Bar"
            },
            "created": "2021-04-26T13:47:10.579724800Z",
            "validUntil": "2021-04-26T14:47:10.579775400Z",
            "project": null,
            "view": null,
            "roles": [
                "fa5be363-bc0d-4bfa-85c7-ebb5cd9a8783",
                "4e8081b6-8aa6-4275-af0c-2fa2da557d28"
            ]
        })
    )
))]
pub(crate) async fn login_handler<C: ApplicationContext + UserAuth>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(user): ValidatedJson<UserCredentials>,
) -> Result<impl IntoResponse> {
    let session = app_ctx
        .login(user)
        .await
        .map_err(Box::new)
        .context(error::Unauthorized)?;
    Ok(axum::Json(session))
}

/// Ends a session.
#[utoipa::path(
    tag = "Session",
    post,
    path = "/logout",
    responses(
        (status = 200, description = "The Session was deleted.")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn logout_handler<C: ApplicationContext<Session = UserSession>>(
    session: UserSession,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<impl IntoResponse> {
    app_ctx.session_context(session).db().logout().await?;
    Ok(StatusCode::OK)
}

/// Retrieves details about the current session.
#[utoipa::path(
    tag = "Session",
    get,
    path = "/session",
    responses(
        (status = 200, description = "The current session", body = UserSession,
            example = json!({
                "id": "208fa24e-7a92-4f57-a3fe-d1177d9f18ad",
                "user": {
                    "id": "5b4466d2-8bab-4ed8-a182-722af3c80958",
                    "email": "foo@example.com",
                    "realName": "Foo Bar"
                },
                "created": "2021-04-26T13:47:10.579724800Z",
                "validUntil": "2021-04-26T14:47:10.579775400Z",
                "project": null,
                "view": null,
                "roles": [
                    "fa5be363-bc0d-4bfa-85c7-ebb5cd9a8783",
                    "4e8081b6-8aa6-4275-af0c-2fa2da557d28"
                ]
            })
        )
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn session_handler(session: UserSession) -> axum::Json<UserSession> {
    axum::Json(session)
}

/// A processing graph whose queries in the current session wait for reads that their data source
/// rate limits. The reads are retried until they succeed, so its tiles arrive late, not never.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProcessingGraphReadStatus {
    pub processing_graph_id: ProcessingGraphId,
    /// The number of reads that are currently rate limited.
    #[schema(value_type = u64, minimum = 1)]
    pub throttled_reads: NonZeroU64,
    /// How long the first of these reads has been rate limited, in seconds.
    #[schema(value_type = f64, minimum = 0)]
    pub throttled_for_seconds: NonNegativeFiniteF64,
    /// The HTTP status of the latest rate limit, 429 or 503.
    #[schema(minimum = 100, maximum = 599)]
    pub http_status: u16,
    /// The pause before the next attempt of the latest rate limited read, in seconds. 0 if it
    /// is retried at once.
    #[schema(value_type = f64, minimum = 0)]
    pub retry_in_seconds: NonNegativeFiniteF64,
}

impl From<crate::queries::read_status::ProcessingGraphReadStatus> for ProcessingGraphReadStatus {
    fn from(status: crate::queries::read_status::ProcessingGraphReadStatus) -> Self {
        Self {
            processing_graph_id: status.processing_graph.into(),
            throttled_reads: status.throttled_reads.try_into().unwrap_or(NonZeroU64::MAX),
            throttled_for_seconds: seconds(status.throttled_for),
            http_status: status.last_event.http_status,
            retry_in_seconds: seconds(status.last_event.retry_in),
        }
    }
}

/// The seconds of `duration`, which are always finite and non-negative.
fn seconds(duration: std::time::Duration) -> NonNegativeFiniteF64 {
    NonNegativeFiniteF64::new_unchecked(duration.as_secs_f64())
}

/// Lists the processing graphs whose queries in the current session wait for reads that their
/// data source rate limits, e.g. with HTTP 429. This includes reads that wait for a free worker
/// while all workers retry rate limited reads, also those of other sessions, and the requests
/// to the search API of a data connector, e.g. STAC. Empty while nothing is rate limited.
///
/// Clients can poll this while a layer loads for long, to tell users why its tiles are late.
#[utoipa::path(
    tag = "Session",
    get,
    path = "/session/readStatus",
    responses(
        (status = 200, description = "The rate limited processing graphs of the session", body = [ProcessingGraphReadStatus],
            example = json!([{
                "processingGraphId": "c2b4f5a6-3e1d-5b8a-9f0e-7d6c5b4a3f21",
                "throttledReads": 3,
                "throttledForSeconds": 12.4,
                "httpStatus": 429,
                "retryInSeconds": 2.0
            }])
        )
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn read_status_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
) -> axum::Json<Vec<ProcessingGraphReadStatus>> {
    axum::Json(
        app_ctx
            .session_context(session)
            .read_status()
            .into_iter()
            .map(Into::into)
            .collect(),
    )
}

/// Creates session for anonymous user. The session's id serves as a Bearer token for requests.
#[utoipa::path(
    tag = "Session",
    post,
    path = "/anonymous",
    responses(
        (status = 200, description = "The created session", body = UserSession,
            example = json!({
                "id": "208fa24e-7a92-4f57-a3fe-d1177d9f18ad",
                "user": {
                    "id": "5b4466d2-8bab-4ed8-a182-722af3c80958",
                    "email": null,
                    "realName": null
                },
                "created": "2021-04-26T13:47:10.579724800Z",
                "validUntil": "2021-04-26T14:47:10.579775400Z",
                "project": null,
                "view": null,
                "roles": [
                    "8a27e61f-cc4d-4d0b-ae8c-4f1c91d07f5a",
                    "fd8e87bf-515c-4f36-8da6-1a53702ff102"
                ]
            })
        )
    )
)]
pub(crate) async fn anonymous_handler<C: ApplicationContext + UserAuth>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<impl IntoResponse> {
    if !config::get_config_element::<crate::config::Session>()?.anonymous_access {
        return Err(error::Error::Unauthorized {
            source: Box::new(error::Error::AnonymousAccessDisabled),
        });
    }

    let session = app_ctx.create_anonymous_session().await?;
    Ok(axum::Json(session))
}

/// Sets the active project of the session.
#[utoipa::path(
    tag = "Session",
    post,
    path = "/session/project/{project}",
    responses(
        (status = 200, description = "The project of the session was updated."),
    ),
    params(
        ("project" = ProjectId, description = "Project id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn session_project_handler<C: ApplicationContext<Session = UserSession>>(
    Path(project): Path<ProjectId>,
    session: UserSession,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<impl IntoResponse> {
    app_ctx
        .session_context(session)
        .db()
        .set_session_project(project)
        .await?;

    Ok(StatusCode::OK)
}

/// Sets the view (spatial and temporal extent) of the current session.
// TODO: /view instead of /session/view
#[utoipa::path(
    tag = "Session",
    post,
    path = "/session/view",
    request_body = STRectangle,
    responses(
        (status = 200, description = "The view of the session was updated."),
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn session_view_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Json(view): Json<STRectangle>,
) -> Result<impl IntoResponse> {
    app_ctx
        .session_context(session)
        .db()
        .set_session_view(view)
        .await?;

    Ok(StatusCode::OK)
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct Quota {
    pub available: i64,
    pub used: u64,
}

/// Retrieves the available and used quota of the current user.
#[utoipa::path(
    tag = "User",
    get,
    path = "/quota",
    responses(
        (status = 200, description = "The available and used quota of the user", body = Quota,
            example = json!({
                "available": 4321,
                "used": 1234,
            })
        )
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn quota_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
) -> Result<axum::Json<Quota>> {
    let db = app_ctx.session_context(session).db();
    let available = db.quota_available().await?;
    let used = db.quota_used().await?;

    Ok(axum::Json(Quota { available, used }))
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct ComputationQuotaParams {
    pub offset: usize,
    pub limit: usize,
}

/// Retrieves the quota used by computations
#[utoipa::path(
    tag = "User",
    get,
    path = "/quota/computations",
    responses(
        (status = 200, description = "The quota used by computations", body = Vec<ComputationQuota>)
    ),
    security(
        ("session_token" = [])
    ),
    params(
        ComputationQuotaParams
    )
)]
pub(crate) async fn computations_quota_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Query(params): Query<ComputationQuotaParams>,
    session: C::Session,
) -> Result<axum::Json<Vec<ComputationQuota>>> {
    let db = app_ctx.session_context(session).db();
    let computations_quota: Vec<ComputationQuota> = db
        .quota_used_by_computations(params.offset, params.limit)
        .await?
        .into_iter()
        .map(Into::into)
        .collect();

    Ok(axum::Json(computations_quota))
}

/// Retrieves the quota used by computation with the given computation id
#[utoipa::path(
    tag = "User",
    get,
    path = "/quota/computations/{computation}",
    responses(
        (status = 200, description = "The quota used by computation", body = Vec<OperatorQuota>)
    ),
    security(
        ("session_token" = [])
    ),
    params(
        ("computation" = ComputationId, description = "Computation id")
    )
)]
pub(crate) async fn computation_quota_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(computation): Path<ComputationId>,
    session: C::Session,
) -> Result<axum::Json<Vec<OperatorQuota>>> {
    let db = app_ctx.session_context(session).db();
    let computation_quota = db.quota_used_by_computation(computation).await?;

    Ok(axum::Json(computation_quota))
}

#[derive(Debug, Deserialize, IntoParams)]
pub struct UsageParams {
    pub offset: u64,
    pub limit: u64,
}

/// Retrieves the data usage
#[utoipa::path(
    tag = "User",
    get,
    path = "/quota/dataUsage",
    responses(
        (status = 200, description = "The quota used on data", body = Vec<DataUsage>)
    ),
    params(
        UsageParams
    ),
    security(
        ("session_token" = [])
    ),
)]
pub(crate) async fn data_usage_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Query(params): Query<UsageParams>,
    session: C::Session,
) -> Result<axum::Json<Vec<DataUsage>>> {
    let db = app_ctx.session_context(session).db();
    let data_usage = db.quota_used_on_data(params.offset, params.limit).await?;

    Ok(axum::Json(data_usage))
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum UsageSummaryGranularity {
    Minutes,
    Hours,
    Days,
    Months,
    Years,
}

#[derive(Debug, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct UsageSummaryParams {
    pub granularity: UsageSummaryGranularity,
    pub offset: u64,
    pub limit: u64,
    pub dataset: Option<String>,
}

/// Retrieves the data usage summary
#[utoipa::path(
    tag = "User",
    get,
    path = "/quota/dataUsage/summary",
    responses(
        (status = 200, description = "The quota used on data", body = Vec<DataUsageSummary>)
    ),
    params(
        UsageSummaryParams
    ),
    security(
        ("session_token" = [])
    ),
)]
pub(crate) async fn data_usage_summary_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Query(params): Query<UsageSummaryParams>,
    session: C::Session,
) -> Result<axum::Json<Vec<DataUsageSummary>>> {
    let db = app_ctx.session_context(session).db();
    let data_usage = db
        .quota_used_on_data_summary(
            params.dataset,
            params.granularity,
            params.offset,
            params.limit,
        )
        .await?;

    Ok(axum::Json(data_usage))
}

/// Retrieves the available and used quota of a specific user.
#[utoipa::path(
    tag = "User",
    get,
    path = "/quotas/{user}",
    responses(
        (status = 200, description = "The available and used quota of the user", body = Quota,
            example = json!({
                "available": 4321,
                "used": 1234,
            })
        )
    ),
    params(
        ("user" = UserId, description = "User id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn get_user_quota_handler<C: ApplicationContext<Session = UserSession>>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: UserSession,
    Path(user): Path<UserId>,
) -> Result<axum::Json<Quota>> {
    if session.user.id != user && !session.is_admin() {
        return Err(error::Error::Unauthorized {
            source: Box::new(error::Error::OperationRequiresAdminPrivilige),
        });
    }

    let ctx = app_ctx.session_context(session);
    let db = ctx.db();
    let available = db.quota_available_by_user(&user).await?;
    let used = db.quota_used_by_user(&user).await?;
    Ok(axum::Json(Quota { available, used }))
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct UpdateQuota {
    pub available: i64,
}

/// Update the available quota of a specific user.
#[utoipa::path(
    tag = "User",
    post,
    path = "/quotas/{user}",
    request_body = UpdateQuota,
    responses(
        (status = 200, description = "Quota was updated")
    ),
    params(
        ("user" = UserId, description = "User id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn update_user_quota_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Path(user): Path<UserId>,
    Json(update): Json<UpdateQuota>,
) -> Result<StatusCode> {
    app_ctx
        .session_context(session)
        .db()
        .update_quota_available_by_user(&user, update.available)
        .await?;

    Ok(StatusCode::OK)
}

#[derive(Debug, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct RedirectUri {
    pub redirect_uri: String,
}

/// Initializes the Open Id Connect login procedure by requesting a parametrized url to the configured Id Provider.
///
/// # Errors
///
/// This call fails if Open ID Connect is disabled, misconfigured or the Id Provider is unreachable.
///
#[utoipa::path(
    tag = "Session",
    post,
    path = "/oidcInit",
    responses(
        (status = 200, description = "URL to start the OIDC login", body = AuthCodeRequestURL,
        example = json!({
            "url": "http://someissuer.com/authorize?client_id=someclient&redirect_uri=someuri&response_type=code&scope=somescope&state=somestate&nonce=somenonce&codechallenge=somechallenge&code_challenge_method=S256"
        })
    )),
    params(
        RedirectUri
    )
)]
pub(crate) async fn oidc_init<C: ApplicationContext>(
    Query(params): Query<RedirectUri>,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<axum::Json<AuthCodeRequestURL>> {
    ensure!(
        config::get_config_element::<crate::config::Oidc>()?.enabled,
        crate::users::OidcDisabled
    );
    let auth_code_request_url = app_ctx
        .oidc_manager()
        .get_client_with_redirect_uri(params.redirect_uri)
        .await?
        .generate_request()
        .await?;

    Ok::<axum::Json<AuthCodeRequestURL>, crate::error::Error>(axum::Json(auth_code_request_url))
}

/// Creates a session for a user via a login with Open Id Connect.
/// This call must be preceded by a call to oidcInit and match the parameters of that call.
///
/// # Errors
///
/// This call fails if the [`AuthCodeResponse`] is invalid,
/// if a previous oidcLogin call with the same state was already successfully or unsuccessfully resolved,
/// if the Open Id Connect configuration is invalid,
/// or if the Id Provider is unreachable.
///
#[utoipa::path(
    tag = "Session",
    post,
    path = "/oidcLogin",
    request_body = AuthCodeResponse,
    responses(
        (status = 200, description = "The created session", body = UserSession,
        example = json!({
           "id": "208fa24e-7a92-4f57-a3fe-d1177d9f18ad",
           "user": {
             "id": "5b4466d2-8bab-4ed8-a182-722af3c80958",
             "email": "foo@bar.de",
             "realName": "Foo Bar"
           },
           "created": "2021-04-26T13:47:10.579724800Z",
           "validUntil": "2021-04-26T14:47:10.579775400Z",
           "project": null,
           "view": null
        })
    )),
    params(
        RedirectUri
    )
)]
pub(crate) async fn oidc_login<C: ApplicationContext + UserAuth>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    uri: Uri,
    Json(response): Json<AuthCodeResponse>,
) -> Result<axum::Json<UserSession>> {
    // parsed after the body, so a bad body is reported first
    let params: RedirectUri = serde_urlencoded::from_str(uri.query().unwrap_or_default())?;

    ensure!(
        config::get_config_element::<crate::config::Oidc>()?.enabled,
        crate::users::OidcDisabled
    );
    let authentication_response = app_ctx
        .oidc_manager()
        .get_client_with_redirect_uri(params.redirect_uri)
        .await?
        .resolve_request(response)
        .await?;

    let session = app_ctx
        .login_external(
            authentication_response.user_claims,
            authentication_response.oidc_tokens,
        )
        .await?;

    Ok(axum::Json(session))
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct AddRole {
    pub name: String,
}

/// Add a new role. Requires admin privilige.
#[utoipa::path(
    tag = "User",
    put,
    path = "/roles",
    request_body = AddRole,
    responses(
        (status = 200, response = IdResponse<RoleId>)
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn add_role_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Json(add_role): Json<AddRole>,
) -> Result<axum::Json<IdResponse<RoleId>>> {
    let id = app_ctx
        .session_context(session)
        .db()
        .add_role(&add_role.name)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(axum::Json(IdResponse::from(id)))
}

/// Get role by name
#[utoipa::path(
    tag = "User",
    get,
    path = "/roles/byName/{name}",
    responses(
        (status = 200, response = IdResponse<RoleId>)
    ),
    params(
        ("name" = String, description = "Role Name")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn get_role_by_name_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Path(role_name): Path<String>,
) -> Result<axum::Json<IdResponse<RoleId>>> {
    let role_id = app_ctx
        .session_context(session)
        .db()
        .load_role_by_name(&role_name)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(axum::Json(IdResponse::from(role_id)))
}

/// Remove a role. Requires admin privilige.
#[utoipa::path(
    tag = "User",
    delete,
    path = "/roles/{role}",
    responses(
        (status = 200, description = "Role was removed")
    ),
    params(
        ("role" = RoleId, description = "Role id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn remove_role_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Path(role): Path<RoleId>,
) -> Result<StatusCode> {
    app_ctx
        .session_context(session)
        .db()
        .remove_role(&role)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(StatusCode::OK)
}

/// Assign a role to a user. Requires admin privilige.
#[utoipa::path(
    tag = "User",
    post,
    path = "/users/{user}/roles/{role}",
    responses(
        (status = 200, description = "Role was assigned")
    ),
    params(
        ("user" = UserId, description = "User id"),
        ("role" = RoleId, description = "Role id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn assign_role_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Path((user, role)): Path<(UserId, RoleId)>,
) -> Result<StatusCode> {
    app_ctx
        .session_context(session)
        .db()
        .assign_role(&role, &user)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(StatusCode::OK)
}

/// Revoke a role from a user. Requires admin privilige.
#[utoipa::path(
    tag = "User",
    delete,
    path = "/users/{user}/roles/{role}",
    responses(
        (status = 200, description = "Role was revoked")
    ),
    params(
        ("user" = UserId, description = "User id"),
        ("role" = RoleId, description = "Role id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn revoke_role_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
    Path((user, role)): Path<(UserId, RoleId)>,
) -> Result<StatusCode> {
    app_ctx
        .session_context(session)
        .db()
        .revoke_role(&role, &user)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(StatusCode::OK)
}

/// Query roles for the current user.
#[utoipa::path(
    tag = "User",
    get,
    path = "/user/roles/descriptions",
    responses(
        (status = 200,
        description = "The description for roles of the current user",
        body = Vec<RoleDescription>,
        example = json!([{
                        "role": {
                            "id": "5b4466d2-8bab-4ed8-a182-722af3c80958",
                            "name": "foo@example.com"
                        },
                        "individual": true
                    },
                    {
                        "role": {
                            "id": "fa5be363-bc0d-4bfa-85c7-ebb5cd9a8783",
                            "name": "Example role"
                        },
                        "individual": false
                    }
                ])
        )
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn get_role_descriptions<C: ApplicationContext<Session = UserSession>>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
) -> Result<axum::Json<Vec<RoleDescription>>> {
    let user = session.user.id;

    let res = app_ctx
        .session_context(session)
        .db()
        .get_role_descriptions(&user)
        .await
        .boxed_context(crate::error::RoleDb)?;

    Ok(axum::Json(res))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::datatypes::{RasterColorizer, SingleBandRasterColorizer};
    use crate::api::model::responses::ProblemDetails;
    use crate::config::Oidc;
    use crate::contexts::PostgresContext;
    use crate::contexts::{Session, SessionContext};
    use crate::ge_context;
    use crate::permissions::Role;
    use crate::users::{AuthCodeRequestURL, OidcManager, UserAuth, UserId};
    use crate::util::tests::mock_oidc::{
        MockRefreshServerConfig, MockTokenConfig, SINGLE_STATE, mock_refresh_server,
        mock_token_response, mock_valid_provider_discovery,
    };
    use crate::util::tests::{Bearer, TestRequest, TestResponse, read_body_json_as};
    use crate::util::tests::{
        admin_login, create_project_helper2, create_session_helper,
        register_ndvi_processing_graph_helper,
    };
    use crate::util::tests::{check_allowed_http_methods, read_body_string, send_test_request};
    use axum::http::header::CONTENT_TYPE;
    use axum::http::{Method, header};
    use core::time::Duration;
    use geoengine_datatypes::operations::image::{Colorizer, RgbaColor};
    use geoengine_datatypes::spatial_reference::SpatialReferenceOption;
    use geoengine_operators::engine::ProcessingGraphOperatorPath;
    use geoengine_operators::meta::quota::ComputationUnit;
    use httptest::matchers::request;
    use httptest::responders::status_code;
    use httptest::{Expectation, Server};
    use serde_json::json;
    use tokio_postgres::NoTls;
    use url::Url;
    use uuid::Uuid;

    const DUMMY_REDIRECT_URI: &str = "http://dummy.redirect-uri.com";

    async fn register_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
        email: &str,
    ) -> TestResponse {
        let user = UserRegistration {
            email: email.to_string(),
            password: "secret123".to_string(),
            real_name: " Foo Bar".to_string(),
        };

        // register user
        let req = TestRequest::default()
            .method(method)
            .uri("/user")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&user);
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn register(app_ctx: PostgresContext<NoTls>) {
        let res = register_test_helper(app_ctx, Method::POST, "foo@example.com").await;

        assert_eq!(res.status(), 200);

        let _user: IdResponse<UserId> = read_body_json_as(res).await;
    }

    #[ge_context::test]
    async fn register_fail(app_ctx: PostgresContext<NoTls>) {
        let res = register_test_helper(app_ctx, Method::POST, "notanemail").await;

        ProblemDetails::assert(
            res,
            400,
            "validation-failed",
            "The request is invalid: email: invalid email",
        )
        .await;
    }

    #[ge_context::test]
    async fn register_duplicate_email(app_ctx: PostgresContext<NoTls>) {
        register_test_helper(app_ctx.clone(), Method::POST, "foo@example.com").await;

        // register user
        let res = register_test_helper(app_ctx, Method::POST, "foo@example.com").await;

        ProblemDetails::assert(
            res,
            409,
            "duplicate",
            "Tried to create duplicate: E-mail already exists",
        )
        .await;
    }

    #[ge_context::test]
    async fn register_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| register_test_helper(app_ctx.clone(), method, "foo@example.com"),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn register_invalid_body(app_ctx: PostgresContext<NoTls>) {
        // register user
        let req = TestRequest::post()
            .uri("/user")
            .append_header((header::CONTENT_LENGTH, 0))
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
    async fn register_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let user = json!({
            "password": "secret123",
            "real_name": " Foo Bar",
        });

        // register user
        let req = TestRequest::post()
            .uri("/user")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&user);
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["missing field `email` at line 1 column 47"],
        )
        .await;
    }

    #[ge_context::test]
    async fn register_invalid_type(app_ctx: PostgresContext<NoTls>) {
        // register user
        let req = TestRequest::post()
            .uri("/user")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::CONTENT_TYPE, "text/html"));
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The content type of the request body must be `application/json`",
        )
        .await;
    }

    async fn login_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
        password: &str,
    ) -> TestResponse {
        let password = password.to_string();

        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: " Foo Bar".to_string(),
        };

        // TODO: remove user at the end of method if possible and then unwrap this
        let _ = app_ctx.register_user(user).await; // .unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".to_string(),
            password,
        };

        let req = TestRequest::default()
            .method(method)
            .uri("/login")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&credentials);

        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn login(app_ctx: PostgresContext<NoTls>) {
        let res = login_test_helper(app_ctx, Method::POST, "secret123").await;

        assert_eq!(res.status(), 200);

        let _id: UserSession = read_body_json_as(res).await;
    }

    #[ge_context::test]
    async fn login_fail(app_ctx: PostgresContext<NoTls>) {
        let res = login_test_helper(app_ctx, Method::POST, "wrongpassword").await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "User does not exist or password is wrong.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn login_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| login_test_helper(app_ctx.clone(), method, "secret123"),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn login_invalid_body(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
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
    async fn login_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: " Foo Bar".to_string(),
        };

        // TODO: remove user at the end of method if possible and then unwrap this
        let _ = app_ctx.register_user(user).await; // .unwrap();

        let credentials = json!({
            "email": "foo@example.com",
        });

        let req = TestRequest::post()
            .uri("/login")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&credentials);
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["missing field `password` at line 1 column 27"],
        )
        .await;
    }

    async fn logout_test_helper(app_ctx: PostgresContext<NoTls>, method: Method) -> TestResponse {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: " Foo Bar".to_string(),
        };

        // TODO: remove user at the end of method if possible and then unwrap this
        let _ = app_ctx.register_user(user).await; // .unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        let req = TestRequest::default()
            .method(method)
            .uri("/logout")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_payload("no json");
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn logout(app_ctx: PostgresContext<NoTls>) {
        let res = logout_test_helper(app_ctx, Method::POST).await;

        assert_eq!(res.status(), 200);
        assert_eq!(read_body_string(res).await, "");
    }

    #[ge_context::test]
    async fn logout_missing_header(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post().uri("/logout");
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
    async fn logout_wrong_token(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post().uri("/logout").append_header((
            header::AUTHORIZATION,
            Bearer::new("6ecff667-258e-4108-9dc9-93cb8c64793c"),
        ));
        let res = send_test_request(req, app_ctx).await;

        let problem =
            ProblemDetails::assert(res, 401, "unauthorized", "The session id is invalid.").await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn logout_wrong_scheme(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/logout")
            .append_header((header::AUTHORIZATION, "7e855f3c-b0cd-46d1-b5b3-19e6e3f9ea5"));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Authentication scheme must be Bearer.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn logout_invalid_token(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/logout")
            .append_header((header::AUTHORIZATION, format!("Bearer {}", "no uuid")));
        let res = send_test_request(req, app_ctx).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Identifier does not have the right format.",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn logout_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| logout_test_helper(app_ctx.clone(), method),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn session(app_ctx: PostgresContext<NoTls>) {
        let session = create_session_helper(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let req = TestRequest::get()
            .uri("/session")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        let session: UserSession = read_body_json_as(res).await;
        let db = ctx.db();

        db.logout().await.unwrap();

        let req = TestRequest::get()
            .uri("/session")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let problem =
            ProblemDetails::assert(res, 401, "unauthorized", "The session id is invalid.").await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    async fn read_status_test_helper(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
    ) -> Vec<ProcessingGraphReadStatus> {
        let req = TestRequest::get()
            .uri("/session/readStatus")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);
        read_body_json_as(res).await
    }

    #[ge_context::test]
    async fn it_reports_the_rate_limited_reads_of_the_queries_of_a_session(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::util::Identifier;
        use geoengine_operators::source::gdal_worker_process::{
            GdalProcessPoolAccess, ObservedThrottle, ReadId, ThrottleEvent,
        };

        let session = create_session_helper(&app_ctx).await;
        // another session of a user without email, which must also work
        let other_session = app_ctx.create_anonymous_session().await.unwrap();
        assert_eq!(read_status_test_helper(&app_ctx, &session).await, []);

        let processing_graph = crate::processing_graphs::processing_graph::ProcessingGraphId::new();
        let query_ctx = app_ctx
            .session_context(session.clone())
            .query_context(processing_graph, ComputationId::new())
            .unwrap();
        let listener = query_ctx.read_status_listener();
        let read = ReadId::next();
        listener.read_throttled(
            read,
            ObservedThrottle::now(ThrottleEvent {
                http_status: 429,
                retry_in: Duration::from_millis(1500),
            }),
            true,
        );

        let status = read_status_test_helper(&app_ctx, &session).await;
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].processing_graph_id, processing_graph.into());
        assert_eq!(status[0].throttled_reads, NonZeroU64::MIN);
        assert_eq!(status[0].http_status, 429);
        assert_eq!(
            status[0].retry_in_seconds,
            NonNegativeFiniteF64::new_unchecked(1.5)
        );
        assert_eq!(read_status_test_helper(&app_ctx, &other_session).await, []);

        listener.throttled_read_ended(read);
        assert_eq!(read_status_test_helper(&app_ctx, &session).await, []);
    }

    #[ge_context::test]
    async fn it_reports_rate_limited_reads_as_the_processing_graph_the_user_knows(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::util::Identifier;
        use geoengine_operators::source::gdal_worker_process::{
            GdalProcessPoolAccess, ObservedThrottle, ReadId, ThrottleEvent,
        };

        let session = create_session_helper(&app_ctx).await;
        let queried = crate::processing_graphs::processing_graph::ProcessingGraphId::new();
        let reported = crate::processing_graphs::processing_graph::ProcessingGraphId::new();
        let query_ctx = app_ctx
            .session_context(session.clone())
            .query_context_reported_as(queried, ComputationId::new(), reported)
            .unwrap();
        query_ctx.read_status_listener().read_throttled(
            ReadId::next(),
            ObservedThrottle::now(ThrottleEvent {
                http_status: 429,
                retry_in: Duration::from_secs(1),
            }),
            true,
        );

        let status = read_status_test_helper(&app_ctx, &session).await;
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].processing_graph_id, reported.into());
    }

    #[ge_context::test]
    async fn session_view_project(app_ctx: PostgresContext<NoTls>) {
        let (session, project) = create_project_helper2(&app_ctx).await;

        let req = TestRequest::post()
            .uri(&format!("/session/project/{project}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        assert_eq!(
            app_ctx
                .user_session_by_id(session.id,)
                .await
                .unwrap()
                .project,
            Some(project)
        );

        let rect =
            STRectangle::new_unchecked(SpatialReferenceOption::Unreferenced, 0., 0., 1., 1., 0, 1);
        let req = TestRequest::post()
            .append_header((header::CONTENT_LENGTH, 0))
            .uri("/session/view")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(&rect);
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        assert_eq!(
            app_ctx
                .user_session_by_id(session.id(),)
                .await
                .unwrap()
                .view,
            Some(rect)
        );
    }

    #[ge_context::test]
    async fn it_answers_a_foreign_session_project_like_an_unknown_one(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let (_owner_session, project) = create_project_helper2(&app_ctx).await;
        let unknown_project = ProjectId(uuid::Uuid::new_v4());
        let other_session = app_ctx.create_anonymous_session().await.unwrap();

        let problem = |project: ProjectId| {
            let app_ctx = app_ctx.clone();
            let session_id = other_session.id();
            async move {
                let req = TestRequest::post()
                    .uri(&format!("/session/project/{project}"))
                    .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
                let res = send_test_request(req, app_ctx).await;
                let mut problem = ProblemDetails::read(res, 404, "resource-not-found").await;
                problem.request_id = uuid::Uuid::nil();
                // the id is the one of the request
                problem.detail = problem.detail.replace(&project.to_string(), "<id>");
                problem.causes = problem
                    .causes
                    .iter()
                    .map(|cause| cause.replace(&project.to_string(), "<id>"))
                    .collect();
                problem
            }
        };

        assert_eq!(problem(project).await, problem(unknown_project).await);
        assert_eq!(
            app_ctx
                .user_session_by_id(other_session.id())
                .await
                .unwrap()
                .project,
            None
        );
    }

    #[ge_context::test(test_execution = "serial")]
    async fn it_disables_anonymous_access(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post().uri("/anonymous");
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        config::set_config("session.anonymous_access", false).unwrap();

        let req = TestRequest::post().uri("/anonymous");
        let res = send_test_request(req, app_ctx.clone()).await;

        // required to not corrupt other tests
        config::set_config("session.anonymous_access", true).unwrap();

        let problem = ProblemDetails::assert(
            res,
            401,
            "unauthorized",
            "Anonymous access is disabled, please log in",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test(test_execution = "serial")]
    async fn it_disables_user_registration(app_ctx: PostgresContext<NoTls>) {
        let user_reg = UserRegistration {
            email: "foo@example.com".to_owned(),
            password: "secret123".to_owned(),
            real_name: "Foo Bar".to_owned(),
        };

        let req = TestRequest::post()
            .append_header((header::CONTENT_LENGTH, 0))
            .uri("/user")
            .set_json(&user_reg);
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        config::set_config("user.registration", false).unwrap();

        let user_reg = UserRegistration {
            email: "foo@example.com".to_owned(),
            password: "secret123".to_owned(),
            real_name: "Foo Bar".to_owned(),
        };

        let req = TestRequest::post()
            .append_header((header::CONTENT_LENGTH, 0))
            .uri("/user")
            .set_json(&user_reg);
        let res = send_test_request(req, app_ctx.clone()).await;

        config::set_config("user.registration", true).unwrap();

        ProblemDetails::assert(
            res,
            403,
            "user-registration-disabled",
            "User registration is disabled",
        )
        .await;
    }

    const MOCK_CLIENT_ID: &str = "";

    fn single_state_nonce_request_db(issuer: Url) -> OidcManager {
        let oidc_config = Oidc {
            enabled: true,
            issuer,
            client_id: MOCK_CLIENT_ID.to_string(),
            client_secret: None,
            scopes: vec!["profile".to_string(), "email".to_string()],
            token_encryption_password: None,
        };

        OidcManager::from_oidc_with_static_tokens(oidc_config)
    }

    async fn oidc_init_test_helper(method: Method, ctx: PostgresContext<NoTls>) -> TestResponse {
        let req = TestRequest::default()
            .method(method)
            .uri(&format!("/oidcInit?redirectUri={DUMMY_REDIRECT_URI}"))
            .append_header((header::CONTENT_LENGTH, 0));
        send_test_request(req, ctx).await
    }

    async fn oidc_login_test_helper(
        method: Method,
        ctx: PostgresContext<NoTls>,
        auth_code_response: AuthCodeResponse,
    ) -> TestResponse {
        let req = TestRequest::default()
            .method(method)
            .uri(&format!("/oidcLogin?redirectUri={DUMMY_REDIRECT_URI}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&auth_code_response);
        send_test_request(req, ctx).await
    }

    fn oidc_attr_for_test() -> (Server, impl Fn() -> OidcManager) {
        let server = mock_valid_provider_discovery(1);
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_attr_for_test")]
    async fn oidc_init(app_ctx: PostgresContext<NoTls>) {
        let res = oidc_init_test_helper(Method::POST, app_ctx).await;

        assert_eq!(res.status(), 200);
        let _auth_code_url: AuthCodeRequestURL = read_body_json_as(res).await;
    }

    fn oidc_bad_server() -> (Server, impl Fn() -> OidcManager) {
        let server = Server::run();
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        let error_message = serde_json::to_string(&json!({
            "error_description": "Dummy bad request",
            "error": "catch_all_error"
        }))
        .expect("Serde Json unsuccessful");

        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/.well-known/openid-configuration",
            ))
            .respond_with(
                status_code(404)
                    .insert_header("content-type", "application/json")
                    .body(error_message),
            ),
        );

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_bad_server")]
    async fn oidc_illegal_provider(app_ctx: PostgresContext<NoTls>) {
        let res = oidc_init_test_helper(Method::POST, app_ctx).await;

        ProblemDetails::assert(
            res,
            502,
            "provider-discovery",
            "An external data source or service failed.",
        )
        .await;
    }

    #[ge_context::test]
    async fn oidc_init_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| oidc_init_test_helper(method, app_ctx.clone()),
            &[Method::POST],
        )
        .await;
    }

    fn oidc_login_oidc_db() -> (Server, impl Fn() -> OidcManager) {
        let server = mock_valid_provider_discovery(2);
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        let mock_token_config = MockTokenConfig::create_from_issuer_and_client(
            server_url.clone(),
            MOCK_CLIENT_ID.to_string(),
        );
        let token_response = mock_token_response(mock_token_config);
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                status_code(200)
                    .insert_header("content-type", "application/json")
                    .body(serde_json::to_string(&token_response).unwrap()),
            ),
        );

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_login_oidc_db")]
    async fn oidc_login(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: SINGLE_STATE.to_string(),
        };

        let request = app_ctx
            .oidc_manager()
            .get_client_with_redirect_uri(DUMMY_REDIRECT_URI.to_string())
            .await
            .unwrap()
            .generate_request()
            .await;

        assert!(request.is_ok());

        let res = oidc_login_test_helper(Method::POST, app_ctx, auth_code_response).await;

        assert_eq!(res.status(), 200);

        let _id: UserSession = read_body_json_as(res).await;
    }

    fn oidc_login_illegal_request_oidc_db() -> (Server, impl Fn() -> OidcManager) {
        let server = mock_valid_provider_discovery(1);
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_login_illegal_request_oidc_db")]
    async fn oidc_login_illegal_request(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: SINGLE_STATE.to_string(),
        };

        let res = oidc_login_test_helper(Method::POST, app_ctx, auth_code_response).await;

        let problem =
            ProblemDetails::assert(res, 401, "login-failed", "Login failed: Request unknown").await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    fn oidc_login_fail_oidc_db() -> (Server, impl Fn() -> OidcManager) {
        let server = mock_valid_provider_discovery(2);
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        let error_message = serde_json::to_string(&json!({
            "error_description": "Dummy bad request",
            "error": "catch_all_error"
        }))
        .expect("Serde Json unsuccessful");

        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                status_code(404)
                    .insert_header("content-type", "application/json")
                    .body(error_message),
            ),
        );

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_login_fail_oidc_db")]
    async fn oidc_login_fail(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: SINGLE_STATE.to_string(),
        };

        let request = app_ctx
            .oidc_manager()
            .get_client_with_redirect_uri(DUMMY_REDIRECT_URI.to_string())
            .await
            .unwrap()
            .generate_request()
            .await;

        assert!(request.is_ok());

        let res = oidc_login_test_helper(Method::POST, app_ctx, auth_code_response).await;

        let problem = ProblemDetails::assert(
            res,
            401,
            "token-exchange-error",
            "Verification failed: Request for code to token exchange failed",
        )
        .await;
        assert_eq!(problem.causes, Vec::<String>::new());
    }

    #[ge_context::test]
    async fn oidc_login_invalid_method(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: String::new(),
        };

        check_allowed_http_methods(
            |method| oidc_login_test_helper(method, app_ctx.clone(), auth_code_response.clone()),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn oidc_login_invalid_body(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::post()
            .uri("/oidcLogin")
            .append_header((header::CONTENT_LENGTH, 0))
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
    async fn oidc_login_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = json!({
            "sessionState": "",
            "code": "",
        });

        // register user
        let req = TestRequest::post()
            .uri("/oidcLogin")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&auth_code_response);
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert_with_causes(
            res,
            400,
            "invalid-body",
            "The request body is invalid",
            &["missing field `state` at line 1 column 29"],
        )
        .await;
    }

    #[ge_context::test]
    async fn oidc_login_invalid_type(app_ctx: PostgresContext<NoTls>) {
        // register user
        let req = TestRequest::post()
            .uri("/oidcLogin")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::CONTENT_TYPE, "text/html"));
        let res = send_test_request(req, app_ctx).await;

        ProblemDetails::assert(
            res,
            415,
            "unsupported-media-type",
            "The content type of the request body must be `application/json`",
        )
        .await;
    }

    pub fn oidc_refresh() -> (Server, impl Fn() -> OidcManager) {
        let mock_refresh_server_config = MockRefreshServerConfig {
            expected_discoveries: 3,
            token_duration: Duration::from_secs(1),
            creates_first_token: true,
            first_access_token: "FIRST_ACCESS_TOKEN".to_string(),
            first_refresh_token: "FIRST_REFRESH_TOKEN".to_string(),
            second_access_token: "SECOND_ACCESS_TOKEN".to_string(),
            second_refresh_token: "SECOND_REFRESH_TOKEN".to_string(),
            client_side_password: None,
        };

        let (server, oidc_manager) = mock_refresh_server(mock_refresh_server_config);

        (server, move || {
            OidcManager::from_oidc_with_static_tokens(oidc_manager.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_refresh")]
    async fn oidc_login_refresh_session(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: SINGLE_STATE.to_string(),
        };

        let request = app_ctx
            .oidc_manager()
            .get_client_with_redirect_uri(DUMMY_REDIRECT_URI.to_string())
            .await
            .unwrap()
            .generate_request()
            .await;

        assert!(request.is_ok());

        let res = oidc_login_test_helper(Method::POST, app_ctx.clone(), auth_code_response).await;

        assert_eq!(res.status(), 200);

        let original_session: UserSession = read_body_json_as(res).await;

        //Access token duration oidc_login_refresh is 1 sec, i.e., session times out after 1 sec.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;

        let req = TestRequest::get().uri("/session").append_header((
            header::AUTHORIZATION,
            Bearer::new(original_session.id.to_string()),
        ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let updated_session: UserSession = read_body_json_as(res).await;

        assert!(original_session.valid_until < updated_session.valid_until);
    }

    fn oidc_short_duration() -> (Server, impl Fn() -> OidcManager) {
        let server = mock_valid_provider_discovery(2);
        let server_url = Url::parse(&server.url_str("/")).unwrap();

        let mut mock_token_config = MockTokenConfig::create_from_issuer_and_client(
            server_url.clone(),
            MOCK_CLIENT_ID.to_string(),
        );
        mock_token_config.duration = Some(Duration::from_secs(1));
        let token_response = mock_token_response(mock_token_config);
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                status_code(200)
                    .insert_header("content-type", "application/json")
                    .body(serde_json::to_string(&token_response).unwrap()),
            ),
        );

        (server, move || {
            single_state_nonce_request_db(server_url.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_short_duration")]
    async fn oidc_login_no_refresh(app_ctx: PostgresContext<NoTls>) {
        let auth_code_response = AuthCodeResponse {
            session_state: String::new(),
            code: String::new(),
            state: SINGLE_STATE.to_string(),
        };

        let request = app_ctx
            .oidc_manager()
            .get_client_with_redirect_uri(DUMMY_REDIRECT_URI.to_string())
            .await
            .unwrap()
            .generate_request()
            .await;

        assert!(request.is_ok());

        let res = oidc_login_test_helper(Method::POST, app_ctx.clone(), auth_code_response).await;

        assert_eq!(res.status(), 200);

        let original_session: UserSession = read_body_json_as(res).await;

        //Access token duration oidc_login_refresh is 1 sec, i.e., session times out after 1 sec.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;

        let req = TestRequest::get().uri("/session").append_header((
            header::AUTHORIZATION,
            Bearer::new(original_session.id.to_string()),
        ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 401);
    }

    #[ge_context::test]
    async fn it_gets_quota(app_ctx: PostgresContext<NoTls>) {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: "Foo Bar".to_string(),
        };

        app_ctx.register_user(user).await.unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        let admin_session = admin_login(&app_ctx).await;
        let admin_db = app_ctx.session_context(admin_session.clone()).db();

        admin_db
            .increment_quota_used(&session.user.id, 111)
            .await
            .unwrap();

        // current user quota
        let req = TestRequest::get()
            .uri("/quota")
            .append_header((header::AUTHORIZATION, format!("Bearer {}", session.id)));
        let res = send_test_request(req, app_ctx.clone()).await;
        let quota: Quota = read_body_json_as(res).await;
        assert_eq!(quota.used, 111);

        // specific user quota (self)
        let req = TestRequest::get()
            .uri(&format!("/quotas/{}", session.user.id))
            .append_header((header::AUTHORIZATION, format!("Bearer {}", session.id)));
        let res = send_test_request(req, app_ctx.clone()).await;
        let quota: Quota = read_body_json_as(res).await;
        assert_eq!(quota.used, 111);

        // specific user quota (other)
        let req = TestRequest::get()
            .uri(&format!("/quotas/{}", uuid::Uuid::new_v4()))
            .append_header((header::AUTHORIZATION, format!("Bearer {}", session.id)));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 403);

        // specific user quota as admin
        let req = TestRequest::get()
            .uri(&format!("/quotas/{}", session.user.id))
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id()),
            ));
        let res = send_test_request(req, app_ctx).await;
        let quota: Quota = read_body_json_as(res).await;
        assert_eq!(quota.used, 111);
    }

    #[ge_context::test]
    async fn it_answers_the_quota_of_an_unknown_user_with_not_found(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let admin_session = admin_login(&app_ctx).await;
        let unknown_user = UserId(uuid::Uuid::new_v4());

        let req = TestRequest::get()
            .uri(&format!("/quotas/{unknown_user}"))
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        ProblemDetails::assert(
            res,
            404,
            "user-does-not-exist",
            &format!("User with id {unknown_user} does not exist."),
        )
        .await;

        // the handler stops at the available quota, so check the used quota directly
        let error = app_ctx
            .session_context(admin_session)
            .db()
            .quota_used_by_user(&unknown_user)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, error::Error::UserDoesNotExist { user_id } if *user_id == unknown_user),
            "{error:?}"
        );
    }

    #[ge_context::test]
    async fn it_updates_quota(app_ctx: PostgresContext<NoTls>) {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: "Foo Bar".to_string(),
        };

        let user_id = app_ctx.register_user(user).await.unwrap();

        let admin_session = admin_login(&app_ctx).await;

        let req = TestRequest::get()
            .uri(&format!("/quotas/{user_id}"))
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;
        let quota: Quota = read_body_json_as(res).await;
        assert_eq!(
            quota.available,
            crate::config::get_config_element::<crate::config::Quota>()
                .unwrap()
                .initial_credits
        );

        let update = UpdateQuota { available: 123 };

        let req = TestRequest::post()
            .uri(&format!("/quotas/{user_id}"))
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ))
            .set_json(update);
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let req = TestRequest::get()
            .uri(&format!("/quotas/{user_id}"))
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;
        let quota: Quota = read_body_json_as(res).await;
        assert_eq!(quota.available, 123);
    }

    #[ge_context::test]
    async fn it_checks_quota_before_querying(app_ctx: PostgresContext<NoTls>) {
        let admin_db = app_ctx.session_context(UserSession::admin_session()).db();

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let colorizer = Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: colorizer.into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            (
                "bbox",
                "1.95556640625,0.90087890625,1.9775390625,0.9228515625",
            ),
            ("width", "256"),
            ("height", "256"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-04-01T12:00:00.0Z"),
            ("exceptions", "JSON"),
        ];

        admin_db
            .update_quota_available_by_user(&session.user.id, 0)
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id.to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        // WMS exceptions have the status 200
        assert_eq!(res.status(), 200);
        let problem: ProblemDetails = read_body_json_as(res).await;
        assert_eq!(
            problem.r#type,
            "https://geoengine.io/errors/#quota-exhausted"
        );
        assert_eq!(problem.status, 403);
        assert_eq!(problem.detail, "Creating processor failed");
        assert_eq!(problem.causes, vec!["The quota of the user is exhausted"]);

        admin_db
            .update_quota_available_by_user(&session.user.id, 9999)
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
        assert_eq!(
            res.headers().get(&CONTENT_TYPE),
            Some(&header::HeaderValue::from_static("image/png"))
        );
    }

    #[ge_context::test]
    async fn it_adds_and_removes_role(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;

        let add = AddRole {
            name: "foo".to_string(),
        };

        let req = TestRequest::put()
            .uri("/roles")
            .set_json(add)
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);
        let role_id: IdResponse<RoleId> = read_body_json_as(res).await;

        let req = TestRequest::delete()
            .uri(&format!("/roles/{}", role_id.id))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
    }

    #[ge_context::test]
    async fn it_assigns_and_revokes_role(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;

        let user_id = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();

        let add = AddRole {
            name: "foo".to_string(),
        };

        let req = TestRequest::put()
            .uri("/roles")
            .set_json(add)
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);
        let role_id: IdResponse<RoleId> = read_body_json_as(res).await;

        // assign role
        let req = TestRequest::post()
            .uri(&format!("/users/{}/roles/{}", user_id, role_id.id))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        // revoke role
        let req = TestRequest::delete()
            .uri(&format!("/users/{}/roles/{}", user_id, role_id.id))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
    }

    #[ge_context::test]
    async fn it_refuses_to_remove_default_roles(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;

        for role_id in Role::default_role_ids() {
            let req = TestRequest::delete()
                .uri(&format!("/roles/{role_id}"))
                .append_header((
                    header::AUTHORIZATION,
                    Bearer::new(admin_session.id.to_string()),
                ));
            let res = send_test_request(req, app_ctx.clone()).await;

            ProblemDetails::assert(
                res,
                400,
                "cannot-remove-default-role",
                &format!("Cannot remove role {role_id}, because it is a default role."),
            )
            .await;
        }

        let anonymous_session = app_ctx.create_anonymous_session().await.unwrap();
        assert_eq!(anonymous_session.roles.len(), 2);
    }

    #[ge_context::test]
    async fn it_refuses_to_revoke_default_roles(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let admin_user_id = admin_session.user.id;

        let user_id = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();
        let anonymous_user_id = app_ctx.create_anonymous_session().await.unwrap().user.id;

        let revoke = |user_id: UserId, role_id: RoleId| {
            TestRequest::delete()
                .uri(&format!("/users/{user_id}/roles/{role_id}"))
                .append_header((
                    header::AUTHORIZATION,
                    Bearer::new(admin_session.id.to_string()),
                ))
        };

        for (user_id, role_id) in [
            (admin_user_id, Role::admin_role_id()),
            (user_id, Role::registered_user_role_id()),
            (anonymous_user_id, Role::anonymous_role_id()),
        ] {
            let res = send_test_request(revoke(user_id, role_id), app_ctx.clone()).await;

            ProblemDetails::assert(
                res,
                400,
                "cannot-revoke-default-role",
                &format!(
                    "Cannot revoke role {role_id} from user {user_id}, because it is a default role assignment."
                ),
            )
            .await;
        }

        // default roles that do not belong to the kind of user can be revoked again
        for (user_id, role_id) in [
            (user_id, Role::admin_role_id()),
            (user_id, Role::anonymous_role_id()),
            (anonymous_user_id, Role::registered_user_role_id()),
        ] {
            let req = TestRequest::post()
                .uri(&format!("/users/{user_id}/roles/{role_id}"))
                .append_header((
                    header::AUTHORIZATION,
                    Bearer::new(admin_session.id.to_string()),
                ));
            let res = send_test_request(req, app_ctx.clone()).await;
            assert_eq!(res.status(), 200);

            let res = send_test_request(revoke(user_id, role_id), app_ctx.clone()).await;
            assert_eq!(res.status(), 200);
        }
    }

    #[ge_context::test]
    async fn it_gets_role_descriptions(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let admin_db = app_ctx.session_context(admin_session.clone()).db();
        let role_id = admin_db.add_role("foo").await.unwrap();

        let user_id = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();
        admin_db.assign_role(&role_id, &user_id).await.unwrap();

        let expected_user_role_description = RoleDescription {
            role: Role {
                id: RoleId::from(user_id),
                name: "foo@example.com".to_string(),
            },
            individual: true,
        };
        let expected_registered_role_description = RoleDescription {
            role: Role {
                id: Role::registered_user_role_id(),
                name: "user".to_string(),
            },
            individual: false,
        };
        let expected_foo_role_description = RoleDescription {
            role: Role {
                id: role_id,
                name: "foo".to_string(),
            },
            individual: false,
        };

        let user_session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
            })
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri("/user/roles/descriptions")
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(user_session.id.to_string()),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);
        let role_descriptions: Vec<RoleDescription> = read_body_json_as(res).await;
        assert_eq!(
            vec![
                expected_foo_role_description,
                expected_user_role_description,
                expected_registered_role_description,
            ],
            role_descriptions
        );
    }

    #[ge_context::test]
    async fn it_logs_quota(app_ctx: PostgresContext<NoTls>) {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: "Foo Bar".to_string(),
        };

        app_ctx.register_user(user).await.unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        let admin_session = admin_login(&app_ctx).await;
        let admin_db = app_ctx.session_context(admin_session.clone()).db();

        let processing_graph_id = Uuid::new_v4();

        admin_db
            .log_quota_used(vec![ComputationUnit {
                user: session.user.id.0,
                processing_graph: processing_graph_id,
                computation: Uuid::new_v4(),
                operator_name: "Foo",
                operator_path: ProcessingGraphOperatorPath::initialize_root(),
                data: None,
            }])
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri("/quota/computations?offset=0&limit=10")
            .append_header((header::AUTHORIZATION, format!("Bearer {}", session.id)));
        let res = send_test_request(req, app_ctx.clone()).await;

        let quota: Vec<ComputationQuota> = read_body_json_as(res).await;
        assert_eq!(quota.len(), 1);

        let req = TestRequest::get()
            .uri(&format!("/quota/computations/{}", quota[0].computation_id))
            .append_header((header::AUTHORIZATION, format!("Bearer {}", session.id)));
        let res = send_test_request(req, app_ctx.clone()).await;

        // let json: serde_json::Value = read_body_json_as(res).await;
        // dbg!(json);

        let computation: Vec<OperatorQuota> = read_body_json_as(res).await;

        assert_eq!(
            computation,
            vec![OperatorQuota {
                operator_name: "Foo".to_string(),
                operator_path: "[]".to_string(),
                count: 1
            }]
        );
    }

    #[ge_context::test]
    async fn it_logs_data_usage(app_ctx: PostgresContext<NoTls>) {
        let user = UserRegistration {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
            real_name: "Foo Bar".to_string(),
        };

        app_ctx.register_user(user).await.unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".to_string(),
            password: "secret123".to_string(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        let admin_session = admin_login(&app_ctx).await;
        let admin_db = app_ctx.session_context(admin_session.clone()).db();

        let processing_graph_id = Uuid::new_v4();
        let computation_id = Uuid::new_v4();
        let computation_id2 = Uuid::new_v4();

        admin_db
            .log_quota_used(vec![ComputationUnit {
                user: session.user.id.0,
                processing_graph: processing_graph_id,
                computation: computation_id,
                operator_name: "GdalSource",
                operator_path: ProcessingGraphOperatorPath::initialize_root(),
                data: Some("foo".to_string()),
            }])
            .await
            .unwrap();

        admin_db
            .log_quota_used(vec![ComputationUnit {
                user: session.user.id.0,
                processing_graph: processing_graph_id,
                computation: computation_id,
                operator_name: "GdalSource",
                operator_path: ProcessingGraphOperatorPath::initialize_root(),
                data: Some("foo".to_string()),
            }])
            .await
            .unwrap();

        admin_db
            .log_quota_used(vec![ComputationUnit {
                user: session.user.id.0,
                processing_graph: processing_graph_id,
                computation: computation_id,
                operator_name: "OgrSource",
                operator_path: ProcessingGraphOperatorPath::initialize_root(),
                data: Some("bar".to_string()),
            }])
            .await
            .unwrap();

        admin_db
            .log_quota_used(vec![ComputationUnit {
                user: session.user.id.0,
                processing_graph: processing_graph_id,
                computation: computation_id2,
                operator_name: "GdalSource",
                operator_path: ProcessingGraphOperatorPath::initialize_root(),
                data: Some("foo".to_string()),
            }])
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri("/quota/dataUsage?offset=0&limit=10")
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        let usage: Vec<DataUsage> = read_body_json_as(res).await;

        assert_eq!(usage.len(), 3);
        assert_eq!(usage[0].data, "foo");
        assert_eq!(usage[0].count, 1);
        assert_eq!(usage[1].data, "bar");
        assert_eq!(usage[1].count, 1);
        assert_eq!(usage[2].data, "foo");
        assert_eq!(usage[2].count, 2);

        let req = TestRequest::get()
            .uri("/quota/dataUsage/summary?granularity=years&offset=0&limit=10")
            .append_header((
                header::AUTHORIZATION,
                format!("Bearer {}", admin_session.id),
            ));
        let res = send_test_request(req, app_ctx.clone()).await;

        let usage: Vec<DataUsageSummary> = read_body_json_as(res).await;

        assert_eq!(usage.len(), 2);
        assert_eq!(usage[0].data, "bar");
        assert_eq!(usage[0].count, 1);
        assert_eq!(usage[1].data, "foo");
        assert_eq!(usage[1].count, 3);
    }
}
