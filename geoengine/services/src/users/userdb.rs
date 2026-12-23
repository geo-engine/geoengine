use crate::{
    api::handlers::users::UsageSummaryGranularity,
    contexts::SessionId,
    error::Result,
    permissions::{RoleDescription, RoleId},
    projects::{ProjectId, STRectangle},
    quota::{ComputationId, ComputationQuota, DataUsage, DataUsageSummary, OperatorQuota},
    users::{
        UserCredentials, UserId, UserRegistration, UserSession,
        oidc::{OidcTokens, UserClaims},
    },
};
use async_trait::async_trait;
use geoengine_datatypes::primitives::DateTime;
use geoengine_error::classified_error;
use geoengine_operators::meta::quota::ComputationUnit;
use oauth2::AccessToken;
use tokio_postgres::Transaction;

use crate::util::postgres::{DbDomainError, DbError, DbResult};

#[async_trait]
pub trait UserAuth {
    /// Registers a user by providing `UserRegistration` parameters
    ///
    /// # Errors
    ///
    /// This call fails if the `UserRegistration` is invalid.
    ///
    async fn register_user(&self, user: UserRegistration) -> Result<UserId>;

    /// Creates session for anonymous user
    ///
    /// # Errors
    ///
    /// This call fails if the `UserRegistration` is invalid.
    ///
    async fn create_anonymous_session(&self) -> Result<UserSession>;

    /// Creates a `Session` by providing `UserCredentials`
    ///
    /// # Errors
    ///
    /// This call fails if the `UserCredentials` are invalid.
    ///
    async fn login(&self, user: UserCredentials) -> Result<UserSession>;

    /// Creates a `Session` for authorized user by providing `ExternalUserClaims`.
    /// If external user is unknown to the internal system, a new user id is created.
    ///
    /// # Errors
    ///
    /// This call fails if the `ExternalUserClaims` are invalid.
    ///
    async fn login_external(
        &self,
        user: UserClaims,
        oidc_tokens: OidcTokens,
    ) -> Result<UserSession>;

    /// Get session by id
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid.
    ///
    async fn user_session_by_id(&self, session: SessionId) -> Result<UserSession>;
}

#[async_trait]
pub trait UserDb: Send + Sync {
    /// Removes the session from the `UserDB`
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid.
    async fn logout(&self) -> Result<()>;

    /// Sets the session project
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid
    async fn set_session_project(&self, project: ProjectId) -> Result<()>;

    /// Sets the session view
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid
    async fn set_session_view(&self, view: STRectangle) -> Result<()>;

    /// Gets the current users total used quota. `session` is used to identify the user.
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid
    async fn quota_used(&self) -> Result<u64>;

    /// Gets the current users available quota. `session` is used to identify the user.
    ///
    /// # Errors
    ///
    /// This call fails if the session is invalid
    async fn quota_available(&self) -> Result<i64>;

    /// Increments a users quota by the given amount
    ///
    /// # Errors
    ///
    /// This call fails if the user is unknown
    async fn increment_quota_used(&self, user: &UserId, quota_used: u64) -> Result<()>;

    /// Increments multiple users quota by the given amount
    ///
    /// # Errors
    ///
    /// This call fails if database cannot be accessed
    async fn bulk_increment_quota_used<I: IntoIterator<Item = (UserId, u64)> + Send>(
        &self,
        quota_used_updates: I,
    ) -> Result<()>;

    /// Log quota usage (computation units)
    ///
    /// # Errors
    ///
    /// This call fails if database cannot be accessed
    async fn log_quota_used<I: IntoIterator<Item = ComputationUnit> + Send>(
        &self,
        log: I,
    ) -> Result<()>;

    /// Retrieve the quota log for the current user
    ///
    /// # Errors
    ///
    /// This call
    async fn quota_used_by_computations(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<ComputationQuota>>;

    /// Retrieve the quota log details for a computation
    ///
    /// # Errors
    ///
    /// This call
    async fn quota_used_by_computation(
        &self,
        computation_id: ComputationId,
    ) -> Result<Vec<OperatorQuota>>;

    /// Retrieve the quota log for data
    ///
    /// # Errors
    ///
    /// This call
    async fn quota_used_on_data(&self, offset: u64, limit: u64) -> Result<Vec<DataUsage>>;

    /// Retrieve the quota log for data (summary)
    ///
    /// # Errors
    ///
    /// This call
    async fn quota_used_on_data_summary(
        &self,
        dataset: Option<String>,
        granularity: UsageSummaryGranularity,
        offset: u64,
        limit: u64,
    ) -> Result<Vec<DataUsageSummary>>;

    /// Gets a specific users used quota
    ///
    /// # Errors
    ///
    /// This call fails if the user is unknown
    async fn quota_used_by_user(&self, user: &UserId) -> Result<u64>;

    /// Gets a specific users available quota
    ///
    /// # Errors
    ///
    /// This call fails if the user is unknown
    async fn quota_available_by_user(&self, user: &UserId) -> Result<i64>;

    /// Updates a specific users available quota
    ///
    /// # Errors
    ///
    /// This call fails if the user is unknown
    async fn update_quota_available_by_user(
        &self,
        user: &UserId,
        new_available_quota: i64,
    ) -> Result<()>;
}

/// Errors of the role database.
#[classified_error(module = role_error, strict)]
pub enum RoleDbError {
    #[error(label, "Permission error")]
    PermissionDb {
        source: crate::permissions::PermissionDbError,
    },
    #[error(not_found, "Role with id {role_id} does not exist.")]
    RoleIdDoesNotExist { role_id: RoleId },
    #[error(not_found, "User with id {user_id} does not exist.")]
    UserIdDoesNotExist { user_id: UserId },
    #[error(not_found, "Role with name {role_name} does not exist.")]
    RoleNameDoesNotExist { role_name: String },
    #[error(conflict, "Role with name {role_name} already exists.")]
    RoleAlreadyExists { role_name: String },
    #[error(conflict, "Cannot revoke role {role_id} because it is not assigned.")]
    CannotRevokeRoleThatIsNotAssigned { role_id: RoleId },

    #[error(wrapping, "Cannot add the role '{role_name}'")]
    AddRole { role_name: String, source: DbError },
    #[error(wrapping, "Cannot load the role '{role_name}'")]
    LoadRole { role_name: String, source: DbError },
    #[error(wrapping, "Cannot remove the role {role}")]
    RemoveRole { role: RoleId, source: DbError },
    #[error(wrapping, "Cannot assign the role {role} to user {user}")]
    AssignRole {
        role: RoleId,
        user: UserId,
        source: DbError,
    },
    #[error(wrapping, "Cannot revoke the role {role} from user {user}")]
    RevokeRole {
        role: RoleId,
        user: UserId,
        source: DbError,
    },
    #[error(wrapping, "Cannot list the roles of user {user}")]
    ListRoles { user: UserId, source: DbError },
}

impl DbDomainError for RoleDbError {}

/// Database actions of users, sessions and quotas.
///
/// The domain errors of these actions (e.g. a failed login) are variants of the root error type.
#[classified_error(module = user_error, strict)]
pub enum UserDbError {
    #[error(wrapping, "Cannot register the user")]
    RegisterUser { source: DbError },
    #[error(wrapping, "Cannot create an anonymous session")]
    CreateAnonymousSession { source: DbError },
    #[error(wrapping, "Cannot log in the user")]
    Login { source: DbError },
    #[error(wrapping, "Cannot log in the external user")]
    LoginExternal { source: DbError },
    #[error(wrapping, "Cannot load the session")]
    LoadSession { source: DbError },
    #[error(wrapping, "Cannot load the access token of the session")]
    LoadAccessToken { source: DbError },
    #[error(wrapping, "Cannot log out user {user}")]
    Logout { user: UserId, source: DbError },
    #[error(wrapping, "Cannot set the project {project} of the session")]
    SetSessionProject { project: ProjectId, source: DbError },
    #[error(wrapping, "Cannot set the view of the session of user {user}")]
    SetSessionView { user: UserId, source: DbError },
    #[error(wrapping, "Cannot increment the used quota of user {user}")]
    IncrementQuotaUsed { user: UserId, source: DbError },
    #[error(wrapping, "Cannot increment the used quotas of users")]
    IncrementQuotasUsed { source: DbError },
    #[error(wrapping, "Cannot load the used quota of user {user}")]
    LoadQuotaUsed { user: UserId, source: DbError },
    #[error(wrapping, "Cannot load the available quota of user {user}")]
    LoadQuotaAvailable { user: UserId, source: DbError },
    #[error(wrapping, "Cannot update the available quota of user {user}")]
    UpdateQuotaAvailable { user: UserId, source: DbError },
    #[error(wrapping, "Cannot log the used quota")]
    LogQuotaUsed { source: DbError },
    #[error(
        wrapping,
        "Cannot list the quota used by the computations of user {user}"
    )]
    ListComputationQuotas { user: UserId, source: DbError },
    #[error(wrapping, "Cannot load the quota used by computation {computation}")]
    LoadComputationQuota {
        computation: ComputationId,
        source: DbError,
    },
    #[error(wrapping, "Cannot list the quota used on data")]
    ListDataUsage { source: DbError },
    #[error(wrapping, "Cannot summarize the quota used on data")]
    SummarizeDataUsage { source: DbError },
}

#[async_trait]
pub trait RoleDb {
    /// Add a new role
    async fn add_role(&self, role_name: &str) -> Result<RoleId, RoleDbError>;

    /// Load a role by name
    async fn load_role_by_name(&self, role_name: &str) -> Result<RoleId, RoleDbError>;

    /// Remove an existing role
    async fn remove_role(&self, role_id: &RoleId) -> Result<(), RoleDbError>;

    /// Remove an existing role
    async fn assign_role(&self, role_id: &RoleId, user_id: &UserId) -> Result<(), RoleDbError>;

    /// Remove an existing role
    async fn revoke_role(&self, role_id: &RoleId, user_id: &UserId) -> Result<(), RoleDbError>;

    /// Get role descriptions for user
    async fn get_role_descriptions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<RoleDescription>, RoleDbError>;
}

pub struct StoredOidcTokens {
    pub oidc_tokens: OidcTokens,
    pub db_valid_until: DateTime,
}

#[async_trait]
pub trait SessionTokenStore {
    async fn store_oidc_session_tokens(
        &self,
        session: SessionId,
        oidc_tokens: OidcTokens,
        tx: &Transaction<'_>,
    ) -> DbResult<StoredOidcTokens, crate::error::Error>;

    async fn refresh_oidc_session_tokens(
        &self,
        session: SessionId,
        tx: &Transaction<'_>,
    ) -> DbResult<StoredOidcTokens, crate::error::Error>;

    async fn get_access_token(&self, session: SessionId) -> Result<AccessToken>;
}
