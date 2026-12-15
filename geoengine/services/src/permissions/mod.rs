use crate::error::{self, Error, Result};
use crate::identifier;
use crate::layers::listing::LayerCollectionId;
use crate::machine_learning::MlModelId;
use crate::projects::ProjectId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use async_trait::async_trait;
use geoengine_datatypes::dataset::{DataProviderId, DatasetId, LayerId};
use geoengine_error::ClassifiedError;
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu};
use std::str::FromStr;
use utoipa::ToSchema;
use uuid::Uuid;

mod postgres_permissiondb;

pub use postgres_permissiondb::TxPermissionDb;

identifier!(RoleId);

impl From<UserId> for RoleId {
    fn from(user_id: UserId) -> Self {
        RoleId(user_id.0)
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Hash, ToSchema)]
pub struct Role {
    pub id: RoleId,
    pub name: String,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Hash, ToSchema)]
pub struct RoleDescription {
    pub role: Role,
    pub individual: bool,
}

impl Role {
    #[allow(clippy::missing_panics_doc)]
    pub fn admin_role_id() -> RoleId {
        RoleId::from_str("d5328854-6190-4af9-ad69-4e74b0961ac9").expect("valid")
    }

    #[allow(clippy::missing_panics_doc)]
    pub fn registered_user_role_id() -> RoleId {
        RoleId::from_str("4e8081b6-8aa6-4275-af0c-2fa2da557d28").expect("valid")
    }

    #[allow(clippy::missing_panics_doc)]
    pub fn anonymous_role_id() -> RoleId {
        RoleId::from_str("fd8e87bf-515c-4f36-8da6-1a53702ff102").expect("valid")
    }

    pub fn is_admin(&self) -> bool {
        self.id == Self::admin_role_id()
    }
}

#[derive(
    Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Copy, Hash, ToSchema, ToSql, FromSql,
)]
pub enum Permission {
    Read,
    Owner,
}

impl std::fmt::Display for Permission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Permission::Read => write!(f, "Read"),
            Permission::Owner => write!(f, "Owner"),
        }
    }
}

impl Permission {
    /// Return true if this permission includes the given permission.
    pub fn allows(self, permission: Permission) -> bool {
        self == permission || self == Permission::Owner
    }

    /// Return the implied permissions for the given permission.
    pub fn implied_permissions(self) -> Vec<Permission> {
        match self {
            Permission::Read => vec![Permission::Read],
            Permission::Owner => vec![Permission::Owner, Permission::Read],
        }
    }

    /// Return the required permissions for the given permission.
    /// One of the returned permissions must be granted to the user.
    pub fn required_permissions(self) -> Vec<Permission> {
        match self {
            Permission::Read => vec![Permission::Owner, Permission::Read],
            Permission::Owner => vec![Permission::Owner],
        }
    }

    pub fn is_owner(self) -> bool {
        matches!(self, Permission::Owner)
    }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
#[serde(tag = "type", content = "id")]
pub enum ResourceId {
    Layer(LayerId),                     // TODO: UUID?
    LayerCollection(LayerCollectionId), // TODO: UUID?
    Project(ProjectId),
    DatasetId(DatasetId),
    MlModel(MlModelId),
    DataProvider(DataProviderId),
}

impl std::fmt::Display for ResourceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResourceId::Layer(layer_id) => write!(f, "layer:{}", layer_id.0),
            ResourceId::LayerCollection(layer_collection_id) => {
                write!(f, "layerCollection:{}", layer_collection_id.0)
            }
            ResourceId::Project(project_id) => write!(f, "project:{}", project_id.0),
            ResourceId::DatasetId(dataset_id) => write!(f, "dataset:{}", dataset_id.0),
            ResourceId::MlModel(ml_model_id) => write!(f, "mlModel:{}", ml_model_id.0),
            ResourceId::DataProvider(provider_id) => write!(f, "provider:{}", provider_id.0),
        }
    }
}

impl From<LayerId> for ResourceId {
    fn from(layer_id: LayerId) -> Self {
        ResourceId::Layer(layer_id)
    }
}

impl From<LayerCollectionId> for ResourceId {
    fn from(layer_collection_id: LayerCollectionId) -> Self {
        ResourceId::LayerCollection(layer_collection_id)
    }
}

impl From<ProjectId> for ResourceId {
    fn from(project_id: ProjectId) -> Self {
        ResourceId::Project(project_id)
    }
}

impl From<DatasetId> for ResourceId {
    fn from(dataset_id: DatasetId) -> Self {
        ResourceId::DatasetId(dataset_id)
    }
}

impl From<DataProviderId> for ResourceId {
    fn from(provider_id: DataProviderId) -> Self {
        ResourceId::DataProvider(provider_id)
    }
}

impl TryFrom<(String, String)> for ResourceId {
    type Error = Error;

    fn try_from(value: (String, String)) -> Result<Self> {
        Ok(match value.0.as_str() {
            "layer" => ResourceId::Layer(LayerId(value.1)),
            "layerCollection" => ResourceId::LayerCollection(LayerCollectionId(value.1)),
            "project" => ResourceId::Project(ProjectId(
                Uuid::from_str(&value.1).context(error::Uuid { id: &value.1 })?,
            )),
            "dataset" => ResourceId::DatasetId(DatasetId(
                Uuid::from_str(&value.1).context(error::Uuid { id: &value.1 })?,
            )),
            "provider" => ResourceId::DataProvider(DataProviderId(
                Uuid::from_str(&value.1).context(error::Uuid { id: &value.1 })?,
            )),
            _ => {
                return Err(Error::InvalidResourceId {
                    resource_type: value.0,
                    resource_id: value.1,
                });
            }
        })
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct PermissionListing {
    pub resource_id: ResourceId,
    pub role: Role,
    pub permission: Permission,
}

#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)),
    module(permission_error)
)]
pub enum PermissionDbError {
    #[snafu(display("Permission {permission} for resource {resource_id} denied."))]
    #[classify(permission_denied)]
    PermissionDenied {
        resource_id: ResourceId,
        permission: Permission,
    },
    /// The resource does not exist, or the user has no permission on it at all, which is
    /// answered alike so that the answer does not reveal whether it exists.
    #[snafu(display("Resource {resource_id} does not exist or is not accessible."))]
    #[classify(not_found)]
    ResourceNotFound { resource_id: ResourceId },
    #[snafu(display("Must be admin to perform this action."))]
    #[classify(permission_denied)]
    MustBeAdmin,
    #[snafu(display(
        "Permission {permission} for resource {resource_id} and roles {} not found.", role_ids.iter().map(std::string::ToString::to_string).collect::<Vec<String>>().join(", ")
    ))]
    #[classify(not_found)]
    PermissionNotFound {
        resource_id: ResourceId,
        permission: Permission,
        role_ids: Vec<RoleId>,
    },
    #[snafu(display("Cannot revoke own permission"))]
    #[classify(invalid_input)]
    CannotRevokeOwnPermission,
    #[snafu(display("Cannot grant Owner permission, because there can only be one owner."))]
    #[classify(invalid_input)]
    CannotGrantOwnerPermission,
    #[snafu(display("Resource Id {resource_id} is not a valid Uuid."))]
    #[classify(invalid_input)]
    ResourceIdIsNotAValidUuid { resource_id: String },
    #[snafu(display("Cannot make the user the owner of resource {resource}"))]
    #[classify(wrapping)]
    CreateResource {
        resource: ResourceId,
        source: DbError,
    },
    #[snafu(display("Cannot check the permission {permission} for resource {resource}"))]
    #[classify(wrapping)]
    CheckPermission {
        resource: ResourceId,
        permission: Permission,
        source: DbError,
    },
    #[snafu(display("Cannot check whether user {user} is an admin"))]
    #[classify(wrapping)]
    CheckAdmin { user: UserId, source: DbError },
    #[snafu(display(
        "Cannot grant the permission {permission} for resource {resource} to role {role}"
    ))]
    #[classify(wrapping)]
    AddPermission {
        role: RoleId,
        resource: ResourceId,
        permission: Permission,
        source: DbError,
    },
    #[snafu(display(
        "Cannot revoke the permission {permission} for resource {resource} from role {role}"
    ))]
    #[classify(wrapping)]
    RemovePermission {
        role: RoleId,
        resource: ResourceId,
        permission: Permission,
        source: DbError,
    },
    #[snafu(display("Cannot remove the permissions for resource {resource}"))]
    #[classify(wrapping)]
    RemovePermissions {
        resource: ResourceId,
        source: DbError,
    },
    #[snafu(display("Cannot list the permissions for resource {resource}"))]
    #[classify(wrapping)]
    ListPermissions {
        resource: ResourceId,
        source: DbError,
    },
}

impl DbDomainError for PermissionDbError {}

/// Management and checking of permissions.
// TODO: accept references of things that are Into<ResourceId> as well
#[async_trait]
pub trait PermissionDb {
    /// Create a new resource. Gives the current user the owner permission.
    async fn create_resource<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
    ) -> Result<(), PermissionDbError>;

    /// Check `permission` for `resource`.
    async fn has_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
    ) -> Result<bool, PermissionDbError>;

    /// Ensure `permission` for `resource` exists. Throws error if not allowed.
    async fn ensure_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError>;

    /// Ensure user is admin
    async fn ensure_admin<R: Into<ResourceId> + Send + Sync>(
        &self,
    ) -> Result<(), PermissionDbError>;

    /// Give `permission` to `role` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn add_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        role: RoleId,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError>;

    /// Remove `permission` from `role` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn remove_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        role: RoleId,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError>;

    /// Remove all `permission` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn remove_permissions<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
    ) -> Result<(), PermissionDbError>;

    /// list all `permission` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn list_permissions<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<PermissionListing>, PermissionDbError>;
}
