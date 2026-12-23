use crate::error::{self, Error, Result};
use crate::identifier;
use crate::layers::listing::LayerCollectionId;
use crate::layers::storage::DEFAULT_LAYER_COLLECTION_IDS;
use crate::machine_learning::MlModelId;
use crate::projects::ProjectId;
use crate::users::UserId;
use async_trait::async_trait;
use geoengine_datatypes::dataset::{DataProviderId, DatasetId, LayerId};
use geoengine_error::classified_error;
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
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

    /// The roles that every database has from its creation on.
    ///
    /// Code and migrations rely on them, so they cannot be removed.
    /// The table `default_roles` enforces this in the database as well.
    pub fn default_role_ids() -> [RoleId; 3] {
        [
            Self::admin_role_id(),
            Self::registered_user_role_id(),
            Self::anonymous_role_id(),
        ]
    }

    /// Whether the role is one of the [`Self::default_role_ids`].
    pub fn is_default_role(role_id: RoleId) -> bool {
        Self::default_role_ids().contains(&role_id)
    }

    /// Whether revoking the role from the user would break an assignment that code relies on.
    ///
    /// The admin user keeps the admin role, so that there is always an admin.
    /// Registered and anonymous users keep the role of their kind of user, which gives them access to shared data.
    pub fn is_default_assignment(role_id: RoleId, user_id: UserId) -> bool {
        let is_admin_users_admin_role =
            role_id == Self::admin_role_id() && RoleId::from(user_id) == Self::admin_role_id();

        is_admin_users_admin_role
            || role_id == Self::registered_user_role_id()
            || role_id == Self::anonymous_role_id()
    }
}

/// A permission that every database has on each of the default layer collections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultCollectionPermission {
    pub role_id: RoleId,
    pub permission: Permission,
}

impl DefaultCollectionPermission {
    /// The admin owns the default layer collections, and registered and anonymous users can read them.
    ///
    /// The table `default_permissions` protects them in the database as well.
    pub fn all() -> [Self; 3] {
        [
            Self {
                role_id: Role::admin_role_id(),
                permission: Permission::Owner,
            },
            Self {
                role_id: Role::registered_user_role_id(),
                permission: Permission::Read,
            },
            Self {
                role_id: Role::anonymous_role_id(),
                permission: Permission::Read,
            },
        ]
    }
}

fn is_default_permission(role_id: RoleId, resource: &ResourceId, permission: &Permission) -> bool {
    is_default_layer_collection(resource)
        && DefaultCollectionPermission::all().contains(&DefaultCollectionPermission {
            role_id,
            permission: permission.clone(),
        })
}

fn is_default_layer_collection(resource: &ResourceId) -> bool {
    let ResourceId::LayerCollection(collection) = resource else {
        return false;
    };

    Uuid::from_str(&collection.0)
        .is_ok_and(|collection_id| DEFAULT_LAYER_COLLECTION_IDS.contains(&collection_id))
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize, Clone, Hash, ToSchema, ToSql, FromSql)]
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
    pub fn allows(&self, permission: &Permission) -> bool {
        self == permission || (self == &Permission::Owner)
    }

    /// Return the implied permissions for the given permission.
    pub fn implied_permissions(&self) -> Vec<Permission> {
        match self {
            Permission::Read => vec![Permission::Read],
            Permission::Owner => vec![Permission::Owner, Permission::Read],
        }
    }

    /// Return the required permissions for the given permission.
    /// One of the returned permissions must be granted to the user.
    pub fn required_permissions(&self) -> Vec<Permission> {
        match self {
            Permission::Read => vec![Permission::Owner, Permission::Read],
            Permission::Owner => vec![Permission::Owner],
        }
    }

    pub fn is_owner(&self) -> bool {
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
            "project" => {
                ResourceId::Project(ProjectId(Uuid::from_str(&value.1).context(error::Uuid)?))
            }
            "dataset" => {
                ResourceId::DatasetId(DatasetId(Uuid::from_str(&value.1).context(error::Uuid)?))
            }
            "provider" => ResourceId::DataProvider(DataProviderId(
                Uuid::from_str(&value.1).context(error::Uuid)?,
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

#[classified_error(strict)]
pub enum PermissionDbError {
    #[error(
        permission_denied,
        "Permission {permission} for resource {resource_id} denied."
    )]
    PermissionDenied {
        resource_id: ResourceId,
        permission: Permission,
    },
    /// The resource does not exist, or the user has no permission on it at all, which is
    /// answered alike so that the answer does not reveal whether it exists.
    #[error(
        not_found,
        "Resource {resource_id} does not exist or is not accessible."
    )]
    ResourceNotFound { resource_id: ResourceId },
    #[error(permission_denied, "Must be admin to perform this action.")]
    MustBeAdmin,
    #[error(
        not_found,
        "Permission {permission} for resource {resource_id} and roles {} not found.",
        role_ids.iter().map(std::string::ToString::to_string).collect::<Vec<String>>().join(", ")
    )]
    PermissionNotFound {
        resource_id: ResourceId,
        permission: Permission,
        role_ids: Vec<RoleId>,
    },
    #[error(invalid_input, "Cannot revoke own permission")]
    CannotRevokeOwnPermission,
    #[error(
        invalid_input,
        "Cannot grant Owner permission, because there can only be one owner."
    )]
    CannotGrantOwnerPermission,
    #[error(
        invalid_input,
        "Cannot revoke permission {permission} of role {role_id} for resource {resource_id}, because it is a default permission."
    )]
    CannotRevokeDefaultPermission {
        role_id: RoleId,
        resource_id: ResourceId,
        permission: Permission,
    },
    #[error(
        invalid_input,
        "Cannot revoke all permissions for resource {resource_id}, because it has default permissions."
    )]
    CannotRevokeDefaultPermissions { resource_id: ResourceId },
    #[error(not_found, "Role with id {role_id} does not exist.")]
    RoleIdDoesNotExist { role_id: RoleId },
    #[error(invalid_input, "Resource Id {resource_id} is not a valid Uuid.")]
    ResourceIdIsNotAValidUuid { resource_id: String },
    #[error(internal, "An unexpected database error occurred.")]
    Postgres { source: tokio_postgres::Error },
    #[error(with = crate::error::bb8_classification, "An unexpected database error occurred.")]
    Bb8 {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
}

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
