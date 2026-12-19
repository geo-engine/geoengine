use super::{
    Permission, PermissionDb, PermissionDbError, PermissionListing, ResourceId, RoleId,
    permission_error,
};
use crate::contexts::PostgresDb;
use crate::error::Result;
use crate::permissions::Role;
use crate::util::postgres::{DbResult, PostgresErrorExt};
use async_trait::async_trait;
use geoengine_macros::db_action;
use snafu::ensure;
use tokio_postgres::{
    Socket,
    tls::{MakeTlsConnect, TlsConnect},
};
use uuid::Uuid;

// TODO: a postgres specific permission db trait that allows re-using connections and transactions

trait ResourceTypeName {
    fn resource_type_name(&self) -> &'static str;

    fn uuid(&self) -> Result<Uuid, PermissionDbError>;
}

impl ResourceTypeName for ResourceId {
    fn resource_type_name(&self) -> &'static str {
        match self {
            ResourceId::Layer(_) => "layer_id",
            ResourceId::LayerCollection(_) => "layer_collection_id",
            ResourceId::Project(_) => "project_id",
            ResourceId::DatasetId(_) => "dataset_id",
            ResourceId::MlModel(_) => "ml_model_id",
            ResourceId::DataProvider(_) => "provider_id",
        }
    }

    fn uuid(&self) -> Result<Uuid, PermissionDbError> {
        match self {
            ResourceId::Layer(id) => {
                Uuid::parse_str(&id.0).map_err(|_| PermissionDbError::ResourceIdIsNotAValidUuid {
                    resource_id: id.0.clone(),
                })
            }
            ResourceId::LayerCollection(id) => {
                Uuid::parse_str(&id.0).map_err(|_| PermissionDbError::ResourceIdIsNotAValidUuid {
                    resource_id: id.0.clone(),
                })
            }
            ResourceId::Project(id) => Ok(id.0),
            ResourceId::DatasetId(id) => Ok(id.0),
            ResourceId::MlModel(id) => Ok(id.0),
            ResourceId::DataProvider(id) => Ok(id.0),
        }
    }
}

/// internal functionality for transactional permission db
///
/// In contrast to the `PermissionDb` this is not to be used by services but only by the `PostgresDb` internally.
/// This is because services do not know about database transactions.
#[async_trait]
pub trait TxPermissionDb {
    /// Create a new resource. Gives the current user the owner permission.
    async fn create_resource_in_tx(
        &self,
        resource: &ResourceId,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    /// Check `permission` for `resource`.
    async fn has_permission_in_tx<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<bool, PermissionDbError>;

    /// Ensure `permission` for `resource` exists. Throws error if not allowed.
    async fn ensure_permission_in_tx(
        &self,
        resource: ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    /// Ensure user is admin
    async fn ensure_admin_in_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    /// Give `permission` to `role` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn add_permission_in_tx(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    /// Remove `permission` from `role` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn remove_permission_in_tx(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    /// Remove all `permission` for `resource`.
    /// Requires `Owner` permission for `resource`.
    async fn remove_permissions_in_tx(
        &self,
        resource: &ResourceId,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError>;

    async fn list_permissions_in_tx(
        &self,
        resource: &ResourceId,
        offset: u32,
        limit: u32,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<Vec<PermissionListing>, PermissionDbError>;
}

/// Whether `resource` exists: every resource has at least the permission of its owner.
async fn resource_exists_in_tx(
    resource: &ResourceId,
    tx: &tokio_postgres::Transaction<'_>,
) -> DbResult<bool, PermissionDbError> {
    let stmt = tx
        .prepare(&format!(
            "SELECT EXISTS(SELECT 1 FROM permissions WHERE {resource_type} = $1);",
            resource_type = resource.resource_type_name()
        ))
        .await?;
    let exists = tx.query_one(&stmt, &[&resource.uuid()?]).await?.get(0);
    Ok(exists)
}

impl<Tls> PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// Checks `permission` for `resource`, see [`TxPermissionDb::has_permission_in_tx`].
    async fn has_resource_permission_in_tx(
        &self,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<bool, PermissionDbError> {
        // TODO: perform join to get all roles of a user instead of using the roles from the session object?
        let stmt = tx
            .prepare(&format!(
                "
            SELECT COUNT(*) FROM permissions WHERE role_id = ANY($1) AND permission = ANY($2) AND {resource_type} = $3;",
                resource_type = resource.resource_type_name()
            ))
            .await?;

        let row = tx
            .query_opt(
                &stmt,
                &[
                    &self.session.roles,
                    &permission.required_permissions(),
                    &resource.uuid()?,
                ],
            )
            .await?
            .ok_or_else(|| PermissionDbError::PermissionNotFound {
                permission,
                resource_id: resource.clone(),
                role_ids: self.session.roles.clone(),
            })?;

        Ok(row.get::<usize, i64>(0) > 0)
    }

    /// Ensures `permission` for `resource`, see [`TxPermissionDb::ensure_permission_in_tx`].
    ///
    /// It clones `resource` only for an error, since it runs for every permission check.
    async fn ensure_resource_permission_in_tx(
        &self,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        let has_permission = self
            .has_resource_permission_in_tx(resource, permission, tx)
            .await?;

        if has_permission {
            return Ok(());
        }

        // Someone who may read the resource knows that it exists, so only the missing permission
        // is denied.
        let has_any_permission = permission != Permission::Read
            && self
                .has_resource_permission_in_tx(resource, Permission::Read, tx)
                .await?;
        if has_any_permission {
            return permission_error::PermissionDenied {
                permission,
                resource_id: resource.clone(),
            }
            .fail()
            .map_err(Into::into);
        }

        // Without any permission, a resource that exists is answered like one that does not, so
        // that the answer does not reveal its existence.
        // Admins may know of every resource, so they learn whether it exists: every resource has
        // at least the permission of its owner, so a resource without any permission does not.
        if self.session.is_admin() && resource_exists_in_tx(resource, tx).await? {
            return permission_error::PermissionDenied {
                permission,
                resource_id: resource.clone(),
            }
            .fail()
            .map_err(Into::into);
        }

        permission_error::ResourceNotFound {
            resource_id: resource.clone(),
        }
        .fail()
        .map_err(Into::into)
    }
}

#[async_trait]
impl<Tls> TxPermissionDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn create_resource_in_tx(
        &self,
        resource: &ResourceId,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        let stmt = tx
            .prepare(&format!(
                "
            INSERT INTO permissions (role_id, permission, {resource_type})
            VALUES ($1, $2, $3) ON CONFLICT DO NOTHING;",
                resource_type = resource.resource_type_name()
            ))
            .await?;

        tx.execute(
            &stmt,
            &[
                &RoleId::from(self.session.user.id),
                &Permission::Owner,
                &resource.uuid()?,
            ],
        )
        .await?;

        Ok(())
    }

    async fn has_permission_in_tx<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<bool, PermissionDbError> {
        self.has_resource_permission_in_tx(&resource.into(), permission, tx)
            .await
    }

    async fn ensure_permission_in_tx(
        &self,
        resource: ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        self.ensure_resource_permission_in_tx(&resource, permission, tx)
            .await
    }

    async fn ensure_admin_in_tx(
        &self,
        _tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        ensure!(self.session.is_admin(), permission_error::MustBeAdmin);

        Ok(())
    }

    async fn add_permission_in_tx(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        self.ensure_resource_permission_in_tx(resource, Permission::Owner, tx)
            .await?;

        let stmt = tx
            .prepare(&format!(
                "
            INSERT INTO permissions (role_id, permission, {resource_type})
            VALUES ($1, $2, $3) ON CONFLICT DO NOTHING;",
                resource_type = resource.resource_type_name()
            ))
            .await?;

        tx.execute(&stmt, &[&role, &permission, &resource.uuid()?])
            .await
            .map_foreign_key_violation("permissions", "role_id", || {
                PermissionDbError::RoleIdDoesNotExist { role_id: role }
            })?;

        Ok(())
    }

    async fn remove_permission_in_tx(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        self.ensure_resource_permission_in_tx(resource, Permission::Owner, tx)
            .await?;

        ensure!(
            role != RoleId::from(self.session.user.id),
            permission_error::CannotRevokeOwnPermission,
        );

        let stmt = tx
            .prepare(&format!(
                "
            DELETE FROM permissions WHERE role_id = $1 AND permission = $2 AND {resource_type} = $3;",
                resource_type = resource.resource_type_name()
            ))
            .await?;

        tx.execute(&stmt, &[&role, &permission, &resource.uuid()?])
            .await?;

        Ok(())
    }

    async fn remove_permissions_in_tx(
        &self,
        resource: &ResourceId,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<(), PermissionDbError> {
        self.ensure_resource_permission_in_tx(resource, Permission::Owner, tx)
            .await?;

        let stmt = tx
            .prepare(&format!(
                "
            DELETE FROM permissions WHERE {resource_type} = $3;",
                resource_type = resource.resource_type_name()
            ))
            .await?;

        tx.execute(&stmt, &[&resource.uuid()?]).await?;

        Ok(())
    }

    async fn list_permissions_in_tx(
        &self,
        resource: &ResourceId,
        offset: u32,
        limit: u32,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<Vec<PermissionListing>, PermissionDbError> {
        self.ensure_resource_permission_in_tx(resource, Permission::Read, tx)
            .await?;

        // Owners see all permissions, Readers only permissions from roles they are assigned to.
        // Owner Permissions are always returned first so Owners know immediately that they are
        // an owner of the resource when the first entry is an Owner permission.
        let is_owner = self
            .has_resource_permission_in_tx(resource, Permission::Owner, tx)
            .await?;

        let stmt = tx
            .prepare(&format!(
                "
            SELECT
                r.id, r.name, p.permission
            FROM
                permissions p JOIN {roles} r ON (p.role_id = r.id)
            WHERE
                {resource_type} = $1
            ORDER BY p.permission DESC, r.name ASC
            OFFSET $2
            LIMIT $3;",
                resource_type = resource.resource_type_name(),
                roles = if is_owner {
                    "roles"
                } else {
                    "(SELECT r.id, r.name \
                    FROM user_roles ur JOIN roles r ON (ur.role_id = r.id) \
                    WHERE ur.user_id = $4)"
                }
            ))
            .await?;

        let rows = if is_owner {
            tx.query(
                &stmt,
                &[&resource.uuid()?, &(i64::from(offset)), &(i64::from(limit))],
            )
            .await?
        } else {
            tx.query(
                &stmt,
                &[
                    &resource.uuid()?,
                    &(i64::from(offset)),
                    &(i64::from(limit)),
                    &self.session.user.id,
                ],
            )
            .await?
        };

        let permissions = rows
            .into_iter()
            .map(|row| PermissionListing {
                resource_id: resource.clone(),
                role: Role {
                    id: row.get(0),
                    name: row.get(1),
                },
                permission: row.get(2),
            })
            .collect();

        Ok(permissions)
    }
}

impl<Tls> PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // The actions of `PermissionDb` on the converted id: the context clones it only on a failure
    // of the database, since permission checks run for every request.

    #[db_action(with = || permission_error::CreateResource { resource: resource.clone() })]
    async fn create_resource_by_id(&self, resource: &ResourceId) -> Result<(), PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        self.create_resource_in_tx(resource, &tx).await?;

        tx.commit().await?;

        Ok(())
    }

    #[db_action(
        with = || permission_error::CheckPermission { resource: resource.clone(), permission }
    )]
    async fn has_permission_by_id(
        &self,
        resource: &ResourceId,
        permission: Permission,
    ) -> Result<bool, PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        let result = self
            .has_resource_permission_in_tx(resource, permission, &tx)
            .await?;

        tx.commit().await?;

        Ok(result)
    }

    #[db_action(
        with = || permission_error::CheckPermission { resource: resource.clone(), permission }
    )]
    async fn ensure_permission_by_id(
        &self,
        resource: &ResourceId,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.ensure_resource_permission_in_tx(resource, permission, &tx)
            .await?;

        tx.commit().await?;

        Ok(())
    }

    #[db_action(
        with = || permission_error::AddPermission { role, resource: resource.clone(), permission }
    )]
    async fn add_permission_by_id(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        ensure!(
            permission != Permission::Owner,
            permission_error::CannotGrantOwnerPermission
        );

        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.add_permission_in_tx(role, resource, permission, &tx)
            .await?;

        tx.commit().await?;

        Ok(())
    }

    #[db_action(
        with = || permission_error::RemovePermission {
            role,
            resource: resource.clone(),
            permission,
        }
    )]
    async fn remove_permission_by_id(
        &self,
        role: RoleId,
        resource: &ResourceId,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.remove_permission_in_tx(role, resource, permission, &tx)
            .await?;

        tx.commit().await?;

        Ok(())
    }

    #[db_action(with = || permission_error::RemovePermissions { resource: resource.clone() })]
    async fn remove_permissions_by_id(
        &self,
        resource: &ResourceId,
    ) -> Result<(), PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.remove_permissions_in_tx(resource, &tx).await?;

        tx.commit().await?;

        Ok(())
    }

    #[db_action(with = || permission_error::ListPermissions { resource: resource.clone() })]
    async fn list_permissions_by_id(
        &self,
        resource: &ResourceId,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<PermissionListing>, PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        let permissions = self
            .list_permissions_in_tx(resource, offset, limit, &tx)
            .await?;

        tx.commit().await?;

        Ok(permissions)
    }
}

#[async_trait]
impl<Tls> PermissionDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn create_resource<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
    ) -> Result<(), PermissionDbError> {
        self.create_resource_by_id(&resource.into()).await
    }

    async fn has_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
    ) -> Result<bool, PermissionDbError> {
        self.has_permission_by_id(&resource.into(), permission)
            .await
    }

    async fn ensure_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        self.ensure_permission_by_id(&resource.into(), permission)
            .await
    }

    #[db_action(permission_error::CheckAdmin { user: self.session.user.id })]
    async fn ensure_admin<R: Into<ResourceId> + Send + Sync>(
        &self,
    ) -> Result<(), PermissionDbError> {
        let mut conn = self.conn_pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        self.ensure_admin_in_tx(&tx).await?;

        tx.commit().await?;

        Ok(())
    }

    async fn add_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        role: RoleId,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        self.add_permission_by_id(role, &resource.into(), permission)
            .await
    }

    async fn remove_permission<R: Into<ResourceId> + Send + Sync>(
        &self,
        role: RoleId,
        resource: R,
        permission: Permission,
    ) -> Result<(), PermissionDbError> {
        self.remove_permission_by_id(role, &resource.into(), permission)
            .await
    }

    async fn remove_permissions<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
    ) -> Result<(), PermissionDbError> {
        self.remove_permissions_by_id(&resource.into()).await
    }

    async fn list_permissions<R: Into<ResourceId> + Send + Sync>(
        &self,
        resource: R,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<PermissionListing>, PermissionDbError> {
        self.list_permissions_by_id(&resource.into(), offset, limit)
            .await
    }
}
