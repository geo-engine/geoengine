use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0047_ml_model_classes_and_dim_order::Migration0047MlModelClassesAndDimOrder,
    error::Result,
    layers::storage::DEFAULT_LAYER_COLLECTION_IDS,
    permissions::{DefaultCollectionPermission, Role},
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Protects the entries that every database has from its creation on (the default roles, the admin user
/// and its admin role, the root and unsorted layer collections and their default permissions)
/// with tables that reference them, so that code and migrations can rely on them.
///
/// Only entries that still exist are protected: a database where an admin removed one keeps working as before.
pub struct Migration0048ProtectDefaultEntries;

#[async_trait]
impl Migration for Migration0048ProtectDefaultEntries {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0047MlModelClassesAndDimOrder.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0048_protect_default_entries".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0048_protect_default_entries.sql"))
            .await?;

        tx.execute(
            "INSERT INTO default_roles (role_id) SELECT id FROM roles WHERE id = ANY($1);",
            &[&Role::default_role_ids().as_slice()],
        )
        .await?;

        tx.execute(
            "
            INSERT INTO default_user_roles (user_id, role_id)
            SELECT user_id, role_id FROM user_roles WHERE user_id = $1 AND role_id = $1;
            ",
            &[&Role::admin_role_id()],
        )
        .await?;

        tx.execute(
            "
            INSERT INTO default_layer_collections (layer_collection_id)
            SELECT id FROM layer_collections WHERE id = ANY($1);
            ",
            &[&DEFAULT_LAYER_COLLECTION_IDS.as_slice()],
        )
        .await?;

        for DefaultCollectionPermission {
            role_id,
            permission,
        } in DefaultCollectionPermission::all()
        {
            tx.execute(
                "
                INSERT INTO default_permissions (role_id, permission, layer_collection_id)
                SELECT role_id, permission, layer_collection_id
                FROM permissions
                WHERE role_id = $1 AND permission = $2 AND layer_collection_id = ANY($3);
                ",
                &[
                    &role_id,
                    &permission,
                    &DEFAULT_LAYER_COLLECTION_IDS.as_slice(),
                ],
            )
            .await?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::get_config_element,
        contexts::{
            migrate_database,
            migrations::{
                Migration0016MergeProviders,
                database_migration::tests::create_migration_0015_snapshot, migrations_by_range,
            },
        },
        layers::storage::{INTERNAL_LAYER_DB_ROOT_COLLECTION_ID, UNSORTED_COLLECTION_ID},
        util::postgres::DatabaseConnectionConfig,
    };
    use bb8_postgres::{PostgresConnectionManager, bb8::Pool};
    use tokio_postgres::{NoTls, error::SqlState};

    #[tokio::test]
    async fn it_protects_the_default_entries_that_still_exist() {
        let postgres_config = get_config_element::<crate::config::Postgres>().unwrap();
        let db_config = DatabaseConnectionConfig::from(postgres_config);
        let pg_mgr = PostgresConnectionManager::new(db_config.pg_config(), NoTls);
        let pool = Pool::builder().max_size(1).build(pg_mgr).await.unwrap();
        let mut conn = pool.get().await.unwrap();

        create_migration_0015_snapshot(&mut conn).await.unwrap();
        migrate_database(
            &mut conn,
            &migrations_by_range(
                &Migration0016MergeProviders.version(),
                &Migration0047MlModelClassesAndDimOrder.version(),
            ),
        )
        .await
        .unwrap();

        // an admin did not want anonymous users to see the layers
        conn.execute(
            "DELETE FROM permissions WHERE role_id = $1 AND layer_collection_id = $2;",
            &[
                &Role::anonymous_role_id(),
                &INTERNAL_LAYER_DB_ROOT_COLLECTION_ID,
            ],
        )
        .await
        .unwrap();

        migrate_database(&mut conn, &[Box::new(Migration0048ProtectDefaultEntries)])
            .await
            .unwrap();

        for (table, expected_rows) in [
            ("default_roles", 3),
            ("default_user_roles", 1),
            ("default_layer_collections", 2),
            // migration 0022 already removed the permissions on the unsorted collection
            ("default_permissions", 2),
        ] {
            let rows: i64 = conn
                .query_one(&format!("SELECT count(*) FROM {table};"), &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(rows, expected_rows, "rows in {table}");
        }

        let protected_deletes: [(&str, &(dyn tokio_postgres::types::ToSql + Sync)); 4] = [
            (
                "DELETE FROM roles WHERE id = $1;",
                &Role::anonymous_role_id(),
            ),
            ("DELETE FROM users WHERE id = $1;", &Role::admin_role_id()),
            (
                "DELETE FROM layer_collections WHERE id = $1;",
                &UNSORTED_COLLECTION_ID,
            ),
            (
                "DELETE FROM permissions WHERE layer_collection_id = $1;",
                &INTERNAL_LAYER_DB_ROOT_COLLECTION_ID,
            ),
        ];
        for (statement, id) in protected_deletes {
            let error = conn.execute(statement, &[id]).await.unwrap_err();
            assert_eq!(
                error.code(),
                Some(&SqlState::RESTRICT_VIOLATION),
                "{statement} should be refused, but failed with {error:?}"
            );
        }
    }
}
