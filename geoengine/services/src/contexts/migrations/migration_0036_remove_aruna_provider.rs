use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0035_stac_grid::Migration0035StacGrid,
    error::{ArunaProvidersExist, Error},
    util::postgres::DbResult,
};
use async_trait::async_trait;
use snafu::ensure;
use tokio_postgres::Transaction;

/// Removes the obsolete Aruna provider database type.
/// Fails if Aruna providers still exist, so they are not deleted silently.
pub struct Migration0036RemoveArunaProvider;

#[async_trait]
impl Migration for Migration0036RemoveArunaProvider {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0035StacGrid.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0036_remove_aruna_provider".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error> {
        let providers: Vec<String> = tx
            .query(
                "SELECT id, name FROM layer_providers WHERE ((definition).aruna_data_provider_definition).id IS NOT NULL",
                &[],
            )
            .await?
            .iter()
            .map(|row| format!("({}, {})", row.get::<_, uuid::Uuid>(0), row.get::<_, String>(1)))
            .collect();
        ensure!(providers.is_empty(), ArunaProvidersExist { providers });

        tx.batch_execute(include_str!("migration_0036_remove_aruna_provider.sql"))
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bb8_postgres::{PostgresConnectionManager, bb8::Pool};
    use tokio_postgres::NoTls;

    use crate::{
        config::get_config_element,
        contexts::{
            migrate_database,
            migrations::{
                Migration0016MergeProviders, Migration0035StacGrid,
                database_migration::tests::create_migration_0015_snapshot, migrations_by_range,
            },
        },
        util::postgres::DatabaseConnectionConfig,
        util::postgres::DbActionError,
    };

    use super::*;

    #[tokio::test]
    async fn it_refuses_to_migrate_with_existing_aruna_providers() {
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
                &Migration0035StacGrid.version(),
            ),
        )
        .await
        .unwrap();

        conn.execute(include_str!("migration_0036_test_data.sql"), &[])
            .await
            .unwrap();

        let aruna_provider_count: i64 = conn
            .query_one(
                "SELECT COUNT(*) FROM layer_providers WHERE ((definition).aruna_data_provider_definition).id IS NOT NULL",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(aruna_provider_count, 1);

        let tx = conn.transaction().await.unwrap();
        let DbActionError::Domain(err) = Migration0036RemoveArunaProvider
            .migrate(&tx)
            .await
            .unwrap_err()
        else {
            panic!("the migration should fail because of the Aruna provider");
        };
        assert!(
            err.to_string()
                .contains("(ad12176c-29bd-43c2-a3db-05271386da61, Aruna test provider)"),
            "{err}"
        );
        tx.rollback().await.unwrap();

        conn.execute(
            "DELETE FROM layer_providers WHERE id = 'ad12176c-29bd-43c2-a3db-05271386da61'",
            &[],
        )
        .await
        .unwrap();

        let tx = conn.transaction().await.unwrap();
        Migration0036RemoveArunaProvider.migrate(&tx).await.unwrap();
        tx.commit().await.unwrap();
    }
}
