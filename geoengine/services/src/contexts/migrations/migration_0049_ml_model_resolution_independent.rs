use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0048_gdal_tile_size::Migration0048GdalTileSize, error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration adds to the metadata of ML models whether a model may run on overview levels.
/// Existing models get `true`, so layers that use them keep their behaviour.
pub struct Migration0049MlModelResolutionIndependent;

#[async_trait]
impl Migration for Migration0049MlModelResolutionIndependent {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0048GdalTileSize.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0049_ml_model_resolution_independent".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!(
            "migration_0049_ml_model_resolution_independent.sql"
        ))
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
                Migration0016MergeProviders,
                database_migration::tests::create_migration_0015_snapshot, migrations_by_range,
            },
        },
        util::postgres::DatabaseConnectionConfig,
    };

    use super::*;

    #[tokio::test]
    async fn it_marks_existing_models_as_resolution_independent() {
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
                &Migration0048GdalTileSize.version(),
            ),
        )
        .await
        .unwrap();

        conn.batch_execute(include_str!("migration_0049_test_data.sql"))
            .await
            .unwrap();

        let tx = conn.transaction().await.unwrap();

        Migration0049MlModelResolutionIndependent
            .migrate(&tx)
            .await
            .unwrap();

        let flags: Vec<(String, Option<bool>)> = tx
            .query(
                "SELECT (name).name, (metadata).resolution_independent FROM ml_models ORDER BY (name).name",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();

        // a model without metadata stays without
        assert_eq!(
            flags,
            vec![
                ("model".to_string(), Some(true)),
                ("no_metadata".to_string(), None)
            ]
        );
    }
}
