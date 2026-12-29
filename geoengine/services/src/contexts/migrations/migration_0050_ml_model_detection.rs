use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0049_ml_model_resolution_independent::Migration0049MlModelResolutionIndependent,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration adds to the metadata of ML models how a detection model's outputs are read into
/// boxes. Existing models are raster models and get `NULL`.
pub struct Migration0050MlModelDetection;

#[async_trait]
impl Migration for Migration0050MlModelDetection {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0049MlModelResolutionIndependent.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0050_ml_model_detection".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0050_ml_model_detection.sql"))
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
                Migration0016MergeProviders, Migration0048GdalTileSize,
                database_migration::tests::create_migration_0015_snapshot, migrations_by_range,
            },
        },
        util::postgres::DatabaseConnectionConfig,
    };

    use super::*;

    #[tokio::test]
    async fn it_leaves_existing_models_without_detection() {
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
        Migration0050MlModelDetection.migrate(&tx).await.unwrap();

        let detections: Vec<(String, bool, bool)> = tx
            .query(
                "SELECT (name).name, metadata IS NULL, (metadata).detection IS NULL FROM ml_models ORDER BY (name).name",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();

        assert_eq!(
            detections,
            vec![
                ("model".to_string(), false, true),
                ("no_metadata".to_string(), true, true)
            ]
        );
    }
}
