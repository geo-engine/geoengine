use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0046_wildlive_cache_auth_scope::Migration0046WildliveCacheAuthScope,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Adds to a model's metadata the measurement of its output, e.g. the class names of a classification,
/// which the model file does not contain, and the order of its input dimensions, so that models with
/// the bands first (as `PyTorch` exports them) can run. Existing models keep a unitless output and the
/// bands last, as before.
pub struct Migration0047MlModelClassesAndDimOrder;

#[async_trait]
impl Migration for Migration0047MlModelClassesAndDimOrder {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0046WildliveCacheAuthScope.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0047_ml_model_classes_and_dim_order".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!(
            "migration_0047_ml_model_classes_and_dim_order.sql"
        ))
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bb8_postgres::{PostgresConnectionManager, bb8::Pool};
    use geoengine_datatypes::primitives::Measurement;
    use geoengine_operators::machine_learning::MlModelInputDimOrder;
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
    async fn it_keeps_the_behaviour_of_existing_models() {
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
                &Migration0046WildliveCacheAuthScope.version(),
            ),
        )
        .await
        .unwrap();

        conn.batch_execute(include_str!("migration_0047_test_data.sql"))
            .await
            .unwrap();

        let tx = conn.transaction().await.unwrap();
        Migration0047MlModelClassesAndDimOrder
            .migrate(&tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        // the attributes only, later migrations add more to the type
        let row = conn
            .query_one(
                "SELECT (metadata).output_measurement, (metadata).input_dim_order FROM ml_models",
                &[],
            )
            .await
            .unwrap();
        assert_eq!(row.get::<_, Measurement>(0), Measurement::Unitless);
        assert_eq!(
            row.get::<_, MlModelInputDimOrder>(1),
            MlModelInputDimOrder::BandsLast
        );
    }
}
