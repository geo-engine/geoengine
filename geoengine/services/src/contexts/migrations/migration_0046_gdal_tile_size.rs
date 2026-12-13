use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0045_stac_time_bounds::Migration0045StacTimeBounds,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration adds an optional tile size to the meta data of GDAL datasets (static, regular,
/// NetCDF-CF, list and multi-band) and to the datasets of STAC providers, and an optional tile
/// origin to the first four. Existing datasets get `NULL`, so they keep using the configured default
/// tile size and tiles starting at the pixel edge nearest to (0, 0).
pub struct Migration0046GdalTileSize;

#[async_trait]
impl Migration for Migration0046GdalTileSize {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0045StacTimeBounds.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0046_gdal_tile_size".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0046_gdal_tile_size.sql"))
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
    async fn it_adds_an_empty_tile_size_to_every_gdal_meta_data() {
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
                &Migration0045StacTimeBounds.version(),
            ),
        )
        .await
        .unwrap();

        // datasets with every kind of GDAL meta data
        conn.batch_execute(include_str!("migration_0041_test_data.sql"))
            .await
            .unwrap();

        let tx = conn.transaction().await.unwrap();
        Migration0046GdalTileSize.migrate(&tx).await.unwrap();
        tx.commit().await.unwrap();

        let tile_sizes = |name: &'static str| {
            let conn = &conn;
            async move {
                let row = conn
                    .query_one(
                        r"SELECT
                            (meta_data).gdal_meta_data_regular.tile_size.x,
                            (meta_data).gdal_static.tile_size.x,
                            (meta_data).gdal_metadata_net_cdf_cf.tile_size.x,
                            (meta_data).gdal_meta_data_list.tile_size.x,
                            (meta_data).gdal_multi_band.tile_size.x
                        FROM datasets WHERE display_name = $1",
                        &[&name],
                    )
                    .await
                    .unwrap();
                (0..5)
                    .map(|column| row.get::<usize, Option<i64>>(column))
                    .collect::<Vec<_>>()
            }
        };
        // existing datasets keep the configured default
        assert_eq!(tile_sizes("zero").await, vec![None; 5]);

        conn.batch_execute(
            r#"UPDATE datasets SET
                meta_data.gdal_meta_data_regular.tile_size = ROW(1024, 2048)::"TileSize",
                meta_data.gdal_static.tile_size = ROW(1024, 2048)::"TileSize",
                meta_data.gdal_metadata_net_cdf_cf.tile_size = ROW(1024, 2048)::"TileSize",
                meta_data.gdal_meta_data_list.tile_size = ROW(1024, 2048)::"TileSize",
                meta_data.gdal_multi_band.tile_size = ROW(1024, 2048)::"TileSize"
            WHERE display_name = 'zero'"#,
        )
        .await
        .unwrap();
        assert_eq!(tile_sizes("zero").await, vec![Some(2048); 5]);

        // the datasets of the STAC provider in the test data
        let stac_tile_sizes = || async {
            conn.query(
                r"SELECT (d.tile_size).x
                FROM layer_providers,
                    unnest((definition).stac_data_provider_definition.datasets) AS d",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<usize, Option<i64>>(0))
            .collect::<Vec<_>>()
        };
        assert_eq!(stac_tile_sizes().await, vec![None; 3]);
    }
}
