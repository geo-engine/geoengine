use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0045_stac_time_bounds::Migration0045StacTimeBounds,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration adds an optional tile size override to GDAL dataset parameters.
/// Existing datasets get `NULL`, so they keep using the configured default tile size.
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
