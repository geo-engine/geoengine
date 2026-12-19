use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::Migration0023WildliveOidc, error::Error, util::postgres::DbResult,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration reworks the raster result descritptor and some other small changes from the rewrite branch
pub struct Migration0024RasterResultDesc;

#[async_trait]
impl Migration for Migration0024RasterResultDesc {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0023WildliveOidc.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0024_raster_result_desc".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error> {
        tx.batch_execute(include_str!("migration_0024_remove_stack_zone_band.sql"))
            .await?;

        tx.batch_execute(include_str!("migration_0024_raster_result_desc.sql"))
            .await?;
        Ok(())
    }
}
