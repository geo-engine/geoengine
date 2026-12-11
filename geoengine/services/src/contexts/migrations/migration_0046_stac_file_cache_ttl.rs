use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0045_stac_time_bounds::Migration0045StacTimeBounds,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Adds to the STAC provider definition how long its files do not change under their path, so
/// that block reads keep their blocks longer than the tiles. Existing providers keep the old
/// behaviour through the `NULL` default.
pub struct Migration0046StacFileCacheTtl;

#[async_trait]
impl Migration for Migration0046StacFileCacheTtl {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0045StacTimeBounds.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0046_stac_file_cache_ttl".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0046_stac_file_cache_ttl.sql"))
            .await?;
        Ok(())
    }
}
