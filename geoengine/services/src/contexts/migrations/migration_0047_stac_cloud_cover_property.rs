use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0046_wildlive_cache_auth_scope::Migration0046WildliveCacheAuthScope,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Adds to the STAC provider definition the item property with the cloud cover, so that the
/// multi band GDAL source can filter the items of the provider by it. Existing providers cannot
/// filter through the `NULL` default.
pub struct Migration0047StacCloudCoverProperty;

#[async_trait]
impl Migration for Migration0047StacCloudCoverProperty {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0046WildliveCacheAuthScope.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0047_stac_cloud_cover_property".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0047_stac_cloud_cover_property.sql"))
            .await?;
        Ok(())
    }
}
