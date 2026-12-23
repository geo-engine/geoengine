use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0045_stac_time_bounds::Migration0045StacTimeBounds,
    error::Error, util::postgres::DbResult,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Keys the cached `WildLIVE!` API results by auth scope, because the portal returns different
/// data for anonymous and logged-in users. The cached rows of today are dropped.
pub struct Migration0046WildliveCacheAuthScope;

#[async_trait]
impl Migration for Migration0046WildliveCacheAuthScope {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0045StacTimeBounds.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0046_wildlive_cache_auth_scope".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error> {
        tx.batch_execute(include_str!("migration_0046_wildlive_cache_auth_scope.sql"))
            .await?;
        Ok(())
    }
}
