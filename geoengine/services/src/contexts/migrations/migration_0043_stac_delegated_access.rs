use super::{
    Migration0042StacNetcdfAssets,
    database_migration::{DatabaseVersion, Migration},
};
use crate::error::Result;
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Adds opt-in STAC delegation settings and records the issuing realm of new OIDC sessions.
pub struct Migration0043StacDelegatedAccess;

#[async_trait]
impl Migration for Migration0043StacDelegatedAccess {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0042StacNetcdfAssets.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0043_stac_delegated_access".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0043_stac_delegated_access.sql"))
            .await?;
        Ok(())
    }
}
