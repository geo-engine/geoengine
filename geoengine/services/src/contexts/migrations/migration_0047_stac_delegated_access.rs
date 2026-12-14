use super::{
    Migration0046WildliveCacheAuthScope,
    database_migration::{DatabaseVersion, Migration},
};
use crate::error::Result;
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// Records the issuer and refresh timing of OIDC sessions for STAC delegation.
pub struct Migration0047StacDelegatedAccess;

#[async_trait]
impl Migration for Migration0047StacDelegatedAccess {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0046WildliveCacheAuthScope.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0047_stac_delegated_access".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0047_stac_delegated_access.sql"))
            .await?;
        Ok(())
    }
}
