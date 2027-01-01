use super::database_migration::{DatabaseVersion, Migration};
use crate::{
    contexts::migrations::migration_0047_ml_model_classes_and_dim_order::Migration0047MlModelClassesAndDimOrder,
    error::Result,
};
use async_trait::async_trait;
use tokio_postgres::Transaction;

/// This migration moves the per-file data of an `MultiDimensionalGdalSource` out of the dataset's
/// meta data and into a `dataset_md_tiles` table, mirroring how `MultiBandGdalSource`
/// stores its tiles. The meta data itself becomes a typed composite carrying only the
/// result descriptor, the variables and the dataset-level property `presentation`.
pub struct Migration0048MdDatasetTiles;

#[async_trait]
impl Migration for Migration0048MdDatasetTiles {
    fn prev_version(&self) -> Option<DatabaseVersion> {
        Some(Migration0047MlModelClassesAndDimOrder.version())
    }

    fn version(&self) -> DatabaseVersion {
        "0048_md_dataset_tiles".into()
    }

    async fn migrate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.batch_execute(include_str!("migration_0048_md_dataset_tiles.sql"))
            .await?;

        Ok(())
    }
}
