use super::processing_graph::{ProcessingGraph, ProcessingGraphId};

use crate::error::Result;
use async_trait::async_trait;

#[async_trait]
pub trait TxProcessingGraphRegistry: Send + Sync {
    async fn register_processing_graph_in_tx(
        &self,
        processing_graph: ProcessingGraph,
        tx: &deadpool_postgres::Transaction<'_>,
    ) -> Result<ProcessingGraphId>;
}

#[async_trait]
pub trait ProcessingGraphRegistry: Send + Sync {
    async fn register_processing_graph(
        &self,
        processing_graph: ProcessingGraph,
    ) -> Result<ProcessingGraphId>;
    async fn load_processing_graph(&self, id: &ProcessingGraphId) -> Result<ProcessingGraph>;
}
