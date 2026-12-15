use super::processing_graph::{ProcessingGraph, ProcessingGraphId};

use crate::error::Result;
use crate::util::postgres::{DbDomainError, DbError, DbResult};
use async_trait::async_trait;
use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[async_trait]
pub trait TxProcessingGraphRegistry: Send + Sync {
    async fn register_processing_graph_in_tx(
        &self,
        processing_graph: ProcessingGraph,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> DbResult<ProcessingGraphId, crate::error::Error>;
}

#[async_trait]
pub trait ProcessingGraphRegistry: Send + Sync {
    async fn register_processing_graph(
        &self,
        processing_graph: ProcessingGraph,
    ) -> Result<ProcessingGraphId>;
    async fn load_processing_graph(&self, id: &ProcessingGraphId) -> Result<ProcessingGraph>;
}

/// The failures of the database actions of the [`ProcessingGraphRegistry`].
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)),
    module(processing_graph_error)
)]
#[classify(strict)]
pub enum ProcessingGraphDbError {
    #[snafu(display("Cannot register a processing graph"))]
    #[classify(wrapping)]
    RegisterProcessingGraph { source: DbError },
    #[snafu(display("Cannot load processing graph {id}"))]
    #[classify(wrapping)]
    LoadProcessingGraph {
        id: ProcessingGraphId,
        source: DbError,
    },
}

impl DbDomainError for ProcessingGraphDbError {}
