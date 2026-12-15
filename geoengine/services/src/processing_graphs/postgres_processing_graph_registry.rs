use crate::contexts::PostgresDb;
use crate::error::Result;
use crate::processing_graphs::processing_graph::{ProcessingGraph, ProcessingGraphId};
use crate::processing_graphs::registry::TxProcessingGraphRegistry;
use crate::{error, processing_graphs::registry::ProcessingGraphRegistry};
use async_trait::async_trait;
use bb8_postgres::{
    tokio_postgres::Socket, tokio_postgres::tls::MakeTlsConnect, tokio_postgres::tls::TlsConnect,
};
use snafu::ResultExt;

/// The number of ids that [`RegisteredProcessingGraphs`] keeps (16 bytes each).
const REGISTERED_PROCESSING_GRAPHS_CAPACITY: u64 = 16 * 1024;

/// A bounded set of the ids of processing graphs that are known to be in the `processing_graphs`
/// table of the database of one context.
///
/// Rows of `processing_graphs` are never deleted, so an id that was registered once stays loadable.
/// [`ProcessingGraphRegistry::register_processing_graph`] skips the database for a known id.
/// This makes it cheap to register a graph on every request, e.g. the stored graph of a layer
/// under which every tile reports its quota, so that the reported id can always be loaded.
/// An id that was evicted or was registered by another server is registered again
/// (`ON CONFLICT DO NOTHING`).
#[derive(Debug, Clone)]
pub struct RegisteredProcessingGraphs(moka::future::Cache<ProcessingGraphId, ()>);

impl Default for RegisteredProcessingGraphs {
    fn default() -> Self {
        Self(
            moka::future::Cache::builder()
                .max_capacity(REGISTERED_PROCESSING_GRAPHS_CAPACITY)
                .build(),
        )
    }
}

#[async_trait]
impl<Tls> TxProcessingGraphRegistry for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn register_processing_graph_in_tx(
        &self,
        processing_graph: ProcessingGraph,
        tx: &tokio_postgres::Transaction<'_>,
    ) -> Result<ProcessingGraphId> {
        let processing_graph_id = ProcessingGraphId::from_hash(&processing_graph);

        tx.execute(
            "INSERT INTO processing_graphs (id, processing_graph) VALUES ($1, $2) 
            ON CONFLICT DO NOTHING;",
            &[
                &processing_graph_id,
                &serde_json::to_value(&processing_graph).context(error::SerdeJson)?,
            ],
        )
        .await?;

        Ok(processing_graph_id)
    }
}

#[async_trait]
impl<Tls> ProcessingGraphRegistry for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn register_processing_graph(
        &self,
        processing_graph: ProcessingGraph,
    ) -> Result<ProcessingGraphId> {
        let id = ProcessingGraphId::from_hash(&processing_graph);
        if self.registered_processing_graphs.0.contains_key(&id) {
            return Ok(id);
        }

        let mut conn = self.conn_pool.get().await?;
        let tx = conn.transaction().await?;

        let id = self
            .register_processing_graph_in_tx(processing_graph, &tx)
            .await?;

        tx.commit().await?;

        // only after the commit, so that a rolled back registration is not taken as known
        self.registered_processing_graphs.0.insert(id, ()).await;

        Ok(id)
    }

    async fn load_processing_graph(&self, id: &ProcessingGraphId) -> Result<ProcessingGraph> {
        // TODO: add authorization beyond the fact that you can only access processing graphs if you happen to know the id.
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("SELECT processing_graph FROM processing_graphs WHERE id = $1")
            .await?;

        let row = conn.query(&stmt, &[&id]).await?;

        if row.is_empty() {
            return Err(error::Error::NoProcessingGraphForGivenId);
        }

        Ok(serde_json::from_value(row[0].get(0)).context(error::SerdeJson)?)
    }
}
