//! One download of a run of chunks: a request under the byte budget and the host's connection
//! limit, whose chunks go into the cache and which other reads can wait for.

use super::location::Location;
use super::source::{ChunkKey, FileId, millis};
use crate::error::{Error, Result};
use crate::to_usize;
use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures::future::{BoxFuture, WeakShared};
use object_store::{GetOptions, GetRange, ObjectStore, path::Path};
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;

/// A running download of a run of chunks: its bytes, or `None` if its task panicked.
pub(super) type Download = BoxFuture<'static, Option<Result<Bytes>>>;

/// The chunks being downloaded, by file. A read decides which chunks it downloads while it holds
/// its file's entry, so two reads never decide for the same chunk at once.
pub(super) type Downloads = DashMap<Arc<FileId>, HashMap<u64, InFlight>>;

/// A chunk being downloaded. Only the reads that wait hold the download strongly, so it is
/// aborted when the last of them is gone, as `SingleRead` in the operators does.
pub(super) struct InFlight {
    pub id: u64,
    /// the offset of the download's first byte
    pub start: u64,
    pub download: WeakShared<Download>,
}

/// One request and what to do with its bytes.
pub(super) struct DownloadJob {
    pub store: Result<Arc<dyn ObjectStore>>,
    pub location: Location,
    pub path: Path,
    pub range: Range<u64>,
    pub etag: Option<String>,
    pub budget: Arc<Semaphore>,
    pub budget_kib: u32,
    pub connections: Arc<Semaphore>,
    pub chunks: moka::future::Cache<ChunkKey, Bytes>,
    pub in_flight: Arc<Downloads>,
    pub keys: Vec<ChunkKey>,
    pub id: u64,
    pub chunk_size: u64,
}

impl DownloadJob {
    pub async fn run(self) -> Result<Bytes> {
        // dropped last: the chunks are in the cache before they leave the table of downloads,
        // so a read that misses both finds them
        let _registered = Registered {
            in_flight: self.in_flight.clone(),
            keys: self.keys.clone(),
            id: self.id,
        };
        let store = self.store?;
        let waiting = Instant::now();
        let _budget = self
            .budget
            .clone()
            .acquire_many_owned(self.budget_kib)
            .await
            .ok();
        let _connection = self.connections.clone().acquire_owned().await.ok();
        // the time it waited for the byte budget and for a connection to the host
        tracing::Span::current().record("wait_ms", millis(waiting));

        let store_error = |e: object_store::Error| Error::from_store(&self.location, e);
        let bytes = store
            .get_opts(
                &self.path,
                GetOptions {
                    range: Some(GetRange::Bounded(self.range.clone())),
                    if_match: self.etag.clone(),
                    ..GetOptions::default()
                },
            )
            .await
            .map_err(store_error)?
            .bytes()
            .await
            .map_err(store_error)?;

        for key in &self.keys {
            let from = to_usize(key.1 * self.chunk_size - self.range.start).min(bytes.len());
            let to = (from + to_usize(self.chunk_size)).min(bytes.len());
            if from < to {
                // its own buffer, so a cached chunk does not keep the whole response alive
                self.chunks
                    .insert(key.clone(), Bytes::copy_from_slice(&bytes[from..to]))
                    .await;
            }
        }
        Ok(bytes)
    }
}

/// Removes a download's chunks from the table of downloads when it ends or is aborted.
struct Registered {
    pub in_flight: Arc<Downloads>,
    pub keys: Vec<ChunkKey>,
    pub id: u64,
}

impl Drop for Registered {
    fn drop(&mut self) {
        let Some((file, _)) = self.keys.first() else {
            return;
        };
        if let Entry::Occupied(mut chunks) = self.in_flight.entry(file.clone()) {
            chunks.get_mut().retain(|_, chunk| chunk.id != self.id);
            if chunks.get().is_empty() {
                chunks.remove();
            }
        }
    }
}
