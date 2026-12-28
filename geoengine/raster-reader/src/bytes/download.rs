//! One download of a run of chunks: a request under the byte budget and the host's connection
//! limit, whose chunks go into the cache and which other reads can wait for. While it waits for a
//! connection, reads of neighbouring chunks extend it. Once its request is sent it finishes, even if
//! no read waits for it any more.

use super::host::Host;
use super::location::Location;
use super::source::{ChunkKey, FileId, millis};
use crate::error::{Error, Result, TransientSnafu};
use crate::to_usize;
use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures::StreamExt;
use futures::future::{BoxFuture, Shared, WeakShared};
use object_store::{GetOptions, GetRange, GetResult, ObjectMeta, ObjectStore};
use std::collections::HashMap;
use std::num::NonZeroU64;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The bytes of all requests under way together. Cheap to clone: the clones share the budget.
#[derive(Clone, Debug)]
pub(super) struct ByteBudget {
    /// in KiB, as permits are counted in `u32`
    kib: Arc<Semaphore>,
    /// all permits of `kib`
    total_kib: u32,
}

impl ByteBudget {
    /// A budget of `bytes`, rounded up to KiB.
    pub fn new(bytes: NonZeroU64) -> Self {
        let total_kib = u32::try_from(bytes.get().div_ceil(1024))
            .unwrap_or(u32::MAX)
            .min(u32::try_from(Semaphore::MAX_PERMITS).unwrap_or(u32::MAX));
        Self {
            kib: Arc::new(Semaphore::new(total_kib as usize)),
            total_kib,
        }
    }

    /// The whole budget in bytes.
    pub fn bytes(&self) -> u64 {
        u64::from(self.total_kib) * 1024
    }

    /// Waits for the share of a request of `bytes`, which it holds until it is dropped. A request
    /// asks for at most the whole budget, or it would wait forever.
    pub async fn share(&self, bytes: u64) -> OwnedSemaphorePermit {
        let kib = u32::try_from(bytes.div_ceil(1024).max(1)).unwrap_or(u32::MAX);
        self.kib
            .clone()
            .acquire_many_owned(kib.min(self.total_kib))
            .await
            .expect("the byte budget is never closed")
    }
}

/// The answer of [`get`].
pub(super) struct Answer {
    pub meta: ObjectMeta,
    pub bytes: Bytes,
    /// the request's share of the byte budget, given back when it is dropped
    pub budget_share: OwnedSemaphorePermit,
}

/// A request of `range` of `location` with the conditions of `options`, under the byte `budget`,
/// whose share it returns; records the wait since `waiting` on the current span. The body must
/// have the bytes `expected` says for the answer's metadata.
pub(super) async fn get(
    store: &dyn ObjectStore,
    location: &Location,
    range: Range<u64>,
    options: GetOptions,
    budget: &ByteBudget,
    waiting: Instant,
    expected: impl FnOnce(&ObjectMeta) -> u64,
) -> Result<Answer> {
    // The budget is taken with a connection and given back with it: a request that waits for a
    // connection (again, at a host that rate limits) holds none, so it never waits for requests
    // that wait for the budget.
    let budget_share = budget.share(range.end - range.start).await;
    // the time it waited for a connection to the host and for the byte budget
    tracing::Span::current().record("wait_ms", millis(waiting));
    let options = GetOptions {
        range: Some(GetRange::Bounded(range)),
        ..options
    };
    let answer = store
        .get_opts(&location.path, options)
        .await
        .map_err(|e| Error::from_store(location, e))?;
    let meta = answer.meta.clone();
    let bytes = body(answer, expected(&meta), location).await?;
    Ok(Answer {
        meta,
        bytes,
        budget_share,
    })
}

/// The body of `answer`, which must have `expected` bytes. `object_store` checks the range a
/// server states but not what it sends: a longer body would fill the memory, and a shorter one
/// would be cached as the file's bytes.
pub(super) async fn body(answer: GetResult, expected: u64, location: &Location) -> Result<Bytes> {
    let wrong = |got: u64| {
        TransientSnafu {
            location: location.to_string(),
            message: format!("an answer of {got} bytes to a request for {expected}"),
        }
        .build()
    };
    let (mut parts, mut got) = (Vec::new(), 0);
    let mut stream = answer.into_stream();
    while let Some(part) = stream.next().await {
        let part = part.map_err(|e| Error::from_store(location, e))?;
        got += part.len() as u64;
        if got > expected {
            return Err(wrong(got));
        }
        parts.push(part);
    }
    if got != expected {
        return Err(wrong(got));
    }
    Ok(if parts.len() == 1 {
        parts.remove(0)
    } else {
        parts.concat().into()
    })
}

/// A running download of a run of chunks, or `None` if its task panicked.
pub(super) type Download = BoxFuture<'static, Option<Result<DownloadedRun>>>;

/// The bytes of a run of chunks.
#[derive(Clone)]
pub(super) struct DownloadedRun {
    /// the offset of its first byte in the file
    pub start: u64,
    pub bytes: Bytes,
}

impl DownloadedRun {
    /// The bytes of chunk `index` of chunks of `chunk_size`; empty if the run does not hold it.
    pub fn chunk(&self, index: u64, chunk_size: u64) -> Bytes {
        let from = to_usize(index * chunk_size - self.start).min(self.bytes.len());
        let to = (from + to_usize(chunk_size)).min(self.bytes.len());
        self.bytes.slice(from..to)
    }
}

/// The id of a download among the downloads of its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct DownloadId(pub u64);

/// The downloads by file. A read decides which chunks it downloads while it holds its file's
/// entry, so two reads never decide for the same chunk at once.
pub(super) type Downloads = DashMap<Arc<FileId>, FileDownloads>;

/// The downloads of one file.
#[derive(Default)]
pub(super) struct FileDownloads {
    /// the chunks being downloaded
    pub chunks: HashMap<u64, InFlight>,
    /// by id, the downloads that still wait for a connection
    pub waiting: HashMap<DownloadId, Waiting>,
    /// By id, the downloads whose request is sent. They are held here, so that they stay shared
    /// until they end: the request is paid for, and its bytes go into the cache.
    pub sent: HashMap<DownloadId, Shared<Download>>,
}

impl FileDownloads {
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty() && self.waiting.is_empty() && self.sent.is_empty()
    }

    /// A waiting download whose chunks touch `request` and that stays within `per_request` chunks
    /// with it, widened to take it along.
    pub fn join_waiting(
        &mut self,
        request: &Range<u64>,
        per_request: u64,
    ) -> Option<(DownloadId, Shared<Download>)> {
        self.waiting.iter_mut().find_map(|(&id, waiting)| {
            let chunks = &waiting.chunks;
            let touches = chunks.end == request.start || request.end == chunks.start;
            let joint = chunks.start.min(request.start)..chunks.end.max(request.end);
            if !touches || joint.end - joint.start > per_request {
                return None;
            }
            let download = waiting.download.upgrade()?;
            waiting.chunks = joint;
            Some((id, download))
        })
    }
}

/// A chunk being downloaded. While the download waits for a connection, only the reads that wait
/// for it hold it, so it sends no request if the last of them is gone by then.
pub(super) struct InFlight {
    pub id: DownloadId,
    pub download: WeakShared<Download>,
}

/// A download that has not sent its request yet. A read whose chunks touch `chunks` widens them
/// and joins the download, so that it is one request once a connection is free.
pub(super) struct Waiting {
    /// the chunks it will request
    pub chunks: Range<u64>,
    pub download: WeakShared<Download>,
}

/// One request and what to do with its bytes. What it requests is in the table of downloads until
/// it has a connection.
pub(super) struct DownloadJob {
    pub store: Arc<dyn ObjectStore>,
    pub file: Arc<FileId>,
    pub file_size: u64,
    /// the conditions under which the request still reads the version of `file`
    pub unchanged: Arc<GetOptions>,
    pub budget: ByteBudget,
    pub host: Arc<Host>,
    /// those of the host's endpoint
    pub connections: Arc<Semaphore>,
    pub chunks: moka::future::Cache<ChunkKey, Bytes>,
    pub in_flight: Arc<Downloads>,
    pub id: DownloadId,
    pub chunk_size: u64,
}

impl DownloadJob {
    /// Runs the download, in steps:
    /// 1. registers the guard that takes it out of the table of downloads when it ends,
    /// 2. waits for a connection while reads still want it,
    /// 3. claims its chunks: it leaves the waiting downloads, becomes a sent one, and its chunks
    ///    are fixed,
    /// 4. requests their bytes under the byte budget,
    /// 5. puts each chunk into the cache.
    pub async fn run(self) -> Result<DownloadedRun> {
        // 1. dropped last: the chunks are in the cache before they leave the table of downloads,
        // so a read that misses both finds them
        let _registered = Registered {
            in_flight: self.in_flight.clone(),
            file: self.file.clone(),
            id: self.id,
        };

        // 2.
        let waiting = Instant::now();
        let connection = self
            .host
            .connection(&self.connections, || self.wanted(), None)
            .await;

        // 3. with the connection, the request is fixed: it leaves the waiting downloads
        let claimed = connection.as_ref().ok().and_then(|_| self.claim());
        let location = &self.file.location;
        let (Ok(connection), Some((chunks, keys))) = (connection, claimed) else {
            return TransientSnafu {
                location: location.to_string(),
                message: "a download lost its chunks".to_string(),
            }
            .fail();
        };
        let range = chunks.start * self.chunk_size
            ..chunks
                .end
                .saturating_mul(self.chunk_size)
                .min(self.file_size);
        let span = tracing::Span::current();
        span.record("offset", range.start);
        span.record("bytes", range.end - range.start);

        // 4.
        let request = || {
            let options = (*self.unchanged).clone();
            let expected = |_: &ObjectMeta| range.end - range.start;
            get(
                &*self.store,
                location,
                range.clone(),
                options,
                &self.budget,
                waiting,
                expected,
            )
        };
        // the budget is given back once the chunks are in the cache
        let Answer {
            bytes,
            budget_share: _budget,
            ..
        } = self
            .host
            .send(&self.connections, connection, || self.wanted(), request)
            .await?;

        // 5.
        let run = DownloadedRun {
            start: range.start,
            bytes,
        };
        for index in keys {
            let chunk = run.chunk(index, self.chunk_size);
            if !chunk.is_empty() {
                // its own buffer, so a cached chunk does not keep the whole response alive
                self.chunks
                    .insert(
                        ChunkKey {
                            file: self.file.clone(),
                            index,
                        },
                        Bytes::copy_from_slice(&chunk),
                    )
                    .await;
            }
        }
        Ok(run)
    }

    /// Whether a read still waits for the download. A read may still join it while it waits; it
    /// takes no turn once no read waits for it. Once sent, it is held among the sent downloads: a
    /// retry after a rate limit is wanted while a read holds it besides that. Once it is unwanted
    /// for good, its chunks leave the table.
    fn wanted(&self) -> bool {
        self.in_flight
            .get_mut(&self.file)
            .is_some_and(|mut downloads| {
                if let Some(waiting) = downloads.waiting.get(&self.id) {
                    return waiting.download.upgrade().is_some();
                }
                let Some(sent) = downloads.sent.get(&self.id) else {
                    return false;
                };
                if sent.strong_count().is_some_and(|n| n > 1) {
                    return true;
                }
                // unwanted for good: under the same lock, no read joins it any more and fails
                // with its rate limit
                downloads.chunks.retain(|_, chunk| chunk.id != self.id);
                false
            })
    }

    /// Moves the download from the waiting to the sent ones, and returns the chunks it requests
    /// and those of them that are its own in the table; `None` if no read waits for it any more.
    fn claim(&self) -> Option<(Range<u64>, Vec<u64>)> {
        let mut downloads = self.in_flight.get_mut(&self.file)?;
        let waiting = downloads.waiting.remove(&self.id)?;
        // no request if no read waits for it any more
        downloads.sent.insert(self.id, waiting.download.upgrade()?);
        let mine = downloads.chunks.iter().filter(|(_, c)| c.id == self.id);
        Some((waiting.chunks, mine.map(|(&index, _)| index).collect()))
    }
}

/// Removes a download from the table of downloads when it ends or is aborted.
struct Registered {
    pub in_flight: Arc<Downloads>,
    pub file: Arc<FileId>,
    pub id: DownloadId,
}

impl Drop for Registered {
    fn drop(&mut self) {
        if let Entry::Occupied(mut downloads) = self.in_flight.entry(self.file.clone()) {
            downloads.get_mut().chunks.retain(|_, c| c.id != self.id);
            downloads.get_mut().waiting.remove(&self.id);
            downloads.get_mut().sent.remove(&self.id);
            if downloads.get().is_empty() {
                downloads.remove();
            }
        }
    }
}
