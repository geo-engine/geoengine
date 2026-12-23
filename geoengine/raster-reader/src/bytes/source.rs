//! Byte ranges of remote files, with one chunk cache and one download per chunk for all reads.
//!
//! A read first looks its chunks up in the cache, then in the downloads that other reads started,
//! and downloads the rest itself: merged into few requests, all at once, under a connection limit
//! per host and a budget of bytes in flight. It awaits the other reads' downloads while its own
//! run, so sharing never costs an extra round trip.

use super::download::{
    Answer, ByteBudget, Download, DownloadId, DownloadJob, Downloads, FileDownloads, InFlight,
    Waiting, get,
};
use super::host::{Host, RateLimited};
use super::location::Location;
use super::stores::{Retries, StoreRegistry};
use crate::error::{Error, LimitExceededSnafu, Result, TransientSnafu};
use crate::to_usize;
use bytes::Bytes;
use dashmap::{DashMap, DashSet};
use futures::FutureExt;
use futures::future::Shared;
use object_store::{GetOptions, ObjectMeta, ObjectStore};
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::Instrument;
use tracing::field::Empty;

/// How the byte source fetches and caches.
#[derive(Clone, Copy, Debug)]
pub struct ByteSourceConfig {
    /// The unit of the cache and of sharing downloads.
    pub chunk_size: NonZeroU64,
    /// Missing ranges closer than this are fetched with one request.
    pub merge_gap: u64,
    /// The most one request may ask for; longer runs are split and fetched in parallel.
    pub max_request_size: u64,
    /// The size of the chunk cache in bytes.
    pub cache_size: u64,
    /// Requests to one endpoint at the same time, e.g. a provider's connection limit; all its
    /// access keys share them.
    pub connections_per_host: NonZeroUsize,
    /// Which requests are paced together after a rate limit.
    pub pace_per: PacePer,
    /// Bytes of all requests under way together; requests beyond it wait.
    pub max_bytes_in_flight: NonZeroU64,
    /// The most one read, or one step of it, may need, over all its calls of [`ByteSource::read`]:
    /// see [`ReadBudget`].
    pub max_bytes_per_read: u64,
    /// How long a file's version is trusted before the next open asks for it again.
    pub version_check: Duration,
    /// How long a host, its connections and its stores are kept after their last request.
    pub idle_host: Duration,
    /// how failed requests are retried
    pub retries: Retries,
}

/// Values for tests; a server sets every field from its settings.
#[cfg(test)]
impl Default for ByteSourceConfig {
    fn default() -> Self {
        const MIB: u64 = 1024 * 1024;
        Self {
            chunk_size: NonZeroU64::new(64 * 1024).unwrap(),
            merge_gap: MIB,
            max_request_size: 16 * MIB,
            cache_size: 2048 * MIB,
            connections_per_host: NonZeroUsize::new(8).unwrap(),
            pace_per: PacePer::Credentials,
            max_bytes_in_flight: NonZeroU64::new(256 * MIB).unwrap(),
            max_bytes_per_read: 256 * MIB,
            version_check: Duration::from_secs(60),
            idle_host: Duration::from_secs(3600),
            retries: Retries {
                max_retry_count: 3,
                timeout: Duration::from_secs(30),
                rate_limit_timeout: Duration::from_secs(180),
                rate_limit_pause: Duration::from_secs(1),
            },
        }
    }
}

/// Which requests to an endpoint a rate limit paces together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacePer {
    /// those of one access key, for providers that count rate limits per key: one key's rate limit
    /// does not slow the reads of the others
    Credentials,
    /// those of all keys, for providers that count per client or address: paced per key, the
    /// requests of all keys would go into one limit
    Endpoint,
}

/// What a format fetches of its files; each format knows how it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fetch {
    /// what an open fetches of a file's start, where the header is
    pub open_bytes: NonZeroU64,
    /// The least a miss downloads: missing chunks are widened to aligned multiples of it, as far
    /// as the chunks around them are missing too. More bytes, fewer requests; the chunk size for
    /// a format whose reads know their bytes exactly.
    pub miss_bytes: u64,
}

/// What one read cost, for logging. Over all reads, `bytes + joined_bytes` are the bytes downloaded
/// and `requests` the requests sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    /// requests this read sent
    pub requests: u64,
    /// bytes its requests downloaded
    pub bytes: u64,
    /// requests of other reads that still waited for a connection and took chunks of this read
    /// along: no request of its own
    pub joined_requests: u64,
    /// bytes it added to those requests
    pub joined_bytes: u64,
    /// chunks served from the cache
    pub cached_chunks: u64,
    /// chunks another read was downloading, which this one awaited
    pub shared_chunks: u64,
}

/// The bytes of the ranges of a read, in their order, and what reading them cost.
#[derive(Debug)]
pub struct RangesRead {
    pub bytes: Vec<Bytes>,
    pub stats: ReadStats,
}

/// The bytes of one range, and what reading it cost.
#[derive(Debug)]
pub struct RangeRead {
    pub bytes: Bytes,
    pub stats: ReadStats,
}

/// Whose request a download of a read is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Request {
    /// the read sends it
    Own,
    /// another read's, which still waited for a connection and took this read's chunks along
    Joined,
}

impl ReadStats {
    /// Counts `bytes` of a request of this read, or of one it joined.
    fn count_request(&mut self, request: Request, bytes: u64) {
        match request {
            Request::Own => {
                self.requests += 1;
                self.bytes += bytes;
            }
            Request::Joined => {
                self.joined_requests += 1;
                self.joined_bytes += bytes;
            }
        }
    }
}

impl std::ops::AddAssign for ReadStats {
    fn add_assign(&mut self, other: Self) {
        self.requests += other.requests;
        self.bytes += other.bytes;
        self.joined_requests += other.joined_requests;
        self.joined_bytes += other.joined_bytes;
        self.cached_chunks += other.cached_chunks;
        self.shared_chunks += other.shared_chunks;
    }
}

/// What one read, or one step of it, may still need of the bytes of its files, over all its calls
/// of [`ByteSource::read`], concurrent ones included. Each chunk of a file counts once, the first time
/// a call of the read needs it, cached or not: the budget bounds the bytes of the files the read
/// touches, does not depend on the chunk cache, and read-ahead does not count.
#[derive(Debug)]
pub struct ReadBudget {
    left: AtomicU64,
    /// the chunks counted so far
    counted: DashSet<ChunkKey>,
}

impl ReadBudget {
    /// Takes the chunks `needed` of `file` of chunks of `chunk_size` that the read has not
    /// counted yet. If they do not fit, the read fails; its other calls may then take them free.
    fn take_chunks(&self, file: &OpenFile, needed: &BTreeSet<u64>, chunk_size: u64) -> Result<()> {
        let bytes = needed
            .iter()
            .filter(|&&index| self.counted.insert(file.chunk(index)))
            .map(|&i| (i + 1).saturating_mul(chunk_size).min(file.size) - i * chunk_size)
            .fold(0_u64, u64::saturating_add);
        // one atomic step, so that concurrent calls never both pass a check of what is left
        match self
            .left
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(bytes)
            }) {
            Ok(_) => Ok(()),
            Err(left) => LimitExceededSnafu {
                what: format!("a read that needs {bytes} more bytes with {left} left of its limit"),
            }
            .fail(),
        }
    }
}

/// A version of a remote file: its `ETag`, or its size and modification time.
#[derive(Debug)]
struct FileVersion {
    size: u64,
    /// The conditions under which a request still reads this version. Shared, so that the
    /// futures that hold an open file stay small.
    unchanged: Arc<GetOptions>,
    tag: String,
}

/// A file in one version; chunks of another version never mix with it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct FileId {
    pub location: Location,
    tag: String,
}

/// A file opened for reading, in the version it had then.
#[derive(Clone, Debug)]
pub struct OpenFile {
    id: Arc<FileId>,
    size: u64,
    unchanged: Arc<GetOptions>,
    /// the misses of its reads, with `miss_bytes` a multiple of the chunk size
    fetch: Fetch,
    /// its reads widen a miss only inside these bytes; `None`: anywhere
    read_ahead_within: Option<Range<u64>>,
}

impl OpenFile {
    /// Its size in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Where it is.
    pub fn location(&self) -> &Location {
        &self.id.location
    }

    /// The tag of the content it was opened with: the server's `ETag`, or else its size and
    /// modification time.
    pub fn version_tag(&self) -> &str {
        &self.id.tag
    }

    /// What it was opened with.
    pub fn fetch(&self) -> Fetch {
        self.fetch
    }

    /// The key of its chunk `index`.
    fn chunk(&self, index: u64) -> ChunkKey {
        ChunkKey {
            file: self.id.clone(),
            index,
        }
    }

    /// This file, with misses of its reads widened only inside `bytes`, e.g. the level a read
    /// reads. A miss outside `bytes` is still fetched, only not widened.
    #[must_use]
    pub fn reading_ahead_within(&self, bytes: Range<u64>) -> Self {
        Self {
            read_ahead_within: Some(bytes),
            ..self.clone()
        }
    }
}

/// A chunk of a file in one version.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct ChunkKey {
    pub file: Arc<FileId>,
    pub index: u64,
}

/// A host: its endpoint, and the access key paced on its own ([`PacePer::Credentials`]), if any.
#[derive(Clone, PartialEq, Eq, Hash)]
struct HostKey {
    endpoint: String,
    credential_id: Option<String>,
}

/// Reads byte ranges of files in object stores, local files included. One per server.
pub struct ByteSource {
    config: ByteSourceConfig,
    stores: StoreRegistry,
    chunks: moka::future::Cache<ChunkKey, Bytes>,
    versions: moka::future::Cache<Location, Arc<FileVersion>>,
    in_flight: Arc<Downloads>,
    /// The connections of each endpoint, which all its hosts share. This and `hosts` forget what
    /// was idle for [`ByteSourceConfig::idle_host`]. A request under way keeps what it holds, and
    /// the next request gets a new one: for a moment after an idle time, an endpoint may then have
    /// two connection limits and two paces.
    connections: moka::sync::Cache<String, Arc<Semaphore>>,
    hosts: moka::sync::Cache<HostKey, Arc<Host>>,
    bytes_in_flight: ByteBudget,
    next_download: AtomicU64,
    /// By file, what the `open` calls that wait for its first request share. The request takes no
    /// turn at a paced host once none of them is left.
    open_waiters: Arc<DashMap<Location, Weak<()>>>,
    /// the chunks that reads needed, for tests that record them
    #[cfg(test)]
    needed: DashSet<ChunkKey>,
}

impl ByteSource {
    /// A byte source without anything cached.
    pub fn new(config: ByteSourceConfig) -> Self {
        let chunk_size = config.chunk_size.get();
        let bytes_in_flight = ByteBudget::new(config.max_bytes_in_flight);
        let config = ByteSourceConfig {
            // a request must fit into the budget, or it would wait forever; a chunk larger than
            // the budget takes all of it
            max_request_size: config
                .max_request_size
                .min(bytes_in_flight.bytes())
                .max(chunk_size),
            ..config
        };
        Self {
            config,
            stores: StoreRegistry::new(config.idle_host),
            chunks: moka::future::Cache::builder()
                .max_capacity(config.cache_size)
                .weigher(|_, chunk: &Bytes| u32::try_from(chunk.len()).unwrap_or(u32::MAX))
                // least recently used: moka's default keeps out a new entry that was asked for less
                // often than the one it would replace, which is everything read ahead
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
            versions: moka::future::Cache::builder()
                .time_to_live(config.version_check)
                .build(),
            in_flight: Arc::default(),
            connections: moka::sync::Cache::builder()
                .time_to_idle(config.idle_host)
                .build(),
            hosts: moka::sync::Cache::builder()
                .time_to_idle(config.idle_host)
                .build(),
            bytes_in_flight,
            next_download: AtomicU64::new(0),
            open_waiters: Arc::default(),
            #[cfg(test)]
            needed: DashSet::new(),
        }
    }

    /// The chunks of the file at `location` that reads needed, read-ahead aside.
    #[cfg(test)]
    pub(crate) fn needed_chunks(&self, location: &Location) -> std::collections::BTreeSet<u64> {
        self.needed
            .iter()
            .filter(|key| key.file.location == *location)
            .map(|key| key.index)
            .collect()
    }

    /// A budget of [`ByteSourceConfig::max_bytes_per_read`], for one read or one step of it.
    pub fn budget(&self) -> ReadBudget {
        ReadBudget {
            left: AtomicU64::new(self.config.max_bytes_per_read),
            counted: DashSet::new(),
        }
    }

    /// Forgets the cached chunks and file versions. Downloads in flight finish and are kept.
    pub fn clear(&self) {
        self.chunks.invalidate_all();
        self.versions.invalidate_all();
    }

    /// Opens `location`: its version from the cache, or from a request for the first
    /// `fetch.open_bytes`, which are cached too. Concurrent opens of a file share that request.
    /// The file's reads widen their misses to `fetch.miss_bytes`.
    ///
    /// # Errors
    /// Fails if the file is missing, access is denied or the request fails.
    pub async fn open(&self, location: &Location, fetch: Fetch) -> Result<OpenFile> {
        let chunk_size = self.config.chunk_size.get();
        let fetch = Fetch {
            open_bytes: fetch.open_bytes,
            miss_bytes: fetch
                .miss_bytes
                .max(chunk_size)
                .next_multiple_of(chunk_size),
        };
        let version = if location.is_local() {
            // one `stat`, so that a file rewritten in place is never read with its old header
            self.stat(location).await?
        } else {
            let host = self.host(location);
            let first_request = FirstRequest {
                store: self.stores.store(location, self.config.retries, &host)?,
                host,
                connections: self.connections(location),
                location: location.clone(),
                open_bytes: fetch.open_bytes.get(),
                budget: self.bytes_in_flight.clone(),
                chunks: self.chunks.clone(),
                chunk_size,
                open_waiters: self.open_waiters.clone(),
            };
            let versions = self.versions.clone();
            let _waiter = OpenWaiter::new(&self.open_waiters, location);
            // A task of its own, as the STAC caches load: the opens of a file share the request,
            // and one of them dropped mid-request must neither end it for the others nor keep its
            // connection while nothing polls it.
            // `_waiter` tells the request whether this call still waits.
            let shared = async move {
                loop {
                    let key = first_request.location.clone();
                    match versions
                        .try_get_with(key, first_request.clone().send())
                        .await
                    {
                        // joined a request given up for nobody waiting, and somebody waits now
                        Err(error)
                            if matches!(*error, OpenError::Unwanted) && first_request.wanted() => {}
                        outcome => break outcome,
                    }
                }
            };
            match tokio::spawn(shared.in_current_span()).await {
                Ok(Ok(version)) => version,
                Ok(Err(ref failed)) if let OpenError::Failed(error) = &**failed => {
                    return Err(error.clone());
                }
                // a panic, or `Unwanted`, which only the task of a call that is gone gets
                _ => {
                    return TransientSnafu {
                        location: location.to_string(),
                        message: "the request that opens the file failed".to_string(),
                    }
                    .fail();
                }
            }
        };
        Ok(OpenFile {
            id: Arc::new(FileId {
                location: location.clone(),
                tag: version.tag.clone(),
            }),
            size: version.size,
            unchanged: version.unchanged.clone(),
            fetch,
            read_ahead_within: None,
        })
    }

    /// The version of a local file.
    async fn stat(&self, location: &Location) -> Result<Arc<FileVersion>> {
        let store = self
            .stores
            .store(location, self.config.retries, &self.host(location))?;
        let head = GetOptions {
            head: true,
            ..GetOptions::default()
        };
        let meta = store
            .get_opts(&location.path, head)
            .await
            .map_err(|e| Error::from_store(location, e))?
            .meta;
        Ok(Arc::new(version_of(&meta)))
    }

    /// The bytes of `ranges` of `file`, clamped to its size, and what reading them cost. Takes
    /// the chunks the ranges need from `budget`, the budget of the read this call is part of.
    ///
    /// # Errors
    /// Fails if the budget has too few bytes left ([`Error::LimitExceeded`], before any request),
    /// a request fails, or the file changed since it was opened ([`Error::Changed`]: open it
    /// again).
    pub async fn read(
        &self,
        file: &OpenFile,
        ranges: &[Range<u64>],
        budget: &ReadBudget,
    ) -> Result<RangesRead> {
        let ranges: Vec<Range<u64>> = ranges
            .iter()
            .map(|r| r.start.min(file.size)..r.end.clamp(r.start.min(file.size), file.size))
            .collect();
        let chunk_size = self.config.chunk_size.get();
        let needed: BTreeSet<u64> = ranges
            .iter()
            .filter(|r| r.start < r.end)
            .flat_map(|r| r.start / chunk_size..=(r.end - 1) / chunk_size)
            .collect();
        budget.take_chunks(file, &needed, chunk_size)?;
        #[cfg(test)]
        for &index in &needed {
            self.needed.insert(file.chunk(index));
        }
        if file.location().is_local() {
            return self.read_local(file, &ranges).await;
        }
        // declared before the downloads it waits for, so it runs after they are dropped
        let _forget = ForgetUnstarted {
            downloads: &self.in_flight,
            file: &file.id,
        };

        let mut stats = ReadStats::default();
        let needed = needed.into_iter().collect();
        let Lookup {
            cached: mut have,
            pending,
        } = self.cached_or_downloading(file, needed, &mut stats).await?;

        // all at once: this read's downloads run while it awaits the others'
        let results =
            futures::future::join_all(pending.iter().map(|pending| pending.download.clone())).await;
        for (pending, result) in pending.iter().zip(results) {
            let run = match result {
                Some(Ok(run)) => run,
                Some(Err(error)) => {
                    if matches!(error, Error::Changed { .. }) {
                        self.versions.invalidate(file.location()).await;
                    }
                    return Err(error);
                }
                None => {
                    return TransientSnafu {
                        location: file.location().to_string(),
                        message: "a download task failed".to_string(),
                    }
                    .fail();
                }
            };
            for &index in &pending.chunks {
                have.insert(index, run.chunk(index, chunk_size));
            }
        }

        let assembled = ranges
            .iter()
            .map(|range| assemble(range, &have, chunk_size, file))
            .collect::<Result<_>>()?;
        Ok(RangesRead {
            bytes: assembled,
            stats,
        })
    }

    /// The bytes of `range` of `file`, as [`ByteSource::read`] reads one range.
    ///
    /// # Errors
    /// As [`ByteSource::read`].
    pub async fn read_one(
        &self,
        file: &OpenFile,
        range: Range<u64>,
        budget: &ReadBudget,
    ) -> Result<RangeRead> {
        let RangesRead { bytes, stats } = self
            .read(file, std::slice::from_ref(&range), budget)
            .await?;
        // `read` gives one entry per range
        let bytes = bytes.into_iter().next().unwrap_or_default();
        Ok(RangeRead { bytes, stats })
    }

    /// The chunks `needed` of `file` that are cached, and for the others the downloads to wait
    /// for with the chunks to take from each: running ones, or new ones of this read.
    async fn cached_or_downloading(
        &self,
        file: &OpenFile,
        needed: Vec<u64>,
        stats: &mut ReadStats,
    ) -> Result<Lookup> {
        let chunk_size = self.config.chunk_size.get();
        let mut have: BTreeMap<u64, Bytes> = BTreeMap::new();
        let mut pending: Vec<PendingDownload> = Vec::new();
        let mut unresolved = needed;
        // Until every chunk is cached or has a download. A chunk whose download ends between the
        // look into the cache and the look at the downloads is in the cache in the next round.
        while !unresolved.is_empty() {
            let mut uncached = Vec::new();
            for index in std::mem::take(&mut unresolved) {
                if let Some(chunk) = self.chunks.get(&file.chunk(index)).await {
                    stats.cached_chunks += 1;
                    have.insert(index, chunk);
                } else {
                    uncached.push(index);
                }
            }
            if uncached.is_empty() {
                break;
            }
            {
                // One step for all reads of the file: holding its entry, the read sees every
                // running download and registers its own, so reads that start together never
                // download a chunk twice.
                let mut downloads = self.in_flight.entry(file.id.clone()).or_default();
                let mut missing = Vec::new();
                for index in uncached {
                    if let Some(download) = running(&downloads, index) {
                        stats.shared_chunks += 1;
                        pending.push(PendingDownload {
                            download,
                            chunks: vec![index],
                        });
                    } else if self.chunks.contains_key(&file.chunk(index)) {
                        unresolved.push(index);
                    } else {
                        missing.push(index);
                    }
                }
                let requests = self.plan(file, &downloads, &missing);
                let bytes_of = |request: &Range<u64>| {
                    request.end.saturating_mul(chunk_size).min(file.size)
                        - request.start * chunk_size
                };
                for request in requests {
                    let taken = missing
                        .iter()
                        .copied()
                        .filter(|i| request.contains(i))
                        .collect();
                    let bytes = bytes_of(&request);
                    let (download, whose) = self.start_download(file, &mut downloads, request)?;
                    stats.count_request(whose, bytes);
                    pending.push(PendingDownload {
                        download,
                        chunks: taken,
                    });
                }
            }
            self.in_flight
                .remove_if(&file.id, |_, downloads| downloads.is_empty());
        }
        Ok(Lookup {
            cached: have,
            pending,
        })
    }

    async fn read_local(&self, file: &OpenFile, ranges: &[Range<u64>]) -> Result<RangesRead> {
        let location = file.location();
        let store = self
            .stores
            .store(location, self.config.retries, &self.host(location))?;
        let bytes = store
            .get_ranges(&location.path, ranges)
            .await
            .map_err(|e| Error::from_store(location, e))?;
        let stats = ReadStats {
            requests: ranges.len() as u64,
            bytes: bytes.iter().map(|b| b.len() as u64).sum(),
            ..ReadStats::default()
        };
        Ok(RangesRead { bytes, stats })
    }

    /// Whether nobody holds or downloads chunk `index` of `file`, whose downloads are `downloads`.
    fn is_free_chunk(&self, file: &OpenFile, downloads: &FileDownloads, index: u64) -> bool {
        !self.chunks.contains_key(&file.chunk(index)) && running(downloads, index).is_none()
    }

    /// The requests for `missing` chunks (ascending), as ranges of chunk indices: widened to the
    /// fetch size where the neighbours are free, merged across small gaps, split at the request
    /// size.
    fn plan(&self, file: &OpenFile, downloads: &FileDownloads, missing: &[u64]) -> Vec<Range<u64>> {
        if missing.is_empty() || file.size == 0 {
            return Vec::new();
        }
        let chunk_size = self.config.chunk_size.get();
        let last = (file.size - 1) / chunk_size;
        let per_fetch = file.fetch.miss_bytes / chunk_size;

        let mut runs: Vec<Range<u64>> = Vec::new();
        for &index in missing {
            match runs.last_mut() {
                Some(run) if run.end == index => run.end += 1,
                _ => runs.push(index..index + 1),
            }
        }
        for run in &mut runs {
            let mut low = run.start / per_fetch * per_fetch;
            let mut high = ((run.end - 1) / per_fetch * per_fetch + per_fetch - 1).min(last);
            if let Some(within) = &file.read_ahead_within {
                let (within_first, within_last) = (
                    within.start / chunk_size,
                    within.end.saturating_sub(1) / chunk_size,
                );
                if run.start > within_last || run.end - 1 < within_first {
                    // outside the bound: only the missing chunks
                    (low, high) = (run.start, run.end - 1);
                } else {
                    // never narrower than the run: its missing chunks are fetched in any case
                    low = low.max(within_first).min(run.start);
                    high = high.min(within_last).max(run.end - 1);
                }
            }
            while run.start > low && self.is_free_chunk(file, downloads, run.start - 1) {
                run.start -= 1;
            }
            while run.end - 1 < high && self.is_free_chunk(file, downloads, run.end) {
                run.end += 1;
            }
        }

        let mut merged: Vec<Range<u64>> = Vec::new();
        for run in runs {
            match merged.last_mut() {
                Some(previous)
                    if (run.start.saturating_sub(previous.end)) * chunk_size
                        <= self.config.merge_gap =>
                {
                    previous.end = previous.end.max(run.end);
                }
                _ => merged.push(run),
            }
        }

        let per_request = self.chunks_per_request();
        merged
            .into_iter()
            .flat_map(|run| {
                (run.start..run.end)
                    .step_by(to_usize(per_request))
                    .map(move |start| start..(start + per_request).min(run.end))
            })
            .collect()
    }

    /// The download for `request`, with the chunks of it that nobody downloads registered as its
    /// own in the file's `downloads`, and whose request it is. A download that still waits for
    /// a connection and whose chunks touch the request takes it along, up to the request size; so
    /// neighbouring reads become one request when the connections are the limit, and separate
    /// requests at the same time when they are not. It starts when it is first awaited.
    ///
    /// In steps: list the chunks of the request that are free, drop the waiting downloads whose
    /// reads are gone, join a waiting neighbour or else start a new download, register its chunks
    /// and a new download among the waiting ones.
    ///
    /// # Errors
    /// Fails if the store of a new download cannot be built; nothing of it is registered then.
    fn start_download(
        &self,
        file: &OpenFile,
        downloads: &mut FileDownloads,
        request: Range<u64>,
    ) -> Result<(Shared<Download>, Request)> {
        let free: Vec<u64> = request
            .clone()
            .filter(|&i| self.is_free_chunk(file, downloads, i))
            .collect();

        // forgets the downloads whose readers went before they started
        downloads
            .waiting
            .retain(|_, waiting| waiting.download.upgrade().is_some());
        let joined = downloads.join_waiting(&request, self.chunks_per_request());
        let (id, download, whose) = if let Some((id, download)) = joined {
            (id, download, Request::Joined)
        } else {
            let (id, download) = self.new_download(file)?;
            (id, download, Request::Own)
        };

        if let Some(weak) = download.downgrade() {
            for index in free {
                // replaces a download whose readers are all gone
                downloads.chunks.insert(
                    index,
                    InFlight {
                        id,
                        download: weak.clone(),
                    },
                );
            }
            if whose == Request::Own {
                downloads.waiting.insert(
                    id,
                    Waiting {
                        chunks: request,
                        download: weak,
                    },
                );
            }
        }
        Ok((download, whose))
    }

    /// A new download of chunks of `file`: its job, the span of its request and its task. It
    /// starts when it is first awaited.
    ///
    /// # Errors
    /// Fails if its store cannot be built.
    fn new_download(&self, file: &OpenFile) -> Result<(DownloadId, Shared<Download>)> {
        let id = DownloadId(self.next_download.fetch_add(1, Ordering::Relaxed));
        let host = self.host(file.location());
        let job = DownloadJob {
            store: self
                .stores
                .store(file.location(), self.config.retries, &host)?,
            file: file.id.clone(),
            file_size: file.size,
            unchanged: file.unchanged.clone(),
            budget: self.bytes_in_flight.clone(),
            host,
            connections: self.connections(file.location()),
            chunks: self.chunks.clone(),
            in_flight: self.in_flight.clone(),
            id,
            chunk_size: self.config.chunk_size.get(),
        };
        // A span of the read that starts the download, so the request shows in the trace of
        // its query; reads that join the download later do not get one. The download records
        // what it requests when it has a connection.
        let span = tracing::debug_span!(
            "raster_reader_request",
            file = %file.location(),
            offset = Empty,
            bytes = Empty,
            wait_ms = Empty,
        );
        // a task of its own, which goes on when the reads that wait for it are dropped
        let download: Shared<Download> =
            async move { tokio::spawn(job.run().instrument(span)).await.ok() }
                .boxed()
                .shared();
        Ok((id, download))
    }

    /// The most chunks one request asks for, at least one: [`ByteSource::new`] keeps the request
    /// size at least a chunk.
    fn chunks_per_request(&self) -> u64 {
        self.config.max_request_size / self.config.chunk_size
    }

    /// The host of `location`: its endpoint as its credentials reach it, or as all do.
    fn host(&self, location: &Location) -> Arc<Host> {
        let credential_id = match self.config.pace_per {
            PacePer::Credentials => location.credential_id().map(str::to_owned),
            PacePer::Endpoint => None,
        };
        let key = HostKey {
            endpoint: location.host(),
            credential_id,
        };
        self.hosts
            .get_with(key, || Arc::new(Host::new(self.config.retries)))
    }

    /// The connections of the endpoint of `location`, which all its hosts share.
    fn connections(&self, location: &Location) -> Arc<Semaphore> {
        self.connections.get_with(location.host(), || {
            Arc::new(Semaphore::new(self.config.connections_per_host.get()))
        })
    }

    /// The rate limits of the host of `location` from now on (HTTP 429 or 503 answers to
    /// requests of any read with its credentials, or with any if they are paced per endpoint):
    /// the value is the last one. Its requests are sent again after a pause, so a read of the
    /// host takes longer meanwhile.
    pub fn rate_limits(
        &self,
        location: &Location,
    ) -> tokio::sync::watch::Receiver<Option<RateLimited>> {
        self.host(location).rate_limit.subscribe()
    }

    /// The connections, hosts and stores it knows.
    #[cfg(test)]
    fn known_hosts(&self) -> (u64, u64, u64) {
        self.connections.run_pending_tasks();
        self.hosts.run_pending_tasks();
        (
            self.connections.entry_count(),
            self.hosts.entry_count(),
            self.stores.known(),
        )
    }

    #[cfg(test)]
    async fn cached_bytes(&self) -> u64 {
        self.chunks.run_pending_tasks().await;
        self.chunks.weighted_size()
    }
}

/// The first request of a remote file: it tells the file's version and brings the first bytes.
/// Owns what it needs, so that it runs as a task.
#[derive(Clone)]
struct FirstRequest {
    store: Arc<dyn ObjectStore>,
    host: Arc<Host>,
    /// those of the host's endpoint
    connections: Arc<Semaphore>,
    location: Location,
    open_bytes: u64,
    budget: ByteBudget,
    chunks: moka::future::Cache<ChunkKey, Bytes>,
    chunk_size: u64,
    open_waiters: Arc<DashMap<Location, Weak<()>>>,
}

/// How the first request of a file ended without its version.
#[derive(Debug)]
enum OpenError {
    /// no `open` call waited for it: it took no turn, or gave up its retry after a rate limit
    Unwanted,
    Failed(Error),
}

impl FirstRequest {
    /// Whether an `open` call still waits for the file. Asked of the registry, not of the call that
    /// started this request: a later call waits for this request, too.
    fn wanted(&self) -> bool {
        self.open_waiters
            .get(&self.location)
            .is_some_and(|token| token.strong_count() > 0)
    }

    /// One attempt of the request, waiting since `waiting`: the version and the first bytes.
    async fn get(&self, waiting: Instant) -> Result<(Arc<FileVersion>, Bytes)> {
        let (range, options) = (0..self.open_bytes, GetOptions::default());
        let expected = |meta: &ObjectMeta| self.open_bytes.min(meta.size);
        let Answer { meta, bytes, .. } = get(
            &*self.store,
            &self.location,
            range,
            options,
            &self.budget,
            waiting,
            expected,
        )
        .await?;
        Ok((Arc::new(version_of(&meta)), bytes))
    }

    /// Sends the request, caches the bytes as chunks and returns the version.
    async fn send(self) -> Result<Arc<FileVersion>, OpenError> {
        let (location, open_bytes) = (&self.location, self.open_bytes);
        let span = tracing::debug_span!(
            "raster_reader_request",
            file = %location,
            offset = 0,
            bytes = open_bytes,
            wait_ms = Empty,
        );
        let (version, bytes) = async {
            let waiting = Instant::now();
            // without a deadline, it misses a turn only when nobody waits
            let connection = self
                .host
                .connection(&self.connections, || self.wanted(), None)
                .await
                .map_err(|_| OpenError::Unwanted)?;
            // whether a retry was given up for nobody waiting: a second look at the registry
            // could see a call that came since, which then would get this rate limit
            let gave_up = AtomicBool::new(false);
            let wanted = || {
                let wanted = self.wanted();
                if !wanted {
                    gave_up.store(true, Ordering::Relaxed);
                }
                wanted
            };
            self.host
                .send(&self.connections, connection, wanted, || self.get(waiting))
                .await
                .map_err(|error| {
                    if gave_up.load(Ordering::Relaxed) {
                        OpenError::Unwanted
                    } else {
                        OpenError::Failed(error)
                    }
                })
        }
        .instrument(span)
        .await?;

        let id = Arc::new(FileId {
            location: location.clone(),
            tag: version.tag.clone(),
        });
        let complete = u64::try_from(bytes.len()).unwrap_or(u64::MAX) >= version.size;
        for (index, chunk) in bytes.chunks(to_usize(self.chunk_size)).enumerate() {
            // a short chunk is complete only at the end of the file
            if chunk.len() == to_usize(self.chunk_size) || complete {
                self.chunks
                    .insert(
                        ChunkKey {
                            file: id.clone(),
                            index: index as u64,
                        },
                        Bytes::copy_from_slice(chunk),
                    )
                    .await;
            }
        }
        Ok(version)
    }
}

/// What a read found of its chunks.
struct Lookup {
    /// the chunks in the cache
    cached: BTreeMap<u64, Bytes>,
    /// the downloads to wait for: running ones of other reads, or new ones of this read
    pending: Vec<PendingDownload>,
}

/// A download a read waits for, running or a new one of the read.
struct PendingDownload {
    download: Shared<Download>,
    /// the chunks the read takes from it
    chunks: Vec<u64>,
}

/// When a read ends or is dropped, removes the downloads of its file that no read holds any more.
/// A download removes itself when it ends, but one whose reads all went before it first ran never
/// starts. Dropping such a download under the map's lock is safe: it holds nothing that locks.
struct ForgetUnstarted<'a> {
    downloads: &'a Downloads,
    file: &'a Arc<FileId>,
}

impl Drop for ForgetUnstarted<'_> {
    fn drop(&mut self) {
        self.downloads.remove_if_mut(self.file, |_, downloads| {
            downloads
                .chunks
                .retain(|_, chunk| chunk.download.upgrade().is_some());
            downloads
                .waiting
                .retain(|_, waiting| waiting.download.upgrade().is_some());
            downloads.is_empty()
        });
    }
}

/// One `open` call that waits for the first request of a file. Leaves the registry when it ends
/// or is dropped.
struct OpenWaiter<'a> {
    token: Option<Arc<()>>,
    waiters: &'a DashMap<Location, Weak<()>>,
    location: &'a Location,
}

impl<'a> OpenWaiter<'a> {
    /// Shares the token of the calls that wait for `location`, or puts a new one if none is left.
    fn new(waiters: &'a DashMap<Location, Weak<()>>, location: &'a Location) -> Self {
        let mut entry = waiters.entry(location.clone()).or_default();
        let token = entry.upgrade().unwrap_or_else(|| {
            let token = Arc::new(());
            *entry = Arc::downgrade(&token);
            token
        });
        drop(entry);
        Self {
            token: Some(token),
            waiters,
            location,
        }
    }
}

impl Drop for OpenWaiter<'_> {
    fn drop(&mut self) {
        // first, so that the count tells whether another call still waits; under the entry's lock
        // a new call either shared the token before or puts a new entry after
        drop(self.token.take());
        self.waiters
            .remove_if(self.location, |_, token| token.strong_count() == 0);
    }
}

/// The download that has chunk `index` among a file's `downloads`.
fn running(downloads: &FileDownloads, index: u64) -> Option<Shared<Download>> {
    downloads.chunks.get(&index)?.download.upgrade()
}

/// The milliseconds since `start`, for a span.
pub(super) fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.
}

fn version_of(meta: &object_store::ObjectMeta) -> FileVersion {
    let tag = meta.e_tag.clone().unwrap_or_else(|| {
        let mut modified = meta.last_modified.timestamp_nanos_opt().unwrap_or_default();
        if modified == 0 {
            // A server that tells nothing of the file's version: this look at the file is a
            // version of its own, so what is cached of the file is used only until the next look.
            let now = std::time::UNIX_EPOCH.elapsed().unwrap_or_default();
            modified = i64::try_from(now.as_nanos()).unwrap_or(i64::MAX);
        }
        format!("{}-{modified}", meta.size)
    });
    // sent as `If-Match`, which compares strongly: a weak tag would never match
    let if_match = meta.e_tag.clone().filter(|tag| !tag.starts_with("W/"));
    // without a strong tag, the time says whether the file changed; 0 is a server that gave none
    let if_unmodified_since =
        (if_match.is_none() && meta.last_modified.timestamp() != 0).then_some(meta.last_modified);
    FileVersion {
        size: meta.size,
        unchanged: Arc::new(GetOptions {
            if_match,
            if_unmodified_since,
            ..GetOptions::default()
        }),
        tag,
    }
}

/// The bytes of `range` from the chunks of a read.
fn assemble(
    range: &Range<u64>,
    have: &BTreeMap<u64, Bytes>,
    chunk_size: u64,
    file: &OpenFile,
) -> Result<Bytes> {
    if range.start >= range.end {
        return Ok(Bytes::new());
    }
    let (first, last) = (range.start / chunk_size, (range.end - 1) / chunk_size);
    if first == last
        && let Some(chunk) = have.get(&first)
    {
        let from = to_usize(range.start - first * chunk_size);
        let to = to_usize(range.end - first * chunk_size).min(chunk.len());
        return Ok(chunk.slice(from.min(to)..to));
    }
    let mut out = Vec::with_capacity(to_usize(range.end - range.start));
    for index in first..=last {
        let Some(chunk) = have.get(&index) else {
            return TransientSnafu {
                location: file.location().to_string(),
                message: format!("chunk {index} is missing"),
            }
            .fail();
        };
        let chunk_start = index * chunk_size;
        let from = to_usize(range.start.max(chunk_start) - chunk_start).min(chunk.len());
        let to = to_usize(range.end.min(chunk_start + chunk_size) - chunk_start).min(chunk.len());
        out.extend_from_slice(&chunk[from..to]);
    }
    Ok(out.into())
}

#[cfg(test)]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "a read takes a list of ranges, and a list of one is meant"
)]
mod tests;
