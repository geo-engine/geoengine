//! Byte ranges of remote files, with one chunk cache and one download per chunk for all reads.
//!
//! A read first looks its chunks up in the cache, then in the downloads that other reads started,
//! and downloads the rest itself: merged into few requests, all at once, under a connection limit
//! per host and a budget of bytes in flight. It awaits the other reads' downloads while its own
//! run, so sharing never costs an extra round trip.

use super::download::{Download, DownloadJob, Downloads, FileDownloads, InFlight, Waiting, body};
use super::host::{Host, RateLimited};
use super::location::Location;
use super::stores::{Retries, StoreRegistry};
use crate::error::{Error, LimitExceededSnafu, Result, TransientSnafu};
use crate::to_usize;
use bytes::Bytes;
use dashmap::DashSet;
use futures::FutureExt;
use futures::future::Shared;
use object_store::{GetOptions, GetRange, ObjectStore};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::Instrument;
use tracing::field::Empty;

/// How the byte source fetches and caches.
#[derive(Clone, Copy, Debug)]
pub struct ByteSourceConfig {
    /// The unit of the cache and of sharing downloads.
    pub chunk_size: u64,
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
    pub max_bytes_in_flight: u64,
    /// The most one read may need, over all its calls of [`ByteSource::read`]: see
    /// [`ReadBudget`].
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
            chunk_size: 64 * 1024,
            merge_gap: MIB,
            max_request_size: 16 * MIB,
            cache_size: 2048 * MIB,
            connections_per_host: NonZeroUsize::new(8).unwrap(),
            pace_per: PacePer::Credentials,
            max_bytes_in_flight: 256 * MIB,
            max_bytes_per_read: 256 * MIB,
            version_check: Duration::from_secs(60),
            idle_host: Duration::from_secs(3600),
            retries: Retries {
                max: 3,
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
    pub open_bytes: u64,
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

impl ReadStats {
    /// Counts `bytes` of a request of this read (`new`) or of one it joined.
    fn count_request(&mut self, new: bool, bytes: u64) {
        if new {
            self.requests += 1;
            self.bytes += bytes;
        } else {
            self.joined_requests += 1;
            self.joined_bytes += bytes;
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

/// What one read may still need of the bytes of its files, over all its calls of
/// [`ByteSource::read`], concurrent ones included. Each chunk of a file counts once, the first time
/// a call of the read needs it, cached or not: the budget bounds the bytes of the files the read
/// touches, does not depend on the chunk cache, and read-ahead does not count.
#[derive(Debug)]
pub struct ReadBudget {
    left: AtomicU64,
    /// the chunks counted so far
    counted: DashSet<ChunkKey>,
}

impl ReadBudget {
    /// A budget of `bytes`.
    pub fn new(bytes: u64) -> Self {
        Self {
            left: AtomicU64::new(bytes),
            counted: DashSet::new(),
        }
    }

    /// Takes the chunks `needed` of `file` of chunks of `chunk_size` that the read has not
    /// counted yet. If they do not fit, the read fails; its other calls may then take them free.
    fn take_chunks(&self, file: &OpenFile, needed: &BTreeSet<u64>, chunk_size: u64) -> Result<()> {
        let bytes = needed
            .iter()
            .filter(|&&i| self.counted.insert((file.id.clone(), i)))
            .map(|&i| (i + 1).saturating_mul(chunk_size).min(file.size) - i * chunk_size)
            .fold(0_u64, u64::saturating_add);
        self.take(bytes)
    }

    /// Takes `bytes`, or none if fewer are left.
    fn take(&self, bytes: u64) -> Result<()> {
        // one atomic step, so that concurrent takers never both pass a check of what is left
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

    /// The bytes left.
    pub fn left(&self) -> u64 {
        self.left.load(Ordering::Relaxed)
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
    location: Location,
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
    ahead: Option<Range<u64>>,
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

    /// The version it was opened in: its `ETag`, or its size and modification time.
    pub fn version(&self) -> &str {
        &self.id.tag
    }

    /// What it was opened with.
    pub fn fetch(&self) -> Fetch {
        self.fetch
    }

    /// This file, with misses of its reads widened only inside `bytes`, e.g. the level a read
    /// reads. A miss outside `bytes` is still fetched, only not widened.
    #[must_use]
    pub fn reading_ahead_within(&self, bytes: Range<u64>) -> Self {
        Self {
            ahead: Some(bytes),
            ..self.clone()
        }
    }
}

pub(super) type ChunkKey = (Arc<FileId>, u64);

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
    /// by endpoint and the credentials paced on their own ([`PacePer`])
    hosts: moka::sync::Cache<(String, String), Arc<Host>>,
    /// in KiB, as permits are counted in `u32`
    bytes_in_flight: Arc<Semaphore>,
    /// all permits of `bytes_in_flight`: a request asks for at most these
    budget_kib: u32,
    next_download: AtomicU64,
}

impl ByteSource {
    /// A byte source without anything cached.
    pub fn new(config: ByteSourceConfig) -> Self {
        let chunk_size = config.chunk_size.max(1);
        let budget_kib = u32::try_from(config.max_bytes_in_flight.div_ceil(1024).max(1))
            .unwrap_or(u32::MAX)
            .min(u32::try_from(Semaphore::MAX_PERMITS).unwrap_or(u32::MAX));
        let config = ByteSourceConfig {
            chunk_size,
            // a request must fit into the budget, or it would wait forever; a chunk larger than
            // the budget takes all of it
            max_request_size: config
                .max_request_size
                .min(u64::from(budget_kib) * 1024)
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
            bytes_in_flight: Arc::new(Semaphore::new(budget_kib as usize)),
            budget_kib,
            next_download: AtomicU64::new(0),
        }
    }

    /// A budget of [`ByteSourceConfig::max_bytes_per_read`], for one read.
    pub fn budget(&self) -> ReadBudget {
        ReadBudget::new(self.config.max_bytes_per_read)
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
        let cs = self.config.chunk_size;
        let fetch = Fetch {
            open_bytes: fetch.open_bytes.max(1),
            miss_bytes: fetch.miss_bytes.max(cs).next_multiple_of(cs),
        };
        let version = if location.is_local() {
            // one `stat`, so that a file rewritten in place is never read with its old header
            self.stat(location).await?
        } else {
            let host = self.host(location);
            let first_request = FirstRequest {
                store: self.stores.store(location, self.config.retries, &host)?,
                host,
                location: location.clone(),
                open_bytes: fetch.open_bytes,
                budget: self.bytes_in_flight.clone(),
                budget_kib: self.budget_kib,
                chunks: self.chunks.clone(),
                chunk_size: cs,
            };
            let versions = self.versions.clone();
            // A task of its own, as the STAC caches load: the opens of a file share the request,
            // and one of them dropped mid-request must neither end it for the others nor keep its
            // connection while nothing polls it.
            let shared = async move {
                let key = first_request.location.clone();
                versions.try_get_with(key, first_request.send()).await
            };
            match tokio::spawn(shared.in_current_span()).await {
                Ok(version) => version.map_err(|e| (*e).clone())?,
                Err(_) => {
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
            ahead: None,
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
    ) -> Result<(Vec<Bytes>, ReadStats)> {
        let ranges: Vec<Range<u64>> = ranges
            .iter()
            .map(|r| r.start.min(file.size)..r.end.clamp(r.start.min(file.size), file.size))
            .collect();
        let cs = self.config.chunk_size;
        let needed: BTreeSet<u64> = ranges
            .iter()
            .filter(|r| r.start < r.end)
            .flat_map(|r| r.start / cs..=(r.end - 1) / cs)
            .collect();
        budget.take_chunks(file, &needed, cs)?;
        if file.location().is_local() {
            return self.read_local(file, &ranges).await;
        }
        // declared before the downloads it waits for, so it runs after they are dropped
        let _forget = ForgetUnstarted(&self.in_flight, &file.id);

        let mut stats = ReadStats::default();
        let needed = needed.into_iter().collect();
        let (mut have, pending) = self.cached_or_downloading(file, needed, &mut stats).await?;

        // all at once: this read's downloads run while it awaits the others'
        let results =
            futures::future::join_all(pending.iter().map(|(download, _)| download.clone())).await;
        for ((_, taken), result) in pending.iter().zip(results) {
            let (start, bytes) = match result {
                Some(Ok(download)) => download,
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
            for &index in taken {
                let from = to_usize(index * cs - start).min(bytes.len());
                let to = (from + to_usize(cs)).min(bytes.len());
                have.insert(index, bytes.slice(from..to));
            }
        }

        let assembled = ranges
            .iter()
            .map(|range| assemble(range, &have, cs, file))
            .collect::<Result<_>>()?;
        Ok((assembled, stats))
    }

    /// The chunks `needed` of `file` that are cached, and for the others the downloads to wait
    /// for with the chunks to take from each: running ones, or new ones of this read.
    async fn cached_or_downloading(
        &self,
        file: &OpenFile,
        needed: Vec<u64>,
        stats: &mut ReadStats,
    ) -> Result<(BTreeMap<u64, Bytes>, Vec<(Shared<Download>, Vec<u64>)>)> {
        let cs = self.config.chunk_size;
        let mut have: BTreeMap<u64, Bytes> = BTreeMap::new();
        // the downloads this read waits for, and the chunks it takes from each
        let mut pending: Vec<(Shared<Download>, Vec<u64>)> = Vec::new();
        let mut open = needed;
        // Until every chunk is cached or has a download. A chunk whose download ends between the
        // look into the cache and the look at the downloads is in the cache in the next round.
        while !open.is_empty() {
            let mut uncached = Vec::new();
            for index in std::mem::take(&mut open) {
                if let Some(chunk) = self.chunks.get(&(file.id.clone(), index)).await {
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
                        pending.push((download, vec![index]));
                    } else if self.chunks.contains_key(&(file.id.clone(), index)) {
                        open.push(index);
                    } else {
                        missing.push(index);
                    }
                }
                let requests = self.plan(file, &downloads, &missing);
                let bytes_of = |request: &Range<u64>| {
                    request.end.saturating_mul(cs).min(file.size) - request.start * cs
                };
                for request in requests {
                    let taken = missing
                        .iter()
                        .copied()
                        .filter(|i| request.contains(i))
                        .collect();
                    let bytes = bytes_of(&request);
                    let (download, new) = self.start_download(file, &mut downloads, request);
                    stats.count_request(new, bytes);
                    pending.push((download, taken));
                }
            }
            self.in_flight
                .remove_if(&file.id, |_, downloads| downloads.is_empty());
        }
        Ok((have, pending))
    }

    async fn read_local(
        &self,
        file: &OpenFile,
        ranges: &[Range<u64>],
    ) -> Result<(Vec<Bytes>, ReadStats)> {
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
        Ok((bytes, stats))
    }

    /// Whether nobody holds or downloads chunk `index` of `file`, whose downloads are `downloads`.
    fn free(&self, file: &OpenFile, downloads: &FileDownloads, index: u64) -> bool {
        !self.chunks.contains_key(&(file.id.clone(), index)) && running(downloads, index).is_none()
    }

    /// The requests for `missing` chunks (ascending), as ranges of chunk indices: widened to the
    /// fetch size where the neighbours are free, merged across small gaps, split at the request
    /// size.
    fn plan(&self, file: &OpenFile, downloads: &FileDownloads, missing: &[u64]) -> Vec<Range<u64>> {
        if missing.is_empty() || file.size == 0 {
            return Vec::new();
        }
        let cs = self.config.chunk_size;
        let last = (file.size - 1) / cs;
        let per_fetch = file.fetch.miss_bytes / cs;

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
            if let Some(ahead) = &file.ahead {
                let (first, last) = (ahead.start / cs, ahead.end.saturating_sub(1) / cs);
                if run.start > last || run.end - 1 < first {
                    // outside the bound: only the missing chunks
                    (low, high) = (run.start, run.end - 1);
                } else {
                    // never narrower than the run: its missing chunks are fetched in any case
                    low = low.max(first).min(run.start);
                    high = high.min(last).max(run.end - 1);
                }
            }
            while run.start > low && self.free(file, downloads, run.start - 1) {
                run.start -= 1;
            }
            while run.end - 1 < high && self.free(file, downloads, run.end) {
                run.end += 1;
            }
        }

        let mut merged: Vec<Range<u64>> = Vec::new();
        for run in runs {
            match merged.last_mut() {
                Some(previous)
                    if (run.start.saturating_sub(previous.end)) * cs <= self.config.merge_gap =>
                {
                    previous.end = previous.end.max(run.end);
                }
                _ => merged.push(run),
            }
        }

        let per_request = (self.config.max_request_size / cs).max(1);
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
    /// own in the file's `downloads`, and whether it is a new one. A download that still waits for
    /// a connection and whose chunks touch the request takes it along, up to the request size; so
    /// neighbouring reads become one request when the connections are the limit, and separate
    /// requests at the same time when they are not. It starts when it is first awaited.
    fn start_download(
        &self,
        file: &OpenFile,
        downloads: &mut FileDownloads,
        request: Range<u64>,
    ) -> (Shared<Download>, bool) {
        let cs = self.config.chunk_size;
        let free: Vec<u64> = request
            .clone()
            .filter(|&i| self.free(file, downloads, i))
            .collect();

        // forgets the downloads whose readers went before they started
        downloads
            .waiting
            .retain(|_, waiting| waiting.download.upgrade().is_some());
        let per_request = (self.config.max_request_size / cs).max(1);
        let joined = downloads.waiting.iter_mut().find_map(|(&id, waiting)| {
            let chunks = &waiting.chunks;
            let touches = chunks.end == request.start || request.end == chunks.start;
            let joint = chunks.start.min(request.start)..chunks.end.max(request.end);
            if !touches || joint.end - joint.start > per_request {
                return None;
            }
            let download = waiting.download.upgrade()?;
            waiting.chunks = joint;
            Some((id, download))
        });
        let (id, download, new) = if let Some((id, download)) = joined {
            (id, download, false)
        } else {
            let id = self.next_download.fetch_add(1, Ordering::Relaxed);
            let host = self.host(file.location());
            let job = DownloadJob {
                store: self
                    .stores
                    .store(file.location(), self.config.retries, &host),
                location: file.location().clone(),
                path: file.location().path.clone(),
                file: file.id.clone(),
                file_size: file.size,
                unchanged: file.unchanged.clone(),
                budget: self.bytes_in_flight.clone(),
                budget_kib: self.budget_kib,
                host,
                chunks: self.chunks.clone(),
                in_flight: self.in_flight.clone(),
                id,
                chunk_size: cs,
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
            (id, download, true)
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
            if new {
                downloads.waiting.insert(
                    id,
                    Waiting {
                        chunks: request,
                        download: weak,
                    },
                );
            }
        }
        (download, new)
    }

    /// The host of `location`: its endpoint as its credentials reach it, or as all do.
    fn host(&self, location: &Location) -> Arc<Host> {
        let endpoint = location.host();
        // looked up with every request, so that it stays while its hosts are in use
        let connections = self.connections.get_with_by_ref(&endpoint, || {
            Arc::new(Semaphore::new(self.config.connections_per_host.get()))
        });
        let credentials = match self.config.pace_per {
            PacePer::Credentials => location.credential_id().to_owned(),
            PacePer::Endpoint => String::new(),
        };
        let key = (endpoint, credentials);
        let new_host = || Arc::new(Host::new(connections.clone(), self.config.retries));
        let host = self.hosts.get_with_by_ref(&key, new_host);
        if host.takes_connections_of(&connections) {
            return host;
        }
        // its connections were forgotten and made anew: the host goes with them, so that the
        // endpoint's hosts share one connection limit again
        self.hosts.invalidate(&key);
        self.hosts.get_with(key, new_host)
    }

    /// The rate limits of the host of `location` from now on (HTTP 429 or 503 answers to
    /// requests of any read with its credentials, or with any if they are paced per endpoint):
    /// the value is the last one. Its requests are sent again after a pause, so a read of the
    /// host takes longer meanwhile.
    pub fn rate_limits(
        &self,
        location: &Location,
    ) -> tokio::sync::watch::Receiver<Option<RateLimited>> {
        self.host(location).rate_limits()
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
struct FirstRequest {
    store: Arc<dyn ObjectStore>,
    host: Arc<Host>,
    location: Location,
    open_bytes: u64,
    budget: Arc<Semaphore>,
    /// all permits of `budget`: a request asks for at most these
    budget_kib: u32,
    chunks: moka::future::Cache<ChunkKey, Bytes>,
    chunk_size: u64,
}

impl FirstRequest {
    /// Sends the request, caches the bytes as chunks and returns the version.
    async fn send(self) -> Result<Arc<FileVersion>> {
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
            // an open always has a reader and no deadline
            let connection = self.host.connection(|| true, None).await.ok().flatten();
            let request = || async {
                // with the connection, as a download takes it
                let budget = self
                    .budget
                    .clone()
                    .acquire_many_owned(kib(open_bytes).min(self.budget_kib))
                    .await
                    .ok();
                tracing::Span::current().record("wait_ms", millis(waiting));
                let options = GetOptions {
                    range: Some(GetRange::Bounded(0..open_bytes)),
                    ..GetOptions::default()
                };
                let result = self
                    .store
                    .get_opts(&location.path, options)
                    .await
                    .map_err(|e| Error::from_store(location, e))?;
                let version = Arc::new(version_of(&result.meta));
                let bytes = body(result, open_bytes.min(version.size), location).await?;
                drop(budget);
                Ok::<_, Error>((version, bytes))
            };
            self.host.send(connection, || true, request).await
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
                    .insert((id.clone(), index as u64), Bytes::copy_from_slice(chunk))
                    .await;
            }
        }
        Ok(version)
    }
}

/// When a read ends or is dropped, removes the downloads of its file that no read holds any more.
/// A download removes itself when it ends, but one whose reads all went before it first ran never
/// starts. Dropping such a download under the map's lock is safe: it holds nothing that locks.
struct ForgetUnstarted<'a>(&'a Downloads, &'a Arc<FileId>);

impl Drop for ForgetUnstarted<'_> {
    fn drop(&mut self) {
        self.0.remove_if_mut(self.1, |_, downloads| {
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
    cs: u64,
    file: &OpenFile,
) -> Result<Bytes> {
    if range.start >= range.end {
        return Ok(Bytes::new());
    }
    let (first, last) = (range.start / cs, (range.end - 1) / cs);
    if first == last
        && let Some(chunk) = have.get(&first)
    {
        let from = to_usize(range.start - first * cs);
        let to = to_usize(range.end - first * cs).min(chunk.len());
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
        let chunk_start = index * cs;
        let from = to_usize(range.start.max(chunk_start) - chunk_start).min(chunk.len());
        let to = to_usize(range.end.min(chunk_start + cs) - chunk_start).min(chunk.len());
        out.extend_from_slice(&chunk[from..to]);
    }
    Ok(out.into())
}

pub(super) fn kib(bytes: u64) -> u32 {
    u32::try_from(bytes.div_ceil(1024).max(1)).unwrap_or(u32::MAX)
}

#[cfg(test)]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "a read takes a list of ranges, and a list of one is meant"
)]
mod tests;
