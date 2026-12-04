//! Byte ranges of remote files, with one chunk cache and one download per chunk for all reads.
//!
//! A read first looks its chunks up in the cache, then in the downloads that other reads started,
//! and downloads the rest itself: merged into few requests, all at once, under a connection limit
//! per host and a budget of bytes in flight. It awaits the other reads' downloads while its own
//! run, so sharing never costs an extra round trip.

use crate::error::{Error, LimitExceededSnafu, Result, TransientSnafu};
use crate::location::{Location, Retries, StoreRegistry};
use crate::util::to_usize;
use bytes::Bytes;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared, WeakShared};
use object_store::{GetOptions, GetRange, ObjectStore, path::Path};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio_util::task::AbortOnDropHandle;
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
    /// Requests to one host at the same time, e.g. a provider's connection limit.
    pub connections_per_host: NonZeroUsize,
    /// Bytes of all requests under way together; requests beyond it wait.
    pub max_bytes_in_flight: u64,
    /// The most one read may ask for.
    pub max_bytes_per_read: u64,
    /// How long a file's version is trusted before the next open asks for it again.
    pub version_check: Duration,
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
            max_bytes_in_flight: 256 * MIB,
            max_bytes_per_read: 256 * MIB,
            version_check: Duration::from_secs(60),
            retries: Retries {
                max_retries: 3,
                timeout: Duration::from_secs(30),
            },
        }
    }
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

/// What one read cost, for logging.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    /// requests this read sent
    pub requests: u64,
    /// bytes its requests downloaded
    pub bytes: u64,
    /// chunks served from the cache
    pub cached_chunks: u64,
    /// chunks another read was downloading, which this one awaited
    pub shared_chunks: u64,
}

/// A version of a remote file: its `ETag`, or its size and modification time.
#[derive(Debug)]
struct FileVersion {
    size: u64,
    etag: Option<String>,
    tag: String,
}

/// A file in one version; chunks of another version never mix with it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FileId {
    location: Location,
    tag: String,
}

/// A file opened for reading, in the version it had then.
#[derive(Clone, Debug)]
pub struct OpenFile {
    id: Arc<FileId>,
    size: u64,
    etag: Option<String>,
    /// the misses of its reads, with `miss_bytes` a multiple of the chunk size
    fetch: Fetch,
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
}

type ChunkKey = (Arc<FileId>, u64);

/// A running download of a run of chunks: its bytes, or `None` if its task panicked.
type Download = BoxFuture<'static, Option<Result<Bytes>>>;

/// A chunk being downloaded. Only the reads that wait hold the download strongly, so it is
/// aborted when the last of them is gone, as `SingleRead` in the operators does.
struct InFlight {
    id: u64,
    /// the offset of the download's first byte
    start: u64,
    download: WeakShared<Download>,
}

/// Reads byte ranges of files in object stores, local files included. One per server.
pub struct ByteSource {
    config: ByteSourceConfig,
    stores: StoreRegistry,
    chunks: moka::future::Cache<ChunkKey, Bytes>,
    versions: moka::future::Cache<Location, Arc<FileVersion>>,
    in_flight: Arc<DashMap<ChunkKey, InFlight>>,
    hosts: DashMap<String, Arc<Semaphore>>,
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
            // a request must fit into the budget, or it would wait forever
            max_request_size: config
                .max_request_size
                .clamp(chunk_size, u64::from(budget_kib) * 1024),
            ..config
        };
        Self {
            config,
            stores: StoreRegistry::default(),
            chunks: moka::future::Cache::builder()
                .max_capacity(config.cache_size)
                .weigher(|_, chunk: &Bytes| u32::try_from(chunk.len()).unwrap_or(u32::MAX))
                .build(),
            versions: moka::future::Cache::builder()
                .time_to_live(config.version_check)
                .build(),
            in_flight: Arc::default(),
            hosts: DashMap::default(),
            bytes_in_flight: Arc::new(Semaphore::new(budget_kib as usize)),
            budget_kib,
            next_download: AtomicU64::new(0),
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
        let cs = self.config.chunk_size;
        let fetch = Fetch {
            open_bytes: fetch.open_bytes.max(1),
            miss_bytes: fetch.miss_bytes.max(cs).next_multiple_of(cs),
        };
        let version = self
            .versions
            .try_get_with(
                location.clone(),
                self.load_version(location, fetch.open_bytes),
            )
            .await
            .map_err(|e| (*e).clone())?;
        Ok(OpenFile {
            id: Arc::new(FileId {
                location: location.clone(),
                tag: version.tag.clone(),
            }),
            size: version.size,
            etag: version.etag.clone(),
            fetch,
        })
    }

    async fn load_version(&self, location: &Location, open_bytes: u64) -> Result<Arc<FileVersion>> {
        let store = self.stores.store(location, self.config.retries)?;
        let store_error = |e: object_store::Error| Error::from_store(location, e);
        if location.is_local() {
            let meta = store
                .get_opts(
                    &location.path,
                    GetOptions {
                        head: true,
                        ..GetOptions::default()
                    },
                )
                .await
                .map_err(store_error)?
                .meta;
            return Ok(Arc::new(version_of(&meta)));
        }

        let span = tracing::debug_span!(
            "raster_reader_request",
            file = %location,
            offset = 0,
            bytes = open_bytes,
            wait_ms = Empty,
        );
        let (version, bytes) = async {
            let waiting = Instant::now();
            let _budget = self.budget(open_bytes).await;
            let _connection = self.connection(location).await;
            tracing::Span::current().record("wait_ms", millis(waiting));
            let result = store
                .get_opts(
                    &location.path,
                    GetOptions {
                        range: Some(GetRange::Bounded(0..open_bytes)),
                        ..GetOptions::default()
                    },
                )
                .await
                .map_err(store_error)?;
            let version = Arc::new(version_of(&result.meta));
            let bytes = result.bytes().await.map_err(store_error)?;
            Ok::<_, Error>((version, bytes))
        }
        .instrument(span)
        .await?;

        let id = Arc::new(FileId {
            location: location.clone(),
            tag: version.tag.clone(),
        });
        let complete = u64::try_from(bytes.len()).unwrap_or(u64::MAX) >= version.size;
        for (index, chunk) in bytes.chunks(to_usize(self.config.chunk_size)).enumerate() {
            // a short chunk is complete only at the end of the file
            if chunk.len() == to_usize(self.config.chunk_size) || complete {
                self.chunks
                    .insert((id.clone(), index as u64), Bytes::copy_from_slice(chunk))
                    .await;
            }
        }
        Ok(version)
    }

    /// The bytes of `ranges` of `file`, clamped to its size, and what reading them cost.
    ///
    /// # Errors
    /// Fails if the ranges exceed the limit per read, a request fails, or the file changed since
    /// it was opened ([`Error::Changed`]: open it again).
    pub async fn read(
        &self,
        file: &OpenFile,
        ranges: &[Range<u64>],
    ) -> Result<(Vec<Bytes>, ReadStats)> {
        let ranges: Vec<Range<u64>> = ranges
            .iter()
            .map(|r| r.start.min(file.size)..r.end.clamp(r.start.min(file.size), file.size))
            .collect();
        let total: u64 = ranges.iter().map(|r| r.end - r.start).sum();
        if total > self.config.max_bytes_per_read {
            return LimitExceededSnafu {
                what: format!("a read of {total} bytes"),
            }
            .fail();
        }
        if file.location().is_local() {
            return self.read_local(file, &ranges).await;
        }

        let cs = self.config.chunk_size;
        let needed: BTreeSet<u64> = ranges
            .iter()
            .filter(|r| r.start < r.end)
            .flat_map(|r| r.start / cs..=(r.end - 1) / cs)
            .collect();

        let mut stats = ReadStats::default();
        let mut have: BTreeMap<u64, Bytes> = BTreeMap::new();
        // (offset of the download's first byte, download, chunks this read takes from it)
        let mut pending: Vec<(u64, Shared<Download>, Vec<u64>)> = Vec::new();
        let mut missing = Vec::new();
        for &index in &needed {
            let key = (file.id.clone(), index);
            if let Some(chunk) = self.chunks.get(&key).await {
                stats.cached_chunks += 1;
                have.insert(index, chunk);
            } else if let Some((start, download)) = self.running(&key) {
                stats.shared_chunks += 1;
                pending.push((start, download, vec![index]));
            } else {
                missing.push(index);
            }
        }

        for request in self.plan(file, &missing) {
            let taken = missing
                .iter()
                .copied()
                .filter(|i| request.contains(i))
                .collect();
            let (start, download) = self.start_download(file, request);
            stats.requests += 1;
            pending.push((start, download, taken));
        }
        let own = stats.requests;

        // all at once: this read's downloads run while it awaits the others'
        let results =
            futures::future::join_all(pending.iter().map(|(_, download, _)| download.clone()))
                .await;
        for (position, ((start, _, taken), result)) in pending.iter().zip(results).enumerate() {
            let bytes = match result {
                Some(Ok(bytes)) => bytes,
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
            // the own downloads were pushed last
            if position as u64 >= pending.len() as u64 - own {
                stats.bytes += bytes.len() as u64;
            }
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

    async fn read_local(
        &self,
        file: &OpenFile,
        ranges: &[Range<u64>],
    ) -> Result<(Vec<Bytes>, ReadStats)> {
        let location = file.location();
        let store = self.stores.store(location, self.config.retries)?;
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

    /// The download another read started for `key`, and the offset of its first byte.
    fn running(&self, key: &ChunkKey) -> Option<(u64, Shared<Download>)> {
        let entry = self.in_flight.get(key)?;
        entry.download.upgrade().map(|d| (entry.start, d))
    }

    /// Whether nobody holds or downloads chunk `index` of `file`.
    fn free(&self, file: &OpenFile, index: u64) -> bool {
        let key = (file.id.clone(), index);
        !self.chunks.contains_key(&key) && self.running(&key).is_none()
    }

    /// The requests for `missing` chunks (ascending), as ranges of chunk indices: widened to the
    /// fetch size where the neighbours are free, merged across small gaps, split at the request
    /// size.
    fn plan(&self, file: &OpenFile, missing: &[u64]) -> Vec<Range<u64>> {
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
            let low = run.start / per_fetch * per_fetch;
            let high = ((run.end - 1) / per_fetch * per_fetch + per_fetch - 1).min(last);
            while run.start > low && self.free(file, run.start - 1) {
                run.start -= 1;
            }
            while run.end - 1 < high && self.free(file, run.end) {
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

    /// Registers the chunks of `request` that nobody downloads as this read's, and returns the
    /// download. It starts when it is first awaited, after the registration.
    fn start_download(&self, file: &OpenFile, request: Range<u64>) -> (u64, Shared<Download>) {
        let cs = self.config.chunk_size;
        let id = self.next_download.fetch_add(1, Ordering::Relaxed);
        let range = request.start * cs..(request.end * cs).min(file.size);
        let keys: Vec<ChunkKey> = request
            .clone()
            .filter(|&i| self.free(file, i))
            .map(|i| (file.id.clone(), i))
            .collect();

        let job = DownloadJob {
            store: self.stores.store(file.location(), self.config.retries),
            location: file.location().clone(),
            path: file.location().path.clone(),
            range: range.clone(),
            etag: file.etag.clone(),
            budget: self.bytes_in_flight.clone(),
            budget_kib: kib(range.end - range.start).min(self.budget_kib),
            connections: self.host_limit(file.location()),
            chunks: self.chunks.clone(),
            in_flight: self.in_flight.clone(),
            keys: keys.clone(),
            id,
            chunk_size: cs,
        };
        // A span of the read that starts the download, so the request shows in the trace of its
        // query; reads that join the download later do not get one.
        let span = tracing::debug_span!(
            "raster_reader_request",
            file = %file.location(),
            offset = range.start,
            bytes = range.end - range.start,
            wait_ms = Empty,
        );
        let download: Shared<Download> = async move {
            AbortOnDropHandle::new(tokio::spawn(job.run().instrument(span)))
                .await
                .ok()
        }
        .boxed()
        .shared();

        if let Some(weak) = download.downgrade() {
            for key in keys {
                let entry = InFlight {
                    id,
                    start: range.start,
                    download: weak.clone(),
                };
                match self.in_flight.entry(key) {
                    Entry::Vacant(vacant) => {
                        vacant.insert(entry);
                    }
                    // a download whose readers are all gone
                    Entry::Occupied(mut occupied)
                        if occupied.get().download.upgrade().is_none() =>
                    {
                        occupied.insert(entry);
                    }
                    // another read registered it meanwhile: both download it, which is harmless
                    Entry::Occupied(_) => {}
                }
            }
        }
        (range.start, download)
    }

    fn host_limit(&self, location: &Location) -> Arc<Semaphore> {
        self.hosts
            .entry(location.host())
            .or_insert_with(|| Arc::new(Semaphore::new(self.config.connections_per_host.get())))
            .clone()
    }

    async fn connection(&self, location: &Location) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.host_limit(location).acquire_owned().await.ok()
    }

    async fn budget(&self, bytes: u64) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let permits = kib(bytes).min(self.budget_kib);
        self.bytes_in_flight
            .clone()
            .acquire_many_owned(permits)
            .await
            .ok()
    }

    #[cfg(test)]
    async fn cached_bytes(&self) -> u64 {
        self.chunks.run_pending_tasks().await;
        self.chunks.weighted_size()
    }
}

/// One request and what to do with its bytes.
struct DownloadJob {
    store: Result<Arc<dyn ObjectStore>>,
    location: Location,
    path: Path,
    range: Range<u64>,
    etag: Option<String>,
    budget: Arc<Semaphore>,
    budget_kib: u32,
    connections: Arc<Semaphore>,
    chunks: moka::future::Cache<ChunkKey, Bytes>,
    in_flight: Arc<DashMap<ChunkKey, InFlight>>,
    keys: Vec<ChunkKey>,
    id: u64,
    chunk_size: u64,
}

impl DownloadJob {
    async fn run(self) -> Result<Bytes> {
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
    in_flight: Arc<DashMap<ChunkKey, InFlight>>,
    keys: Vec<ChunkKey>,
    id: u64,
}

impl Drop for Registered {
    fn drop(&mut self) {
        for key in &self.keys {
            self.in_flight
                .remove_if(key, |_, entry| entry.id == self.id);
        }
    }
}

/// The milliseconds since `start`, for a span.
fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.
}

fn version_of(meta: &object_store::ObjectMeta) -> FileVersion {
    let tag = meta.e_tag.clone().unwrap_or_else(|| {
        format!(
            "{}-{}",
            meta.size,
            meta.last_modified.timestamp_nanos_opt().unwrap_or_default()
        )
    });
    FileVersion {
        size: meta.size,
        // sent as `If-Match`, which compares strongly: a weak tag would never match
        etag: meta.e_tag.clone().filter(|tag| !tag.starts_with("W/")),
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

fn kib(bytes: u64) -> u32 {
    u32::try_from(bytes.div_ceil(1024).max(1)).unwrap_or(u32::MAX)
}

#[cfg(test)]
#[allow(
    clippy::single_range_in_vec_init,
    reason = "a read takes a list of ranges, and a list of one is meant"
)]
mod tests {
    use super::*;
    use crate::location::StoreOptions;
    use crate::util::test::RangeServer;

    const KIB: u64 = 1024;

    /// Opens fetch one chunk, misses fetch what they need.
    const FETCH: Fetch = Fetch {
        open_bytes: KIB,
        miss_bytes: KIB,
    };

    /// Small sizes, so that the tests count chunks of one KiB.
    fn config() -> ByteSourceConfig {
        ByteSourceConfig {
            chunk_size: KIB,
            merge_gap: 0,
            max_request_size: 64 * KIB,
            cache_size: 1024 * KIB,
            connections_per_host: NonZeroUsize::new(8).unwrap(),
            max_bytes_in_flight: 1024 * KIB,
            max_bytes_per_read: 1024 * KIB,
            version_check: Duration::from_secs(60),
            retries: Retries {
                max_retries: 2,
                timeout: Duration::from_secs(10),
            },
        }
    }

    fn content(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
    }

    /// A directory with a file of 64 KiB, served by a range server answering after `latency`.
    fn serve(latency: Duration) -> (tempfile::TempDir, RangeServer, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let bytes = content(64 * 1024, 0);
        std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
        let server = RangeServer::start(dir.path().into(), latency);
        (dir, server, bytes)
    }

    fn location(server: &RangeServer, file: &str) -> Location {
        Location::parse(
            &server.url(file),
            StoreOptions {
                allow_http: true,
                ..StoreOptions::default()
            },
        )
        .unwrap()
    }

    fn requests(server: &RangeServer) -> u64 {
        server.totals().0
    }

    #[tokio::test]
    async fn it_reads_the_bytes_of_ranges() {
        let (_dir, server, bytes) = serve(Duration::ZERO);
        let source = ByteSource::new(config());
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        assert_eq!(file.size(), 64 * KIB);

        let (read, stats) = source
            .read(&file, &[10..20, 5000..7000, 65_000..70_000])
            .await
            .unwrap();
        assert_eq!(read[0], bytes[10..20]);
        assert_eq!(read[1], bytes[5000..7000]);
        assert_eq!(read[2], bytes[65_000..], "clamped to the file");
        assert_eq!(stats.cached_chunks, 1, "the open fetched the first chunk");

        let (again, stats) = source.read(&file, &[5000..7000]).await.unwrap();
        assert_eq!(again[0], bytes[5000..7000]);
        assert_eq!((stats.requests, stats.cached_chunks), (0, 3));
    }

    #[tokio::test]
    async fn it_downloads_chunks_once_for_concurrent_readers() {
        let (_dir, server, bytes) = serve(Duration::from_millis(200));
        let source = ByteSource::new(config());
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        let before = requests(&server);

        let read = || source.read(&file, &[2048..4096]);
        let (a, b, c) = tokio::join!(read(), read(), read());
        for result in [a, b, c] {
            assert_eq!(result.unwrap().0[0], bytes[2048..4096]);
        }
        assert_eq!(requests(&server) - before, 1);
    }

    #[tokio::test]
    async fn it_requests_its_own_chunks_while_it_awaits_another_reads() {
        let latency = Duration::from_millis(300);
        let (_dir, server, bytes) = serve(latency);
        let source = Arc::new(ByteSource::new(config()));
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        let before = requests(&server);

        let first = {
            let (source, file) = (source.clone(), file.clone());
            tokio::spawn(async move { source.read(&file, &[2048..3072]).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let started = Instant::now();
        let (read, stats) = source.read(&file, &[2048..6144]).await.unwrap();
        let took = started.elapsed();

        assert_eq!(read[0], bytes[2048..6144]);
        assert_eq!((stats.shared_chunks, stats.requests), (1, 1));
        assert!(took < latency * 3 / 2, "one round trip, not two: {took:?}");
        first.await.unwrap().unwrap();
        assert_eq!(requests(&server) - before, 2);
    }

    #[tokio::test]
    async fn it_merges_nearby_ranges_and_caps_requests() {
        let (_dir, server, bytes) = serve(Duration::ZERO);
        let source = ByteSource::new(ByteSourceConfig {
            merge_gap: 4 * KIB,
            max_request_size: 8 * KIB,
            ..config()
        });
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();

        let (read, stats) = source
            .read(&file, &[10_240..11_264, 12_288..13_312])
            .await
            .unwrap();
        assert_eq!(read, [&bytes[10_240..11_264], &bytes[12_288..13_312]]);
        assert_eq!(stats.requests, 1, "a gap of one chunk is merged");

        let before = requests(&server);
        let (read, stats) = source.read(&file, &[20_480..53_248]).await.unwrap();
        assert_eq!(read[0], bytes[20_480..53_248]);
        assert_eq!(stats.requests, 4, "32 KiB in requests of at most 8 KiB");
        assert_eq!(requests(&server) - before, 4);
    }

    #[tokio::test]
    async fn it_limits_the_connections_per_host() {
        let latency = Duration::from_millis(200);
        let (_dir, server, _) = serve(latency);
        let source = ByteSource::new(ByteSourceConfig {
            connections_per_host: NonZeroUsize::new(2).unwrap(),
            ..config()
        });
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        server.reset();

        let ranges: Vec<Range<u64>> = (1..=6).map(|i| i * 8 * KIB..i * 8 * KIB + 100).collect();
        let started = Instant::now();
        let (_, stats) = source.read(&file, &ranges).await.unwrap();

        assert_eq!(stats.requests, 6);
        assert_eq!(server.peak_concurrent_requests(), 2);
        assert!(started.elapsed() >= latency * 3, "three rounds of two");
    }

    #[tokio::test]
    async fn it_waits_for_the_byte_budget() {
        let (_dir, server, _) = serve(Duration::from_millis(200));
        let source = ByteSource::new(ByteSourceConfig {
            max_bytes_in_flight: 2 * KIB,
            ..config()
        });
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        server.reset();

        let ranges: Vec<Range<u64>> = (1..=6).map(|i| i * 8 * KIB..i * 8 * KIB + 100).collect();
        source.read(&file, &ranges).await.unwrap();
        assert_eq!(
            server.peak_concurrent_requests(),
            2,
            "two chunks of one KiB fit"
        );
    }

    #[tokio::test]
    async fn it_refuses_a_read_beyond_the_limit() {
        let (_dir, server, _) = serve(Duration::ZERO);
        let source = ByteSource::new(ByteSourceConfig {
            max_bytes_per_read: 4 * KIB,
            ..config()
        });
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        let result = source.read(&file, &[0..8 * KIB]).await;
        assert!(
            matches!(result, Err(Error::LimitExceeded { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn it_notices_a_changed_file() {
        let (dir, server, _) = serve(Duration::ZERO);
        let source = ByteSource::new(config());
        let location = location(&server, "a.bin");
        let file = source.open(&location, FETCH).await.unwrap();
        source.read(&file, &[5 * KIB..6 * KIB]).await.unwrap();

        let replaced = content(65 * 1024, 7);
        std::fs::write(dir.path().join("a.bin"), &replaced).unwrap();

        let result = source.read(&file, &[10 * KIB..11 * KIB]).await;
        assert!(matches!(result, Err(Error::Changed { .. })), "{result:?}");

        let file = source.open(&location, FETCH).await.unwrap();
        assert_eq!(file.size(), 65 * KIB);
        let (read, _) = source.read(&file, &[5 * KIB..6 * KIB]).await.unwrap();
        assert_eq!(read[0], replaced[5 * 1024..6 * 1024], "not the old chunk");
    }

    #[tokio::test]
    async fn it_keeps_a_shared_download_when_one_reader_is_dropped() {
        let (_dir, server, bytes) = serve(Duration::from_millis(300));
        let source = Arc::new(ByteSource::new(config()));
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        let before = requests(&server);

        let read = |source: Arc<ByteSource>, file: OpenFile| {
            tokio::spawn(async move { source.read(&file, &[7 * KIB..8 * KIB]).await })
        };
        let dropped = read(source.clone(), file.clone());
        tokio::time::sleep(Duration::from_millis(50)).await;
        let kept = read(source.clone(), file.clone());
        tokio::time::sleep(Duration::from_millis(50)).await;
        dropped.abort();

        let (read, stats) = kept.await.unwrap().unwrap();
        assert_eq!(read[0], bytes[7 * 1024..8 * 1024]);
        assert_eq!(stats.shared_chunks, 1);
        assert_eq!(requests(&server) - before, 1);
    }

    #[tokio::test]
    async fn it_keeps_the_cache_within_its_size() {
        let (_dir, server, _) = serve(Duration::ZERO);
        let source = ByteSource::new(ByteSourceConfig {
            cache_size: 8 * KIB,
            ..config()
        });
        let file = source
            .open(&location(&server, "a.bin"), FETCH)
            .await
            .unwrap();
        source.read(&file, &[0..32 * KIB]).await.unwrap();
        assert!(source.cached_bytes().await <= 8 * KIB);
    }

    #[tokio::test]
    async fn it_reads_local_files_without_the_cache() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = content(10_000, 3);
        let path = dir.path().join("a.bin");
        std::fs::write(&path, &bytes).unwrap();
        let source = ByteSource::new(config());

        let location = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
        let file = source.open(&location, FETCH).await.unwrap();
        let (read, _) = source.read(&file, &[100..5000]).await.unwrap();

        assert_eq!(read[0], bytes[100..5000]);
        assert_eq!(source.cached_bytes().await, 0);
    }

    /// A server that answers every request with `status` and counts the requests.
    #[test]
    fn it_sends_only_strong_etags_as_if_match() {
        let meta = |e_tag: Option<&str>| object_store::ObjectMeta {
            location: object_store::path::Path::from("a.tif"),
            last_modified: Default::default(),
            size: 10,
            e_tag: e_tag.map(str::to_string),
            version: None,
        };
        assert_eq!(
            version_of(&meta(Some("\"abc\""))).etag.as_deref(),
            Some("\"abc\"")
        );
        let weak = version_of(&meta(Some("W/\"abc\"")));
        assert_eq!(weak.etag, None);
        assert_eq!(weak.tag, "W/\"abc\"", "it still tells versions apart");
        assert_eq!(version_of(&meta(None)).etag, None);
    }

    /// Opens a file on a server that answers every request with `status`, and checks that it got
    /// `requests` requests.
    async fn open_failing(status: u16, requests: usize) -> Result<OpenFile> {
        use httptest::{Expectation, Server, matchers::any, responders::status_code};
        let server = Server::run();
        server.expect(
            Expectation::matching(any())
                .times(requests)
                .respond_with(status_code(status)),
        );
        let options = StoreOptions {
            allow_http: true,
            ..StoreOptions::default()
        };
        let location = Location::parse(&server.url("/a.bin").to_string(), options).unwrap();
        ByteSource::new(config()).open(&location, FETCH).await
    }

    #[tokio::test]
    async fn it_does_not_retry_a_missing_file() {
        let result = open_failing(404, 1).await;
        assert!(matches!(result, Err(Error::NotFound { .. })), "{result:?}");
    }

    #[tokio::test]
    async fn it_does_not_retry_a_denied_file() {
        let result = open_failing(403, 1).await;
        assert!(matches!(result, Err(Error::Denied { .. })), "{result:?}");
    }

    #[tokio::test]
    async fn it_retries_server_errors_and_then_fails() {
        // the request and two retries
        let result = open_failing(503, 3).await;
        assert!(matches!(result, Err(Error::Store { .. })), "{result:?}");
    }
}
