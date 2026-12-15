use crate::util::retry::RetryProgress;
use crate::util::safe_lock_mutex;
use dashmap::{DashMap, mapref::entry::Entry};
use lru::LruCache;
use snafu::Snafu;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Duration;

use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::raster::{GridBoundingBox2D, GridBounds, Pixel};
use ipc_channel::ipc::{IpcReceiver, IpcSender};
use rustc_hash::FxHasher;

use super::{
    GdalProcessPoolAccess, RateLimitDomain,
    process_common::{
        GdalIpcPayload, GdalRequest, HandedBackRead, IpcChannelMessage, IpcChannelResult,
        IpcProcessError, IpcProcessRasterResult, RasterInfo, WorkerRequest, WorkerResponse,
    },
    process_impl::{ChildProcessGuard, WorkerConfig, spawn_ipc_server_process},
    throttle::{ObservedThrottle, ReadId, ReadStatusListener, ReportedThrottles, ThrottleEvent},
};

// --- Core Structural Parameters & Tuning Constants ---

/// Capacity for the broker incoming request multi-producer mpsc channel.
const BROKER_QUEUE_CAPACITY: usize = 8192;

/// Bounds the entire clear operation, including broker submission and worker acknowledgements.
const CLEAR_CACHES_TIMEOUT: Duration = Duration::from_secs(60);

/// Maximum number of commands to read reactively from the mpsc channel per loop iteration.
/// Prevents an incoming flood of requests from starving the dispatch execution logic.
const BATCH_RECEIVE_LIMIT: usize = 256;

/// Staggers process forks in milliseconds so the kernel handles initial
/// page-table allocations cleanly without thrashing.
const INITIAL_SPAWN_DELAY_MS: u64 = 15;

/// Latency budget warning threshold in milliseconds. If an update cycle inside the broker loop
/// blocks the execution context past this point, a performance warning trace is issued.
const THROTTLING_THRESHOLD_MS: u64 = 2;
const THROTTLING_THRESHOLD_DURATION: Duration = Duration::from_millis(THROTTLING_THRESHOLD_MS);

/// The index of a worker of the pool in `BrokerState::workers`, from 0 to the number of workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct WorkerId(usize);

impl WorkerId {
    fn index(self) -> usize {
        self.0
    }
}

impl std::fmt::Display for WorkerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Max lookahead horizontal threshold for sweeps over unique datasets.
const MAX_ELIGIBLE_SCAN_DEPTH: usize = 16;

/// Interval for logging the broker statistics.
const STATS_REPORT_INTERVAL: Duration = Duration::from_secs(30);

/// How often the broker visits all queued reads at most to tell them that they wait for rate
/// limited reads, see `BrokerState::tell_queue_about_rate_limits`. Well below the expiry of the
/// status of the server (`[gdal_process_pool.throttling] status_expiry_seconds`), so that the
/// hint stays.
const QUEUE_HINT_INTERVAL: Duration = Duration::from_secs(5);

type FastHashMap<K, V> = std::collections::HashMap<K, V, BuildHasherDefault<FxHasher>>;

#[derive(Debug, Snafu, Clone)]
#[snafu(visibility(pub))]
pub enum GdalProcessPoolError {
    #[snafu(display("{source}"))]
    IpcProcessError {
        source: IpcProcessError,
    },

    #[snafu(display("IpcError caused by: {error_str}"))]
    IpcError {
        error_str: String,
    },

    WorkerPanic,

    #[snafu(display("Timed out waiting for GDAL worker caches to be cleared"))]
    CacheClearTimeout,
}

impl From<IpcProcessError> for GdalProcessPoolError {
    fn from(source: IpcProcessError) -> Self {
        GdalProcessPoolError::IpcProcessError { source }
    }
}

impl From<ipc_channel::IpcError> for GdalProcessPoolError {
    fn from(source: ipc_channel::IpcError) -> Self {
        GdalProcessPoolError::IpcError {
            error_str: source.to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulingStrategy {
    FifoGreedy,
    GlobalMatrix,
}

enum WorkerCommand {
    Read(Box<WorkerJob>),
    ClearCaches(oneshot::Sender<Result<(), GdalProcessPoolError>>),
}

struct WorkerJob {
    request: IpcChannelMessage,
    respond_to: oneshot::Sender<ReadResult>,
    dataset_hash: u64,
    status: ReadStatus,
    /// See [`QueuedRequest::domain`].
    domain: Option<RateLimitDomain>,
    /// Where the retries of the read continue. The worker hands rate limits that last longer
    /// than `rate_limit_wait_in_worker_seconds` back to the broker.
    retry: RetryProgress,
}

#[derive(Debug, Clone)]
struct WorkerAffinity {
    dataset_hash: u64,
    band: usize,
    /// in full-resolution pixels, so that reads of different levels compare; `None` after a header
    /// read, which has no pixel window
    spatial_window: Option<GridBoundingBox2D>,
    timestamp: Instant,
}

/// How well an idle worker suits a request; greater is better. Each worker holds one open
/// dataset, so idle workers act as a cache of open datasets, and the rank keeps that cache warm.
/// The derived order compares the variants first (declaration order), then the fields in order,
/// so the tiers can never overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum WorkerRank {
    /// The worker has to close its open dataset. Prefer closing a dataset that another worker
    /// also holds, then the least recently used one. Without the idle time, the broker would
    /// take the first candidate in `idle_workers`, usually the most recently used worker.
    Evict { duplicate: bool, idle: Duration },
    /// The worker has nothing open, so using it closes nothing.
    Fresh,
    /// The worker has the dataset open, so reading saves opening it. Prefer the same band, then
    /// the nearest window: their blocks are likely still cached. Idle time does not count, as the
    /// caches only hold blocks of the open dataset and do not expire.
    Hit {
        same_band: bool,
        distance: std::cmp::Reverse<u64>,
    },
}

impl WorkerRank {
    /// Same dataset, band and window: no other worker can be better.
    const BEST: Self = Self::Hit {
        same_band: true,
        distance: std::cmp::Reverse(0),
    };
}

impl WorkerAffinity {
    /// `now` is passed down to avoid a clock lookup per worker inside the dispatch loop.
    /// `holders` counts the workers holding each dataset.
    #[inline]
    fn rank(
        &self,
        dataset_hash: u64,
        band: usize,
        window: Option<&GridBoundingBox2D>,
        now: Instant,
        holders: &FastHashMap<u64, usize>,
    ) -> WorkerRank {
        if self.dataset_hash != dataset_hash {
            return WorkerRank::Evict {
                duplicate: holders.get(&self.dataset_hash).copied().unwrap_or(0) > 1,
                idle: now.saturating_duration_since(self.timestamp),
            };
        }

        // a header read has no pixel window, so it has no nearer worker
        let distance = match (&self.spatial_window, window) {
            (Some(last), Some(window)) => calculate_grid_distance(last, window),
            _ => u64::MAX,
        };
        WorkerRank::Hit {
            same_band: self.band == band,
            distance: std::cmp::Reverse(distance),
        }
    }
}

struct WorkerProcess {
    _id: WorkerId,
    job_tx: mpsc::UnboundedSender<WorkerCommand>,
    child_guard: ChildProcessGuard,
    // A single, unified state representing what the GDAL process last worked on.
    affinity: Option<WorkerAffinity>,
    pending_clears: usize,
    /// The latest rate limit of the read the worker runs, `None` while it is idle or its read
    /// was not rate limited.
    throttled: Option<ObservedThrottle>,
}

impl WorkerProcess {
    #[inline]
    fn rank_for_job(
        &self,
        dataset_hash: u64,
        band: usize,
        window: Option<&GridBoundingBox2D>,
        now: Instant,
        holders: &FastHashMap<u64, usize>,
    ) -> WorkerRank {
        match &self.affinity {
            Some(affinity) => affinity.rank(dataset_hash, band, window, now, holders),
            None => WorkerRank::Fresh,
        }
    }
}

/// Counters of the broker's scheduling decisions, logged at debug level and reset every `STATS_REPORT_INTERVAL`.
/// A dispatch is an affinity hit iff the worker's open dataset is reused (`partial_hash` covers
/// exactly the fields `GdalDatasetHolder::is_hit` compares).
#[derive(Debug, Default)]
struct BrokerStats {
    dispatched: u64,
    affinity_hits: u64,
    fresh: u64,
    evictions: u64,
    cancelled_dropped: u64,
    max_dataset_queue_len: usize,
}

struct DatasetSlot {
    active_count: usize,
    queue: VecDeque<QueuedRequest>,
    /// The rate limit domain of the dataset, see [`QueuedRequest::domain`].
    domain: Option<RateLimitDomain>,
}

impl DatasetSlot {
    /// Removes canceled requests from the front of the queue and returns how many were removed.
    /// Canceled requests further back are skipped by `peek_first_valid` and removed once they
    /// reach the front, so the queue is never scanned as a whole.
    #[inline]
    pub fn clean_canceled_front(&mut self) -> u64 {
        let mut removed = 0;
        while let Some(req) = self.queue.front() {
            if req.respond_to.is_closed() {
                self.queue.pop_front();
                removed += 1;
            } else {
                break;
            }
        }
        removed
    }

    #[inline]
    pub fn peek_first_valid(&self) -> Option<&QueuedRequest> {
        self.queue.iter().find(|req| !req.respond_to.is_closed())
    }

    /// Takes the first request a caller still waits for, counting the canceled ones removed on
    /// the way. Returns `None` if all callers gave up, which can happen after `peek_first_valid`
    /// found a request, as callers cancel concurrently.
    #[inline]
    pub fn pop_next_valid(&mut self, cancelled_dropped: &mut u64) -> Option<QueuedRequest> {
        *cancelled_dropped += self.clean_canceled_front();
        self.queue.pop_front()
    }
}

/// Where `try_dispatch` starts the next read: indices into `active_datasets` and `idle_workers`.
struct DispatchChoice {
    dataset_hash: u64,
    active_idx: usize,
    idle_idx: usize,
}

struct QueuedRequest {
    dataset_hash: u64,
    request: IpcChannelMessage,
    /// Closed once the leader task drops its receiver because all callers gave up (see
    /// `await_read_or_abandon`). The broker then drops the request instead of reading it.
    respond_to: oneshot::Sender<ReadResult>,
    status: ReadStatus,
    /// The data source that rate limits the read together with the reads of other datasets,
    /// see [`GdalDatasetParameters::rate_limit_domain`]; `None` for local files.
    domain: Option<RateLimitDomain>,
    /// Set once the read was rate limited and handed back to the broker.
    deferred: Option<DeferredRetry>,
}

/// The reads of a rate limit domain wait until `until` after one of them was handed back, so
/// that the workers do not ask the data source for the other datasets meanwhile.
#[derive(Debug, Clone, Copy)]
struct DomainPause {
    until: Instant,
    /// The latest rate limit of the domain, for the hint of the waiting reads.
    throttle: ObservedThrottle,
}

/// A rate limited read that waits in the queue for its next attempt. It waits at the front of
/// the queue of its dataset, so that the other reads of the dataset wait for it.
#[derive(Debug, Clone, Copy)]
struct DeferredRetry {
    progress: RetryProgress,
    /// When the broker received the read back, so that its wait counts as retry time.
    at: Instant,
    /// The rate limit, for the hint of the reads that wait behind it.
    throttle: ObservedThrottle,
    /// When the next attempt may start: `retry_in` of the rate limit after it.
    due: Instant,
}

impl DeferredRetry {
    /// The progress of the read when it starts again at `now`.
    fn progress_at(&self, now: Instant) -> RetryProgress {
        RetryProgress {
            next_attempt: self.progress.next_attempt,
            counted_failures: self.progress.counted_failures,
            elapsed: self
                .progress
                .elapsed
                .saturating_add(now.saturating_duration_since(self.at)),
        }
    }
}

/// Result of a read operation, carrying the IPC payload and the companion
/// span so callers can create `follows_from` links. The `Span` handle keeps
/// the companion span alive in the subscriber until all receivers drop it.
struct ReadResult {
    result: Result<IpcProcessRasterResult, GdalProcessPoolError>,
    companion_span: Option<tracing::Span>,
}

type CacheClearAcknowledgement = oneshot::Receiver<Result<(), GdalProcessPoolError>>;

enum BrokerCommand {
    ClearCaches(oneshot::Sender<Vec<CacheClearAcknowledgement>>),
    Read(Box<QueuedRequest>),
    ReturnWorker {
        worker_id: WorkerId,
        dataset_hash: u64,
        band: usize,
        window: Option<GridBoundingBox2D>,
        read_failed: bool,
    },
    WorkerCachesCleared {
        worker_id: WorkerId,
    },
    /// The read of the worker is rate limited, see [`BrokerState::worker_throttled`].
    WorkerThrottled {
        worker_id: WorkerId,
        throttle: ObservedThrottle,
    },
    /// The worker handed a rate limited read back, see [`BrokerState::read_deferred`].
    ReadDeferred {
        worker_id: WorkerId,
        job: Box<WorkerJob>,
        band: usize,
        window: Option<GridBoundingBox2D>,
        throttle: ObservedThrottle,
        handed_back: HandedBackRead,
    },
    WorkerDied {
        worker_id: WorkerId,
        dataset_hash: u64,
    },
    WorkerDiedDuringClear {
        worker_id: WorkerId,
    },
    WorkerReplaced {
        worker_id: WorkerId,
        child_guard: ChildProcessGuard,
        job_tx: mpsc::UnboundedSender<WorkerCommand>,
    },
}

/// A read in flight and its request, which followers compare in full: the hash alone may collide.
struct InFlightRead {
    request: IpcChannelMessage,
    tx: InFlightTile,
    status: ReadStatus,
    id: ReadId,
}

/// The latest [`ThrottleEvent`] of a read and when it arrived, `None` while its data source did
/// not rate limit it.
/// Shared by all callers of a deduplicated read, so that each of them can tell its user. The
/// worker's companion thread updates it while the read runs. The broker sets it while the read
/// is queued behind rate limited reads, see `BrokerState::throttle_blocking_queue`.
type ReadStatus = Arc<tokio::sync::watch::Sender<Option<ObservedThrottle>>>;

type SharedResult = Option<
    Arc<(
        Result<IpcChannelResult, GdalProcessPoolError>,
        Option<tracing::Span>,
    )>,
>;

/// Sender of an in-flight read. Followers `subscribe()` to it while holding the shard lock of its
/// key in `in_flight_tiles`, so its receiver count only changes under that lock. The map holds the sender, not a
/// receiver: a stored receiver would keep the count at one or more, so the leader could not
/// notice that all callers gave up.
type InFlightTile = Arc<tokio::sync::watch::Sender<SharedResult>>;

pub struct GdalProcessPool {
    broker_tx: mpsc::Sender<BrokerCommand>,
    /// Reads in progress by tile, to deduplicate them. Used by the callers' tasks on any runtime
    /// thread and by the leader tasks, not by the single-threaded broker, hence the locks. Every
    /// operation touches one key, so reads of different tiles only share a shard lock. A shard
    /// lock is held only briefly and never across an `.await`.
    in_flight_tiles: DashMap<u64, InFlightRead, BuildHasherDefault<FxHasher>>,
    header_cache: HeaderCache,
    counters: PoolCounters,
}

/// Lets structs that hold the pool, such as `PostgresDb` and `StacDataProvider` in services,
/// derive `Debug`. It prints only the request stats: a derived `Debug` would list every read in
/// flight with its full request and lock each shard of `in_flight_tiles` while formatting, and
/// the std derive cannot skip fields.
impl std::fmt::Debug for GdalProcessPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GdalProcessPool")
            .field("request_stats", &self.request_stats())
            .finish_non_exhaustive()
    }
}

/// The default of `[gdal_process_pool] header_cache_entries`, for mock contexts and tests.
pub const DEFAULT_HEADER_CACHE_ENTRIES: NonZeroUsize = NonZeroUsize::new(4096).expect("not zero");

/// Recently read headers by file, so that a tile does not queue behind the workers that decode for
/// one on every read.
struct HeaderCache(Mutex<LruCache<Arc<str>, (CacheHint, RasterInfo)>>);

impl Default for HeaderCache {
    fn default() -> Self {
        Self::new(DEFAULT_HEADER_CACHE_ENTRIES)
    }
}

impl HeaderCache {
    fn new(entries: NonZeroUsize) -> Self {
        Self(Mutex::new(LruCache::new(entries)))
    }

    fn get(&self, file: &str) -> Option<RasterInfo> {
        let mut infos = safe_lock_mutex(&self.0);
        let (cache_hint, info) = infos.get(file)?;
        cache_hint.may_cache().then(|| info.clone())
    }

    /// Returns whether no valid header of the file was cached before. Tiles that wait for the
    /// same header all put it, this is true for the first one.
    fn put(&self, file: Arc<str>, info: RasterInfo, cache_hint: CacheHint) -> bool {
        let mut infos = safe_lock_mutex(&self.0);
        let is_new = !infos
            .peek(&*file)
            .is_some_and(|(cache_hint, _)| cache_hint.may_cache());
        infos.put(file, (cache_hint, info));
        is_new
    }

    fn clear(&self) {
        safe_lock_mutex(&self.0).clear();
    }
}

#[derive(Default)]
struct PoolCounters {
    reads: AtomicU64,
    reads_joined: AtomicU64,
    headers: AtomicU64,
    headers_joined: AtomicU64,
}

impl PoolCounters {
    fn count(&self, request: &IpcChannelMessage, joined: bool) {
        let is_header = matches!(request.0.request, GdalRequest::Header);
        match (is_header, joined) {
            (true, true) => &self.headers_joined,
            (true, false) => &self.headers,
            (false, true) => &self.reads_joined,
            (false, false) => &self.reads,
        }
        .fetch_add(1, Ordering::Relaxed);
    }
}

/// What the pool was asked since it was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolRequestStats {
    /// reads sent to a worker
    pub reads: u64,
    /// reads that joined an identical read in flight
    pub reads_joined: u64,
    /// header requests sent to a worker
    pub headers: u64,
    /// header requests that joined an identical one in flight
    pub headers_joined: u64,
}

impl GdalProcessPool {
    pub fn request_stats(&self) -> PoolRequestStats {
        PoolRequestStats {
            reads: self.counters.reads.load(Ordering::Relaxed),
            reads_joined: self.counters.reads_joined.load(Ordering::Relaxed),
            headers: self.counters.headers.load(Ordering::Relaxed),
            headers_joined: self.counters.headers_joined.load(Ordering::Relaxed),
        }
    }

    /// Ask every worker to close its dataset and clear remote file caches.
    /// Waits for every worker acknowledgement, even if another worker fails.
    /// `CLEAR_CACHES_TIMEOUT` bounds the entire operation, including broker submission and response.
    /// Queued clears may still run after a timeout, and concurrent queries may refill caches.
    pub async fn clear_caches(&self) -> Result<(), GdalProcessPoolError> {
        self.header_cache.clear();
        tokio::time::timeout(CLEAR_CACHES_TIMEOUT, async {
            let (tx, rx) = oneshot::channel();
            self.broker_tx
                .send(BrokerCommand::ClearCaches(tx))
                .await
                .map_err(|_| GdalProcessPoolError::WorkerPanic)?;
            let acknowledgements = rx.await.map_err(|_| GdalProcessPoolError::WorkerPanic)?;
            // Await all workers before reporting an error from any of them.
            let results = futures::future::join_all(acknowledgements).await;
            results
                .into_iter()
                .try_for_each(|ack| ack.unwrap_or(Err(GdalProcessPoolError::WorkerPanic)))
        })
        .await
        .map_err(|_| GdalProcessPoolError::CacheClearTimeout)?
    }

    const STRATEGY: SchedulingStrategy = SchedulingStrategy::GlobalMatrix;

    /// Initializes the GDAL process pool and spawns the broker loop in a dedicated Tokio task.
    /// The broker is responsible for all scheduling decisions and routing of requests to worker processes.
    /// The worker processes themselves are spawned in a blocking thread to avoid stalling the async runtime during fork and initialization.
    /// The number of worker processes is determined by `max_total`, while `max_active_global` and `max_parallel_per_dataset` control the scheduling constraints for concurrent active requests.
    /// Returns an `Arc` to the initialized `GdalProcessPool`, which can be cloned and shared across the application for submitting read requests.
    /// # Parameters
    /// - `max_total`: The total number of GDAL worker processes to spawn and maintain in the pool.
    /// - `max_active_global`: The maximum number of active (in-flight) requests allowed across all datasets at any given time.
    /// - `max_parallel_per_dataset`: The maximum number of active requests allowed concurrently for the same dataset, enforcing per-dataset concurrency limits.
    /// # Panics
    /// This function will panic if any of the worker processes fail to spawn successfully.
    #[allow(clippy::needless_pass_by_value)] // value is cloned into spawn block, ref would need lifetime workaround
    pub fn new_with_tokio_handle(
        handle: &tokio::runtime::Handle,
        number_of_processes: usize,
        max_active_processes: usize,
        max_dataset_processes: usize,
        header_cache_entries: NonZeroUsize,
        worker_config: WorkerConfig,
    ) -> Arc<Self> {
        let (broker_tx, broker_rx) = mpsc::channel(BROKER_QUEUE_CAPACITY);
        let b_tx_clone = broker_tx.clone();
        let worker_config_clone = worker_config.clone();

        handle.spawn(async move {
            let b_tx_clone_2 = b_tx_clone.clone();
            let wc = worker_config_clone;
            let wc2 = wc.clone();
            let workers = tokio::task::spawn_blocking(move || {
                let mut w = Vec::with_capacity(number_of_processes);
                for id in (0..number_of_processes).map(WorkerId) {
                    let (child_guard, _join_handle, job_tx) =
                        Self::create_worker_with_id(id, b_tx_clone_2.clone(), &wc)
                            .expect("Failed to create worker");

                    w.push(WorkerProcess {
                        _id: id,
                        job_tx,
                        child_guard,
                        affinity: None,
                        pending_clears: 0,
                        throttled: None,
                    });
                    std::thread::sleep(Duration::from_millis(INITIAL_SPAWN_DELAY_MS));
                }
                w
            })
            .await
            .expect("Failed to initialize static GDAL worker processes");

            Self::broker_loop(
                broker_rx,
                workers,
                max_active_processes,
                max_dataset_processes,
                b_tx_clone,
                wc2,
            )
            .await;
        });

        Arc::new(Self {
            broker_tx,
            in_flight_tiles: DashMap::default(),
            header_cache: HeaderCache::new(header_cache_entries),
            counters: PoolCounters::default(),
        })
    }

    /// Initializes the GDAL process pool and spawns the broker loop in a dedicated Tokio task.
    /// The broker is responsible for all scheduling decisions and routing of requests to worker processes.
    /// The worker processes themselves are spawned in a blocking thread to avoid stalling the async runtime during fork and initialization.
    /// The number of worker processes is determined by `max_total`, while `max_active_global` and `max_parallel_per_dataset` control the scheduling constraints for concurrent active requests.
    /// Returns an `Arc` to the initialized `GdalProcessPool`, which can be cloned and shared across the application for submitting read requests.
    ///
    /// # Parameters
    /// - `number_of_processes`: The total number of GDAL worker processes to spawn and maintain in the pool.
    /// - `max_active_processes`: The maximum number of active (in-flight) requests allowed across all datasets at any given time.
    /// - `max_dataset_processes`: The maximum number of active requests allowed concurrently for the same dataset, enforcing per-dataset concurrency limits.
    /// - `header_cache_entries`: The number of file headers kept for reads through cached blocks.
    ///
    /// # Panics
    /// This function will panic if any of the worker processes fail to spawn successfully.
    /// It is designed to be called during application initialization, and assumes that the system has sufficient resources to spawn the specified number of worker processes.
    ///
    pub fn new(
        number_of_processes: usize,
        max_active_processes: usize,
        max_dataset_processes: usize,
        header_cache_entries: NonZeroUsize,
        worker_config: WorkerConfig,
    ) -> Arc<Self> {
        Self::new_with_tokio_handle(
            &tokio::runtime::Handle::current(),
            number_of_processes,
            max_active_processes,
            max_dataset_processes,
            header_cache_entries,
            worker_config,
        )
    }

    fn create_worker_with_id(
        worker_id: WorkerId,
        broker_tx: mpsc::Sender<BrokerCommand>,
        worker_config: &WorkerConfig,
    ) -> Result<
        (
            ChildProcessGuard,
            std::thread::JoinHandle<()>,
            mpsc::UnboundedSender<WorkerCommand>,
        ),
        GdalProcessPoolError,
    > {
        let mut config = worker_config.clone();
        config.logging.worker_id = worker_id.index();

        let (guard, tx, rx) = spawn_ipc_server_process::<WorkerRequest, WorkerResponse>(&config)?;

        let (job_tx, mut job_rx) = mpsc::unbounded_channel();

        let handle = std::thread::Builder::new()
            .name(format!("gdal-worker-companion-{worker_id}"))
            .spawn(move || {
                Self::worker_companion_loop(worker_id, &tx, &rx, &mut job_rx, &broker_tx);
            })
            .map_err(|_| GdalProcessPoolError::WorkerPanic)?;

        Ok((guard, handle, job_tx))
    }

    fn worker_companion_loop(
        worker_id: WorkerId,
        sender: &IpcSender<WorkerRequest>,
        receiver: &IpcReceiver<WorkerResponse>,
        job_rx: &mut mpsc::UnboundedReceiver<WorkerCommand>,
        broker_tx: &mpsc::Sender<BrokerCommand>,
    ) {
        while let Some(command) = job_rx.blocking_recv() {
            let job = match command {
                WorkerCommand::Read(job) => job,
                WorkerCommand::ClearCaches(reply) => {
                    let result = sender
                        .send(WorkerRequest::ClearCaches)
                        .map_err(GdalProcessPoolError::from)
                        .and_then(|()| Self::recv_skipping_throttled(receiver, |_| {}))
                        .and_then(|response| match response {
                            WorkerResponse::CachesCleared => Ok(()),
                            other => Err(IpcProcessError::IpcOther {
                                msg: format!(
                                    "Unexpected worker response: expected CachesCleared, received {}",
                                    other.variant_name()
                                ),
                            }
                            .into()),
                        });
                    let failed = result.is_err();
                    let notification = if failed {
                        BrokerCommand::WorkerDiedDuringClear { worker_id }
                    } else {
                        BrokerCommand::WorkerCachesCleared { worker_id }
                    };
                    let _ = broker_tx.blocking_send(notification);
                    let _ = reply.send(result);
                    if failed {
                        break;
                    }
                    continue;
                }
            };
            let window = job.request.0.full_resolution_read_bounds();
            let band = job.request.0.dataset_params.rasterband_channel;
            let dataset_hash = job.dataset_hash;

            let _span = tracing::info_span!(
                "gdal_worker_companion",
                worker_id = worker_id.index(),
                read_id = job.request.0.read_id.as_deref().unwrap_or(""),
                dataset = %job.request.0.dataset_params.file_path.display(),
                band = band,
            )
            .entered();

            let companion_span = Some(tracing::Span::current());

            let res = Self::read_on_worker(worker_id, sender, receiver, &job, broker_tx);
            let res = match res {
                Ok(Ok(result)) => Ok(result),
                Ok(Err(handed_back)) => {
                    // the broker retries the read once the data source lets it through
                    let throttle = ObservedThrottle::now(handed_back.event);
                    job.status.send_replace(Some(throttle));
                    let _ = broker_tx.blocking_send(BrokerCommand::ReadDeferred {
                        worker_id,
                        job,
                        band,
                        window,
                        throttle,
                        handed_back,
                    });
                    continue;
                }
                Err(error) => Err(error),
            };

            let is_dead = res.is_err();
            let read_failed = matches!(res, Ok(Err(_)));
            let _ = job.respond_to.send(ReadResult {
                result: res,
                companion_span,
            });

            if is_dead {
                let _ = broker_tx.blocking_send(BrokerCommand::WorkerDied {
                    worker_id,
                    dataset_hash,
                });
                break;
            }
            let _ = broker_tx.blocking_send(BrokerCommand::ReturnWorker {
                worker_id,
                dataset_hash,
                band,
                window,
                read_failed,
            });
        }
    }

    /// Runs the read of `job` on the worker. Its result, or the rate limit that the worker
    /// handed the read back for, with the progress of its retries.
    fn read_on_worker(
        worker_id: WorkerId,
        sender: &IpcSender<WorkerRequest>,
        receiver: &IpcReceiver<WorkerResponse>,
        job: &WorkerJob,
        broker_tx: &mpsc::Sender<BrokerCommand>,
    ) -> Result<Result<IpcProcessRasterResult, HandedBackRead>, GdalProcessPoolError> {
        sender
            .send(WorkerRequest::Read {
                // kept to hand the read back to the broker if it is rate limited
                message: Box::new(job.request.clone()),
                retry: Some(job.retry),
            })
            .map_err(GdalProcessPoolError::from)?;
        let response = Self::recv_skipping_throttled(receiver, |event| {
            tracing::debug!(
                http_status = event.http_status,
                retry_in = ?event.retry_in,
                "GDAL worker read is rate limited"
            );
            let throttle = ObservedThrottle::now(event);
            job.status.send_replace(Some(throttle));
            // only for the hint of queued reads: a full channel must not block the read, and
            // the next event of the read tells the broker again
            let _ = broker_tx.try_send(BrokerCommand::WorkerThrottled {
                worker_id,
                throttle,
            });
        })?;
        match response {
            WorkerResponse::ReadResult(result) => Ok(Ok(result)),
            WorkerResponse::HandedBack(handed_back) => Ok(Err(handed_back)),
            other @ (WorkerResponse::CachesCleared | WorkerResponse::Throttled(_)) => {
                Err(IpcProcessError::IpcOther {
                    msg: format!(
                        "Unexpected worker response: expected ReadResult or HandedBack, received {}",
                        other.variant_name()
                    ),
                }
                .into())
            }
        }
    }

    /// Receives the next response of a worker that is not a [`WorkerResponse::Throttled`],
    /// handing those to `on_throttled`: a worker sends them while it reads, before the result.
    fn recv_skipping_throttled(
        receiver: &IpcReceiver<WorkerResponse>,
        mut on_throttled: impl FnMut(ThrottleEvent),
    ) -> Result<WorkerResponse, GdalProcessPoolError> {
        loop {
            match receiver.recv()? {
                WorkerResponse::Throttled(event) => on_throttled(event),
                response => return Ok(response),
            }
        }
    }

    fn respawn_worker(
        worker_id: WorkerId,
        state: &mut BrokerState,
        broker_tx: &mpsc::Sender<BrokerCommand>,
        worker_config: &WorkerConfig,
    ) {
        tracing::error!(
            "GDAL Worker {} died unexpectedly! Initiating respawn...",
            worker_id
        );
        state.remove_worker(worker_id);

        let b_tx = broker_tx.clone();
        let wc = worker_config.clone();
        tokio::task::spawn_blocking(move || {
            std::thread::sleep(std::time::Duration::from_millis(INITIAL_SPAWN_DELAY_MS));

            match Self::create_worker_with_id(worker_id, b_tx.clone(), &wc) {
                Ok((child_guard, _join_handle, job_tx)) => {
                    tracing::info!("Successfully respawned GDAL Worker {}", worker_id);
                    if let Err(e) = b_tx.blocking_send(BrokerCommand::WorkerReplaced {
                        worker_id,
                        child_guard,
                        job_tx,
                    }) {
                        tracing::error!(
                            "Failed to send WorkerReplaced for GDAL Worker {worker_id}: {e:?}",
                        );
                    }
                }
                Err(e) => {
                    // Prevent silent failures if the respawn itself crashes
                    tracing::error!(
                        "FATAL: Failed to respawn GDAL Worker {}: {:?}",
                        worker_id,
                        e
                    );
                }
            }
        });
    }

    #[allow(clippy::too_many_lines)]
    async fn broker_loop(
        mut rx: mpsc::Receiver<BrokerCommand>,
        workers: Vec<WorkerProcess>,
        max_active_processes: usize,
        max_dataset_processes: usize,
        broker_tx: mpsc::Sender<BrokerCommand>,
        worker_config: WorkerConfig,
    ) {
        let mut state = BrokerState::new(
            workers,
            max_dataset_processes,
            max_active_processes,
            Self::STRATEGY,
        );

        let mut stats_tick = tokio::time::interval(STATS_REPORT_INTERVAL);
        stats_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            let retry_due = state.next_retry_due(Instant::now());
            let queue_hint_deadline = state.queue_hint_deadline();
            let first_cmd = tokio::select! {
                cmd = rx.recv() => match cmd {
                    Some(cmd) => cmd,
                    None => break,
                },
                _ = stats_tick.tick() => {
                    state.report_and_reset_stats();
                    continue;
                }
                () = sleep_until(retry_due) => {
                    // a rate limited read may start again
                    state.start_due_retries(Instant::now());
                    continue;
                }
                () = sleep_until(queue_hint_deadline) => {
                    // not before the deadline, else the visit would be skipped again
                    let now = queue_hint_deadline.map_or_else(Instant::now, |d| d.max(Instant::now()));
                    state.tell_queue_about_rate_limits(now);
                    continue;
                }
            };
            let start_tick = Instant::now();
            let mut batch = vec![first_cmd];

            while let Ok(cmd) = rx.try_recv() {
                batch.push(cmd);
                if batch.len() >= BATCH_RECEIVE_LIMIT {
                    break;
                }
            }

            // whether queued reads may now wait behind rate limited ones
            let mut queue_may_wait_for_throttled = false;
            // the dataset and status of the reads that arrive with this batch
            let mut new_reads = Vec::new();
            for cmd in batch {
                match cmd {
                    BrokerCommand::ClearCaches(reply) => {
                        let _ = reply.send(state.clear_caches());
                    }
                    BrokerCommand::Read(req) => {
                        new_reads.push((req.dataset_hash, req.status.clone()));
                        state.enqueue_request(req);
                        queue_may_wait_for_throttled = true;
                    }
                    BrokerCommand::ReturnWorker {
                        worker_id,
                        dataset_hash,
                        band,
                        window,
                        read_failed,
                    } => {
                        state.release_worker(worker_id, dataset_hash, band, window, read_failed);
                    }
                    BrokerCommand::ReadDeferred {
                        worker_id,
                        job,
                        band,
                        window,
                        throttle,
                        handed_back,
                    } => {
                        state.read_deferred(worker_id, *job, band, window, throttle, handed_back);
                        queue_may_wait_for_throttled = true;
                    }
                    BrokerCommand::WorkerCachesCleared { worker_id } => {
                        state.finish_clearing_worker(worker_id);
                    }
                    BrokerCommand::WorkerThrottled {
                        worker_id,
                        throttle,
                    } => {
                        state.worker_throttled(worker_id, throttle);
                        queue_may_wait_for_throttled = true;
                    }
                    BrokerCommand::WorkerDied {
                        worker_id,
                        dataset_hash,
                    } => {
                        state.release_read_capacity(dataset_hash);
                        state.set_affinity(worker_id, None);
                        state.workers[worker_id.index()].throttled = None;
                        Self::respawn_worker(worker_id, &mut state, &broker_tx, &worker_config);
                    }
                    BrokerCommand::WorkerDiedDuringClear { worker_id } => {
                        Self::respawn_worker(worker_id, &mut state, &broker_tx, &worker_config);
                    }
                    BrokerCommand::WorkerReplaced {
                        worker_id,
                        child_guard,
                        job_tx,
                    } => {
                        if let Some(worker) = state.workers.get_mut(worker_id.index()) {
                            worker.child_guard = child_guard;
                            worker.job_tx = job_tx;
                            worker.pending_clears = 0;
                        }
                        state.set_affinity(worker_id, None);
                        state.idle_workers.push(worker_id);
                    }
                }
            }

            state.try_dispatch();
            if queue_may_wait_for_throttled {
                state.tell_new_reads_about_rate_limits(&new_reads, Instant::now());
                state.tell_queue_about_rate_limits(Instant::now());
            }

            let elapsed = start_tick.elapsed();
            if elapsed > THROTTLING_THRESHOLD_DURATION {
                let total_pending: usize =
                    state.dataset_registry.values().map(|s| s.queue.len()).sum();
                tracing::warn!(
                    duration_ms = elapsed.as_secs_f64() * 1000.0,
                    queue_len = total_pending,
                    "GDAL broker loop iteration safety warning!"
                );
            }
        }
        tracing::error!("GDAL broker loop: channel closed, exiting");
    }
}

/// Sets the status of a read to `throttle`, unless it already has a newer rate limit.
fn tell_about_throttle(status: &ReadStatus, throttle: ObservedThrottle) {
    status.send_if_modified(|status| {
        let newer = status.is_none_or(|old| old.at < throttle.at);
        if newer {
            *status = Some(throttle);
        }
        newer
    });
}

// Encapsulates all state variables and synchronous routing logic inside the broker.
struct BrokerState {
    /// Unordered: `swap_remove` reorders it, so recency comes from `WorkerAffinity::timestamp`.
    idle_workers: Vec<WorkerId>,
    workers: Vec<WorkerProcess>,
    dataset_registry: FastHashMap<u64, DatasetSlot>,
    active_datasets: VecDeque<u64>,
    global_active_count: usize,
    max_dataset_processes: usize,
    max_active_processes: usize,
    strategy: SchedulingStrategy,
    stats: BrokerStats,
    /// Number of workers holding each dataset open, to evict duplicates first.
    dataset_holders: FastHashMap<u64, usize>,
    /// When rate limited reads may start again, see [`Self::next_retry_due`]. May hold the times
    /// of reads that started or were dropped since, which only wake the broker in vain.
    ///
    /// They only wake the broker. Whether a read may start is decided at the read itself (see
    /// [`Self::waiting_retry`]), so a time is dropped once the broker dispatched after it passed
    /// ([`Self::start_due_retries`]): a read that found no free worker then starts with the next
    /// `try_dispatch`, e.g. when a worker returns.
    retry_wakeups: BinaryHeap<Reverse<Instant>>,
    /// The rate limit domains whose reads wait, see [`DomainPause`].
    domain_pauses: FastHashMap<RateLimitDomain, DomainPause>,
    /// When the broker last told the queued reads that they wait for rate limited reads, `None`
    /// while they do not.
    queue_hint_at: Option<Instant>,
    /// Whether the broker skipped a visit of the queued reads within [`QUEUE_HINT_INTERVAL`],
    /// so that it visits them once the interval ends, see [`Self::queue_hint_deadline`].
    queue_hint_pending: bool,
}

impl BrokerState {
    pub fn new(
        workers: Vec<WorkerProcess>,
        max_dataset_processes: usize,
        max_active_processes: usize,
        strategy: SchedulingStrategy,
    ) -> Self {
        let idle_workers = (0..workers.len()).map(WorkerId).collect();
        let mut dataset_holders = FastHashMap::default();
        for affinity in workers.iter().filter_map(|w| w.affinity.as_ref()) {
            *dataset_holders.entry(affinity.dataset_hash).or_default() += 1;
        }
        Self {
            dataset_holders,
            idle_workers,
            workers,
            dataset_registry: FastHashMap::default(),
            active_datasets: VecDeque::new(),
            global_active_count: 0,
            max_dataset_processes,
            max_active_processes,
            strategy,
            stats: BrokerStats::default(),
            retry_wakeups: BinaryHeap::new(),
            domain_pauses: FastHashMap::default(),
            queue_hint_at: None,
            queue_hint_pending: false,
        }
    }

    fn clear_caches(&mut self) -> Vec<CacheClearAcknowledgement> {
        // Keep reads in the broker until all clears for their worker have finished.
        // On a clear failure, its companion can exit without dropping a queued read.
        self.idle_workers.clear();
        (0..self.workers.len())
            .map(WorkerId)
            .map(|worker_id| {
                self.set_affinity(worker_id, None);
                let worker = &mut self.workers[worker_id.index()];
                let (tx, rx) = oneshot::channel();
                worker.pending_clears += 1;
                // Retain rx even if sending fails, so the caller reports the disconnection.
                let _ = worker.job_tx.send(WorkerCommand::ClearCaches(tx));
                rx
            })
            .collect()
    }

    fn finish_clearing_worker(&mut self, worker_id: WorkerId) {
        let worker = &mut self.workers[worker_id.index()];
        worker.pending_clears -= 1;
        if worker.pending_clears == 0 {
            self.idle_workers.push(worker_id);
        }
    }

    fn remove_worker(&mut self, worker_id: WorkerId) {
        self.idle_workers.retain(|&id| id != worker_id);
    }

    fn release_read_capacity(&mut self, dataset_hash: u64) {
        if let Some(slot) = self.dataset_registry.get_mut(&dataset_hash) {
            slot.active_count = slot.active_count.saturating_sub(1);
        }
        self.global_active_count = self.global_active_count.saturating_sub(1);
        self.remove_slot_if_unused(dataset_hash);
    }

    fn report_and_reset_stats(&mut self) {
        let stats = std::mem::take(&mut self.stats);
        if stats.dispatched == 0 && stats.cancelled_dropped == 0 {
            return;
        }
        tracing::debug!(
            target: "gdal_pool_stats",
            dispatched = stats.dispatched,
            affinity_hits = stats.affinity_hits,
            fresh = stats.fresh,
            evictions = stats.evictions,
            cancelled_dropped = stats.cancelled_dropped,
            max_dataset_queue_len = stats.max_dataset_queue_len,
            "GDAL process pool statistics"
        );
    }

    #[inline]
    // on BrokerCommand::Read
    pub fn enqueue_request(&mut self, req: Box<QueuedRequest>) {
        if req.respond_to.is_closed() {
            self.stats.cancelled_dropped += 1;
            return;
        }
        let hash = req.dataset_hash;
        let slot = self
            .dataset_registry
            .entry(hash)
            .or_insert_with(|| DatasetSlot {
                active_count: 0,
                queue: VecDeque::new(),
                domain: req.domain,
            });

        if slot.queue.is_empty() {
            self.active_datasets.push_back(hash);
        }
        slot.queue.push_back(*req);
        self.stats.max_dataset_queue_len = self.stats.max_dataset_queue_len.max(slot.queue.len());
    }

    /// `read_failed`: the worker may not hold the dataset, as a failed open leaves it with none.
    /// A failed read cannot be told apart from a failed open, so both count as holding nothing.
    #[inline]
    pub fn release_worker(
        &mut self,
        worker_id: WorkerId,
        dataset_hash: u64,
        band: usize,
        window: Option<GridBoundingBox2D>,
        read_failed: bool,
    ) {
        self.release_read_capacity(dataset_hash);

        // A clear queued behind this read closes the dataset.
        let pending_clear = self.workers[worker_id.index()].pending_clears > 0;
        let affinity = (!read_failed && !pending_clear).then(|| WorkerAffinity {
            dataset_hash,
            band,
            spatial_window: window,
            timestamp: Instant::now(),
        });
        self.set_affinity(worker_id, affinity);
        self.workers[worker_id.index()].throttled = None;

        if self.workers[worker_id.index()].pending_clears == 0 {
            self.idle_workers.push(worker_id);
        }
    }

    /// Records that the read of the worker is rate limited. Events of a read that the worker
    /// finished already are ignored.
    fn worker_throttled(&mut self, worker_id: WorkerId, throttle: ObservedThrottle) {
        if self.idle_workers.contains(&worker_id) {
            return;
        }
        let Some(worker) = self.workers.get_mut(worker_id.index()) else {
            return;
        };
        if worker.throttled.is_none_or(|old| old.at <= throttle.at) {
            worker.throttled = Some(throttle);
        }
    }

    /// Retries the read that the worker handed back because its data source rate limited it
    /// for longer than the worker waits itself. The read goes back to the front of the queue of
    /// its dataset and starts again after `retry_in` of the rate limit; until then, the other
    /// reads of the dataset wait behind it, while the worker is free for other datasets.
    fn read_deferred(
        &mut self,
        worker_id: WorkerId,
        job: WorkerJob,
        band: usize,
        window: Option<GridBoundingBox2D>,
        throttle: ObservedThrottle,
        handed_back: HandedBackRead,
    ) {
        let WorkerJob {
            request,
            respond_to,
            dataset_hash,
            status,
            domain,
            retry: _,
        } = job;
        // the worker closed the dataset after the rate limit
        self.release_worker(worker_id, dataset_hash, band, window, true);

        if respond_to.is_closed() {
            self.stats.cancelled_dropped += 1;
            return;
        }
        let due = throttle.at + throttle.event.retry_in;
        if let Some(domain) = domain {
            self.pause_domain(domain, due, throttle);
        }
        let req = QueuedRequest {
            dataset_hash,
            request,
            respond_to,
            status,
            domain,
            deferred: Some(DeferredRetry {
                progress: handed_back.progress,
                at: Instant::now(),
                throttle,
                due,
            }),
        };
        self.retry_wakeups.push(Reverse(due));
        let slot = self
            .dataset_registry
            .entry(dataset_hash)
            .or_insert_with(|| DatasetSlot {
                active_count: 0,
                queue: VecDeque::new(),
                domain,
            });
        if slot.queue.is_empty() {
            self.active_datasets.push_front(dataset_hash);
        }
        // the reads of the dataset wait behind it; only this queue changed
        for waiting in slot.queue.iter().filter(|req| !req.respond_to.is_closed()) {
            waiting.status.send_if_modified(|status| {
                let newer = status.is_none_or(|old| old.at < throttle.at);
                if newer {
                    *status = Some(throttle);
                }
                newer
            });
        }
        slot.queue.push_front(req);
    }

    /// The rate limited read at the front of the queue of `slot` that waits for its retry at
    /// `now`, see [`Self::read_deferred`].
    fn waiting_retry(slot: &DatasetSlot, now: Instant) -> Option<DeferredRetry> {
        slot.peek_first_valid()
            .and_then(|req| req.deferred)
            .filter(|deferred| now < deferred.due)
    }

    /// Lets the reads of `domain` wait until `until`, after one of them was handed back.
    fn pause_domain(
        &mut self,
        domain: RateLimitDomain,
        until: Instant,
        throttle: ObservedThrottle,
    ) {
        let pause = self
            .domain_pauses
            .entry(domain)
            .or_insert(DomainPause { until, throttle });
        pause.until = pause.until.max(until);
        if pause.throttle.at <= throttle.at {
            pause.throttle = throttle;
        }
    }

    /// The pause of `domain` at `now`, see [`DomainPause`].
    fn domain_pause(&self, domain: Option<RateLimitDomain>, now: Instant) -> Option<&DomainPause> {
        domain
            .and_then(|domain| self.domain_pauses.get(&domain))
            .filter(|pause| now < pause.until)
    }

    /// When the broker wakes next to start rate limited reads, see [`Self::start_due_retries`].
    /// A time that already passed is kept until then, so that the broker wakes at once and
    /// dispatches, also if it served something else when the time passed. Drops the pauses of
    /// domains that ended at `now`, so that it does not visit the queues of all datasets.
    fn next_retry_due(&mut self, now: Instant) -> Option<Instant> {
        self.domain_pauses.retain(|_, pause| now < pause.until);
        self.retry_wakeups.peek().map(|Reverse(due)| *due)
    }

    /// Starts the rate limited reads whose retry is due at `now`, as far as workers are free,
    /// and drops the times up to `now` from [`Self::retry_wakeups`].
    fn start_due_retries(&mut self, now: Instant) {
        while self
            .retry_wakeups
            .peek()
            .is_some_and(|Reverse(due)| *due <= now)
        {
            self.retry_wakeups.pop();
        }
        self.try_dispatch();
    }

    /// The latest rate limit of the running reads if queued reads wait for them alone: no
    /// worker is free to start a read, and all running reads are rate limited. Their workers
    /// retry until the data source lets them through, so the queued reads wait for the rate
    /// limit too, also those of other users.
    fn throttle_blocking_queue(&self) -> Option<ObservedThrottle> {
        let full =
            self.idle_workers.is_empty() || self.global_active_count >= self.max_active_processes;
        if !full || self.global_active_count == 0 {
            return None;
        }
        let mut throttled = 0;
        let mut latest: Option<ObservedThrottle> = None;
        for throttle in self.workers.iter().filter_map(|worker| worker.throttled) {
            throttled += 1;
            if latest.is_none_or(|l| l.at < throttle.at) {
                latest = Some(throttle);
            }
        }
        (throttled >= self.global_active_count)
            .then_some(latest)
            .flatten()
    }

    /// Tells the queued reads that they wait for rate limited reads, so that their users see
    /// why their tiles take long: the reads behind a rate limited read of their dataset or of
    /// their domain, and all reads if they wait for rate limited workers, see
    /// [`Self::throttle_blocking_queue`].
    /// A queued read keeps the rate limit once it starts, until its own events replace it or
    /// it ends, as its tiles were late because of it.
    ///
    /// It visits all queued reads, so it does so at most every [`QUEUE_HINT_INTERVAL`] while
    /// they wait, not for every rate limit of a worker. A visit it skips is made up for once the
    /// interval ends, see [`Self::queue_hint_deadline`], so a newer rate limit reaches the queue
    /// within the interval. Reads that arrive meanwhile hear of it at once, see
    /// [`Self::tell_new_reads_about_rate_limits`].
    fn tell_queue_about_rate_limits(&mut self, now: Instant) {
        let workers_throttle = self.throttle_blocking_queue();
        if workers_throttle.is_none() && self.retry_wakeups.is_empty() {
            self.queue_hint_at = None;
            self.queue_hint_pending = false;
            return;
        }
        if self
            .queue_hint_at
            .is_some_and(|at| now < at + QUEUE_HINT_INTERVAL)
        {
            self.queue_hint_pending = true;
            return;
        }
        self.queue_hint_at = Some(now);
        self.queue_hint_pending = false;
        for slot in self.dataset_registry.values() {
            let Some(throttle) = self.queue_throttle_of_slot(slot, workers_throttle, now) else {
                continue;
            };
            for req in slot.queue.iter().filter(|req| !req.respond_to.is_closed()) {
                tell_about_throttle(&req.status, throttle);
            }
        }
    }

    /// The rate limit that the queued reads of `slot` wait for, if any: the latest of the rate
    /// limited workers (`workers_throttle`, see [`Self::throttle_blocking_queue`]), of the
    /// rate limited read at the head of its queue, and of the pause of its domain.
    fn queue_throttle_of_slot(
        &self,
        slot: &DatasetSlot,
        workers_throttle: Option<ObservedThrottle>,
        now: Instant,
    ) -> Option<ObservedThrottle> {
        let retry_throttle = slot
            .peek_first_valid()
            .and_then(|req| req.deferred)
            .map(|deferred| deferred.throttle);
        let domain_throttle = self
            .domain_pause(slot.domain, now)
            .map(|pause| pause.throttle);
        [workers_throttle, retry_throttle, domain_throttle]
            .into_iter()
            .flatten()
            .max_by_key(|throttle| throttle.at)
    }

    /// Tells the reads that just arrived, given by their dataset and status, that they wait for
    /// rate limited reads like the queued reads of their dataset, see
    /// [`Self::tell_queue_about_rate_limits`], without waiting for the next visit of the queue.
    /// Call it after dispatching: it visits only the queues of their datasets and skips the
    /// reads that already started.
    fn tell_new_reads_about_rate_limits(&self, new_reads: &[(u64, ReadStatus)], now: Instant) {
        if new_reads.is_empty() {
            return;
        }
        let workers_throttle = self.throttle_blocking_queue();
        let mut by_dataset: FastHashMap<u64, Vec<&ReadStatus>> = FastHashMap::default();
        for (dataset_hash, status) in new_reads {
            by_dataset.entry(*dataset_hash).or_default().push(status);
        }
        for (dataset_hash, statuses) in by_dataset {
            let Some(slot) = self.dataset_registry.get(&dataset_hash) else {
                continue;
            };
            let Some(throttle) = self.queue_throttle_of_slot(slot, workers_throttle, now) else {
                continue;
            };
            for req in slot.queue.iter().filter(|req| {
                !req.respond_to.is_closed()
                    && statuses
                        .iter()
                        .any(|status| Arc::ptr_eq(status, &req.status))
            }) {
                tell_about_throttle(&req.status, throttle);
            }
        }
    }

    /// When the broker visits the queued reads again to make up for a skipped visit, see
    /// [`Self::tell_queue_about_rate_limits`].
    fn queue_hint_deadline(&self) -> Option<Instant> {
        self.queue_hint_pending
            .then_some(self.queue_hint_at)
            .flatten()
            .map(|at| at + QUEUE_HINT_INTERVAL)
    }

    /// Removes the dataset's slot when nothing is queued or read, so the registry does not keep
    /// one entry for every dataset ever read. A new request creates the slot again.
    /// An empty queue implies the dataset is not in `active_datasets`.
    fn remove_slot_if_unused(&mut self, dataset_hash: u64) {
        if self
            .dataset_registry
            .get(&dataset_hash)
            .is_some_and(|slot| slot.queue.is_empty() && slot.active_count == 0)
        {
            self.dataset_registry.remove(&dataset_hash);
        }
    }

    /// Records what the worker holds open, keeping `dataset_holders` in sync.
    fn set_affinity(&mut self, worker_id: WorkerId, affinity: Option<WorkerAffinity>) {
        let Some(worker) = self.workers.get_mut(worker_id.index()) else {
            return;
        };
        if let Some(old) = worker.affinity.take()
            && let Some(count) = self.dataset_holders.get_mut(&old.dataset_hash)
        {
            *count -= 1;
            if *count == 0 {
                self.dataset_holders.remove(&old.dataset_hash);
            }
        }
        if let Some(new) = &affinity {
            *self.dataset_holders.entry(new.dataset_hash).or_default() += 1;
        }
        worker.affinity = affinity;
    }

    /// Dispatches queued requests to idle workers until either runs out or the active limit is
    /// reached.
    pub fn try_dispatch(&mut self) {
        self.drop_empty_front_datasets();

        // Call the clock once per dispatch pass
        let now = Instant::now();

        while !self.idle_workers.is_empty()
            && !self.active_datasets.is_empty()
            && self.global_active_count < self.max_active_processes
        {
            let Some(choice) = self.choose_dispatch(now) else {
                break;
            };

            let slot = self
                .dataset_registry
                .get_mut(&choice.dataset_hash)
                .expect("Selected dataset missing from registry - invariant broken");

            // Take the request before the worker: its callers may have given up since the scan
            let Some(req) = slot.pop_next_valid(&mut self.stats.cancelled_dropped) else {
                self.active_datasets.remove(choice.active_idx);
                self.remove_slot_if_unused(choice.dataset_hash);
                continue;
            };
            slot.active_count += 1;
            self.stats.cancelled_dropped += slot.clean_canceled_front();
            let has_more = !slot.queue.is_empty();

            // Maintain FIFO/Round-Robin dataset cycling fairness
            let tracked_hash = self
                .active_datasets
                .remove(choice.active_idx)
                .expect("Best dataset hash missing from active queue - invariant broken");
            if has_more {
                self.active_datasets.push_back(tracked_hash);
            }

            let worker_id = self.idle_workers.swap_remove(choice.idle_idx);
            self.start_read(worker_id, req, now);
        }
    }

    /// Pops datasets without queued requests from the front of `active_datasets`.
    fn drop_empty_front_datasets(&mut self) {
        while let Some(&front_hash) = self.active_datasets.front() {
            let should_pop = match self.dataset_registry.get_mut(&front_hash) {
                Some(slot) => {
                    self.stats.cancelled_dropped += slot.clean_canceled_front();
                    slot.queue.is_empty()
                }
                None => true,
            };
            if !should_pop {
                break;
            }
            self.active_datasets.pop_front();
            self.remove_slot_if_unused(front_hash);
        }
    }

    /// Picks the queued dataset and idle worker with the best rank. Scans at most
    /// `MAX_ELIGIBLE_SCAN_DEPTH` datasets that may start another read; ties go to the dataset
    /// waiting longest.
    fn choose_dispatch(&self, now: Instant) -> Option<DispatchChoice> {
        let mut best: Option<(WorkerRank, DispatchChoice)> = None;
        let mut datasets_scanned = 0;

        for (active_idx, &dataset_hash) in self.active_datasets.iter().enumerate() {
            let slot = self
                .dataset_registry
                .get(&dataset_hash)
                .expect("Active dataset missing from registry - invariant broken");
            if slot.active_count >= self.max_dataset_processes
                || Self::waiting_retry(slot, now).is_some()
                || self.domain_pause(slot.domain, now).is_some()
            {
                continue;
            }
            let Some(req) = slot.peek_first_valid() else {
                continue;
            };
            datasets_scanned += 1;

            let Some((idle_idx, rank)) = self.best_idle_worker(dataset_hash, req, now) else {
                break;
            };
            if best.as_ref().is_none_or(|(best_rank, _)| rank > *best_rank) {
                best = Some((
                    rank,
                    DispatchChoice {
                        dataset_hash,
                        active_idx,
                        idle_idx,
                    },
                ));
            }

            if rank == WorkerRank::BEST
                || self.strategy == SchedulingStrategy::FifoGreedy
                || datasets_scanned >= MAX_ELIGIBLE_SCAN_DEPTH
            {
                break;
            }
        }

        best.map(|(_, choice)| choice)
    }

    /// Returns the index into `idle_workers` of the best worker for the request, and its rank.
    fn best_idle_worker(
        &self,
        dataset_hash: u64,
        req: &QueuedRequest,
        now: Instant,
    ) -> Option<(usize, WorkerRank)> {
        let window = req.request.0.full_resolution_read_bounds();
        let band = req.request.0.dataset_params.rasterband_channel;

        let mut best: Option<(usize, WorkerRank)> = None;
        for (idle_idx, &worker_id) in self.idle_workers.iter().enumerate() {
            let rank = self
                .workers
                .get(worker_id.index())
                .expect("Idle worker ID missing from registry - invariant broken")
                .rank_for_job(
                    dataset_hash,
                    band,
                    window.as_ref(),
                    now,
                    &self.dataset_holders,
                );
            if best.is_none_or(|(_, best_rank)| rank > best_rank) {
                best = Some((idle_idx, rank));
            }
            if rank == WorkerRank::BEST {
                break;
            }
        }
        best
    }

    /// Sends the request to the worker and records the worker as holding its dataset.
    fn start_read(&mut self, worker_id: WorkerId, req: QueuedRequest, now: Instant) {
        let worker = self
            .workers
            .get(worker_id.index())
            .expect("Selected worker ID missing from registry - invariant broken");

        let affinity = match &worker.affinity {
            None => {
                self.stats.fresh += 1;
                "fresh"
            }
            Some(a) if a.dataset_hash == req.dataset_hash => {
                self.stats.affinity_hits += 1;
                "hit"
            }
            Some(_) => {
                self.stats.evictions += 1;
                "evict"
            }
        };
        self.stats.dispatched += 1;
        self.global_active_count += 1;

        // The worker holds the requested dataset once the read starts, not its previous one.
        // Recorded now, so that a busy worker switching datasets does not count as a holder of
        // its old dataset when ranking duplicates; the release corrects it.
        let busy_affinity = WorkerAffinity {
            dataset_hash: req.dataset_hash,
            band: req.request.0.dataset_params.rasterband_channel,
            spatial_window: req.request.0.full_resolution_read_bounds(),
            timestamp: now,
        };

        {
            let _span = tracing::debug_span!(
                "gdal_broker_dispatch",
                worker_id = worker_id.index(),
                affinity = affinity,
                dataset = %req.request.0.dataset_params.file_path.display(),
                read_id = req.request.0.read_id.as_deref().unwrap_or(""),
            )
            .entered();

            let _ = worker.job_tx.send(WorkerCommand::Read(Box::new(WorkerJob {
                request: req.request,
                respond_to: req.respond_to,
                dataset_hash: req.dataset_hash,
                status: req.status,
                domain: req.domain,
                retry: req
                    .deferred
                    .map_or_default(|deferred| deferred.progress_at(now)),
            })));
        }

        self.set_affinity(worker_id, Some(busy_affinity));
        self.workers[worker_id.index()].throttled = None;
    }
}

/// Sleeps until `instant`, or forever without one.
async fn sleep_until(instant: Option<Instant>) {
    match instant {
        Some(instant) => tokio::time::sleep_until(instant.into()).await,
        None => std::future::pending().await,
    }
}

#[inline]
fn calculate_grid_distance(a: &GridBoundingBox2D, b: &GridBoundingBox2D) -> u64 {
    let a_min = a.min_index();
    let b_min = b.min_index();
    let dy = (a_min.y() - b_min.y()).unsigned_abs() as u64;
    let dx = (a_min.x() - b_min.x()).unsigned_abs() as u64;
    dy.max(dx)
}

#[derive(Clone)]
pub struct GdalPoolDispatcher {
    pool: Arc<GdalProcessPool>,
    read_status_listener: Arc<dyn ReadStatusListener>,
}

/// Waits for the result of a read, reporting its rate limits to `listener` meanwhile.
async fn await_shared_result(
    rx: &mut tokio::sync::watch::Receiver<SharedResult>,
    status_rx: &mut tokio::sync::watch::Receiver<Option<ObservedThrottle>>,
    read: ReadId,
    listener: &dyn ReadStatusListener,
) -> Result<(), GdalProcessPoolError> {
    let mut reported = ReportedThrottles::new(listener);
    // a follower may join a read that is already rate limited; it reports the event with the
    // time it arrived, so that an old rate limit does not look new
    report_status(status_rx, read, &mut reported);
    while rx.borrow().is_none() {
        tokio::select! {
            result_sent = rx.changed() => {
                if result_sent.is_err() {
                    // Background task panicked before sending
                    return Err(GdalProcessPoolError::WorkerPanic);
                }
            }
            Ok(()) = status_rx.changed() => report_status(status_rx, read, &mut reported),
        }
    }
    Ok(())
}

/// Reports the latest rate limit in the status of `read`, if it has one.
fn report_status(
    status_rx: &mut tokio::sync::watch::Receiver<Option<ObservedThrottle>>,
    read: ReadId,
    reported: &mut ReportedThrottles<'_>,
) {
    if let Some(throttle) = *status_rx.borrow_and_update() {
        reported.report(read, throttle);
    }
}

struct LeaderCleanupGuard {
    pool: std::sync::Arc<GdalProcessPool>,
    tile_key: u64,
    tx: InFlightTile,
}

impl Drop for LeaderCleanupGuard {
    fn drop(&mut self) {
        // This is guaranteed to run whether the function succeeds, errors,
        // panics, or is abruptly cancelled by Tokio.
        // only its own entry, never a newer leader's entry for the same key
        self.pool
            .in_flight_tiles
            .remove_if(&self.tile_key, |_, in_flight| {
                Arc::ptr_eq(&in_flight.tx, &self.tx)
            });
    }
}

/// Waits for the broker's result. Returns `None` if all callers gave up first: dropping
/// `oneshot_rx` then lets the broker discard the request if it is still queued.
///
/// Every caller, including the one that spawned the leader, holds a receiver of `tx`. A caller
/// gives up when its future is dropped, e.g. when the client aborts the tile request after a
/// pan. If the leader kept `oneshot_rx` until the read finished, the broker would never see a
/// closed request and would read every abandoned tile before the visible ones.
///
/// Abandoning only helps while the request is queued. If a worker already reads it, the read
/// runs to completion and its result is discarded.
async fn await_read_or_abandon(
    pool: &GdalProcessPool,
    tile_key: u64,
    tx: &InFlightTile,
    mut oneshot_rx: oneshot::Receiver<ReadResult>,
) -> Option<(
    Result<IpcChannelResult, GdalProcessPoolError>,
    Option<tracing::Span>,
)> {
    let res = loop {
        tokio::select! {
            res = &mut oneshot_rx => break res,
            () = tx.closed() => {
                // A follower may have subscribed between `closed()` and here. Followers only
                // subscribe under the shard lock of the key, which `remove_if` holds while it
                // checks, so the count is stable: if it is 0, removing the entry guarantees that
                // later callers start a new leader instead of joining this abandoned one.
                // Otherwise, keep waiting for the result.
                let mut abandoned = None;
                pool.in_flight_tiles.remove_if(&tile_key, |_, in_flight| {
                    let no_callers = tx.receiver_count() == 0;
                    abandoned = Some(no_callers);
                    no_callers && Arc::ptr_eq(&in_flight.tx, tx)
                });
                // without an entry for the key, no follower can subscribe
                if abandoned.unwrap_or_else(|| tx.receiver_count() == 0) {
                    tracing::trace!("All callers gave up on fetch: {tile_key}");
                    return None;
                }
            }
        }
    };

    Some(match res {
        Ok(read_result) => (
            read_result
                .result
                .map_err(|_| GdalProcessPoolError::WorkerPanic)
                .and_then(|ipc_res| ipc_res.map_err(GdalProcessPoolError::from)),
            read_result.companion_span,
        ),
        Err(_) => (Err(GdalProcessPoolError::WorkerPanic), None),
    })
}

impl GdalPoolDispatcher {
    pub fn new(pool: Arc<GdalProcessPool>) -> Self {
        Self {
            pool,
            read_status_listener: super::throttle::noop_read_status_listener(),
        }
    }

    /// Reports the rate limited reads of this dispatcher to `listener`, see
    /// [`ReadStatusListener`].
    #[must_use]
    pub fn with_read_status_listener(mut self, listener: Arc<dyn ReadStatusListener>) -> Self {
        self.read_status_listener = listener;
        self
    }

    /// Read gdal tiles.
    ///
    /// Identical concurrent tile requests are coalesced via a leader/follower mechanism: the
    /// first request spawns a detached background task that submits the read to the broker;
    /// later requests attach to a shared watch channel. Because the leader task is detached,
    /// cancelling the caller's HTTP request does not abort the leader, so followers still
    /// receive the result. Once all callers are gone, the leader abandons the read, so the
    /// broker drops it if it is still queued. The `LeaderCleanupGuard` ensures the in-flight
    /// entry is removed when the leader task finishes, succeeds, fails, or panics.
    ///
    /// # Panics
    /// This function will panic if a required channel is dropped unexpectedly.
    pub async fn read_data<P: Pixel>(
        &self,
        request: IpcChannelMessage,
    ) -> Result<GdalIpcPayload<P>, GdalProcessPoolError> {
        let shared_res = self.dispatch_dedup(request, false).await?;

        let result_ref = shared_res.0.as_ref().map_err(Clone::clone)?;

        let IpcChannelResult::Raster(byte_payload) = result_ref else {
            return Err(GdalProcessPoolError::IpcProcessError {
                source: IpcProcessError::IpcOther {
                    msg: "expected a raster result but got a header".to_string(),
                },
            });
        };

        let payload: GdalIpcPayload<P> =
            byte_payload
                .try_into()
                .map_err(|e: bytemuck::PodCastError| {
                    tracing::error!("Failed to cast payload: {:?}", e);
                    GdalProcessPoolError::IpcProcessError {
                        source: IpcProcessError::PocCastError {
                            error: e.to_string(),
                        },
                    }
                })?;

        Ok(payload)
    }

    /// The header of `file` if it was read recently, see [`HeaderCache`].
    pub fn cached_header(&self, file: &str) -> Option<RasterInfo> {
        self.pool.header_cache.get(file)
    }

    /// Caches the header of `file`. Returns whether no valid header of `file` was cached before,
    /// see [`HeaderCache`].
    pub fn cache_header(&self, file: Arc<str>, info: RasterInfo, cache_hint: CacheHint) -> bool {
        self.pool.header_cache.put(file, info, cache_hint)
    }

    /// Read a header (`GdalRequest::Header`) without pixel
    /// data. Uses the same leader/follower deduplication as [`Self::read_data`].
    ///
    /// # Panics
    /// This function will panic if a required channel is dropped unexpectedly.
    pub async fn read_header(
        &self,
        request: IpcChannelMessage,
    ) -> Result<RasterInfo, GdalProcessPoolError> {
        let shared_res = self.dispatch_dedup(request, false).await?;
        match shared_res.0.clone()? {
            IpcChannelResult::RasterInfo(info) => Ok(info),
            IpcChannelResult::Raster(_) => Err(GdalProcessPoolError::IpcProcessError {
                source: IpcProcessError::IpcOther {
                    msg: "the worker answered a header read with a raster".to_string(),
                },
            }),
        }
    }

    /// Shared leader/follower dispatch: hashes the request, coalesces identical
    /// concurrent requests, submits to the broker and waits for the result.
    ///
    /// `retry` is set when a caller reads again with its own credentials after a shared read
    /// failed. It then joins only a read in flight with exactly its credentials, so that it never
    /// fails under someone else's again, and never retries a second time.
    async fn dispatch_dedup(
        &self,
        request: IpcChannelMessage,
        retry: bool,
    ) -> Result<
        Arc<(
            Result<IpcChannelResult, GdalProcessPoolError>,
            Option<tracing::Span>,
        )>,
        GdalProcessPoolError,
    > {
        let tile_key = tile_key(&request);

        let (mut rx, mut status_rx, read_id, different_credentials) = {
            // holds the shard lock of the key until the entry is dropped
            let entry = self.pool.in_flight_tiles.entry(tile_key);

            // test if data is already read
            let in_flight = match &entry {
                Entry::Occupied(occupied) => Some(occupied.get()),
                Entry::Vacant(_) => None,
            };
            if let Some(in_flight) = in_flight.filter(|r| {
                same_read(&r.request, &request)
                    && (!retry || same_credentials(&r.request, &request))
            }) {
                tracing::trace!("Follower attached to existing fetch: {tile_key}");
                self.pool.counters.count(&request, true);
                (
                    in_flight.tx.subscribe(),
                    in_flight.status.subscribe(),
                    in_flight.id,
                    !same_credentials(&in_flight.request, &request),
                )
            } else {
                self.pool.counters.count(&request, false);
                tracing::trace!("Spawning background fetch task for: {tile_key}");
                let (tx, rx) = tokio::sync::watch::channel(None);
                let tx = Arc::new(tx);
                let (status, status_rx) = tokio::sync::watch::channel(None);
                let status = Arc::new(status);
                let read_id = ReadId::next();
                // a different request with the same hash, or a retry whose credentials differ
                // from those of the read in flight, reads on its own, unregistered; either way the
                // shard lock is released here, before the leader is spawned
                if let Entry::Vacant(vacant) = entry {
                    vacant.insert(InFlightRead {
                        request: request.clone(),
                        tx: tx.clone(),
                        status: status.clone(),
                        id: read_id,
                    });
                }

                let pool_clone = self.pool.clone();
                let request_clone = request.clone();
                let parent_span = tracing::Span::current();

                // DETACHED LEADER: runs to completion as long as at least one caller waits for the result
                tokio::spawn(async move {
                    let cleanup_guard = LeaderCleanupGuard {
                        pool: pool_clone.clone(),
                        tile_key,
                        tx: tx.clone(),
                    };

                    let mut s_routing = rustc_hash::FxHasher::default();
                    request_clone.0.dataset_params.partial_hash(&mut s_routing);
                    let routing_hash = s_routing.finish();

                    let (oneshot_tx, oneshot_rx) = tokio::sync::oneshot::channel();
                    let domain = request_clone.0.dataset_params.rate_limit_domain();

                    let dispatched = pool_clone
                        .broker_tx
                        .send(BrokerCommand::Read(Box::new(QueuedRequest {
                            dataset_hash: routing_hash,
                            request: request_clone,
                            respond_to: oneshot_tx,
                            status,
                            domain,
                            deferred: None,
                        })))
                        .await;

                    let (leader_res, companion_span) = if dispatched.is_ok() {
                        let Some(res) =
                            await_read_or_abandon(&pool_clone, tile_key, &tx, oneshot_rx).await
                        else {
                            return;
                        };
                        res
                    } else {
                        (Err(GdalProcessPoolError::WorkerPanic), None)
                    };

                    // link companion's span to the caller's trace.
                    // The Span handle keeps the companion span alive in the subscriber.
                    if let Some(ref span) = companion_span {
                        span.follows_from(parent_span.id());
                    }

                    // Unregister the read before its callers see the result, so that a caller
                    // that retries joins a new read, not this finished one.
                    drop(cleanup_guard);
                    // Broadcast to all waiting tasks. (Arc preserves perfect memory alignment)
                    let _ = tx.send(Some(std::sync::Arc::new((leader_res, companion_span))));
                });

                (rx, status_rx, read_id, false)
            }
        };

        // ALL requests (including the one that spawned the background task) wait for the task.
        await_shared_result(
            &mut rx,
            &mut status_rx,
            read_id,
            self.read_status_listener.as_ref(),
        )
        .await?;

        let shared_res = rx
            .borrow()
            .as_ref()
            .expect("Watch channel must contain a value after changed() yields")
            .clone();

        // link follower's span to the companion's independent trace.
        // Cloning the Span handle keeps the companion span alive in the subscriber.
        if let Some(ref span) = shared_res.1 {
            tracing::Span::current().follows_from(span.id());
        }

        // A shared S3 read is signed with the leader's credentials. Within one sharing scope, the
        // credentials of a follower only differ if they were renewed, e.g. while the leader's
        // expired during the read, so a failure under the leader's credentials does not decide
        // this caller's read, which retries once with its own. The retry stays in the scope: it
        // is shared with the callers of the same credentials and with later reads of the scope,
        // and waits in the scope's queue.
        // Every error triggers the retry, as GDAL does not reliably tell an expired grant apart
        // from other failures. At worst, a failed read is repeated once per other set of
        // credentials of the scope, e.g. a file that does not exist or a rate limit.
        if different_credentials && shared_res.0.is_err() {
            return Box::pin(self.dispatch_dedup(request, true)).await;
        }

        Ok(shared_res)
    }
}

/// The key that identical concurrent requests share an in-flight read under.
fn tile_key(request: &IpcChannelMessage) -> u64 {
    let mut s = rustc_hash::FxHasher::default();
    request.full_hash(&mut s);
    s.finish()
}

/// Whether two requests read the same data. The tracing id differs per request.
fn same_read(a: &IpcChannelMessage, b: &IpcChannelMessage) -> bool {
    a.0.dataset_params.read_identity() == b.0.dataset_params.read_identity()
        && a.0.request == b.0.request
}

/// Whether two requests are signed with the same credentials, if any.
fn same_credentials(a: &IpcChannelMessage, b: &IpcChannelMessage) -> bool {
    a.0.dataset_params.gdal_config_options == b.0.dataset_params.gdal_config_options
}

impl GdalProcessPoolAccess for Arc<GdalProcessPool> {
    fn get_gdal_pool(&self) -> &std::sync::Arc<GdalProcessPool> {
        self
    }

    /// The pool itself serves no query, so there is no user to tell.
    fn read_status_listener(&self) -> Arc<dyn ReadStatusListener> {
        super::throttle::noop_read_status_listener()
    }
}

#[cfg(test)]
mod tests {
    use super::super::gdal_dataset_params::GdalRetryOptions;
    use super::super::process_impl::WorkerRetryConfig;
    use super::*;
    use geoengine_datatypes::raster::{GridBoundingBox2D, GridIdx2D};
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use std::path::PathBuf;

    /// Creates a window from min/max `[row, col]` indices.
    fn window(min: [isize; 2], max: [isize; 2]) -> GridBoundingBox2D {
        GridBoundingBox2D::new(GridIdx2D::new(min), GridIdx2D::new(max)).unwrap()
    }

    #[test]
    fn it_reports_only_the_first_valid_header_of_a_file_as_new() {
        let infos = HeaderCache::default();
        let info = RasterInfo {
            data_type: geoengine_datatypes::raster::RasterDataType::U8,
            spatial_reference:
                geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
            geo_transform: None,
            no_data_value: None,
            levels: vec![],
        };

        assert!(infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(!infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(infos.put("b".into(), info.clone(), CacheHint::seconds(60)));

        assert!(infos.put("expired".into(), info.clone(), CacheHint::no_cache()));
        assert!(infos.put("expired".into(), info, CacheHint::seconds(60)));
    }

    // --- calculate_grid_distance ---

    #[test]
    fn same_window() {
        let w = window([0, 0], [7, 7]);
        assert_eq!(calculate_grid_distance(&w, &w), 0);
    }

    #[test]
    fn overlapping_windows() {
        let a = window([0, 0], [7, 7]);
        let b = window([4, 4], [11, 11]);
        assert_eq!(calculate_grid_distance(&a, &b), 4);
    }

    #[test]
    fn disjoint_far_apart() {
        let a = window([0, 0], [7, 7]);
        let b = window([100, 200], [107, 207]);
        assert_eq!(calculate_grid_distance(&a, &b), 200);
    }

    #[test]
    fn single_axis_offset() {
        let a = window([0, 0], [7, 7]);
        let b = window([50, 0], [57, 7]);
        assert_eq!(calculate_grid_distance(&a, &b), 50);
    }

    #[test]
    fn same_read_ignores_the_tracing_id_but_not_what_the_hash_leaves_out() {
        let w = window([0, 0], [255, 255]);
        let a = make_request(42, 1, w).0.request;
        let mut b = make_request(42, 1, w).0.request;
        b.0.read_id = Some("another-read".to_string());
        assert!(same_read(&a, &b));

        // not part of `full_hash`, but changes the returned properties
        b.0.dataset_params.properties_mapping = Some(vec![]);
        let hash_of = |msg: &IpcChannelMessage| {
            let mut hasher = rustc_hash::FxHasher::default();
            msg.full_hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash_of(&a), hash_of(&b));
        assert!(!same_read(&a, &b));
    }

    // --- WorkerAffinity::rank ---

    fn make_affinity(dataset_hash: u64, band: usize, window: GridBoundingBox2D) -> WorkerAffinity {
        WorkerAffinity {
            dataset_hash,
            band,
            spatial_window: Some(window),
            timestamp: Instant::now(),
        }
    }

    /// Idle times from just released to one day.
    const IDLE_SECS: [u64; 5] = [0, 1, 600, 1800, 86_400];

    fn rank_after(
        aff: &WorkerAffinity,
        idle_secs: u64,
        dataset_hash: u64,
        band: usize,
    ) -> WorkerRank {
        let w = window([0, 0], [7, 7]);
        let now = aff.timestamp + Duration::from_secs(idle_secs);
        aff.rank(dataset_hash, band, Some(&w), now, &FastHashMap::default())
    }

    #[test]
    fn rank_exact_match_is_best() {
        let w = window([100, 100], [200, 200]);
        let aff = make_affinity(42, 1, w);
        for idle in IDLE_SECS {
            let now = aff.timestamp + Duration::from_secs(idle);
            assert_eq!(
                aff.rank(42, 1, Some(&w), now, &FastHashMap::default()),
                WorkerRank::BEST
            );
        }
    }

    /// A header read only needs the file open, so any window of the dataset counts as a hit, but
    /// never as the best one that stops the search for a worker with the same band.
    #[test]
    fn rank_header_read_is_a_hit_without_distance() {
        let w = window([100, 100], [200, 200]);
        let aff = make_affinity(42, 1, w);
        let rank = aff.rank(42, 1, None, aff.timestamp, &FastHashMap::default());
        assert!(rank > WorkerRank::Fresh);
        assert!(rank < WorkerRank::BEST);
    }

    /// Opening a dataset costs the most, so any hit beats a fresh worker, and a fresh worker beats
    /// any eviction, however long the workers were idle.
    #[test]
    fn rank_tiers_never_overlap() {
        let hit = make_affinity(42, 2, window([5000, 5000], [5007, 5007]));
        let evict = make_affinity(99, 1, window([0, 0], [7, 7]));
        let mut duplicates = FastHashMap::default();
        duplicates.insert(99, 2);

        for hit_idle in IDLE_SECS {
            let worst_hit = rank_after(&hit, hit_idle, 42, 1);
            assert!(worst_hit > WorkerRank::Fresh);
            for evict_idle in IDLE_SECS {
                let now = evict.timestamp + Duration::from_secs(evict_idle);
                let best_evict = evict.rank(42, 1, Some(&window([0, 0], [7, 7])), now, &duplicates);
                assert!(WorkerRank::Fresh > best_evict);
            }
        }
    }

    /// The blocks of the same band and window are still cached, however long the worker was idle.
    #[test]
    fn rank_hits_by_band_then_distance_regardless_of_idle_time() {
        let w = window([0, 0], [7, 7]);
        let same_band = make_affinity(42, 1, w);
        let other_band = make_affinity(42, 2, w);
        let near = make_affinity(42, 1, window([512, 0], [519, 7]));
        let far = make_affinity(42, 1, window([1024, 0], [1031, 7]));

        for old in IDLE_SECS {
            for recent in IDLE_SECS {
                assert!(
                    rank_after(&same_band, old, 42, 1) > rank_after(&other_band, recent, 42, 1)
                );
                assert!(rank_after(&near, old, 42, 1) > rank_after(&far, recent, 42, 1));
            }
        }
    }

    #[test]
    fn rank_evicts_duplicates_then_least_recently_used() {
        let w = window([0, 0], [7, 7]);
        let aff = make_affinity(99, 1, w);
        let mut holders = FastHashMap::default();
        holders.insert(99, 1);
        let unique_long_idle = aff.rank(
            42,
            1,
            Some(&w),
            aff.timestamp + Duration::from_secs(3600),
            &holders,
        );
        let unique_short_idle = aff.rank(
            42,
            1,
            Some(&w),
            aff.timestamp + Duration::from_secs(1),
            &holders,
        );
        holders.insert(99, 2);
        let duplicate = aff.rank(42, 1, Some(&w), aff.timestamp, &holders);

        assert!(duplicate > unique_long_idle);
        assert!(unique_long_idle > unique_short_idle);
    }

    // --- BrokerState dispatch tests ---

    use crate::source::gdal_worker_process::gdal_dataset_params::{
        FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters, S3ReadScope,
    };
    use crate::source::gdal_worker_process::process_common::{
        GdalDataGridByteVariant, GdalIpcBytePayload, GdalIpcRasterProperties, GdalReadAdvise,
        GdalReadWindow, IpcChannelMessage, IpcChannelMessagePayload, IpcChannelResult,
    };
    use geoengine_datatypes::primitives::Coordinate2D;
    use geoengine_datatypes::raster::{GridShapeAccess, RasterDataType};

    fn read_job(command: WorkerCommand) -> WorkerJob {
        match command {
            WorkerCommand::Read(job) => *job,
            WorkerCommand::ClearCaches(_) => panic!("Expected read command"),
        }
    }

    /// Spawns an immediately-exited process wrapped in `ChildProcessGuard`.
    /// The `mpsc::unbounded_channel()` receiver captures dispatched `WorkerJob`s.
    fn dummy_worker(id: usize) -> (WorkerProcess, mpsc::UnboundedReceiver<WorkerCommand>) {
        let child = std::process::Command::new("true")
            .spawn()
            .expect("failed to spawn dummy process");
        let (job_tx, job_rx) = mpsc::unbounded_channel();
        let wp = WorkerProcess {
            _id: WorkerId(id),
            job_tx,
            child_guard: ChildProcessGuard::from_child(child),
            affinity: None,
            pending_clears: 0,
            throttled: None,
        };
        (wp, job_rx)
    }

    fn pool_with_broker_channel(
        capacity: usize,
    ) -> (GdalProcessPool, mpsc::Receiver<BrokerCommand>) {
        let (broker_tx, broker_rx) = mpsc::channel(capacity);
        (
            GdalProcessPool {
                broker_tx,
                in_flight_tiles: DashMap::default(),
                header_cache: HeaderCache::default(),
                counters: PoolCounters::default(),
            },
            broker_rx,
        )
    }

    fn make_params(file_path: &str, band: usize) -> GdalDatasetParameters {
        GdalDatasetParameters {
            file_path: file_path.into(),
            rasterband_channel: band,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: Coordinate2D::new(0.0, 0.0),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
            },
            width: 256,
            height: 256,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(0.0),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: false,
            retry: None,
            s3_read_scope: Default::default(),
        }
    }

    #[test]
    fn it_keeps_reads_queued_until_all_worker_clears_finish() {
        for active_read in [false, true] {
            let (worker, mut jobs) = dummy_worker(0);
            let mut state = BrokerState::new(vec![worker], 1, 1, SchedulingStrategy::GlobalMatrix);
            let bounds = window([0, 0], [255, 255]);
            let (first, _first_response) = make_request(100, 1, bounds);
            if active_read {
                state.enqueue_request(first);
                state.try_dispatch();
                let _job = read_job(jobs.try_recv().unwrap());
            }

            let _first_clear = state.clear_caches();
            let _second_clear = state.clear_caches();
            let WorkerCommand::ClearCaches(_ack0) = jobs.try_recv().unwrap() else {
                panic!("Expected first clear");
            };
            let WorkerCommand::ClearCaches(_ack1) = jobs.try_recv().unwrap() else {
                panic!("Expected second clear");
            };
            if active_read {
                state.release_worker(WorkerId(0), 100, 1, Some(bounds), false);
            }
            let (next, _next_response) = make_request(200, 1, bounds);
            state.enqueue_request(next);
            state.try_dispatch();
            assert_eq!(state.idle_workers, [] as [WorkerId; 0]);
            assert_eq!(state.global_active_count, 0);

            state.finish_clearing_worker(WorkerId(0));
            state.try_dispatch();
            assert!(matches!(
                jobs.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(state.global_active_count, 0);

            state.finish_clearing_worker(WorkerId(0));
            state.try_dispatch();
            assert_eq!(read_job(jobs.try_recv().unwrap()).dataset_hash, 200);
            assert_eq!(state.global_active_count, 1);
            assert_eq!(state.idle_workers, [] as [WorkerId; 0]);
        }
    }

    #[test]
    fn it_preserves_other_reads_capacity_when_a_clear_fails() {
        let (worker0, mut jobs0) = dummy_worker(0);
        let (worker1, mut jobs1) = dummy_worker(1);
        let mut state = BrokerState::new(
            vec![worker0, worker1],
            1,
            2,
            SchedulingStrategy::GlobalMatrix,
        );
        let bounds = window([0, 0], [255, 255]);
        let (first, _first_response) = make_request(100, 1, bounds);
        let (second, _second_response) = make_request(200, 1, bounds);
        state.enqueue_request(first);
        state.enqueue_request(second);
        state.try_dispatch();
        let first = read_job(jobs0.try_recv().unwrap());
        let second = read_job(jobs1.try_recv().unwrap());

        let _cleared = state.clear_caches();
        state.release_worker(WorkerId(0), first.dataset_hash, 1, Some(bounds), false);
        state.remove_worker(WorkerId(0));
        assert_eq!(state.global_active_count, 1);
        assert_eq!(state.dataset_registry[&second.dataset_hash].active_count, 1);
        assert_eq!(state.idle_workers, [] as [WorkerId; 0]);

        // A failed read still releases its reserved capacity.
        state.release_read_capacity(second.dataset_hash);
        state.remove_worker(WorkerId(1));
        assert_eq!(state.global_active_count, 0);
        assert!(!state.dataset_registry.contains_key(&second.dataset_hash));
    }

    #[tokio::test]
    async fn it_replaces_workers_after_clear_failures_without_failing_the_next_read() {
        use super::super::process_common::GdalDataGridVariant;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.tif");
        let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
        let mut dataset = driver
            .create_with_band_type::<u8, _>(&path, 256, 256, 1)
            .unwrap();
        dataset
            .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
            .unwrap();
        dataset.rasterband(1).unwrap().fill(7., None).unwrap();
        dataset.flush_cache().unwrap();
        drop(dataset);

        for failure in ["send", "receive", "unexpected response"] {
            let (worker, mut jobs) = dummy_worker(0);
            let (sender, request_receiver) = ipc_channel::ipc::channel::<WorkerRequest>().unwrap();
            let (response_sender, receiver) =
                ipc_channel::ipc::channel::<WorkerResponse>().unwrap();
            let _request_receiver = (failure != "send").then_some(request_receiver);
            if failure == "unexpected response" {
                response_sender
                    .send(WorkerResponse::ReadResult(Err(
                        IpcProcessError::Disconnected,
                    )))
                    .unwrap();
            }
            drop(response_sender);

            let (pool, broker_rx) = pool_with_broker_channel(16);
            let broker_tx = pool.broker_tx.clone();
            let (finished, completion) = oneshot::channel();
            let companion = std::thread::spawn(move || {
                GdalProcessPool::worker_companion_loop(
                    WorkerId(0),
                    &sender,
                    &receiver,
                    &mut jobs,
                    &broker_tx,
                );
                let _ = finished.send(());
            });
            let broker = tokio::spawn(GdalProcessPool::broker_loop(
                broker_rx,
                vec![worker],
                1,
                1,
                pool.broker_tx.clone(),
                WorkerConfig::default(),
            ));

            let result = tokio::time::timeout(Duration::from_secs(10), pool.clear_caches())
                .await
                .unwrap();
            assert!(result.is_err(), "{failure} must fail clearance");
            if failure == "unexpected response" {
                assert!(matches!(
                    result,
                    Err(GdalProcessPoolError::IpcProcessError {
                        source: IpcProcessError::IpcOther { msg },
                    }) if msg.contains("expected CachesCleared") && msg.contains("received ReadResult")
                ));
            }
            tokio::time::timeout(Duration::from_secs(10), completion)
                .await
                .unwrap()
                .unwrap();
            companion.join().unwrap();

            // The failed clear initiates replacement; the first subsequent read waits for it.
            let (mut request, response) = make_request(100, 1, window([0, 0], [255, 255]));
            request.request.0.dataset_params.file_path = path.clone();
            pool.broker_tx
                .send(BrokerCommand::Read(request))
                .await
                .unwrap();
            let bytes = tokio::time::timeout(Duration::from_secs(10), response)
                .await
                .unwrap()
                .unwrap()
                .result
                .unwrap()
                .unwrap();
            let IpcChannelResult::Raster(bytes) = bytes else {
                panic!("expected a classic raster result");
            };
            let payload: GdalIpcPayload<u8> = (&bytes).try_into().unwrap();
            match payload.data_variant {
                GdalDataGridVariant::AllValid { data }
                | GdalDataGridVariant::WithNoData { data, .. } => {
                    assert!(data.iter().all(|&value| value == 7));
                }
                other => panic!("Expected pixels, got {other:?}"),
            }
            pool.clear_caches().await.unwrap();
            broker.abort();
        }
    }

    #[tokio::test]
    async fn it_clears_open_datasets_without_restarting_workers() {
        use crate::source::gdal_worker_process::process_common::GdalDataGridVariant;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.tif");
        let replacement = directory.path().join("replacement.tif");
        let write = |path: &std::path::Path, value: f64| {
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u8, _>(path, 256, 256, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
            dataset.rasterband(1).unwrap().fill(value, None).unwrap();
            dataset.flush_cache().unwrap();
        };
        write(&path, 1.0);
        let pool = GdalProcessPool::new(
            1,
            1,
            1,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        let (mut request, _) = make_request(0, 1, window([0, 0], [255, 255]));
        request.request.0.dataset_params.file_path = path.clone();
        for (iteration, expected) in [1, 1, 2, 2].into_iter().enumerate() {
            let (tx, rx) = oneshot::channel();
            pool.broker_tx
                .send(BrokerCommand::Read(Box::new(QueuedRequest {
                    dataset_hash: 0,
                    request: request.request.clone(),
                    respond_to: tx,
                    status: Arc::default(),
                    domain: None,
                    deferred: None,
                })))
                .await
                .unwrap();
            let bytes = rx.await.unwrap().result.unwrap().unwrap();
            let IpcChannelResult::Raster(bytes) = bytes else {
                panic!("expected a classic raster result");
            };
            let payload: GdalIpcPayload<u8> = (&bytes).try_into().unwrap();
            let data = match payload.data_variant {
                GdalDataGridVariant::AllValid { data }
                | GdalDataGridVariant::WithNoData { data, .. } => data,
                other => panic!("Expected pixels, got {other:?}"),
            };
            assert!(data.iter().all(|value| *value == expected));
            if iteration == 0 {
                // Replacing the inode leaves the worker's open dataset pointing at old pixels.
                write(&replacement, 2.0);
                std::fs::rename(&replacement, &path).unwrap();
            } else if iteration == 1 {
                pool.clear_caches().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn it_sends_clear_to_every_worker_and_waits_for_acknowledgements() {
        let (worker0, mut jobs0) = dummy_worker(0);
        let (worker1, mut jobs1) = dummy_worker(1);
        let (pool, rx) = pool_with_broker_channel(16);
        let tx = pool.broker_tx.clone();
        let broker = tokio::spawn(GdalProcessPool::broker_loop(
            rx,
            vec![worker0, worker1],
            2,
            2,
            tx.clone(),
            WorkerConfig::default(),
        ));
        let (request, _response) = make_request(0, 1, window([0, 0], [255, 255]));
        tx.send(BrokerCommand::Read(request)).await.unwrap();
        let _active_read = read_job(jobs0.recv().await.unwrap());
        let cleared = pool.clear_caches();
        tokio::pin!(cleared);
        assert!(futures::poll!(&mut cleared).is_pending());
        let WorkerCommand::ClearCaches(ack0) = jobs0.recv().await.unwrap() else {
            panic!("Expected clearance after active read");
        };
        let WorkerCommand::ClearCaches(ack1) = jobs1.recv().await.unwrap() else {
            panic!("Expected clearance for idle worker");
        };
        ack0.send(Ok(())).unwrap();
        assert!(futures::poll!(&mut cleared).is_pending());
        ack1.send(Ok(())).unwrap();
        cleared.await.unwrap();
        // Both existing companion channels remain open; no workers were replaced.
        assert!(matches!(
            jobs0.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            jobs1.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        broker.abort();
    }

    #[tokio::test]
    async fn it_waits_for_all_clear_acknowledgements_after_a_worker_fails() {
        for disconnect in [false, true] {
            let (pool, mut broker_rx) = pool_with_broker_channel(1);
            let cleared = pool.clear_caches();
            tokio::pin!(cleared);
            assert!(futures::poll!(&mut cleared).is_pending());
            let BrokerCommand::ClearCaches(reply) = broker_rx.recv().await.unwrap() else {
                panic!("Expected clearance request");
            };
            let (ack0, rx0) = oneshot::channel();
            let (ack1, rx1) = oneshot::channel();
            reply.send(vec![rx0, rx1]).unwrap();
            if disconnect {
                drop(ack0);
            } else {
                ack0.send(Err(GdalProcessPoolError::IpcError {
                    error_str: "clear failed".to_owned(),
                }))
                .unwrap();
            }
            assert!(futures::poll!(&mut cleared).is_pending());
            ack1.send(Ok(())).unwrap();
            let error = cleared.await.unwrap_err();
            if disconnect {
                assert!(matches!(error, GdalProcessPoolError::WorkerPanic));
            } else {
                assert!(matches!(
                    error,
                    GdalProcessPoolError::IpcError { error_str } if error_str == "clear failed"
                ));
            }
        }
    }

    #[tokio::test]
    async fn it_reports_failed_clear_submission_to_a_worker_after_waiting_for_other_workers() {
        let (worker0, jobs0) = dummy_worker(0);
        let (worker1, mut jobs1) = dummy_worker(1);
        drop(jobs0);
        let (pool, rx) = pool_with_broker_channel(1);
        let broker = tokio::spawn(GdalProcessPool::broker_loop(
            rx,
            vec![worker0, worker1],
            2,
            2,
            pool.broker_tx.clone(),
            WorkerConfig::default(),
        ));
        let cleared = pool.clear_caches();
        tokio::pin!(cleared);
        assert!(futures::poll!(&mut cleared).is_pending());
        let WorkerCommand::ClearCaches(ack1) = jobs1.recv().await.unwrap() else {
            panic!("Expected clearance for surviving worker");
        };
        assert!(futures::poll!(&mut cleared).is_pending());
        ack1.send(Ok(())).unwrap();
        assert!(matches!(
            cleared.await,
            Err(GdalProcessPoolError::WorkerPanic)
        ));
        broker.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn it_times_out_clearance_when_the_broker_queue_is_full() {
        let (pool, _broker_rx) = pool_with_broker_channel(1);
        let (reply, _response) = oneshot::channel();
        pool.broker_tx
            .send(BrokerCommand::ClearCaches(reply))
            .await
            .unwrap();
        let cleared = pool.clear_caches();
        tokio::pin!(cleared);
        assert!(futures::poll!(&mut cleared).is_pending());
        tokio::time::advance(CLEAR_CACHES_TIMEOUT).await;
        assert!(matches!(
            cleared.await,
            Err(GdalProcessPoolError::CacheClearTimeout)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn it_times_out_clearance_waiting_for_the_broker_response() {
        let (pool, mut broker_rx) = pool_with_broker_channel(1);
        let cleared = pool.clear_caches();
        tokio::pin!(cleared);
        assert!(futures::poll!(&mut cleared).is_pending());
        let _command = broker_rx.recv().await.unwrap();
        tokio::time::advance(CLEAR_CACHES_TIMEOUT).await;
        assert!(matches!(
            cleared.await,
            Err(GdalProcessPoolError::CacheClearTimeout)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn it_times_out_clearance_waiting_for_a_worker_acknowledgement() {
        let (pool, mut broker_rx) = pool_with_broker_channel(1);
        let cleared = pool.clear_caches();
        tokio::pin!(cleared);
        assert!(futures::poll!(&mut cleared).is_pending());
        let BrokerCommand::ClearCaches(reply) = broker_rx.recv().await.unwrap() else {
            panic!("Expected clearance request");
        };
        let (ack, rx) = oneshot::channel();
        // Earlier stages consume part of the same deadline; the worker gets no new timeout.
        tokio::time::advance(CLEAR_CACHES_TIMEOUT / 2).await;
        reply.send(vec![rx]).unwrap();
        assert!(futures::poll!(&mut cleared).is_pending());
        tokio::time::advance(CLEAR_CACHES_TIMEOUT / 2).await;
        assert!(matches!(
            cleared.await,
            Err(GdalProcessPoolError::CacheClearTimeout)
        ));
        assert!(ack.send(Ok(())).is_err());
    }

    #[tokio::test]
    async fn it_clears_remote_file_caches_without_restarting_workers() {
        use httptest::{Expectation, Server, matchers::request, responders::status_code};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.tif");
        {
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u8, _>(&path, 1, 1, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
            dataset.rasterband(1).unwrap().fill(1., None).unwrap();
            dataset.flush_cache().unwrap();
        }
        let bytes = std::fs::read(path).unwrap();
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("HEAD", "/data.tif"))
                .times(2)
                .respond_with(
                    status_code(200).insert_header("Content-Length", bytes.len().to_string()),
                ),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/data.tif"))
                .times(2)
                .respond_with(status_code(200).body(bytes)),
        );
        let pool = GdalProcessPool::new(
            1,
            1,
            1,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        for iteration in 0..3 {
            if iteration == 2 {
                pool.clear_caches().await.unwrap();
            }
            let (mut request, response) = make_request(0, 1, window([0, 0], [0, 0]));
            let params = &mut request.request.0.dataset_params;
            params.file_path = server.url_str("/data.tif").into();
            params.width = 1;
            params.height = 1;
            params.no_data_value = None;
            params.gdal_config_options = Some(vec![
                ("GDAL_DISABLE_READDIR_ON_OPEN".into(), "EMPTY_DIR".into()),
                ("CPL_VSIL_CURL_ALLOWED_EXTENSIONS".into(), ".tif".into()),
            ]);
            let GdalRequest::Read { read_advise, .. } = &mut request.request.0.request else {
                panic!("expected a pixel read request");
            };
            read_advise.gdal_read_widow = GdalReadWindow::new([0, 0].into(), [1, 1].into());
            pool.broker_tx
                .send(BrokerCommand::Read(request))
                .await
                .unwrap();
            let bytes = response.await.unwrap().result.unwrap().unwrap();
            let IpcChannelResult::Raster(bytes) = bytes else {
                panic!("expected a classic raster result");
            };
            let payload: GdalIpcPayload<u8> = (&bytes).try_into().unwrap();
            assert!(matches!(payload.data_variant,
                super::super::process_common::GdalDataGridVariant::AllValid { data } if data == vec![1]));
        }
    }

    /// A worker reports the rate limit of a request that GDAL retries, and the read still
    /// succeeds: rate limits never abort a read. GDAL only retries rate limits if the options
    /// say so (`GDAL_HTTP_RETRY_CODES`), as the worker waits for them itself by default.
    #[tokio::test]
    async fn it_reports_rate_limited_http_requests_of_a_real_worker() {
        use httptest::{Expectation, Server, cycle, matchers::request, responders::status_code};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.tif");
        {
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u8, _>(&path, 1, 1, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
            dataset.rasterband(1).unwrap().fill(1., None).unwrap();
            dataset.flush_cache().unwrap();
        }
        let bytes = std::fs::read(path).unwrap();
        let server = Server::run();
        let ok_head = || status_code(200).insert_header("Content-Length", bytes.len().to_string());
        server.expect(
            Expectation::matching(request::method_path("HEAD", "/data.tif"))
                .times(1..)
                .respond_with(cycle![
                    status_code(429),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                    ok_head(),
                ]),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/data.tif"))
                .times(1..)
                .respond_with(status_code(200).body(bytes.clone())),
        );
        let pool = GdalProcessPool::new(
            1,
            1,
            1,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        let listener = Arc::new(RecordingListener::default());
        let dispatcher = GdalPoolDispatcher::new(pool).with_read_status_listener(listener.clone());

        let (mut request, _) = make_request(0, 1, window([0, 0], [0, 0]));
        let params = &mut request.request.0.dataset_params;
        params.file_path = server.url_str("/data.tif").into();
        params.width = 1;
        params.height = 1;
        params.no_data_value = None;
        params.gdal_config_options = Some(vec![
            ("GDAL_DISABLE_READDIR_ON_OPEN".into(), "EMPTY_DIR".into()),
            ("CPL_VSIL_CURL_ALLOWED_EXTENSIONS".into(), ".tif".into()),
            ("GDAL_HTTP_MAX_RETRY".into(), "3".into()),
            ("GDAL_HTTP_RETRY_DELAY".into(), "0.01".into()),
            ("GDAL_HTTP_RETRY_CODES".into(), "429".into()),
        ]);
        let GdalRequest::Read { read_advise, .. } = &mut request.request.0.request else {
            panic!("expected a pixel read request");
        };
        read_advise.gdal_read_widow = GdalReadWindow::new([0, 0].into(), [1, 1].into());

        let payload = dispatcher.read_data::<u8>(request.request).await.unwrap();
        assert!(matches!(payload.data_variant,
            super::super::process_common::GdalDataGridVariant::AllValid { data } if data == vec![1]));

        let calls = listener.calls();
        let Some((Some((throttle, true)), "throttled")) = calls.first() else {
            panic!("expected a rate limited request, got {calls:?}");
        };
        assert_eq!(throttle.event.http_status, 429);
        assert_eq!(calls.last(), Some(&(None, "ended")));
    }

    /// Writes a 1×1 `GeoTIFF` with the value 1 to `path`.
    fn write_one_pixel_tiff(path: &std::path::Path) {
        let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
        let mut dataset = driver
            .create_with_band_type::<u8, _>(path, 1, 1, 1)
            .unwrap();
        dataset
            .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
            .unwrap();
        dataset.rasterband(1).unwrap().fill(1., None).unwrap();
        dataset.flush_cache().unwrap();
    }

    /// A request for the one pixel of a file written by [`write_one_pixel_tiff`].
    fn one_pixel_request(file_path: PathBuf) -> IpcChannelMessage {
        let (mut request, _) = make_request(0, 1, window([0, 0], [0, 0]));
        let params = &mut request.request.0.dataset_params;
        params.file_path = file_path;
        params.width = 1;
        params.height = 1;
        params.no_data_value = None;
        let GdalRequest::Read { read_advise, .. } = &mut request.request.0.request else {
            panic!("expected a pixel read request");
        };
        read_advise.gdal_read_widow = GdalReadWindow::new([0, 0].into(), [1, 1].into());
        request.request
    }

    /// A read that its data source rate limits is retried by the pool, not by its worker: the
    /// worker reads other files meanwhile, and the read succeeds once the data source lets it
    /// through.
    #[tokio::test]
    async fn it_retries_rate_limited_reads_in_the_pool_and_frees_their_worker() {
        use httptest::{Expectation, Server, cycle, matchers::request, responders::status_code};
        let directory = tempfile::tempdir().unwrap();
        let remote = directory.path().join("remote.tif");
        let local = directory.path().join("local.tif");
        write_one_pixel_tiff(&remote);
        write_one_pixel_tiff(&local);
        let bytes = std::fs::read(remote).unwrap();
        let server = Server::run();
        let ok_head = || status_code(200).insert_header("Content-Length", bytes.len().to_string());
        server.expect(
            Expectation::matching(request::method_path("HEAD", "/remote.tif"))
                .times(1..)
                .respond_with(cycle![status_code(429), ok_head(), ok_head(), ok_head()]),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/remote.tif"))
                .times(1..)
                .respond_with(status_code(200).body(bytes.clone())),
        );
        // one worker, which must not wait for the rate limit
        let pool = GdalProcessPool::new(
            1,
            1,
            1,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig {
                retry: WorkerRetryConfig {
                    rate_limit_wait_in_worker: Duration::ZERO,
                    ..WorkerRetryConfig::default()
                },
                ..WorkerConfig::default()
            },
        );
        let listener = Arc::new(RecordingListener::default());
        let dispatcher = GdalPoolDispatcher::new(pool).with_read_status_listener(listener.clone());

        let mut remote_request = one_pixel_request(server.url_str("/remote.tif").into());
        let params = &mut remote_request.0.dataset_params;
        params.gdal_config_options = Some(vec![
            ("GDAL_DISABLE_READDIR_ON_OPEN".into(), "EMPTY_DIR".into()),
            ("CPL_VSIL_CURL_ALLOWED_EXTENSIONS".into(), ".tif".into()),
            // GDAL does not retry, so that the worker sees the rate limit
            ("GDAL_HTTP_MAX_RETRY".into(), "0".into()),
        ]);
        params.retry = Some(GdalRetryOptions { max_retries: 2 });

        let remote_dispatcher = dispatcher.clone();
        let start = Instant::now();
        let remote_read =
            tokio::spawn(async move { remote_dispatcher.read_data::<u8>(remote_request).await });
        // the rate limited read waits 1 s for its retry
        tokio::time::sleep(Duration::from_millis(300)).await;
        let local_payload = dispatcher
            .read_data::<u8>(one_pixel_request(local))
            .await
            .unwrap();
        let local_done = start.elapsed();
        let remote_payload = remote_read.await.unwrap().unwrap();

        assert!(
            local_done < Duration::from_millis(900),
            "the worker read the local file while the remote one waited, after {local_done:?}"
        );
        assert!(start.elapsed() >= Duration::from_secs(1));
        for payload in [local_payload, remote_payload] {
            assert!(matches!(payload.data_variant,
                super::super::process_common::GdalDataGridVariant::AllValid { data } if data == vec![1]));
        }
        let calls = listener.calls();
        let Some((Some((throttle, true)), "throttled")) = calls.first() else {
            panic!("expected a rate limited read, got {calls:?}");
        };
        assert_eq!(throttle.event.http_status, 429);
        assert_eq!(calls.last(), Some(&(None, "ended")));
    }

    /// Answers `HEAD` and `GET` with `Range: bytes=a-b` from `bytes`, and the first `GET` whose
    /// range contains `throttled_offset` with HTTP 429.
    struct RangeResponder {
        bytes: Arc<Vec<u8>>,
        throttled_offset: usize,
        /// How many requests for `throttled_offset` are left to answer with 429.
        throttled: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl httptest::responders::Responder for RangeResponder {
        fn respond<'a>(
            &mut self,
            req: &'a httptest::http::Request<httptest::bytes::Bytes>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = httptest::http::Response<httptest::bytes::Bytes>>
                    + Send
                    + 'a,
            >,
        > {
            let len = self.bytes.len();
            let response = httptest::http::Response::builder().header("Accept-Ranges", "bytes");
            let response = if req.method() == httptest::http::Method::HEAD {
                response
                    .status(200)
                    .header("Content-Length", len.to_string())
                    .body(httptest::bytes::Bytes::new())
            } else {
                let (start, end) = req
                    .headers()
                    .get("Range")
                    .and_then(|range| range.to_str().ok()?.strip_prefix("bytes=")?.split_once('-'))
                    .map_or((0, len - 1), |(start, end)| {
                        let start: usize = start.parse().unwrap();
                        let end = end.parse::<usize>().map_or(len - 1, |end| end.min(len - 1));
                        (start, end)
                    });
                if (start..=end).contains(&self.throttled_offset)
                    && self
                        .throttled
                        .try_update(
                            std::sync::atomic::Ordering::SeqCst,
                            std::sync::atomic::Ordering::SeqCst,
                            |left| left.checked_sub(1),
                        )
                        .is_ok()
                {
                    response
                        .status(429)
                        .header("Content-Length", "0")
                        .body(httptest::bytes::Bytes::new())
                } else {
                    response
                        .status(206)
                        .header("Content-Range", format!("bytes {start}-{end}/{len}"))
                        .header("Content-Length", (end - start + 1).to_string())
                        .body(httptest::bytes::Bytes::copy_from_slice(
                            &self.bytes[start..=end],
                        ))
                }
            };
            let response = response.unwrap();
            Box::pin(async move { response })
        }
    }

    /// A 429 for a block after the file was opened makes GDAL fail the read with an error that
    /// does not tell of the rate limit (`IReadBlock failed`), as GDAL does not retry it itself.
    /// The real worker learns of the rate limit from GDAL's error handler and retries the read as
    /// a rate limit, also for a dataset without retries and with `CPL_DEBUG=OFF`.
    #[tokio::test]
    async fn it_retries_a_rate_limited_block_read_that_gdal_fails_with_another_error() {
        use gdal::Metadata;
        use httptest::{Expectation, Server, matchers::request};
        const SIZE: usize = 512;
        const THROTTLED_REQUESTS: usize = 2;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tiled.tif");
        {
            let mut source = gdal::DriverManager::get_driver_by_name("MEM")
                .unwrap()
                .create_with_band_type::<u8, _>("", SIZE, SIZE, 1)
                .unwrap();
            source
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
            source.rasterband(1).unwrap().fill(7., None).unwrap();
            let options = gdal::raster::RasterCreationOptions::from_iter([
                "TILED=YES",
                "BLOCKXSIZE=256",
                "BLOCKYSIZE=256",
                "COMPRESS=NONE",
            ]);
            source
                .create_copy(
                    &gdal::DriverManager::get_driver_by_name("GTiff").unwrap(),
                    &path,
                    &options,
                )
                .unwrap();
        }
        // the byte offset of the last tile, which the read below needs
        let last_tile_offset: usize = gdal::Dataset::open(&path)
            .unwrap()
            .rasterband(1)
            .unwrap()
            .metadata_item("BLOCK_OFFSET_1_1", "TIFF")
            .expect("GTiff should tell the offset of a block")
            .parse()
            .unwrap();
        let bytes = Arc::new(std::fs::read(&path).unwrap());
        assert!(
            last_tile_offset > 16384,
            "the last tile must not be part of the header chunk, at {last_tile_offset}"
        );

        let throttled = Arc::new(std::sync::atomic::AtomicUsize::new(THROTTLED_REQUESTS));
        let server = Server::run();
        for method in ["HEAD", "GET"] {
            server.expect(
                Expectation::matching(request::method_path(method, "/tiled.tif"))
                    .times(1..)
                    .respond_with(RangeResponder {
                        bytes: bytes.clone(),
                        throttled_offset: last_tile_offset,
                        throttled: throttled.clone(),
                    }),
            );
        }

        let pool = GdalProcessPool::new(
            1,
            1,
            1,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig {
                retry: WorkerRetryConfig {
                    rate_limit_wait_in_worker: Duration::ZERO,
                    ..WorkerRetryConfig::default()
                },
                ..WorkerConfig::default()
            },
        );
        let listener = Arc::new(RecordingListener::default());
        let dispatcher = GdalPoolDispatcher::new(pool).with_read_status_listener(listener.clone());

        let mut request = one_pixel_request(server.url_str("/tiled.tif").into());
        let params = &mut request.0.dataset_params;
        params.width = SIZE;
        params.height = SIZE;
        params.gdal_config_options = Some(vec![
            ("GDAL_DISABLE_READDIR_ON_OPEN".into(), "EMPTY_DIR".into()),
            ("CPL_VSIL_CURL_ALLOWED_EXTENSIONS".into(), ".tif".into()),
            // must not turn off the debug messages that tell of the rate limit
            ("CPL_DEBUG".into(), "OFF".into()),
        ]);
        // no retries of the dataset: only the rate limit may be retried
        params.retry = None;
        let GdalRequest::Read { read_advise, .. } = &mut request.0.request else {
            panic!("expected a pixel read request");
        };
        let last = isize::try_from(SIZE).unwrap() - 1;
        read_advise.gdal_read_widow = GdalReadWindow::new([last, last].into(), [1, 1].into());

        let payload = dispatcher.read_data::<u8>(request).await.unwrap();

        assert!(
            throttled.load(std::sync::atomic::Ordering::SeqCst) == 0,
            "the block read was rate limited"
        );
        assert!(matches!(payload.data_variant,
            super::super::process_common::GdalDataGridVariant::AllValid { data } if data == vec![7]));
        let calls = listener.calls();
        let Some((Some((throttle, true)), "throttled")) = calls.first() else {
            panic!("expected a rate limited read, got {calls:?}");
        };
        assert_eq!(throttle.event.http_status, 429);
        assert_eq!(calls.last(), Some(&(None, "ended")));
    }

    fn make_request(
        dataset_hash: u64,
        band: usize,
        w: GridBoundingBox2D,
    ) -> (Box<QueuedRequest>, oneshot::Receiver<ReadResult>) {
        let (tx, rx) = oneshot::channel();
        let msg = IpcChannelMessage::new_request_tile_message(IpcChannelMessagePayload {
            dataset_params: make_params("test.tif", band),
            read_id: None,
            request: GdalRequest::Read {
                read_advise: GdalReadAdvise {
                    gdal_read_widow: GdalReadWindow::new(w.min_index(), w.grid_shape()),
                    read_window_bounds: w,
                    bounds_of_target: w,
                    flip_y: false,
                },
                data_type: RasterDataType::U8,
                level_factor: None,
            },
        });
        let req = Box::new(QueuedRequest {
            dataset_hash,
            request: msg,
            respond_to: tx,
            status: Arc::default(),
            domain: None,
            deferred: None,
        });
        (req, rx)
    }

    #[test]
    fn dispatch_single_request() {
        let (w0, mut rx0) = dummy_worker(0);
        let (w1, _rx1) = dummy_worker(1);

        let mut state = BrokerState::new(vec![w0, w1], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req, _resp_rx) = make_request(100, 1, w);

        state.enqueue_request(req);
        assert_eq!(state.global_active_count, 0);

        state.try_dispatch();

        assert_eq!(state.global_active_count, 1);
        assert!(state.idle_workers.len() < 2);

        let job = read_job(rx0.try_recv().expect("worker 0 should have received a job"));
        assert_eq!(job.dataset_hash, 100);
    }

    #[test]
    fn release_returns_worker_to_idle() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req, _resp_rx) = make_request(100, 1, w);

        state.enqueue_request(req);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());

        assert_eq!(state.idle_workers.len(), 0);
        assert_eq!(state.global_active_count, 1);
        // a busy worker already counts as a holder of the dataset it reads
        assert_eq!(state.dataset_holders.get(&100), Some(&1));

        state.release_worker(
            WorkerId(0),
            job.dataset_hash,
            1,
            Some(window([0, 0], [255, 255])),
            false,
        );

        assert_eq!(state.idle_workers.len(), 1);
        assert_eq!(state.idle_workers[0], WorkerId(0));
        assert_eq!(state.global_active_count, 0);
        assert!(state.workers[0].affinity.is_some());
        assert!(
            state.dataset_registry.is_empty(),
            "no slot kept after the last read"
        );
    }

    fn throttle_at(at: Instant) -> ObservedThrottle {
        ObservedThrottle {
            event: ThrottleEvent {
                http_status: 429,
                retry_in: Duration::from_millis(500),
            },
            at,
        }
    }

    /// Hands the read of the job back to the broker as rate limited at `at`, to be retried
    /// after `retry_in`.
    fn defer(
        state: &mut BrokerState,
        worker_id: WorkerId,
        job: WorkerJob,
        at: Instant,
        retry_in: Duration,
    ) {
        let throttle = ObservedThrottle {
            event: ThrottleEvent {
                http_status: 429,
                retry_in,
            },
            at,
        };
        state.read_deferred(
            worker_id,
            job,
            1,
            Some(window([0, 0], [255, 255])),
            throttle,
            HandedBackRead {
                event: throttle.event,
                progress: RetryProgress {
                    next_attempt: NonZeroUsize::new(2).unwrap(),
                    counted_failures: 0,
                    elapsed: Duration::from_secs(1),
                },
            },
        );
    }

    #[test]
    fn a_rate_limited_read_waits_at_the_front_of_its_queue_until_its_retry_is_due() {
        let (w0, mut rx0) = dummy_worker(0);
        let (w1, mut rx1) = dummy_worker(1);
        let mut state = BrokerState::new(vec![w0, w1], 2, 2, SchedulingStrategy::GlobalMatrix);
        let (first, _first_rx) = make_request(100, 1, window([0, 0], [255, 255]));
        let (second, _second_rx) = make_request(100, 1, window([256, 0], [511, 255]));
        let second_status = second.status.clone();
        let (other, _other_rx) = make_request(200, 1, window([0, 0], [255, 255]));

        state.enqueue_request(first);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        assert_eq!(job.retry, RetryProgress::default());
        state.enqueue_request(second);
        let now = Instant::now();
        defer(&mut state, WorkerId(0), job, now, Duration::from_secs(5));

        let queue = &state.dataset_registry[&100].queue;
        assert_eq!(queue.len(), 2);
        assert_eq!(
            queue[0]
                .deferred
                .map(|deferred| deferred.progress.next_attempt.get()),
            Some(2),
            "the rate limited read retries first"
        );
        assert_eq!(
            state.next_retry_due(now),
            Some(now + Duration::from_secs(5))
        );

        // the dataset waits for the retry, other datasets go on
        state.enqueue_request(other);
        state.try_dispatch();
        let dispatched: Vec<u64> = [rx0.try_recv(), rx1.try_recv()]
            .into_iter()
            .flatten()
            .map(|command| read_job(command).dataset_hash)
            .collect();
        assert_eq!(dispatched, vec![200]);

        // the reads behind it hear of the rate limit
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(
            second_status.borrow().map(|throttle| throttle.at),
            Some(now),
            "the read waits behind a rate limited one"
        );
    }

    /// The time of a retry leaves the wakeups once it passed, also if no worker was free to
    /// start the read then: the read starts as soon as a worker is free.
    #[test]
    fn it_starts_a_due_retry_when_a_worker_is_free_after_its_wakeup_passed() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 1, 1, SchedulingStrategy::GlobalMatrix);
        let (retried, _retried_rx) = make_request(100, 1, window([0, 0], [255, 255]));
        let (other, _other_rx) = make_request(200, 1, window([0, 0], [255, 255]));

        state.enqueue_request(retried);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        defer(
            &mut state,
            WorkerId(0),
            job,
            Instant::now(),
            Duration::from_millis(200),
        );
        // the worker reads another dataset while the retry waits
        state.enqueue_request(other);
        state.try_dispatch();
        assert_eq!(read_job(rx0.try_recv().unwrap()).dataset_hash, 200);

        std::thread::sleep(Duration::from_millis(250));
        state.start_due_retries(Instant::now());
        assert!(rx0.try_recv().is_err(), "no worker is free");
        assert_eq!(
            state.next_retry_due(Instant::now()),
            None,
            "the wakeup passed"
        );

        state.release_worker(WorkerId(0), 200, 1, None, false);
        state.try_dispatch();

        let job = read_job(rx0.try_recv().unwrap());
        assert_eq!(job.dataset_hash, 100);
        assert_eq!(job.retry.next_attempt.get(), 2);
    }

    /// The time of a retry may pass while the broker serves something else, e.g. its stats or
    /// the queue hint, without a dispatch in between. It still wakes the broker then, which
    /// starts the read on the free worker.
    #[test]
    fn it_starts_a_retry_whose_time_passed_while_the_broker_did_something_else() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 1, 1, SchedulingStrategy::GlobalMatrix);
        let (retried, _retried_rx) = make_request(100, 1, window([0, 0], [255, 255]));

        state.enqueue_request(retried);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        defer(
            &mut state,
            WorkerId(0),
            job,
            Instant::now(),
            Duration::from_millis(50),
        );
        assert!(
            state.next_retry_due(Instant::now()).is_some(),
            "the broker waits for the retry"
        );

        // the broker serves another branch of its loop while the time passes
        std::thread::sleep(Duration::from_millis(100));

        let now = Instant::now();
        let due = state
            .next_retry_due(now)
            .expect("the passed time still wakes the broker");
        assert!(due <= now, "the broker wakes at once");
        state.start_due_retries(now);
        let job = read_job(rx0.try_recv().expect("the free worker starts the retry"));
        assert_eq!(job.dataset_hash, 100);
        assert_eq!(state.next_retry_due(Instant::now()), None);
    }

    #[test]
    fn a_due_retry_starts_with_its_progress() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 1, 1, SchedulingStrategy::GlobalMatrix);
        let (read, _read_rx) = make_request(100, 1, window([0, 0], [255, 255]));

        state.enqueue_request(read);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        let start = Instant::now();
        let at = start.checked_sub(Duration::from_secs(10)).unwrap();
        defer(&mut state, WorkerId(0), job, at, Duration::from_secs(1));
        assert!(
            state.next_retry_due(start).is_some_and(|due| due <= start),
            "the retry is due, so the broker wakes at once"
        );

        state.start_due_retries(start);

        let retry = read_job(rx0.try_recv().unwrap()).retry;
        assert_eq!(retry.next_attempt.get(), 2);
        assert!(retry.elapsed >= Duration::from_secs(1), "the wait counts");
    }

    /// A request of `dataset_hash` of the data source `domain`.
    fn make_domain_request(
        dataset_hash: u64,
        domain: RateLimitDomain,
    ) -> (Box<QueuedRequest>, oneshot::Receiver<ReadResult>) {
        let (mut req, rx) = make_request(dataset_hash, 1, window([0, 0], [255, 255]));
        req.domain = Some(domain);
        (req, rx)
    }

    #[test]
    fn it_pauses_the_other_datasets_of_a_rate_limited_domain() {
        let workers: Vec<_> = (0..3).map(dummy_worker).collect();
        let (workers, mut receivers): (Vec<_>, Vec<_>) = workers.into_iter().unzip();
        let mut state = BrokerState::new(workers, 2, 3, SchedulingStrategy::GlobalMatrix);
        let bucket = RateLimitDomain(7);
        let (first, _first_rx) = make_domain_request(100, bucket);
        let (same_bucket, _same_bucket_rx) = make_domain_request(200, bucket);
        let same_bucket_status = same_bucket.status.clone();
        let (other_bucket, _other_bucket_rx) = make_domain_request(300, RateLimitDomain(8));

        state.enqueue_request(first);
        state.try_dispatch();
        let (worker, job) = receivers
            .iter_mut()
            .enumerate()
            .find_map(|(id, rx)| {
                rx.try_recv()
                    .ok()
                    .map(|command| (WorkerId(id), read_job(command)))
            })
            .unwrap();
        assert_eq!(job.domain, Some(bucket));
        let now = Instant::now();
        defer(&mut state, worker, job, now, Duration::from_secs(5));
        state.enqueue_request(same_bucket);
        state.enqueue_request(other_bucket);

        state.try_dispatch();
        let dispatched: Vec<u64> = receivers
            .iter_mut()
            .filter_map(|rx| rx.try_recv().ok())
            .map(|command| read_job(command).dataset_hash)
            .collect();
        assert_eq!(dispatched, vec![300], "only the other data source goes on");
        assert_eq!(
            state.next_retry_due(now),
            Some(now + Duration::from_secs(5))
        );

        state.queue_hint_at = None;
        state.tell_queue_about_rate_limits(now);
        assert_eq!(
            same_bucket_status.borrow().map(|throttle| throttle.at),
            Some(now),
            "the other dataset of the bucket hears of its rate limit"
        );
    }

    #[test]
    fn it_resumes_a_domain_when_its_pause_ends() {
        let workers: Vec<_> = (0..2).map(dummy_worker).collect();
        let (workers, mut receivers): (Vec<_>, Vec<_>) = workers.into_iter().unzip();
        let mut state = BrokerState::new(workers, 2, 2, SchedulingStrategy::GlobalMatrix);
        let bucket = RateLimitDomain(7);
        let (first, _first_rx) = make_domain_request(100, bucket);
        let (same_bucket, _same_bucket_rx) = make_domain_request(200, bucket);

        state.enqueue_request(first);
        state.try_dispatch();
        let (worker, job) = receivers
            .iter_mut()
            .enumerate()
            .find_map(|(id, rx)| {
                rx.try_recv()
                    .ok()
                    .map(|command| (WorkerId(id), read_job(command)))
            })
            .unwrap();
        let start = Instant::now();
        let at = start.checked_sub(Duration::from_secs(10)).unwrap();
        defer(&mut state, worker, job, at, Duration::from_secs(1));
        state.enqueue_request(same_bucket);
        assert!(state.next_retry_due(start).is_some_and(|due| due <= start));
        assert!(state.domain_pauses.is_empty(), "the pause ended");

        state.start_due_retries(start);

        let mut dispatched: Vec<u64> = receivers
            .iter_mut()
            .filter_map(|rx| rx.try_recv().ok())
            .map(|command| read_job(command).dataset_hash)
            .collect();
        dispatched.sort_unstable();
        assert_eq!(dispatched, vec![100, 200]);
    }

    #[test]
    fn a_read_whose_callers_gave_up_is_not_retried() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 1, 1, SchedulingStrategy::GlobalMatrix);
        let (read, read_rx) = make_request(100, 1, window([0, 0], [255, 255]));

        state.enqueue_request(read);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        drop(read_rx);
        defer(
            &mut state,
            WorkerId(0),
            job,
            Instant::now(),
            Duration::from_secs(1),
        );

        assert!(state.dataset_registry.is_empty());
        assert_eq!(state.idle_workers, vec![WorkerId(0)]);
    }

    #[test]
    fn queued_reads_hear_of_the_rate_limit_when_all_running_reads_are_throttled() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (running, _running_rx) = make_request(100, 1, w);
        // another dataset, e.g. of another user
        let (queued, _queued_rx) = make_request(200, 1, w);
        let queued_status = queued.status.clone();

        state.enqueue_request(running);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        state.enqueue_request(queued);
        state.try_dispatch();

        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(*queued_status.borrow(), None, "not throttled yet");

        let earlier = Instant::now();
        let throttle = throttle_at(earlier + Duration::from_secs(1));
        state.worker_throttled(WorkerId(0), throttle);
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(*queued_status.borrow(), Some(throttle));

        // an older event, e.g. reported late, does not replace it
        state.worker_throttled(WorkerId(0), throttle_at(earlier));
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(*queued_status.borrow(), Some(throttle));

        state.release_worker(WorkerId(0), job.dataset_hash, 1, Some(w), false);
        assert_eq!(state.workers[0].throttled, None);
    }

    #[test]
    fn it_tells_a_read_that_arrives_between_visits_at_once() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (running, _running_rx) = make_request(100, 1, w);
        let (first, _first_rx) = make_request(200, 1, w);
        let (second, _second_rx) = make_request(300, 1, w);
        let second_status = second.status.clone();
        let second_hash = second.dataset_hash;

        state.enqueue_request(running);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        state.enqueue_request(first);
        let start = Instant::now();
        let throttle = throttle_at(start);
        state.worker_throttled(WorkerId(0), throttle);
        state.tell_queue_about_rate_limits(start);

        state.enqueue_request(second);
        state.try_dispatch();
        state.tell_new_reads_about_rate_limits(&[(second_hash, second_status.clone())], start);
        state.tell_queue_about_rate_limits(start + Duration::from_secs(1));
        assert_eq!(*second_status.borrow(), Some(throttle));

        // once the queue does not wait anymore, the next wait is told at once
        state.release_worker(WorkerId(0), job.dataset_hash, 1, Some(w), false);
        state.tell_queue_about_rate_limits(start + Duration::from_secs(1));
        assert_eq!(state.queue_hint_at, None);
        assert_eq!(state.queue_hint_deadline(), None);
    }

    #[test]
    fn it_makes_up_for_a_skipped_visit_once_the_hint_interval_ends() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (running, _running_rx) = make_request(100, 1, w);
        let (queued, _queued_rx) = make_request(200, 1, w);
        let queued_status = queued.status.clone();

        state.enqueue_request(running);
        state.try_dispatch();
        let _job = read_job(rx0.try_recv().unwrap());
        state.enqueue_request(queued);
        let start = Instant::now();
        let first = throttle_at(start);
        state.worker_throttled(WorkerId(0), first);
        state.tell_queue_about_rate_limits(start);
        assert_eq!(*queued_status.borrow(), Some(first));
        assert_eq!(state.queue_hint_deadline(), None, "nothing skipped yet");

        // a newer rate limit within the interval waits for the end of the interval
        let newer = throttle_at(start + Duration::from_secs(1));
        state.worker_throttled(WorkerId(0), newer);
        state.tell_queue_about_rate_limits(start + Duration::from_secs(1));
        assert_eq!(*queued_status.borrow(), Some(first));
        assert_eq!(
            state.queue_hint_deadline(),
            Some(start + QUEUE_HINT_INTERVAL)
        );

        // the broker visits the queue at the deadline, also without a new command
        state.tell_queue_about_rate_limits(start + QUEUE_HINT_INTERVAL);
        assert_eq!(*queued_status.borrow(), Some(newer));
        assert_eq!(state.queue_hint_deadline(), None);
    }

    #[test]
    fn queued_reads_hear_nothing_while_a_running_read_is_not_throttled() {
        let (w0, mut rx0) = dummy_worker(0);
        let (w1, mut rx1) = dummy_worker(1);
        let mut state = BrokerState::new(vec![w0, w1], 2, 2, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (a, _a_rx) = make_request(100, 1, w);
        let (b, _b_rx) = make_request(200, 1, w);
        let (queued, _queued_rx) = make_request(300, 1, w);
        let queued_status = queued.status.clone();

        state.enqueue_request(a);
        state.enqueue_request(b);
        state.try_dispatch();
        let _ = read_job(rx0.try_recv().unwrap());
        let _ = read_job(rx1.try_recv().unwrap());
        state.enqueue_request(queued);
        state.try_dispatch();

        let throttle = throttle_at(Instant::now());
        state.worker_throttled(WorkerId(0), throttle);
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(
            *queued_status.borrow(),
            None,
            "worker 1 may finish soon and start the queued read"
        );

        state.worker_throttled(WorkerId(1), throttle);
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(*queued_status.borrow(), Some(throttle));
    }

    #[test]
    fn queued_reads_hear_nothing_while_a_worker_is_free() {
        let (w0, mut rx0) = dummy_worker(0);
        let (w1, _rx1) = dummy_worker(1);
        // one read per dataset, so the second read of the dataset waits although worker 1 is free
        let mut state = BrokerState::new(vec![w0, w1], 1, 2, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (running, _running_rx) = make_request(100, 1, w);
        let (queued, _queued_rx) = make_request(100, 1, window([256, 0], [511, 255]));
        let queued_status = queued.status.clone();

        state.enqueue_request(running);
        state.try_dispatch();
        let _ = read_job(rx0.try_recv().unwrap());
        state.enqueue_request(queued);
        state.try_dispatch();
        assert_eq!(state.idle_workers, vec![WorkerId(1)]);

        state.worker_throttled(WorkerId(0), throttle_at(Instant::now()));
        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(*queued_status.borrow(), None);
    }

    #[test]
    fn round_robin_across_datasets() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);

        let wa = window([0, 0], [255, 255]);
        let wb = window([0, 0], [255, 255]);
        let (req_a, resp_a) = make_request(100, 1, wa);
        let (req_b, resp_b) = make_request(200, 1, wb);

        state.enqueue_request(req_a);
        state.enqueue_request(req_b);

        state.try_dispatch();
        let first = read_job(rx0.try_recv().unwrap()).dataset_hash;
        assert_eq!(state.global_active_count, 1);

        state.release_worker(
            WorkerId(0),
            first,
            1,
            Some(window([0, 0], [255, 255])),
            false,
        );
        state.try_dispatch();
        let second = read_job(rx0.try_recv().unwrap()).dataset_hash;

        assert_ne!(first, second);
        assert_eq!(state.global_active_count, 1);

        drop((resp_a, resp_b));
    }

    #[test]
    fn affinity_preference() {
        let (mut w0, mut rx0) = dummy_worker(0);
        w0.affinity = Some(make_affinity(100, 1, window([0, 0], [255, 255])));
        let (w1, _rx1) = dummy_worker(1);

        let mut state = BrokerState::new(vec![w0, w1], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req, _resp) = make_request(100, 1, w);

        state.enqueue_request(req);
        state.try_dispatch();

        let job = read_job(
            rx0.try_recv()
                .expect("worker 0 should have received the job (affinity match)"),
        );
        assert_eq!(job.dataset_hash, 100);
    }

    /// A read of `size` pixels at `[row, col]` of the level `factor` times coarser than the file.
    fn make_level_request(
        dataset_hash: u64,
        factor: usize,
        [row, col]: [isize; 2],
        size: usize,
    ) -> (Box<QueuedRequest>, oneshot::Receiver<ReadResult>) {
        let (mut req, rx) = make_request(
            dataset_hash,
            1,
            window(
                [row, col],
                [row + size as isize - 1, col + size as isize - 1],
            ),
        );
        if let GdalRequest::Read { level_factor, .. } = &mut req.request.0.request {
            *level_factor = std::num::NonZeroUsize::new(factor);
        }
        (req, rx)
    }

    #[test]
    fn it_gives_the_bounds_of_a_read_in_full_resolution_pixels() {
        // rows 64.., columns 128.. of the level 8 times coarser
        let (level, _r) = make_level_request(100, 8, [64, 128], 512);
        assert_eq!(
            level.request.0.full_resolution_read_bounds(),
            Some(window([512, 1024], [4607, 5119]))
        );

        // a resampled read takes its window from the full resolution
        let w = window([10, 20], [265, 275]);
        let (resampled, _r) = make_request(100, 1, w);
        assert_eq!(resampled.request.0.full_resolution_read_bounds(), Some(w));

        let (mut header, _r) = make_request(100, 1, w);
        header.request.0.request = GdalRequest::Header;
        assert_eq!(header.request.0.full_resolution_read_bounds(), None);
    }

    /// Windows of different levels are compared in full-resolution pixels: a coarser read of the
    /// same area is nearer than a full-resolution read with similar level coordinates elsewhere.
    #[test]
    fn affinity_compares_windows_of_different_levels_in_full_resolution_pixels() {
        let bounds = |req: Box<QueuedRequest>| {
            req.request
                .0
                .full_resolution_read_bounds()
                .expect("a read has bounds")
        };
        // full-resolution pixels 4096.. and 1024.., as the companions record them
        let (same_area, _r0) = make_level_request(100, 8, [512, 512], 512);
        let (elsewhere, _r1) = make_level_request(100, 1, [1024, 1024], 512);
        let (mut w0, mut rx0) = dummy_worker(0);
        let (mut w1, mut rx1) = dummy_worker(1);
        w0.affinity = Some(make_affinity(100, 1, bounds(elsewhere)));
        w1.affinity = Some(make_affinity(100, 1, bounds(same_area)));
        let mut state = BrokerState::new(vec![w0, w1], 2, 4, SchedulingStrategy::GlobalMatrix);

        // full-resolution pixels 4096.. again, at level coordinates equal to worker 0's read
        let (req, _r) = make_level_request(100, 4, [1024, 1024], 512);
        state.enqueue_request(req);
        state.try_dispatch();

        assert!(rx1.try_recv().is_ok(), "the worker that read the same area");
        assert!(rx0.try_recv().is_err());
    }

    #[test]
    fn it_counts_dispatch_affinity() {
        let (mut w0, _rx0) = dummy_worker(0);
        w0.affinity = Some(make_affinity(100, 1, window([0, 0], [255, 255])));
        let (mut w1, _rx1) = dummy_worker(1);
        w1.affinity = Some(make_affinity(300, 1, window([0, 0], [255, 255])));
        let (w2, _rx2) = dummy_worker(2);

        let mut state = BrokerState::new(vec![w0, w1, w2], 4, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req_hit, _r1) = make_request(100, 1, w);
        let (req_fresh, _r2) = make_request(200, 1, w);
        let (req_evict, _r3) = make_request(400, 1, w);
        let (req_cancelled, r4) = make_request(500, 1, w);
        drop(r4);

        state.enqueue_request(req_hit);
        state.enqueue_request(req_fresh);
        state.enqueue_request(req_evict);
        state.enqueue_request(req_cancelled);
        state.try_dispatch();

        assert_eq!(state.stats.dispatched, 3);
        assert_eq!(state.stats.affinity_hits, 1);
        assert_eq!(state.stats.fresh, 1);
        assert_eq!(state.stats.evictions, 1);
        assert_eq!(state.stats.cancelled_dropped, 1);
    }

    fn affinity_idle_for(dataset_hash: u64, idle_secs: u64) -> WorkerAffinity {
        let mut aff = make_affinity(dataset_hash, 1, window([0, 0], [255, 255]));
        aff.timestamp = Instant::now()
            .checked_sub(Duration::from_secs(idle_secs))
            .unwrap();
        aff
    }

    #[test]
    fn it_evicts_least_recently_used_worker() {
        let (mut w0, mut rx0) = dummy_worker(0);
        w0.affinity = Some(affinity_idle_for(100, 300));
        let (mut w1, _rx1) = dummy_worker(1);
        w1.affinity = Some(affinity_idle_for(200, 60));
        let (mut w2, _rx2) = dummy_worker(2);
        w2.affinity = Some(affinity_idle_for(300, 1));

        let mut state = BrokerState::new(vec![w0, w1, w2], 4, 4, SchedulingStrategy::GlobalMatrix);
        // most recently released worker first, as `swap_remove` tends to leave it
        state.idle_workers = [2, 1, 0].map(WorkerId).to_vec();

        let (req, _resp) = make_request(400, 1, window([0, 0], [255, 255]));
        state.enqueue_request(req);
        state.try_dispatch();

        let job = read_job(
            rx0.try_recv()
                .expect("the longest idle worker should be evicted"),
        );
        assert_eq!(job.dataset_hash, 400);
        assert_eq!(state.stats.evictions, 1);
    }

    #[test]
    fn it_prefers_open_dataset_however_long_idle() {
        let (mut w0, mut rx0) = dummy_worker(0);
        w0.affinity = Some(affinity_idle_for(100, 3600));
        let (w1, _rx1) = dummy_worker(1);

        let mut state = BrokerState::new(vec![w0, w1], 4, 4, SchedulingStrategy::GlobalMatrix);

        let (req, _resp) = make_request(100, 1, window([0, 0], [255, 255]));
        state.enqueue_request(req);
        state.try_dispatch();

        rx0.try_recv()
            .expect("the worker with the open dataset should be reused");
        assert_eq!(state.stats.affinity_hits, 1);
    }

    /// A failed open leaves the worker with no dataset, so it must not count as a holder.
    #[test]
    fn release_after_failed_read_holds_nothing() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 2, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req, _resp_rx) = make_request(100, 1, w);

        state.enqueue_request(req);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        state.release_worker(WorkerId(0), job.dataset_hash, 1, Some(w), true);

        assert!(state.workers[0].affinity.is_none());
        assert!(state.dataset_holders.is_empty());
    }

    #[test]
    fn it_evicts_a_duplicate_before_the_only_copy() {
        let (mut w0, _rx0) = dummy_worker(0);
        w0.affinity = Some(affinity_idle_for(100, 600));
        let (mut w1, mut rx1) = dummy_worker(1);
        w1.affinity = Some(affinity_idle_for(200, 1));
        let (mut w2, _rx2) = dummy_worker(2);
        w2.affinity = Some(affinity_idle_for(200, 1));

        let mut state = BrokerState::new(vec![w0, w1, w2], 4, 4, SchedulingStrategy::GlobalMatrix);

        let (req, _resp) = make_request(400, 1, window([0, 0], [255, 255]));
        state.enqueue_request(req);
        state.try_dispatch();

        rx1.try_recv()
            .expect("a worker holding a copy of dataset 200 should be evicted");
        assert_eq!(state.dataset_holders.get(&100), Some(&1));
    }

    #[test]
    fn it_prefers_fresh_worker_over_eviction() {
        let (mut w0, _rx0) = dummy_worker(0);
        w0.affinity = Some(affinity_idle_for(100, 3600));
        let (w1, mut rx1) = dummy_worker(1);

        let mut state = BrokerState::new(vec![w0, w1], 4, 4, SchedulingStrategy::GlobalMatrix);

        let (req, _resp) = make_request(400, 1, window([0, 0], [255, 255]));
        state.enqueue_request(req);
        state.try_dispatch();

        rx1.try_recv().expect("the fresh worker should be used");
        assert_eq!(state.stats.fresh, 1);
    }

    // --- Leader/follower dedup test ---

    fn empty_read_result() -> ReadResult {
        ReadResult {
            result: Ok(Ok(IpcChannelResult::Raster(GdalIpcBytePayload {
                dimensions: window([0, 0], [7, 7]),
                properties: GdalIpcRasterProperties {
                    offset: None,
                    scale: None,
                    description: None,
                    properties_map: vec![],
                },
                data_variant: GdalDataGridByteVariant::Empty,
            }))),
            companion_span: None,
        }
    }

    /// A pool whose broker forwards every queued read to the returned receiver without answering.
    fn pool_with_holding_broker() -> (
        Arc<GdalProcessPool>,
        mpsc::UnboundedReceiver<Box<QueuedRequest>>,
    ) {
        let (broker_tx, mut broker_rx) = mpsc::channel::<BrokerCommand>(64);
        let (held_tx, held_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(cmd) = broker_rx.recv().await {
                if let BrokerCommand::Read(req) = cmd {
                    let _ = held_tx.send(req);
                }
            }
        });
        let pool = Arc::new(GdalProcessPool {
            broker_tx,
            in_flight_tiles: DashMap::default(),
            header_cache: HeaderCache::default(),
            counters: PoolCounters::default(),
        });
        (pool, held_rx)
    }

    #[tokio::test]
    async fn it_cancels_queued_read_when_all_callers_drop() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let (msg, _) = make_request(42, 1, window([0, 0], [255, 255]));

        let caller = tokio::spawn(async move { dispatcher.read_data::<u8>(msg.request).await });
        let mut queued = held.recv().await.unwrap();
        assert!(!queued.respond_to.is_closed());

        caller.abort();
        tokio::time::timeout(Duration::from_secs(1), queued.respond_to.closed())
            .await
            .expect("the leader should abandon the read once its only caller is gone");
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn it_keeps_read_alive_while_a_follower_waits() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool);
        let w = window([0, 0], [255, 255]);
        let (msg_a, _) = make_request(42, 1, w);
        let (msg_b, _) = make_request(42, 1, w);

        let d1 = dispatcher.clone();
        let leader = tokio::spawn(async move { d1.read_data::<u8>(msg_a.request).await });
        let queued = held.recv().await.unwrap();
        let follower = tokio::spawn(async move { dispatcher.read_data::<u8>(msg_b.request).await });
        tokio::task::yield_now().await;

        leader.abort();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!queued.respond_to.is_closed(), "the follower still waits");

        let _ = queued.respond_to.send(empty_read_result());
        assert!(follower.await.unwrap().is_ok());
    }

    /// A call of a [`ReadStatusListener`]: the read, the throttle and `first` of
    /// `read_throttled`, `None` for `throttled_read_ended`, and the name of the method.
    type ListenerCall = (ReadId, Option<(ObservedThrottle, bool)>, &'static str);

    /// Records the calls of a [`ReadStatusListener`].
    #[derive(Default)]
    struct RecordingListener(Mutex<Vec<ListenerCall>>);

    impl ReadStatusListener for RecordingListener {
        fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, first: bool) {
            self.0
                .lock()
                .unwrap()
                .push((read, Some((throttle, first)), "throttled"));
        }

        fn throttled_read_ended(&self, read: ReadId) {
            self.0.lock().unwrap().push((read, None, "ended"));
        }
    }

    impl RecordingListener {
        /// The calls without their read.
        fn calls(&self) -> Vec<(Option<(ObservedThrottle, bool)>, &'static str)> {
            self.0
                .lock()
                .unwrap()
                .iter()
                .map(|(_, call, name)| (*call, *name))
                .collect()
        }

        /// The reads of the calls, each once.
        fn reads(&self) -> Vec<ReadId> {
            let mut reads: Vec<ReadId> = Vec::new();
            for (read, _, _) in self.0.lock().unwrap().iter() {
                if !reads.contains(read) {
                    reads.push(*read);
                }
            }
            reads
        }
    }

    fn throttle_event(retry_in_ms: u64) -> ThrottleEvent {
        ThrottleEvent {
            http_status: 429,
            retry_in: Duration::from_millis(retry_in_ms),
        }
    }

    #[tokio::test]
    async fn it_reports_rate_limits_to_the_leader_and_late_followers() {
        let (pool, mut held) = pool_with_holding_broker();
        let leader_listener = Arc::new(RecordingListener::default());
        let follower_listener = Arc::new(RecordingListener::default());
        let w = window([0, 0], [255, 255]);
        let (msg_a, _) = make_request(42, 1, w);
        let (msg_b, _) = make_request(42, 1, w);

        let leader_dispatcher = GdalPoolDispatcher::new(pool.clone())
            .with_read_status_listener(leader_listener.clone());
        let leader =
            tokio::spawn(async move { leader_dispatcher.read_data::<u8>(msg_a.request).await });
        let queued = held.recv().await.unwrap();

        let first = ObservedThrottle::now(throttle_event(500));
        queued.status.send_replace(Some(first));
        tokio::time::sleep(Duration::from_millis(20)).await;

        // joins the read after its first event, which it reports with its original time
        let follower_dispatcher =
            GdalPoolDispatcher::new(pool).with_read_status_listener(follower_listener.clone());
        let follower =
            tokio::spawn(async move { follower_dispatcher.read_data::<u8>(msg_b.request).await });
        tokio::time::sleep(Duration::from_millis(20)).await;

        let second = ObservedThrottle::now(throttle_event(1000));
        queued.status.send_replace(Some(second));
        tokio::time::sleep(Duration::from_millis(20)).await;

        let _ = queued.respond_to.send(empty_read_result());
        drop(queued.status);
        assert!(leader.await.unwrap().is_ok());
        assert!(follower.await.unwrap().is_ok());

        assert_eq!(
            leader_listener.calls(),
            vec![
                (Some((first, true)), "throttled"),
                (Some((second, false)), "throttled"),
                (None, "ended"),
            ]
        );
        assert_eq!(
            follower_listener.calls(),
            vec![
                (Some((first, true)), "throttled"),
                (Some((second, false)), "throttled"),
                (None, "ended"),
            ]
        );
        assert_eq!(leader_listener.reads().len(), 1);
        assert_eq!(
            leader_listener.reads(),
            follower_listener.reads(),
            "the follower reports the read of the leader"
        );
    }

    #[tokio::test]
    async fn it_reports_nothing_for_reads_without_rate_limits() {
        let (pool, mut held) = pool_with_holding_broker();
        let listener = Arc::new(RecordingListener::default());
        let (msg, _) = make_request(42, 1, window([0, 0], [255, 255]));

        let dispatcher = GdalPoolDispatcher::new(pool).with_read_status_listener(listener.clone());
        let read = tokio::spawn(async move { dispatcher.read_data::<u8>(msg.request).await });
        let queued = held.recv().await.unwrap();
        let _ = queued.respond_to.send(empty_read_result());

        assert!(read.await.unwrap().is_ok());
        assert!(listener.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn it_ends_the_report_of_a_rate_limited_read_when_the_caller_stops_waiting() {
        let (pool, mut held) = pool_with_holding_broker();
        let listener = Arc::new(RecordingListener::default());
        let (msg, _) = make_request(42, 1, window([0, 0], [255, 255]));

        let dispatcher = GdalPoolDispatcher::new(pool).with_read_status_listener(listener.clone());
        let read = tokio::spawn(async move { dispatcher.read_data::<u8>(msg.request).await });
        let queued = held.recv().await.unwrap();
        let throttle = ObservedThrottle::now(throttle_event(500));
        queued.status.send_replace(Some(throttle));
        tokio::time::sleep(Duration::from_millis(20)).await;

        read.abort();
        let _ = read.await;

        assert_eq!(
            listener.calls(),
            vec![(Some((throttle, true)), "throttled"), (None, "ended")]
        );
    }

    #[test]
    fn it_hands_throttle_events_over_before_the_result() {
        let (sender, receiver) = ipc_channel::ipc::channel::<WorkerResponse>().unwrap();
        sender
            .send(WorkerResponse::Throttled(throttle_event(500)))
            .unwrap();
        sender
            .send(WorkerResponse::Throttled(throttle_event(1000)))
            .unwrap();
        sender.send(WorkerResponse::CachesCleared).unwrap();

        let mut events = Vec::new();
        let response =
            GdalProcessPool::recv_skipping_throttled(&receiver, |event| events.push(event))
                .unwrap();

        assert!(matches!(response, WorkerResponse::CachesCleared));
        assert_eq!(events, vec![throttle_event(500), throttle_event(1000)]);
    }

    #[test]
    fn it_purges_cancelled_requests_before_dispatch() {
        let (w0, mut rx0) = dummy_worker(0);
        let mut state = BrokerState::new(vec![w0], 4, 4, SchedulingStrategy::GlobalMatrix);
        let w = window([0, 0], [255, 255]);
        let (req, resp) = make_request(100, 1, w);

        state.enqueue_request(req);
        drop(resp);
        state.try_dispatch();

        assert!(rx0.try_recv().is_err(), "no job for a cancelled request");
        assert_eq!(state.stats.cancelled_dropped, 1);
        assert_eq!(state.global_active_count, 0);
        assert!(
            state.dataset_registry.is_empty(),
            "no slot kept for a dataset with no reads"
        );
    }

    /// Callers can cancel between the scan (`peek_first_valid`) and the dispatch, so taking the
    /// request must not assume that one is left.
    #[test]
    fn it_pops_only_requests_with_waiting_callers() {
        let w = window([0, 0], [255, 255]);
        let mut slot = DatasetSlot {
            active_count: 0,
            queue: VecDeque::new(),
            domain: None,
        };
        let (cancelled_a, resp_a) = make_request(100, 1, w);
        let (cancelled_b, resp_b) = make_request(100, 1, w);
        slot.queue.push_back(*cancelled_a);
        slot.queue.push_back(*cancelled_b);
        drop((resp_a, resp_b));

        let mut dropped = 0;
        assert!(slot.pop_next_valid(&mut dropped).is_none());
        assert_eq!(dropped, 2);

        let (cancelled, resp_cancelled) = make_request(100, 1, w);
        let (waiting, _resp_waiting) = make_request(100, 2, w);
        slot.queue.push_back(*cancelled);
        slot.queue.push_back(*waiting);
        drop(resp_cancelled);

        let req = slot
            .pop_next_valid(&mut dropped)
            .expect("the request with a waiting caller");
        assert_eq!(req.request.0.dataset_params.rasterband_channel, 2);
        assert_eq!(dropped, 3);
    }

    fn s3_read_options(identity: &str) -> Vec<(String, String)> {
        [
            ("AWS_S3_ENDPOINT", "https://s3.example"),
            ("AWS_ACCESS_KEY_ID", identity),
            ("AWS_SECRET_ACCESS_KEY", identity),
            ("AWS_SESSION_TOKEN", identity),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
    }

    #[test]
    fn only_opt_in_s3_read_identities_omit_credentials() {
        use crate::source::gdal_read::file_id;

        let w = window([0, 0], [255, 255]);
        let mut a = make_request(42, 1, w).0.request;
        a.0.dataset_params.file_path = "s3://bucket/data.tif".into();
        a.0.dataset_params.gdal_config_options = Some(s3_read_options("first"));
        let mut b = a.clone();
        b.0.dataset_params.gdal_config_options = Some(s3_read_options("second"));

        assert!(!same_read(&a, &b));
        a.0.dataset_params.share_s3_reads(uuid::Uuid::from_u128(42));
        b.0.dataset_params.share_s3_reads(uuid::Uuid::from_u128(42));
        assert!(same_read(&a, &b));
        let key = file_id(&a.0.dataset_params);
        assert_eq!(key, file_id(&b.0.dataset_params));
        assert!(!key.contains("first"));
        assert!(!key.contains("AWS_SECRET_ACCESS_KEY"));

        b.0.dataset_params.gdal_config_options.as_mut().unwrap()[0].1 =
            "https://other.example".to_owned();
        assert!(!same_read(&a, &b));
        assert_ne!(key, file_id(&b.0.dataset_params));

        b.0.dataset_params = a.0.dataset_params.clone();
        b.0.dataset_params.share_s3_reads(uuid::Uuid::from_u128(43));
        assert!(!same_read(&a, &b));
        assert_ne!(key, file_id(&b.0.dataset_params));
    }

    /// A read of `s3://bucket/data.tif`, signed with the credentials `identity`, that is shared
    /// within `scope`, e.g. the upstream account of the credentials.
    fn scoped_s3_request(identity: &str, scope: u128) -> IpcChannelMessage {
        let mut request = make_request(42, 1, window([0, 0], [255, 255])).0.request;
        let params = &mut request.0.dataset_params;
        params.file_path = "s3://bucket/data.tif".into();
        params.gdal_config_options = Some(s3_read_options(identity));
        params.share_s3_reads(uuid::Uuid::from_u128(scope));
        request
    }

    fn routing_hash(request: &IpcChannelMessage) -> u64 {
        let mut hasher = rustc_hash::FxHasher::default();
        request.0.dataset_params.partial_hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn it_shares_s3_reads_within_a_scope_only() {
        use crate::source::gdal_read::file_id;

        let account_a = scoped_s3_request("a", 1);
        let account_a_renewed = scoped_s3_request("a-renewed", 1);
        let account_b = scoped_s3_request("b", 2);

        // renewed credentials of the same scope keep the identity
        assert!(same_read(&account_a, &account_a_renewed));
        assert_eq!(
            file_id(&account_a.0.dataset_params),
            file_id(&account_a_renewed.0.dataset_params)
        );
        assert_eq!(routing_hash(&account_a), routing_hash(&account_a_renewed));
        assert_eq!(tile_key(&account_a), tile_key(&account_a_renewed));

        // another scope reads the same file on its own
        assert!(!same_read(&account_a, &account_b));
        assert_ne!(
            file_id(&account_a.0.dataset_params),
            file_id(&account_b.0.dataset_params)
        );
        assert_ne!(routing_hash(&account_a), routing_hash(&account_b));
        assert_ne!(tile_key(&account_a), tile_key(&account_b));
    }

    #[test]
    fn it_ignores_an_s3_read_scope_in_deserialized_parameters() {
        use crate::source::gdal_read::file_id;

        let victim = scoped_s3_request("victim", 1);
        let scope = uuid::Uuid::from_u128(1).to_string();
        let deserialize = |forge: &dyn Fn(&mut serde_json::Value)| {
            let mut request = scoped_s3_request("attacker", 1);
            request.0.dataset_params.s3_read_scope = S3ReadScope::default();
            let unscoped = request.clone();
            let mut json = serde_json::to_value(&request.0.dataset_params).unwrap();
            assert!(
                json.get("s3ReadScope").is_none(),
                "the scope is not serialized"
            );
            forge(&mut json);
            request.0.dataset_params = serde_json::from_value(json).unwrap();
            (unscoped, request)
        };

        // the scope as a field or under the key of the former config option marker
        let field = |json: &mut serde_json::Value| {
            for key in ["s3ReadScope", "shareS3Reads", "s3_read_scope"] {
                json[key] = serde_json::json!(scope);
            }
        };
        let marker = |json: &mut serde_json::Value| {
            json["gdalConfigOptions"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!(["GEOENGINE_SHARE_S3_READS", scope]));
        };

        let (unscoped, forged) = deserialize(&field);
        assert_eq!(forged.0.dataset_params.s3_read_scope(), None);
        assert_eq!(forged.0.dataset_params, unscoped.0.dataset_params);
        assert!(same_read(&forged, &unscoped));
        assert_eq!(
            file_id(&forged.0.dataset_params),
            file_id(&unscoped.0.dataset_params)
        );
        assert_eq!(tile_key(&forged), tile_key(&unscoped));

        for forge in [
            &field as &dyn Fn(&mut serde_json::Value),
            &marker,
            &|json| {
                field(json);
                marker(json);
            },
        ] {
            let (_, forged) = deserialize(forge);
            let params = &forged.0.dataset_params;
            assert_eq!(params.s3_read_scope(), None);
            // identified by its own credentials, so it neither joins nor reads the cache of the scope
            assert!(file_id(params).contains("attacker"));
            assert!(!same_read(&forged, &victim));
            assert_ne!(file_id(params), file_id(&victim.0.dataset_params));
            assert_ne!(routing_hash(&forged), routing_hash(&victim));
            assert_ne!(tile_key(&forged), tile_key(&victim));
            assert_ne!(
                params.rate_limit_domain(),
                victim.0.dataset_params.rate_limit_domain()
            );
        }
    }

    #[tokio::test]
    async fn it_does_not_join_the_in_flight_s3_read_of_another_scope() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let broker = async {
            let first = held.recv().await.unwrap();
            let second = held.recv().await.unwrap();
            assert_ne!(
                first.dataset_hash, second.dataset_hash,
                "each scope has its own queue"
            );
            assert_ne!(first.domain, second.domain);
            for read in [first, second] {
                read.respond_to.send(empty_read_result()).ok().unwrap();
            }
        };

        let (a, b, a_renewed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                dispatcher.read_data::<u8>(scoped_s3_request("a", 1)),
                dispatcher.read_data::<u8>(scoped_s3_request("b", 2)),
                dispatcher.read_data::<u8>(scoped_s3_request("a-renewed", 1)),
                broker,
            )
        })
        .await
        .unwrap();

        assert!(a.is_ok() && b.is_ok() && a_renewed.is_ok());
        assert_eq!(
            pool.request_stats(),
            PoolRequestStats {
                reads: 2,
                reads_joined: 1,
                ..Default::default()
            },
            "only the renewed credentials of the first scope join its read"
        );
    }

    #[test]
    fn it_does_not_tell_a_read_of_another_scope_about_a_rate_limit_of_the_same_file() {
        let queued = |identity, scope| {
            let request = scoped_s3_request(identity, scope);
            let (respond_to, response) = oneshot::channel();
            let queued = Box::new(QueuedRequest {
                dataset_hash: routing_hash(&request),
                domain: request.0.dataset_params.rate_limit_domain(),
                request,
                respond_to,
                status: Arc::default(),
                deferred: None,
            });
            (queued, response)
        };
        let (w0, mut rx0) = dummy_worker(0);
        let (w1, mut rx1) = dummy_worker(1);
        let mut state = BrokerState::new(vec![w0, w1], 2, 2, SchedulingStrategy::GlobalMatrix);
        let (account_a, _a_rx) = queued("a", 1);
        let (account_a_again, _a_again_rx) = queued("a", 1);
        let a_again_status = account_a_again.status.clone();
        let (account_b, _b_rx) = queued("b", 2);
        let b_status = account_b.status.clone();
        let b_hash = account_b.dataset_hash;

        state.enqueue_request(account_a);
        state.try_dispatch();
        let job = read_job(rx0.try_recv().unwrap());
        state.enqueue_request(account_a_again);
        let now = Instant::now();
        defer(&mut state, WorkerId(0), job, now, Duration::from_secs(5));

        // the other account reads the same file on a free worker
        state.enqueue_request(account_b);
        state.try_dispatch();
        let dispatched: Vec<u64> = [rx0.try_recv(), rx1.try_recv()]
            .into_iter()
            .flatten()
            .map(|command| read_job(command).dataset_hash)
            .collect();
        assert_eq!(dispatched, vec![b_hash]);

        state.tell_queue_about_rate_limits(Instant::now());
        assert_eq!(
            a_again_status.borrow().map(|throttle| throttle.at),
            Some(now),
            "a read of the same account waits behind the rate limited one"
        );
        assert_eq!(*b_status.borrow(), None, "the other account is not told");
    }

    #[test]
    fn it_pauses_the_s3_reads_of_an_account_together_whichever_credentials_they_carry() {
        // a read of `file` with the credentials `identity`, shared within `scope` if any
        let request = |file: &str, identity: &str, scope: Option<u128>| {
            let mut request = make_request(42, 1, window([0, 0], [255, 255])).0.request;
            let params = &mut request.0.dataset_params;
            params.file_path = format!("s3://bucket/{file}").into();
            params.gdal_config_options = Some(s3_read_options(identity));
            if let Some(scope) = scope {
                params.share_s3_reads(uuid::Uuid::from_u128(scope));
            }
            request
        };
        let domain = |request: &IpcChannelMessage| request.0.dataset_params.rate_limit_domain();

        let grant_1 = request("x.tif", "grant-1", Some(1));
        let grant_2 = request("y.tif", "grant-2", Some(1));
        assert_eq!(domain(&grant_1), domain(&grant_2));
        for other in [
            request("y.tif", "grant-1", Some(2)),
            request("y.tif", "grant-1", None),
            request("y.tif", "grant-2", None),
        ] {
            assert_ne!(domain(&grant_1), domain(&other));
            assert_ne!(domain(&grant_2), domain(&other));
        }
        // reads without a scope keep their domain per credentials
        assert_ne!(
            domain(&request("x.tif", "grant-1", None)),
            domain(&request("y.tif", "grant-2", None))
        );
        assert_eq!(
            domain(&request("x.tif", "grant-1", None)),
            domain(&request("y.tif", "grant-1", None))
        );

        let queued = |request: IpcChannelMessage| {
            let (respond_to, response) = oneshot::channel();
            let queued = Box::new(QueuedRequest {
                dataset_hash: routing_hash(&request),
                domain: domain(&request),
                request,
                respond_to,
                status: Arc::default(),
                deferred: None,
            });
            (queued, response)
        };
        let workers: Vec<_> = (0..4).map(dummy_worker).collect();
        let (workers, mut receivers): (Vec<_>, Vec<_>) = workers.into_iter().unzip();
        let mut state = BrokerState::new(workers, 2, 4, SchedulingStrategy::GlobalMatrix);
        let (first, _first_rx) = queued(grant_1);
        let (renewed, _renewed_rx) = queued(grant_2);
        let (other_account, _other_account_rx) = queued(request("y.tif", "grant-1", Some(2)));
        let other_account_hash = other_account.dataset_hash;
        let (unscoped, _unscoped_rx) = queued(request("y.tif", "grant-2", None));
        let unscoped_hash = unscoped.dataset_hash;

        state.enqueue_request(first);
        state.try_dispatch();
        let (worker, job) = receivers
            .iter_mut()
            .enumerate()
            .find_map(|(id, rx)| {
                rx.try_recv()
                    .ok()
                    .map(|command| (WorkerId(id), read_job(command)))
            })
            .unwrap();
        defer(
            &mut state,
            worker,
            job,
            Instant::now(),
            Duration::from_secs(5),
        );
        state.enqueue_request(renewed);
        state.enqueue_request(other_account);
        state.enqueue_request(unscoped);

        state.try_dispatch();
        let mut dispatched: Vec<u64> = receivers
            .iter_mut()
            .filter_map(|rx| rx.try_recv().ok())
            .map(|command| read_job(command).dataset_hash)
            .collect();
        dispatched.sort_unstable();
        let mut expected = vec![other_account_hash, unscoped_hash];
        expected.sort_unstable();
        assert_eq!(
            dispatched, expected,
            "the other file of the account waits under its renewed credentials, other accounts go on"
        );
    }

    #[tokio::test]
    async fn shared_s3_reads_use_the_first_callers_credentials() {
        check_shared_s3_read(false).await;
    }

    #[tokio::test]
    async fn follower_reads_with_its_own_s3_credentials_after_leader_failure() {
        check_shared_s3_read(true).await;
    }

    async fn check_shared_s3_read(leader_fails: bool) {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let make_s3_request = |identity| {
            let (mut message, _) = make_request(42, 1, window([0, 0], [255, 255]));
            let params = &mut message.request.0.dataset_params;
            params.file_path = "s3://bucket/data.tif".into();
            params.gdal_config_options = Some(s3_read_options(identity));
            params.share_s3_reads(uuid::Uuid::from_u128(42));
            message.request
        };
        let request_a = make_s3_request("leader");
        let request_b = make_s3_request("follower");
        let broker = async {
            let first = held.recv().await.unwrap();
            assert_eq!(
                first
                    .request
                    .0
                    .dataset_params
                    .gdal_config_options_for_request(),
                Some(s3_read_options("leader"))
            );
            let mut first_result = empty_read_result();
            if leader_fails {
                first_result.result = Err(GdalProcessPoolError::WorkerPanic);
            }
            first.respond_to.send(first_result).ok().unwrap();
            if leader_fails {
                let retry = held.recv().await.unwrap();
                assert_eq!(
                    retry
                        .request
                        .0
                        .dataset_params
                        .gdal_config_options_for_request(),
                    Some(s3_read_options("follower"))
                );
                retry.respond_to.send(empty_read_result()).ok().unwrap();
            }
        };

        let (r1, r2, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                dispatcher.read_data::<u8>(request_a),
                dispatcher.read_data::<u8>(request_b),
                broker,
            )
        })
        .await
        .unwrap();

        assert_eq!(r1.is_err(), leader_fails);
        assert!(r2.is_ok());
        assert_eq!(
            pool.request_stats(),
            PoolRequestStats {
                reads: 1 + u64::from(leader_fails),
                reads_joined: 1,
                ..Default::default()
            }
        );
    }

    /// Reads `s3://bucket/data.tif` in the scope 1 with the credentials `identity`, see
    /// [`scoped_s3_request`].
    fn spawn_scoped_read(
        dispatcher: &GdalPoolDispatcher,
        identity: &'static str,
    ) -> tokio::task::JoinHandle<Result<GdalIpcPayload<u8>, GdalProcessPoolError>> {
        let dispatcher = dispatcher.clone();
        tokio::spawn(async move {
            dispatcher
                .read_data::<u8>(scoped_s3_request(identity, 1))
                .await
        })
    }

    async fn next_read(
        held: &mut mpsc::UnboundedReceiver<Box<QueuedRequest>>,
    ) -> Box<QueuedRequest> {
        tokio::time::timeout(Duration::from_secs(5), held.recv())
            .await
            .expect("a read should reach the broker")
            .expect("the broker forwards reads")
    }

    async fn wait_until_joined(pool: &GdalProcessPool, reads_joined: u64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while pool.request_stats().reads_joined < reads_joined {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the callers should join the read in flight");
    }

    /// The credentials that the worker signs `read` with.
    fn credentials_of(read: &QueuedRequest) -> Option<Vec<(String, String)>> {
        read.request
            .0
            .dataset_params
            .gdal_config_options_for_request()
    }

    fn failed_read_result() -> ReadResult {
        ReadResult {
            result: Err(GdalProcessPoolError::WorkerPanic),
            companion_span: None,
        }
    }

    fn reads(reads: u64, reads_joined: u64) -> PoolRequestStats {
        PoolRequestStats {
            reads,
            reads_joined,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn it_shares_one_s3_read_among_callers_of_a_scope_with_mixed_credentials() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let mut callers = vec![spawn_scoped_read(&dispatcher, "a")];
        let read = next_read(&mut held).await;
        for identity in ["a", "b", "b", "c"] {
            callers.push(spawn_scoped_read(&dispatcher, identity));
        }
        wait_until_joined(&pool, 4).await;

        assert_eq!(credentials_of(&read), Some(s3_read_options("a")));
        read.respond_to.send(empty_read_result()).ok().unwrap();
        for caller in callers {
            assert!(caller.await.unwrap().is_ok());
        }
        assert_eq!(pool.request_stats(), reads(1, 4));
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn it_retries_with_each_callers_own_credentials_and_does_not_retry_twice() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let expired = spawn_scoped_read(&dispatcher, "expired");
        let read = next_read(&mut held).await;
        let b = spawn_scoped_read(&dispatcher, "b");
        let c = spawn_scoped_read(&dispatcher, "c");
        wait_until_joined(&pool, 2).await;
        read.respond_to.send(failed_read_result()).ok().unwrap();

        let mut retries = [next_read(&mut held).await, next_read(&mut held).await];
        retries.sort_by_key(|retry| credentials_of(retry));
        let [retry_b, retry_c] = retries;
        assert_eq!(credentials_of(&retry_b), Some(s3_read_options("b")));
        assert_eq!(credentials_of(&retry_c), Some(s3_read_options("c")));
        retry_b.respond_to.send(failed_read_result()).ok().unwrap();
        retry_c.respond_to.send(empty_read_result()).ok().unwrap();

        assert!(expired.await.unwrap().is_err());
        assert!(b.await.unwrap().is_err(), "b retries only once");
        assert!(c.await.unwrap().is_ok());
        assert_eq!(pool.request_stats(), reads(3, 2));
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn it_resumes_followers_with_their_own_credentials_after_the_leaders_caller_cancels() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let leader = spawn_scoped_read(&dispatcher, "expired");
        let read = next_read(&mut held).await;
        let followers = [
            spawn_scoped_read(&dispatcher, "renewed"),
            spawn_scoped_read(&dispatcher, "renewed"),
        ];
        wait_until_joined(&pool, 2).await;

        leader.abort();
        assert!(leader.await.unwrap_err().is_cancelled());
        assert!(!read.respond_to.is_closed(), "the followers still wait");
        read.respond_to.send(failed_read_result()).ok().unwrap();

        let retry = next_read(&mut held).await;
        assert_eq!(credentials_of(&retry), Some(s3_read_options("renewed")));
        wait_until_joined(&pool, 3).await;
        retry.respond_to.send(empty_read_result()).ok().unwrap();
        for follower in followers {
            assert!(follower.await.unwrap().is_ok());
        }
        assert_eq!(pool.request_stats(), reads(2, 3));
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn a_follower_that_cancels_neither_retries_nor_affects_the_shared_read() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let leader = spawn_scoped_read(&dispatcher, "expired");
        let read = next_read(&mut held).await;
        let follower = spawn_scoped_read(&dispatcher, "renewed");
        wait_until_joined(&pool, 1).await;

        follower.abort();
        assert!(follower.await.unwrap_err().is_cancelled());
        assert!(
            !read.respond_to.is_closed(),
            "the leader's caller still waits"
        );
        read.respond_to.send(failed_read_result()).ok().unwrap();

        assert!(leader.await.unwrap().is_err());
        assert_eq!(pool.request_stats(), reads(1, 1), "nobody retries");
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn a_retry_is_abandoned_when_all_its_callers_cancel() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let expired = spawn_scoped_read(&dispatcher, "expired");
        let read = next_read(&mut held).await;
        let renewed = spawn_scoped_read(&dispatcher, "renewed");
        wait_until_joined(&pool, 1).await;
        read.respond_to.send(failed_read_result()).ok().unwrap();
        assert!(expired.await.unwrap().is_err());

        let mut retry = next_read(&mut held).await;
        renewed.abort();
        tokio::time::timeout(Duration::from_secs(5), retry.respond_to.closed())
            .await
            .expect("the retry should be abandoned once its only caller is gone");
        assert!(pool.in_flight_tiles.is_empty());
        assert_eq!(pool.request_stats(), reads(2, 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_retries_a_failed_shared_s3_read_once_per_credentials_within_the_scope() {
        use crate::source::gdal_read::file_id;

        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let mut expired = vec![spawn_scoped_read(&dispatcher, "expired")];
        let read = next_read(&mut held).await;
        expired.push(spawn_scoped_read(&dispatcher, "expired"));
        let mut renewed: Vec<_> = (0..3)
            .map(|_| spawn_scoped_read(&dispatcher, "renewed"))
            .collect();
        wait_until_joined(&pool, 4).await;
        read.respond_to.send(failed_read_result()).ok().unwrap();

        let retry = next_read(&mut held).await;
        assert_eq!(credentials_of(&retry), Some(s3_read_options("renewed")));
        assert!(
            same_read(&retry.request, &read.request),
            "the retry stays in the scope"
        );
        assert_eq!(tile_key(&retry.request), tile_key(&read.request));
        assert_eq!(routing_hash(&retry.request), routing_hash(&read.request));
        assert_eq!(
            file_id(&retry.request.0.dataset_params),
            file_id(&read.request.0.dataset_params)
        );
        // the other two renewed callers join the retry, and so does a later read of the scope
        wait_until_joined(&pool, 6).await;
        renewed.push(spawn_scoped_read(&dispatcher, "renewed"));
        wait_until_joined(&pool, 7).await;
        retry.respond_to.send(empty_read_result()).ok().unwrap();

        for caller in expired {
            assert!(
                caller.await.unwrap().is_err(),
                "the credentials of the failed read decide"
            );
        }
        for caller in renewed {
            assert!(caller.await.unwrap().is_ok());
        }
        assert_eq!(pool.request_stats(), reads(2, 7));
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn a_retry_continues_for_its_followers_when_its_leader_cancels() {
        let (pool, mut held) = pool_with_holding_broker();
        let dispatcher = GdalPoolDispatcher::new(pool.clone());
        let expired = spawn_scoped_read(&dispatcher, "expired");
        let read = next_read(&mut held).await;
        let retry_leader = spawn_scoped_read(&dispatcher, "renewed");
        wait_until_joined(&pool, 1).await;
        read.respond_to.send(failed_read_result()).ok().unwrap();

        let retry = next_read(&mut held).await;
        let late = spawn_scoped_read(&dispatcher, "renewed");
        wait_until_joined(&pool, 2).await;
        retry_leader.abort();
        assert!(retry_leader.await.unwrap_err().is_cancelled());
        assert!(!retry.respond_to.is_closed(), "a caller still waits");
        retry.respond_to.send(empty_read_result()).ok().unwrap();

        assert!(late.await.unwrap().is_ok());
        assert!(expired.await.unwrap().is_err());
        assert_eq!(pool.request_stats(), reads(2, 2));
        assert!(pool.in_flight_tiles.is_empty());
    }

    #[tokio::test]
    async fn file_not_found_error_survives_dispatcher() {
        use crate::source::gdal_worker_process::process_common::IpcProcessGdalErrorKind;

        let (broker_tx, mut broker_rx) = mpsc::channel::<BrokerCommand>(64);

        let pool = Arc::new(GdalProcessPool {
            broker_tx,
            in_flight_tiles: DashMap::default(),
            header_cache: HeaderCache::default(),
            counters: PoolCounters::default(),
        });

        // Mock broker: respond with a FileNotFound error.
        tokio::spawn(async move {
            while let Some(cmd) = broker_rx.recv().await {
                if let BrokerCommand::Read(req) = cmd {
                    let _ = req.respond_to.send(ReadResult {
                        result: Ok(Err(IpcProcessError::GdalError {
                            kind: IpcProcessGdalErrorKind::FileNotFound,
                            details: "not found".to_string(),
                        })),
                        companion_span: None,
                    });
                }
            }
        });

        let dispatcher = GdalPoolDispatcher::new(pool);
        let w = window([0, 0], [255, 255]);
        let (msg, _) = make_request(42, 1, w);
        let result = dispatcher.read_data::<u8>(msg.request).await;

        assert!(
            matches!(
                result,
                Err(GdalProcessPoolError::IpcProcessError {
                    source: IpcProcessError::GdalError {
                        kind: IpcProcessGdalErrorKind::FileNotFound,
                        ..
                    }
                })
            ),
            "dispatcher must preserve the structured FileNotFound error, got {result:?}"
        );
    }
}
