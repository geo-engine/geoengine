use crate::config::{StacCache, get_config_element};
use crate::datasets::external::stac::throttles::{
    ActiveThrottles, WatchReadStatusListener, forward_active_throttles,
};
use crate::datasets::external::stac::{StacProviderDataset, StacTileFile};
use dashmap::DashMap;
use futures::FutureExt;
use geoengine_datatypes::primitives::{AxisAlignedRectangle, TimeInterval};
use geoengine_datatypes::raster::GridIdx2D;
use geoengine_operators::{
    error::Error,
    source::gdal_worker_process::{GdalMetadataMapping, ReadStatusListener},
};
use moka::{Expiry, future::Cache};
use std::{
    convert::Infallible,
    future::Future,
    num::NonZeroUsize,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use tracing::{trace, warn};

pub(crate) type StacQueryCacheResult = Result<Arc<Vec<StacTileFile>>, Arc<Error>>;

/// Approximate result payload, key, and value size for Moka's weighted capacity.
/// This is a lower vound for the actual byte size.
/// It includes the actual key and Arc value sizes plus known nested allocations.
/// It excludes cache internals, allocator overhead, the dataset registry, and active requests.
pub(crate) fn result_bytes(result: &[StacTileFile]) -> usize {
    let mut total = std::mem::size_of::<Key>()
        + std::mem::size_of::<Arc<Vec<StacTileFile>>>()
        + std::mem::size_of::<Vec<StacTileFile>>();
    // the item ids are shared by the files of an item, so they are left out
    for StacTileFile { file, .. } in result {
        total += std::mem::size_of::<StacTileFile>() + file.params.file_path.as_os_str().len();
        if let Some(mappings) = &file.params.properties_mapping {
            for mapping in mappings {
                total += std::mem::size_of::<GdalMetadataMapping>()
                    + mapping.source_key.key.len()
                    + mapping.target_key.key.len();
                total += mapping.source_key.domain.as_ref().map_or(0, String::len)
                    + mapping.target_key.domain.as_ref().map_or(0, String::len);
            }
        }
        if let Some(options) = &file.params.gdal_open_options {
            total += options.iter().map(String::len).sum::<usize>();
        }
        if let Some(options) = &file.params.gdal_config_options {
            total += options
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>();
        }
    }
    total
}

/// Moka-backed cache and in-flight request coalescer.
///
/// Completed searches are kept for every caller of the provider. Running searches are shared only
/// by the callers of one upstream account (see [`SearchKey`]): a caller of another account would
/// wait for that account's rate limit, hear about it and get its errors, so it runs its own search.
/// Moka's `try_get_with` on `searches` is the sole owner of in-flight matching.
/// The dataset registry assigns stable compact keys while retaining full
/// `PartialEq` comparisons, including fields containing floating-point data.
///
/// The rate limits of a running search reach every caller that waits for it, see `in_flight`.
pub(crate) struct StacQueryCache {
    cache: Cache<Key, Arc<Vec<StacTileFile>>>,
    /// The running searches. It keeps nothing: a search returns its result as an error, which Moka
    /// shares with the callers that wait for it, and stores it in `cache` itself.
    searches: Cache<SearchKey, Infallible>,
    /// The rate limited reads of each running search, which all of its callers forward to their
    /// own listener, like the callers of a deduplicated read in the GDAL pool, see
    /// [`InFlightHandle`].
    in_flight: DashMap<SearchKey, InFlightSearch>,
    datasets: Mutex<Vec<StacProviderDataset>>,
    max_bytes: usize,
    ttl: Duration,
    search_chunk_steps: std::num::NonZeroU32,
    max_footprint_searches: usize,
    /// the steps with items per search box and chunk, from the aggregation of the calendar
    aggregations: Cache<AggregationKey, Arc<Vec<TimeInterval>>>,
    /// the running aggregations per upstream account, like `searches`
    aggregation_searches: Cache<(AggregationKey, Option<uuid::Uuid>), Infallible>,
    /// the temporal extent of the provider's collection, or that asking for it failed
    collection_time: Cache<(), CollectionTime>,
    /// the last answer of `collection_time`, which callers get while it is asked again
    last_collection_time: Mutex<Option<CollectionTime>>,
}

/// What the collection told about its temporal extent. Either way, `None` reaches the provider for
/// a collection without time, so its datasets have open time bounds.
#[derive(Clone, Copy, Debug)]
enum CollectionTime {
    /// The extent of the collection's answer, `None` if it is open at both ends or a time in it
    /// cannot be read. Kept for `collection_time_ttl_secs`.
    Known(Option<TimeInterval>),
    /// The request or its answer failed. Kept only for `collection_time_failure_ttl_secs`; then it
    /// is asked again, in the background.
    Failed,
}

impl From<CollectionTime> for Option<TimeInterval> {
    fn from(time: CollectionTime) -> Self {
        match time {
            CollectionTime::Known(time) => time,
            CollectionTime::Failed => None,
        }
    }
}

/// A known extent is kept long, a failure only briefly, so the collection is asked again soon.
struct CollectionTimeExpiry {
    known: Duration,
    failed: Duration,
}

impl Expiry<(), CollectionTime> for CollectionTimeExpiry {
    fn expire_after_create(
        &self,
        _key: &(),
        value: &CollectionTime,
        _created_at: std::time::Instant,
    ) -> Option<Duration> {
        Some(match value {
            CollectionTime::Known(_) => self.known,
            CollectionTime::Failed => self.failed,
        })
    }
}

fn collection_time_cache(known: Duration, failed: Duration) -> Cache<(), CollectionTime> {
    Cache::builder()
        .max_capacity(1)
        .expire_after(CollectionTimeExpiry { known, failed })
        .build()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct AggregationKey {
    dataset_id: u64,
    bbox: [u64; 4],
    time_start: i64,
    time_end: i64,
}

impl std::fmt::Debug for StacQueryCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StacQueryCache")
            .field("max_bytes", &self.max_bytes)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

/// The entry of a key in `StacQueryCache::in_flight`: the channel of the searches of the key and
/// the number of callers that hold it, see [`InFlightHandle`].
///
/// Both are only changed under the lock of the entry, so the last holder always removes it.
struct InFlightSearch {
    throttles: watch::Sender<ActiveThrottles>,
    holders: NonZeroUsize,
}

/// A caller's hold on the channel of the searches of a key in `StacQueryCache::in_flight`.
///
/// The channel lives as long as a caller holds it, not as long as a search runs: a caller that
/// took the channel just before a search ended may start the next search in Moka, and callers
/// that join it later must watch the same channel. The entry goes when its last holder drops.
struct InFlightHandle {
    cache: Arc<StacQueryCache>,
    key: SearchKey,
    throttles: watch::Sender<ActiveThrottles>,
}

impl InFlightHandle {
    fn join(cache: &Arc<StacQueryCache>, key: SearchKey) -> Self {
        let throttles = match cache.in_flight.entry(key) {
            dashmap::Entry::Occupied(mut occupied) => {
                let search = occupied.get_mut();
                search.holders = search.holders.saturating_add(1);
                search.throttles.clone()
            }
            dashmap::Entry::Vacant(vacant) => {
                let (throttles, _) = watch::channel(ActiveThrottles::new());
                vacant.insert(InFlightSearch {
                    throttles: throttles.clone(),
                    holders: NonZeroUsize::MIN,
                });
                throttles
            }
        };
        Self {
            cache: cache.clone(),
            key,
            throttles,
        }
    }
}

impl Drop for InFlightHandle {
    fn drop(&mut self) {
        let dashmap::Entry::Occupied(mut occupied) = self.cache.in_flight.entry(self.key) else {
            return;
        };
        match NonZeroUsize::new(occupied.get().holders.get() - 1) {
            Some(holders) => occupied.get_mut().holders = holders,
            None => {
                occupied.remove();
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Key {
    dataset_id: u64,
    cell: GridIdx2D,
    time_start: i64,
    time_end: i64,
}

impl Key {
    fn new(dataset_id: u64, cell: GridIdx2D, time: TimeInterval) -> Self {
        Self {
            dataset_id,
            cell,
            time_start: time.start().inner(),
            time_end: time.end().inner(),
        }
    }
}

/// A search of a key by one upstream account, so that concurrent callers share a search only
/// within their account. `None` for a provider without delegation, whose searches all use the
/// provider's account.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SearchKey {
    key: Key,
    account: Option<uuid::Uuid>,
}

/// Runs `run` once for concurrent callers of `key` and gives each of them its output. `searches`
/// keeps nothing: Moka shares the error of an initializer with the callers that wait for it, but
/// does not cache it.
async fn run_once<K, T>(
    searches: &Cache<K, Infallible>,
    key: K,
    run: impl Future<Output = T> + Send,
) -> T
where
    K: std::hash::Hash + Eq + Send + Sync + 'static,
    T: Clone + Send + Sync + 'static,
{
    match searches
        .try_get_with(key, async move { Err::<Infallible, T>(run.await) })
        .await
    {
        Ok(never) => match never {},
        Err(output) => T::clone(&output),
    }
}

/// Runs a shared fetch in a detached task, like [`StacQueryCache::get_or_fetch`]: dropping the
/// caller that started it must not cancel it for the others waiting on it.
async fn detached<T: Send + 'static>(
    fetch: impl Future<Output = Option<T>> + Send + 'static,
) -> Option<T> {
    tokio::spawn(fetch).await.unwrap_or_else(|error| {
        warn!("STAC fetch task failed: {error}");
        None
    })
}

fn aggregation_cache(entries: u64, ttl: Duration) -> Cache<AggregationKey, Arc<Vec<TimeInterval>>> {
    Cache::builder()
        .max_capacity(entries)
        .time_to_live(ttl)
        .build()
}

impl StacQueryCache {
    /// A cache configured by `[stac_cache]`, which the context reads.
    pub(crate) fn from_config(config: &StacCache) -> Self {
        Self {
            search_chunk_steps: config.search_chunk_steps,
            max_footprint_searches: config.max_footprint_searches,
            aggregations: aggregation_cache(
                config.max_aggregations,
                Duration::from_secs(config.ttl_secs),
            ),
            collection_time: collection_time_cache(
                Duration::from_secs(config.collection_time_ttl_secs),
                Duration::from_secs(config.collection_time_failure_ttl_secs),
            ),
            ..Self::new(
                config.size_in_mb * 1024 * 1024,
                Duration::from_secs(config.ttl_secs),
            )
        }
    }

    /// A cache for use without a context, e.g. in the harvester, configured by `[stac_cache]` of
    /// the settings like the one of a context.
    pub(crate) fn standalone() -> Self {
        let config = get_config_element::<StacCache>()
            .expect("`[stac_cache]` is part of `Settings-default.toml`");
        Self::from_config(&config)
    }

    pub(crate) async fn clear(&self) {
        self.cache.invalidate_all();
        self.cache.run_pending_tasks().await;
        self.aggregations.invalidate_all();
        self.collection_time.invalidate_all();
        *self.last_collection_time_lock() = None;
    }

    /// The temporal extent of the collection, fetched once for concurrent callers. It is kept
    /// also without a result cache, since every initialization of a source asks for it, and a
    /// failed fetch (`None`) is kept briefly, see `[stac_cache]`.
    ///
    /// Only the first callers wait for the fetch. Once there is an answer, also a failure, callers
    /// get it at once while an expired one is asked again in the background, so a collection
    /// endpoint that hangs delays no source after the first.
    pub(crate) async fn get_or_fetch_collection_time(
        self: &Arc<Self>,
        fetch: impl Future<Output = Option<Option<TimeInterval>>> + Send + 'static,
    ) -> Option<TimeInterval> {
        if let Some(time) = self.collection_time.get(&()).await {
            return time.into();
        }

        // a task of its own, so that a caller that goes away does not cancel it for the others
        let cache = self.clone();
        let refresh = tokio::spawn(async move {
            let time = cache
                .collection_time
                .get_with((), async move {
                    fetch
                        .await
                        .map_or(CollectionTime::Failed, CollectionTime::Known)
                })
                .await;
            *cache.last_collection_time_lock() = Some(time);
            time
        });

        if let Some(last) = *self.last_collection_time_lock() {
            return last.into();
        }
        refresh.await.map_or_else(
            |error| {
                warn!("STAC collection time task failed: {error}");
                None
            },
            Into::into,
        )
    }

    fn last_collection_time_lock(&self) -> std::sync::MutexGuard<'_, Option<CollectionTime>> {
        // the value is a plain copy, so a panic while it was held cannot leave it half written
        self.last_collection_time
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// A cache of the given size, for tests and benches: the planning values are fixed so that
    /// they do not change with the settings. The server uses [`Self::from_config`].
    pub(crate) fn new(max_bytes: usize, ttl: Duration) -> Self {
        let cache = Cache::builder()
            .max_capacity(max_bytes as u64)
            .time_to_live(ttl)
            .weigher(|_key: &Key, result: &Arc<Vec<StacTileFile>>| {
                u32::try_from(result_bytes(result.as_slice())).unwrap_or(u32::MAX)
            })
            .build();
        Self {
            cache,
            searches: Cache::new(0),
            in_flight: DashMap::new(),
            datasets: Mutex::new(Vec::new()),
            max_bytes,
            ttl,
            search_chunk_steps: std::num::NonZeroU32::new(30).expect("is not zero"),
            max_footprint_searches: 1_000,
            aggregations: aggregation_cache(1_000, ttl),
            aggregation_searches: Cache::new(0),
            // a failure is asked again at once, as tests expect
            collection_time: collection_time_cache(ttl, Duration::ZERO),
            last_collection_time: Mutex::new(None),
        }
    }

    /// The steps with items of an aggregation over `bbox` and `range`, aggregated once for
    /// concurrent callers of the same upstream `account` (see [`Self::get_or_fetch`]) and kept for
    /// every caller while the server tells something. An aggregation of a delegated `account`
    /// without any step is not kept: another account may see items there.
    pub(crate) async fn get_or_aggregate(
        self: &Arc<Self>,
        dataset_id: u64,
        account: Option<uuid::Uuid>,
        bbox: geoengine_datatypes::primitives::BoundingBox2D,
        range: TimeInterval,
        aggregate: impl Future<Output = Option<Vec<TimeInterval>>> + Send + 'static,
    ) -> Option<Arc<Vec<TimeInterval>>> {
        let (ll, ur) = (bbox.lower_left(), bbox.upper_right());
        let key = AggregationKey {
            dataset_id,
            bbox: [
                ll.x.to_bits(),
                ll.y.to_bits(),
                ur.x.to_bits(),
                ur.y.to_bits(),
            ],
            time_start: range.start().inner(),
            time_end: range.end().inner(),
        };
        if !self.stores_results() {
            return aggregate.await.map(Arc::new);
        }
        if let Some(found) = self.aggregations.get(&key).await {
            return Some(found);
        }
        let cache = self.clone();
        detached(async move {
            run_once(&cache.aggregation_searches, (key, account), async {
                // another account may have aggregated it meanwhile
                if let Some(found) = cache.aggregations.get(&key).await {
                    return Some(found);
                }
                let found = Arc::new(aggregate.await?);
                if account.is_none() || !found.is_empty() {
                    cache.aggregations.insert(key, found.clone()).await;
                }
                Some(found)
            })
            .await
        })
        .await
    }

    #[cfg(test)]
    pub(crate) fn with_max_footprint_searches(mut self, searches: usize) -> Self {
        self.max_footprint_searches = searches;
        self
    }

    pub(crate) fn search_chunk_steps(&self) -> std::num::NonZeroU32 {
        self.search_chunk_steps
    }

    pub(crate) fn max_footprint_searches(&self) -> usize {
        self.max_footprint_searches
    }

    /// `true` if a completed search for this cell and time step is cached. Makes no request.
    pub(crate) fn contains(&self, dataset_id: u64, cell: GridIdx2D, time: TimeInterval) -> bool {
        self.cache.contains_key(&Key::new(dataset_id, cell, time))
    }

    /// The files of a completed search for this cell and time step, if it is cached. Makes no
    /// request.
    pub(crate) async fn get(
        &self,
        dataset_id: u64,
        cell: GridIdx2D,
        time: TimeInterval,
    ) -> Option<Arc<Vec<StacTileFile>>> {
        self.cache.get(&Key::new(dataset_id, cell, time)).await
    }

    /// Removes one entry, e.g. the marker of a finished window search.
    pub(crate) async fn remove(&self, dataset_id: u64, cell: GridIdx2D, time: TimeInterval) {
        self.cache
            .invalidate(&Key::new(dataset_id, cell, time))
            .await;
    }

    /// Whether the cache keeps results at all. A search done only to fill it is wasted otherwise.
    pub(crate) fn stores_results(&self) -> bool {
        self.max_bytes > 0 && !self.ttl.is_zero()
    }

    /// Whether the cache keeps this result, by its size.
    fn admits(&self, result: &[StacTileFile]) -> bool {
        let bytes = result_bytes(result);
        self.stores_results() && bytes <= self.max_bytes && u32::try_from(bytes).is_ok()
    }

    /// Stores what a wider search found for one cell and time step, so that step needs no search.
    pub(crate) async fn insert(
        &self,
        dataset: StacProviderDataset,
        cell: GridIdx2D,
        time: TimeInterval,
        files: Vec<StacTileFile>,
    ) {
        if !self.admits(&files) {
            return;
        }

        let key = Key::new(self.dataset_id(dataset), cell, time);
        self.cache.insert(key, Arc::new(files)).await;
    }

    /// Fetches a cell once for concurrent callers of the same upstream `account` and caches
    /// successful results that fit for every caller.
    ///
    /// `account` is the upstream account whose credentials and rate limit the search uses, `None`
    /// for a provider without delegation. Callers of another account run their own search, so that
    /// they neither wait for this account's rate limit nor get its errors. An empty result of a
    /// delegated `account` is not cached: another account may see items there.
    ///
    /// Fetches run in a detached task so cancellation of the initiating tile
    /// request does not cancel work shared with other callers. Errors are shared
    /// with current waiters and remain retryable; successful results rejected
    /// by size or TTL admission are still returned to current waiters.
    ///
    /// `fetch` gets the listener for the rate limits of the search. They reach the `listener` of
    /// every caller that waits for the search, also if the caller that started it stopped waiting.
    pub(crate) async fn get_or_fetch<F, Fut>(
        self: &Arc<Self>,
        dataset: StacProviderDataset,
        cell: GridIdx2D,
        time: TimeInterval,
        account: Option<uuid::Uuid>,
        listener: Arc<dyn ReadStatusListener>,
        fetch: F,
    ) -> StacQueryCacheResult
    where
        F: FnOnce(Arc<dyn ReadStatusListener>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<StacTileFile>, Error>> + Send + 'static,
    {
        let key = Key::new(self.dataset_id(dataset), cell, time);

        // Keep warm hits off the task-spawn and try_get_with paths.
        if let Some(result) = self.cache.get(&key).await {
            trace!(
                event = "cache_hit",
                dataset_id = key.dataset_id,
                cell_y = key.cell.0[0],
                cell_x = key.cell.0[1],
                time_start = key.time_start,
                time_end = key.time_end,
                "STAC cell lookup reused a completed search"
            );
            return Ok(result);
        }

        // concurrent callers of the account share the channel, so whichever caller's `fetch` Moka
        // runs, its rate limits reach all of them
        let search = SearchKey { key, account };
        let in_flight = InFlightHandle::join(self, search);
        let active_throttles = in_flight.throttles.subscribe();
        let search_listener: Arc<dyn ReadStatusListener> =
            Arc::new(WatchReadStatusListener(in_flight.throttles.clone()));
        let fetch = move || fetch(search_listener);

        // Detaching the task is essential: dropping the request that first
        // missed must not cancel Moka's initializer and restart the HTTP call.
        let cache = self.clone();
        let task = tokio::spawn(async move {
            let output = cache.get_or_initialize(search, fetch).await;
            // held in the detached task, so that callers that join later find the channel also
            // if this caller stopped waiting, and so that it goes when all callers are done
            drop(in_flight);
            output
        });
        match forward_active_throttles(active_throttles, listener.as_ref(), task).await {
            Ok(output) => output,
            Err(error) => Err(Arc::new(Error::QueryingProcessorFailed {
                source: Box::new(error),
            })),
        }
    }

    /// Runs the search of `search` once for the concurrent callers of its account, translating
    /// fetch panics into an error that they can share, and stores a successful result that the
    /// cache admits for every caller.
    #[tracing::instrument(
        name = "stac_cell_lookup",
        level = "trace",
        skip_all,
        fields(dataset_id = search.key.dataset_id, cell_y = search.key.cell.0[0],
            cell_x = search.key.cell.0[1], time_start = search.key.time_start,
            time_end = search.key.time_end)
    )]
    async fn get_or_initialize<F, Fut>(&self, search: SearchKey, fetch: F) -> StacQueryCacheResult
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<StacTileFile>, Error>> + Send + 'static,
    {
        let SearchKey { key, account } = search;

        trace!(
            event = "lookup_started",
            "STAC cell lookup awaiting a shared search"
        );
        let output = run_once(&self.searches, search, async move {
            // a search of another account may have finished meanwhile
            if let Some(result) = self.cache.get(&key).await {
                return Ok(result);
            }
            trace!(event = "fetch_started", "STAC cell search started");
            // Invocation is inside the caught async body, so both a
            // synchronous panic and a panic while polling the future are
            // published as one shared terminal error.
            let fetched = AssertUnwindSafe(async move { fetch().await })
                .catch_unwind()
                .await;
            let result = match fetched {
                Ok(Ok(result)) => Arc::new(result),
                Ok(Err(error)) => return Err(Arc::new(error)),
                Err(_) => {
                    return Err(Arc::new(Error::QueryingProcessorFailed {
                        source: "STAC cell search worker panicked".into(),
                    }));
                }
            };

            trace!(
                event = "fetch_finished",
                result_id = Arc::as_ptr(&result) as usize,
                files = result.len(),
                "STAC cell search finished"
            );
            // Results rejected by admission, and empty ones of a delegated account, reach current
            // waiters while remaining absent from the reusable cache.
            if self.admits(&result) && (account.is_none() || !result.is_empty()) {
                self.cache.insert(key, result.clone()).await;
            }
            Ok(result)
        })
        .await;
        if let Ok(result) = &output {
            trace!(
                event = "lookup_finished",
                result_id = Arc::as_ptr(result) as usize,
                "STAC cell lookup received a shared search result"
            );
        }
        output
    }

    pub(crate) fn dataset_id(&self, dataset: StacProviderDataset) -> u64 {
        let mut datasets = self
            .datasets
            .lock()
            .expect("STAC dataset registry mutex is not poisoned");
        if let Some(id) = datasets.iter().position(|known| known == &dataset) {
            return id as u64;
        }

        // A registry position avoids deriving Eq or Hash for dataset fields
        // containing floats while keeping full PartialEq identity semantics.
        let id = datasets.len() as u64;
        datasets.push(dataset);
        id
    }
}

#[cfg(test)]
mod tests {
    use super::{
        InFlightHandle, Key, SearchKey, StacQueryCache, StacQueryCacheResult, StacTileFile,
        result_bytes,
    };

    #[tokio::test]
    async fn it_keeps_the_collection_time_without_a_result_cache_and_a_failure_briefly() {
        use geoengine_datatypes::util::test::TestDefault;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let config = crate::config::StacCache {
            size_in_mb: 0,
            ttl_secs: 0,
            collection_time_ttl_secs: 3_600,
            collection_time_failure_ttl_secs: 1,
            ..crate::config::StacCache::test_default()
        };
        let cache = std::sync::Arc::new(StacQueryCache::from_config(&config));
        let fetches = std::sync::Arc::new(AtomicUsize::new(0));
        let fetch = |answer: Option<Option<TimeInterval>>| {
            let fetches = fetches.clone();
            async move {
                fetches.fetch_add(1, Ordering::SeqCst);
                answer
            }
        };

        // a failure is kept for its TTL, so the next initialization does not ask again
        assert_eq!(cache.get_or_fetch_collection_time(fetch(None)).await, None);
        assert_eq!(cache.get_or_fetch_collection_time(fetch(None)).await, None);
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        // then the collection is asked again in the background: the caller gets the failure at
        // once instead of waiting, and the extent is kept without a result cache
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
        let time = TimeInterval::new_unchecked(0, 10);
        assert_eq!(
            cache
                .get_or_fetch_collection_time(fetch(Some(Some(time))))
                .await,
            None
        );
        let mut answer = None;
        for _ in 0..100 {
            answer = cache.get_or_fetch_collection_time(fetch(Some(None))).await;
            if answer.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(answer, Some(time));
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn it_answers_from_the_last_collection_time_while_the_collection_hangs() {
        use geoengine_datatypes::util::test::TestDefault;

        let config = crate::config::StacCache {
            collection_time_failure_ttl_secs: 0,
            ..crate::config::StacCache::test_default()
        };
        let cache = std::sync::Arc::new(StacQueryCache::from_config(&config));

        // the first caller waits for the answer, here a failure
        assert_eq!(
            cache.get_or_fetch_collection_time(async { None }).await,
            None
        );

        // the failure has expired and the collection hangs: no caller waits for it
        let hanging = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            cache.get_or_fetch_collection_time(std::future::pending()),
        )
        .await;
        assert_eq!(hanging, Ok(None));
    }
    use crate::datasets::external::stac::{
        StacAssetBand, StacProviderDataset, StacProviderDatasetBand,
    };
    use geoengine_datatypes::{
        primitives::{SpatialResolution, TimeInterval},
        raster::{GeoTransform, GridBoundingBox2D, GridIdx2D, RasterDataType},
        spatial_reference::SpatialReference,
    };
    use geoengine_operators::{
        engine::SpatialGridDescriptor,
        error::Error,
        source::gdal_worker_process::{
            ObservedThrottle, ReadId, ReadStatusListener, ThrottleEvent, noop_read_status_listener,
        },
    };
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    fn dataset(description: &str) -> StacProviderDataset {
        StacProviderDataset {
            name: "cache contract".into(),
            description: description.into(),
            data_type: RasterDataType::U16,
            resolution: SpatialResolution::new_unchecked(1., 1.),
            projection: SpatialReference::epsg_4326(),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((0., 1.).into(), 1., -1.),
                GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([0, 0])).unwrap(),
            ),
            bands: vec![StacProviderDatasetBand::new_unitless(StacAssetBand {
                asset_title: "a".into(),
                band_name: None,
            })],
        }
    }

    async fn get<F, Fut>(
        cache: Arc<StacQueryCache>,
        dataset: StacProviderDataset,
        x: isize,
        time: TimeInterval,
        fetch: F,
    ) -> StacQueryCacheResult
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<StacTileFile>, Error>> + Send + 'static,
    {
        cache
            .get_or_fetch(
                dataset,
                GridIdx2D::new_y_x(0, x),
                time,
                None,
                noop_read_status_listener(),
                move |_listener| fetch(),
            )
            .await
    }

    #[tokio::test]
    async fn successful_contract() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let count = Arc::new(AtomicUsize::new(0));
        let first_count = count.clone();
        get(
            cache.clone(),
            dataset("same"),
            0,
            time,
            move || async move {
                first_count.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
        )
        .await
        .unwrap();

        // Equality is the full provider definition. Independently changing
        // resolution, projection, or band addressing under the same dataset name
        // must miss for the same cell and time.
        let mut resolution_variant = dataset("same");
        resolution_variant.resolution = SpatialResolution::new_unchecked(2., 1.);
        let mut projection_variant = dataset("same");
        projection_variant.projection = SpatialReference::web_mercator();
        let mut band_variant = dataset("same");
        band_variant.bands[0].asset_band.asset_title = "different asset".to_owned();
        for variant in [resolution_variant, projection_variant, band_variant] {
            let variant_count = count.clone();
            get(cache.clone(), variant, 0, time, move || async move {
                variant_count.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            })
            .await
            .unwrap();
        }
        let changed_time_count = count.clone();
        let changed_time = TimeInterval::new_unchecked(10_i64, 20_i64);
        get(
            cache.clone(),
            dataset("same"),
            0,
            changed_time,
            move || async move {
                changed_time_count.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
        )
        .await
        .unwrap();
        let warm_count = count.clone();
        get(
            cache.clone(),
            dataset("same"),
            0,
            time,
            move || async move {
                warm_count.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
        )
        .await
        .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 5);

        // A different key progresses while the first initializer is held. This
        // checks that the cache does not serialize independent requests.
        let gate = Arc::new(tokio::sync::Notify::new());
        let started = tokio::sync::oneshot::channel();
        let gate_for_fetch = gate.clone();
        let (started_tx, started_rx) = started;
        let held_cache = cache.clone();
        let held = tokio::spawn(async move {
            get(held_cache, dataset("same"), 1, time, move || async move {
                let _ = started_tx.send(());
                gate_for_fetch.notified().await;
                Ok(Vec::new())
            })
            .await
        });
        started_rx.await.unwrap();
        let independent_cache = cache.clone();
        tokio::time::timeout(
            Duration::from_secs(2),
            get(
                independent_cache,
                dataset("same"),
                2,
                time,
                move || async move { Ok(Vec::new()) },
            ),
        )
        .await
        .unwrap()
        .unwrap();
        gate.notify_one();
        held.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn it_fetches_again_after_clear_and_then_reuses_results() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let count = Arc::new(AtomicUsize::new(0));
        for iteration in 0..4 {
            if iteration == 2 {
                cache.clear().await;
            }
            let calls = count.clone();
            get(
                cache.clone(),
                dataset("same"),
                0,
                TimeInterval::default(),
                move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Vec::new())
                },
            )
            .await
            .unwrap();
            assert_eq!(
                count.load(Ordering::SeqCst),
                if iteration < 2 { 1 } else { 2 }
            );
        }
    }

    #[tokio::test]
    async fn coalescing_and_cancellation_contract() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let count = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let initiating_cache = cache.clone();
        let initiating_count = count.clone();
        let initiating_gate = gate.clone();
        let initiating = tokio::spawn(async move {
            get(
                initiating_cache,
                dataset("same"),
                0,
                time,
                move || async move {
                    initiating_count.fetch_add(1, Ordering::SeqCst);
                    let _ = started_tx.send(());
                    initiating_gate.notified().await;
                    Ok(Vec::new())
                },
            )
            .await
        });
        started_rx.await.unwrap();
        initiating.abort();

        let follower_cache = cache.clone();
        let follower_count = count.clone();
        let follower = tokio::spawn(async move {
            get(
                follower_cache,
                dataset("same"),
                0,
                time,
                move || async move {
                    follower_count.fetch_add(1, Ordering::SeqCst);
                    Ok(Vec::new())
                },
            )
            .await
        });
        // Give the follower a chance to enter Moka's pending same-key lookup
        // before releasing the initializer that survived caller cancellation.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        follower.await.unwrap().unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Recorded {
        Throttled { read: ReadId, first: bool },
        Ended(ReadId),
    }

    #[derive(Default)]
    struct RecordingListener(std::sync::Mutex<Vec<Recorded>>);

    impl RecordingListener {
        fn recorded(&self) -> Vec<Recorded> {
            self.0.lock().unwrap().clone()
        }

        async fn wait_for(&self, count: usize) {
            for _ in 0..64 {
                if self.recorded().len() >= count {
                    return;
                }
                tokio::task::yield_now().await;
            }
            panic!("expected {count} events, got {:?}", self.recorded());
        }
    }

    impl ReadStatusListener for RecordingListener {
        fn read_throttled(&self, read: ReadId, _throttle: ObservedThrottle, first: bool) {
            self.0
                .lock()
                .unwrap()
                .push(Recorded::Throttled { read, first });
        }

        fn throttled_read_ended(&self, read: ReadId) {
            self.0.lock().unwrap().push(Recorded::Ended(read));
        }
    }

    #[tokio::test]
    async fn rate_limits_of_a_shared_search_reach_every_waiting_caller() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let read = ReadId::next();
        let release = Arc::new(tokio::sync::Notify::new());
        let initiating_listener = Arc::new(RecordingListener::default());
        let initiating = tokio::spawn({
            let cache = cache.clone();
            let listener = initiating_listener.clone();
            let release = release.clone();
            async move {
                cache
                    .get_or_fetch(
                        dataset("same"),
                        GridIdx2D::new_y_x(0, 0),
                        time,
                        None,
                        listener,
                        move |search_listener| async move {
                            search_listener.read_throttled(
                                read,
                                ObservedThrottle::now(ThrottleEvent {
                                    http_status: 429,
                                    retry_in: Duration::from_secs(1),
                                }),
                                true,
                            );
                            release.notified().await;
                            search_listener.throttled_read_ended(read);
                            Ok(Vec::new())
                        },
                    )
                    .await
            }
        });
        initiating_listener.wait_for(1).await;

        // the query that started the search stops waiting, the search goes on
        initiating.abort();
        initiating_listener.wait_for(2).await;

        let follower_listener = Arc::new(RecordingListener::default());
        let follower = tokio::spawn({
            let cache = cache.clone();
            let listener = follower_listener.clone();
            async move {
                cache
                    .get_or_fetch(
                        dataset("same"),
                        GridIdx2D::new_y_x(0, 0),
                        time,
                        None,
                        listener,
                        |_listener| async { panic!("the search runs already") },
                    )
                    .await
            }
        });
        follower_listener.wait_for(1).await;

        release.notify_one();
        follower.await.unwrap().unwrap();

        let expected = vec![
            Recorded::Throttled { read, first: true },
            Recorded::Ended(read),
        ];
        assert_eq!(initiating_listener.recorded(), expected);
        assert_eq!(follower_listener.recorded(), expected);
        assert!(cache.in_flight.is_empty());
    }

    #[tokio::test]
    async fn a_caller_that_joins_as_a_search_ends_watches_the_next_search_of_the_key() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        // results are not cached, so the next caller of the key starts a new search
        let cache = Arc::new(StacQueryCache::new(0, Duration::from_mins(1)));
        let key = Key {
            dataset_id: cache.dataset_id(dataset("same")),
            cell: GridIdx2D::new_y_x(0, 0),
            time_start: 0,
            time_end: 10,
        };

        let key = SearchKey { key, account: None };

        // a caller that took the channel, but has not reached Moka before the search ended
        let joined = InFlightHandle::join(&cache, key);
        let active_throttles = joined.throttles.subscribe();
        get(cache.clone(), dataset("same"), 0, time, || async {
            Ok(Vec::new())
        })
        .await
        .unwrap();
        assert!(cache.in_flight.contains_key(&key));

        // the next search of the key reports to the channel that the caller watches
        let read = ReadId::next();
        cache
            .get_or_fetch(
                dataset("same"),
                key.key.cell,
                time,
                None,
                noop_read_status_listener(),
                move |search_listener| async move {
                    search_listener.read_throttled(
                        read,
                        ObservedThrottle::now(ThrottleEvent {
                            http_status: 429,
                            retry_in: Duration::from_secs(1),
                        }),
                        true,
                    );
                    Ok(Vec::new())
                },
            )
            .await
            .unwrap();
        assert!(active_throttles.borrow().contains_key(&read));

        drop(joined);
        assert!(cache.in_flight.is_empty());
    }

    #[test]
    fn it_removes_the_entry_of_a_key_when_its_holders_drop_concurrently() {
        let cache = Arc::new(StacQueryCache::new(0, Duration::from_mins(1)));
        let key = Key {
            dataset_id: 0,
            cell: GridIdx2D::new_y_x(0, 0),
            time_start: 0,
            time_end: 10,
        };
        let key = SearchKey { key, account: None };
        for _ in 0..1000 {
            let handles: Vec<_> = (0..8).map(|_| InFlightHandle::join(&cache, key)).collect();
            let barrier = std::sync::Barrier::new(handles.len());
            std::thread::scope(|scope| {
                for handle in handles {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        drop(handle);
                    });
                }
            });
            assert!(cache.in_flight.is_empty());
        }
    }

    async fn shared_uncached_success_contract(max_bytes: usize, ttl: Duration) {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(max_bytes, ttl));
        let count = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let first_cache = cache.clone();
        let first_count = count.clone();
        let first_gate = gate.clone();
        let first = tokio::spawn(async move {
            get(first_cache, dataset("same"), 0, time, move || async move {
                first_count.fetch_add(1, Ordering::SeqCst);
                let _ = started_tx.send(());
                first_gate.notified().await;
                Ok(Vec::new())
            })
            .await
        });
        started_rx.await.unwrap();
        let second_cache = cache.clone();
        let second_count = count.clone();
        let second = tokio::spawn(async move {
            get(second_cache, dataset("same"), 0, time, move || async move {
                second_count.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            })
            .await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        let first = first.await.unwrap().unwrap();
        let second = second.await.unwrap().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    async fn shared_failure_and_retry_contract(panic: bool) {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let count = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let first_cache = cache.clone();
        let first_count = count.clone();
        let first_gate = gate.clone();
        let first = tokio::spawn(async move {
            get(first_cache, dataset("same"), 0, time, move || async move {
                first_count.fetch_add(1, Ordering::SeqCst);
                let _ = started_tx.send(());
                first_gate.notified().await;
                assert!(!panic, "shared STAC initializer panic");
                Err(Error::QueryingProcessorFailed {
                    source: "shared test failure".into(),
                })
            })
            .await
        });
        started_rx.await.unwrap();
        let second_cache = cache.clone();
        let second_count = count.clone();
        let second = tokio::spawn(async move {
            get(second_cache, dataset("same"), 0, time, move || async move {
                second_count.fetch_add(1, Ordering::SeqCst);
                Err(Error::QueryingProcessorFailed {
                    source: "unexpected second initializer".into(),
                })
            })
            .await
        });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        gate.notify_one();
        let first = first.await.unwrap().unwrap_err();
        let second = second.await.unwrap().unwrap_err();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(count.load(Ordering::SeqCst), 1);

        get(cache, dataset("same"), 0, time, move || async move {
            Ok(Vec::new())
        })
        .await
        .unwrap();
    }

    async fn uncached_success_contract(max_bytes: usize, ttl: Duration) {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(max_bytes, ttl));
        let calls = Arc::new(AtomicUsize::new(0));
        for _ in 0..2 {
            let calls = calls.clone();
            get(
                cache.clone(),
                dataset("same"),
                0,
                time,
                move || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(Vec::new())
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn error_retry_contract() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let error = get(
            cache.clone(),
            dataset("same"),
            0,
            time,
            move || async move {
                Err(Error::QueryingProcessorFailed {
                    source: "shared test failure".into(),
                })
            },
        )
        .await;
        assert!(error.is_err());
        get(cache, dataset("same"), 0, time, move || async move {
            Ok(Vec::new())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn synchronous_panic_retry_contract() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(0, Duration::from_mins(1)));
        let failed = get(
            cache.clone(),
            dataset("same"),
            0,
            time,
            move || -> std::future::Ready<Result<Vec<StacTileFile>, Error>> {
                panic!("synchronous panic before returning the fetch future");
            },
        )
        .await;
        assert!(failed.is_err());
        get(cache, dataset("same"), 0, time, move || async move {
            Ok(Vec::new())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ttl_expiry_contract() {
        let time = TimeInterval::new_unchecked(0_i64, 10_i64);
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_millis(5)));
        let calls = Arc::new(AtomicUsize::new(0));
        let first_calls = calls.clone();
        get(
            cache.clone(),
            dataset("same"),
            0,
            time,
            move || async move {
                first_calls.fetch_add(1, Ordering::SeqCst);
                Ok(Vec::new())
            },
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let second_calls = calls.clone();
        get(cache, dataset("same"), 0, time, move || async move {
            second_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn admission_rejection_no_retention() {
        uncached_success_contract(0, Duration::from_mins(1)).await;
        uncached_success_contract(4096, Duration::ZERO).await;
        let r: Vec<StacTileFile> = Vec::new();
        uncached_success_contract(result_bytes(&r) - 1, Duration::from_mins(1)).await;
    }

    #[tokio::test]
    async fn shared_uncached_success() {
        let small = result_bytes(&[]) - 1;
        shared_uncached_success_contract(0, Duration::from_mins(1)).await;
        shared_uncached_success_contract(small, Duration::from_mins(1)).await;
        shared_uncached_success_contract(4096, Duration::ZERO).await;
    }

    #[tokio::test]
    async fn shared_errors_and_panic_retry() {
        shared_failure_and_retry_contract(false).await;
        shared_failure_and_retry_contract(true).await;
    }

    #[tokio::test]
    async fn weighted_capacity_after_maintenance() {
        let t = TimeInterval::new_unchecked(0_i64, 10_i64);
        let max = result_bytes(&[]);
        let c = Arc::new(StacQueryCache::new(max, Duration::from_mins(1)));
        for x in [0, 1] {
            get(c.clone(), dataset("same"), x, t, move || async move {
                Ok(Vec::new())
            })
            .await
            .unwrap();
        }
        c.cache.run_pending_tasks().await;
        assert!(c.cache.weighted_size() <= max as u64);
    }

    /// A result with one file, since an empty result of a delegated account is not cached.
    fn found() -> Vec<StacTileFile> {
        use geoengine_datatypes::{primitives::SpatialPartition2D, util::NonZeroFiniteF64};
        use geoengine_operators::source::{
            TileFile,
            gdal_worker_process::{
                FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
            },
        };

        vec![StacTileFile {
            item_id: "item".into(),
            factor: std::num::NonZeroU32::MIN,
            file: TileFile {
                time: TimeInterval::new_unchecked(0_i64, 10_i64),
                spatial_partition: SpatialPartition2D::new((0., 1.).into(), (1., 0.).into())
                    .unwrap(),
                band: 0,
                z_index: 0,
                params: GdalDatasetParameters {
                    file_path: "https://assets.example/item.tif".into(),
                    rasterband_channel: 1,
                    geo_transform: GdalDatasetGeoTransform {
                        origin_coordinate: (0., 1.).into(),
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                    },
                    width: 1,
                    height: 1,
                    file_not_found_handling: FileNotFoundHandling::Error,
                    no_data_value: None,
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: None,
                    allow_alphaband_as_mask: false,
                    retry: None,
                },
            },
        }]
    }

    fn throttle() -> ObservedThrottle {
        ObservedThrottle::now(ThrottleEvent {
            http_status: 429,
            retry_in: Duration::from_secs(1),
        })
    }

    /// Searches cell 0 as `account`, reporting to `listener`.
    async fn search<F, Fut>(
        cache: &Arc<StacQueryCache>,
        account: Option<uuid::Uuid>,
        listener: Arc<dyn ReadStatusListener>,
        fetch: F,
    ) -> StacQueryCacheResult
    where
        F: FnOnce(Arc<dyn ReadStatusListener>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Vec<StacTileFile>, Error>> + Send + 'static,
    {
        cache
            .get_or_fetch(
                dataset("same"),
                GridIdx2D::new_y_x(0, 0),
                TimeInterval::new_unchecked(0_i64, 10_i64),
                account,
                listener,
                fetch,
            )
            .await
    }

    #[tokio::test]
    async fn it_shares_a_completed_search_with_every_account() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let alice = Some(uuid::Uuid::new_v4());
        let bob = Some(uuid::Uuid::new_v4());
        let anonymous = Some(uuid::Uuid::nil());

        let stored = search(&cache, alice, noop_read_status_listener(), |_| async {
            Ok(found())
        })
        .await
        .unwrap();

        // another account, the anonymous visitors, another session of the same account and a
        // provider without delegation
        for account in [bob, anonymous, alice, None] {
            let reused = search(&cache, account, noop_read_status_listener(), |_| async {
                panic!("expected a cache hit")
            })
            .await
            .unwrap();
            assert!(Arc::ptr_eq(&stored, &reused));
        }
    }

    #[tokio::test]
    async fn it_shares_a_completed_aggregation_with_every_account() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let bbox = geoengine_datatypes::primitives::BoundingBox2D::new_unchecked(
            (0., 0.).into(),
            (1., 1.).into(),
        );
        let range = TimeInterval::new_unchecked(0_i64, 10_i64);
        let step = TimeInterval::new_unchecked(0_i64, 1_i64);
        let aggregations = Arc::new(AtomicUsize::new(0));
        let aggregate = |steps: Vec<TimeInterval>| {
            let aggregations = aggregations.clone();
            async move {
                aggregations.fetch_add(1, Ordering::SeqCst);
                Some(steps)
            }
        };

        let alice = Some(uuid::Uuid::new_v4());
        let stored = cache
            .get_or_aggregate(0, alice, bbox, range, aggregate(vec![step]))
            .await
            .unwrap();
        for account in [Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::nil()), alice] {
            let reused = cache
                .get_or_aggregate(0, account, bbox, range, aggregate(Vec::new()))
                .await
                .unwrap();
            assert!(Arc::ptr_eq(&stored, &reused));
        }
        assert_eq!(aggregations.load(Ordering::SeqCst), 1);

        // an aggregation of a delegated account without any step is not kept for others
        let other_range = TimeInterval::new_unchecked(10_i64, 20_i64);
        for account in [alice, Some(uuid::Uuid::new_v4())] {
            let empty = cache
                .get_or_aggregate(0, account, bbox, other_range, aggregate(Vec::new()))
                .await
                .unwrap();
            assert!(empty.is_empty());
        }
        assert_eq!(aggregations.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn it_does_not_join_the_running_search_of_another_account() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let read = ReadId::next();
        let release = Arc::new(tokio::sync::Notify::new());
        let fetches = Arc::new(AtomicUsize::new(0));

        // alice's search is rate limited and waits
        let alice_listener = Arc::new(RecordingListener::default());
        let alice = tokio::spawn({
            let cache = cache.clone();
            let listener = alice_listener.clone();
            let release = release.clone();
            let fetches = fetches.clone();
            async move {
                search(
                    &cache,
                    Some(uuid::Uuid::new_v4()),
                    listener,
                    move |search_listener| async move {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        search_listener.read_throttled(read, throttle(), true);
                        release.notified().await;
                        search_listener.throttled_read_ended(read);
                        Ok(found())
                    },
                )
                .await
            }
        });
        alice_listener.wait_for(1).await;

        // bob runs his own search, without waiting for alice's and without hearing of her limit
        let bob_listener = Arc::new(RecordingListener::default());
        let bob = tokio::time::timeout(
            Duration::from_secs(2),
            search(&cache, Some(uuid::Uuid::new_v4()), bob_listener.clone(), {
                let fetches = fetches.clone();
                move |_| async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok(found())
                }
            }),
        )
        .await
        .expect("bob does not wait for alice's search")
        .unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 2);

        release.notify_one();
        let alice = alice.await.unwrap().unwrap();
        assert!(!Arc::ptr_eq(&alice, &bob));
        assert_eq!(
            alice_listener.recorded(),
            vec![
                Recorded::Throttled { read, first: true },
                Recorded::Ended(read),
            ]
        );
        assert_eq!(bob_listener.recorded(), Vec::new());
        assert!(cache.in_flight.is_empty());
    }

    #[tokio::test]
    async fn it_joins_the_running_search_of_the_same_account() {
        // two sessions of one delegated account, and two anonymous visitors
        for account in [Some(uuid::Uuid::new_v4()), Some(uuid::Uuid::nil())] {
            let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
            let read = ReadId::next();
            let release = Arc::new(tokio::sync::Notify::new());

            let first_listener = Arc::new(RecordingListener::default());
            let first = tokio::spawn({
                let cache = cache.clone();
                let listener = first_listener.clone();
                let release = release.clone();
                async move {
                    search(
                        &cache,
                        account,
                        listener,
                        move |search_listener| async move {
                            search_listener.read_throttled(read, throttle(), true);
                            release.notified().await;
                            search_listener.throttled_read_ended(read);
                            Ok(found())
                        },
                    )
                    .await
                }
            });
            first_listener.wait_for(1).await;

            let second_listener = Arc::new(RecordingListener::default());
            let second = tokio::spawn({
                let cache = cache.clone();
                let listener = second_listener.clone();
                async move {
                    search(&cache, account, listener, |_| async {
                        panic!("the search of the account runs already")
                    })
                    .await
                }
            });
            second_listener.wait_for(1).await;

            release.notify_one();
            let first = first.await.unwrap().unwrap();
            let second = second.await.unwrap().unwrap();
            assert!(Arc::ptr_eq(&first, &second));
            let expected = vec![
                Recorded::Throttled { read, first: true },
                Recorded::Ended(read),
            ];
            assert_eq!(first_listener.recorded(), expected);
            assert_eq!(second_listener.recorded(), expected);
        }
    }

    #[tokio::test]
    async fn it_does_not_fail_a_search_because_another_account_failed() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let release = Arc::new(tokio::sync::Notify::new());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();

        // alice's token is rejected, after a while
        let alice = tokio::spawn({
            let cache = cache.clone();
            let release = release.clone();
            async move {
                search(
                    &cache,
                    Some(uuid::Uuid::new_v4()),
                    noop_read_status_listener(),
                    move |_| async move {
                        let _ = started_tx.send(());
                        release.notified().await;
                        Err(Error::QueryingProcessorFailed {
                            source: "403 Forbidden".into(),
                        })
                    },
                )
                .await
            }
        });
        started_rx.await.unwrap();

        let bob = search(
            &cache,
            Some(uuid::Uuid::new_v4()),
            noop_read_status_listener(),
            |_| async { Ok(found()) },
        )
        .await
        .unwrap();

        release.notify_one();
        assert!(alice.await.unwrap().is_err());
        // the failure is not kept, bob's result is
        let reused = search(&cache, None, noop_read_status_listener(), |_| async {
            panic!("expected a cache hit")
        })
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&bob, &reused));
    }

    #[tokio::test]
    async fn it_keeps_no_empty_result_of_a_delegated_account() {
        let cache = Arc::new(StacQueryCache::new(4096, Duration::from_mins(1)));
        let fetches = Arc::new(AtomicUsize::new(0));
        let alice = Some(uuid::Uuid::new_v4());
        for account in [alice, Some(uuid::Uuid::new_v4()), alice] {
            let fetches = fetches.clone();
            let empty = search(
                &cache,
                account,
                noop_read_status_listener(),
                |_| async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    Ok(Vec::new())
                },
            )
            .await
            .unwrap();
            assert!(empty.is_empty());
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
        assert!(
            cache
                .get(
                    cache.dataset_id(dataset("same")),
                    GridIdx2D::new_y_x(0, 0),
                    TimeInterval::new_unchecked(0_i64, 10_i64)
                )
                .await
                .is_none()
        );
    }
}
