use crate::cache::cache_tiles::CompressedRasterTile2D;
use crate::cache::cache_tiles::CompressedRasterTileExt;
use crate::cache::error::CacheError;
use crate::cache::single_read::SingleRead;
use crate::engine::{
    BoxRasterQueryProcessor, CanonicOperatorName, InitializedRasterOperator,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterQueryProcessor,
    RasterResultDescriptor, TypedRasterOperator, TypedRasterQueryProcessor,
};
use crate::optimization::OptimizationError;
use crate::source::gdal_read::{UnitRead, UnitResult};
use crate::util::{Result, safe_lock_mutex, safe_read_rwlock, safe_write_rwlock};
use async_trait::async_trait;
use dashmap::DashSet;
use futures::Stream;
use futures::StreamExt;
use futures::stream;
use futures::stream::BoxStream;
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, CacheTtlSeconds, QueryRectangle, RasterQueryRectangle,
    SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::{
    GridBoundingBox2D, GridIdx2D, Pixel, RasterDataType, RasterTile2D, TileInformation,
};
use geoengine_datatypes::util::ByteSize;
use geoengine_datatypes::util::test::TestDefault;
use std::collections::HashMap;
use std::collections::HashSet;
use std::iter;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

pub struct NewRasterCache<Store> {
    store: Store,
    /// the least time file blocks and headers stay cached, see [`NewRasterCacheEnum::min_block_ttl`]
    min_block_ttl: CacheTtlSeconds,
    /// which files GDAL sources read through file blocks, see [`BlockReadMode`]
    block_read_mode: BlockReadMode,
}

/// Which files the GDAL sources read through cached file blocks instead of windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BlockReadMode {
    /// windows for all files
    #[default]
    Off,
    /// blocks for remote files (HTTP, S3 and the other remote GDAL file systems), windows for
    /// local ones: blocks save requests over the network, but on local files they are slower
    Auto,
    /// blocks for all files
    On,
}

/// The least time file blocks and headers stay cached unless set otherwise, so that the tiles of a
/// view share them; the server takes it from `[cache] min_block_ttl_seconds`.
pub const DEFAULT_MIN_BLOCK_TTL_SECONDS: u32 = 60;

pub enum NewRasterCacheEnum {
    InMemoryCompressedRasterTile2DFifo(
        NewRasterCache<InMemoryCacheStore<TypedCompressedRasterTile2D, FifoEvictionStrategy>>,
    ),
    InMemoryCompressedRasterTile2DLru(
        NewRasterCache<InMemoryCacheStore<TypedCompressedRasterTile2D, LruEvictionStrategy>>,
    ),
}

impl TestDefault for NewRasterCacheEnum {
    fn test_default() -> Self {
        Self::InMemoryCompressedRasterTile2DFifo(NewRasterCache {
            store: InMemoryCacheStore {
                cache: RwLock::new(HashMap::new()),
                eviction_strategy: Mutex::new(FifoEvictionStrategy::new(8_589_934_592)),
                total_size: Arc::new(AtomicUsize::new(0)),
                storing: DashSet::default(),
                block_reads: SingleRead::default(),
                counters: CacheCounters::default(),
            },
            min_block_ttl: CacheTtlSeconds::new(DEFAULT_MIN_BLOCK_TTL_SECONDS),
            block_read_mode: BlockReadMode::Off,
        })
    }
}

impl NewRasterCacheEnum {
    /// Remove all tiles and eviction records. Pinned tiles remain accounted for until released.
    pub fn clear(&self) {
        match self {
            Self::InMemoryCompressedRasterTile2DFifo(cache) => cache.store.clear(),
            Self::InMemoryCompressedRasterTile2DLru(cache) => cache.store.clear(),
        }
    }

    pub fn new_fifo(capacity_bytes: usize) -> Self {
        Self::InMemoryCompressedRasterTile2DFifo(NewRasterCache {
            store: InMemoryCacheStore {
                cache: RwLock::new(HashMap::new()),
                eviction_strategy: Mutex::new(FifoEvictionStrategy::new(capacity_bytes)),
                total_size: Arc::new(AtomicUsize::new(0)),
                storing: DashSet::default(),
                block_reads: SingleRead::default(),
                counters: CacheCounters::default(),
            },
            min_block_ttl: CacheTtlSeconds::new(DEFAULT_MIN_BLOCK_TTL_SECONDS),
            block_read_mode: BlockReadMode::Off,
        })
    }

    pub fn new_lru(capacity_bytes: usize) -> Self {
        Self::InMemoryCompressedRasterTile2DLru(NewRasterCache {
            store: InMemoryCacheStore {
                cache: RwLock::new(HashMap::new()),
                eviction_strategy: Mutex::new(LruEvictionStrategy::new(capacity_bytes)),
                total_size: Arc::new(AtomicUsize::new(0)),
                storing: DashSet::default(),
                block_reads: SingleRead::default(),
                counters: CacheCounters::default(),
            },
            min_block_ttl: CacheTtlSeconds::new(DEFAULT_MIN_BLOCK_TTL_SECONDS),
            block_read_mode: BlockReadMode::Off,
        })
    }

    /// The least time file blocks and headers stay cached, also for data with a shorter TTL. With
    /// 0, sources read windows of data without a TTL, as its blocks would expire when stored.
    pub fn min_block_ttl(&self) -> CacheTtlSeconds {
        match self {
            Self::InMemoryCompressedRasterTile2DFifo(cache) => cache.min_block_ttl,
            Self::InMemoryCompressedRasterTile2DLru(cache) => cache.min_block_ttl,
        }
    }

    #[must_use]
    pub fn with_min_block_ttl(mut self, min_block_ttl: CacheTtlSeconds) -> Self {
        match &mut self {
            Self::InMemoryCompressedRasterTile2DFifo(cache) => cache.min_block_ttl = min_block_ttl,
            Self::InMemoryCompressedRasterTile2DLru(cache) => cache.min_block_ttl = min_block_ttl,
        }
        self
    }

    /// Which files GDAL sources read through cached file blocks instead of windows. Off unless
    /// set: on local files, block reads cost more than they save.
    pub fn block_read_mode(&self) -> BlockReadMode {
        match self {
            Self::InMemoryCompressedRasterTile2DFifo(cache) => cache.block_read_mode,
            Self::InMemoryCompressedRasterTile2DLru(cache) => cache.block_read_mode,
        }
    }

    #[must_use]
    pub fn with_block_read_mode(mut self, mode: BlockReadMode) -> Self {
        match &mut self {
            Self::InMemoryCompressedRasterTile2DFifo(cache) => cache.block_read_mode = mode,
            Self::InMemoryCompressedRasterTile2DLru(cache) => cache.block_read_mode = mode,
        }
        self
    }

    async fn get(
        &self,
        key: &CacheKey,
    ) -> Result<Option<Arc<SizeTrackedEntry<TypedCompressedRasterTile2D>>>> {
        match self {
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DFifo(cache) => {
                cache.store.get(key).await
            }
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(cache) => {
                cache.store.get(key).await
            }
        }
    }

    async fn insert(&self, key: CacheKey, tile: TypedRasterTile2D) -> Result<()> {
        let key = Arc::new(key);
        match self {
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DFifo(cache) => {
                cache.store.insert(key, tile).await
            }
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(cache) => {
                cache.store.insert(key, tile).await
            }
        }
    }

    /// Reads a block cached with [`Self::insert_block`].
    pub(crate) async fn get_block<T: SupportedRasterDataType>(
        &self,
        key: BlockKey,
    ) -> Result<Option<RasterTile2D<T>>> {
        match self.get(&CacheKey::Block(key)).await? {
            Some(entry) => T::map_enum_to_tile(StorageFormat::load(entry).await?).map(Some),
            None => Ok(None),
        }
    }

    /// Caches a decoded file block, stored like a tile.
    pub(crate) async fn insert_block<T: SupportedRasterDataType>(
        &self,
        key: BlockKey,
        tile: RasterTile2D<T>,
    ) -> Result<()> {
        self.insert(CacheKey::Block(key), T::map_tile_to_enum(tile))
            .await
    }

    /// The reads of block units that callers share: tiles that miss the same unit read it once.
    pub(crate) fn block_reads(&self) -> &SingleRead<BlockKey, UnitRead> {
        match self {
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DFifo(cache) => {
                &cache.store.block_reads
            }
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(cache) => {
                &cache.store.block_reads
            }
        }
    }

    pub fn stats(&self) -> CacheStats {
        match self {
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DFifo(cache) => cache.store.stats(),
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(cache) => cache.store.stats(),
        }
    }

    pub fn byte_size(&self) -> usize {
        match self {
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DFifo(cache) => {
                cache.store.total_size.load(Ordering::SeqCst)
            }
            NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(cache) => {
                cache.store.total_size.load(Ordering::SeqCst)
            }
        }
    }
}

#[async_trait]
trait CacheStore: Send + Sync + 'static {
    type SF: Send + Sync + 'static;
    type ES: EvictionStrategy;

    async fn get(&self, key: &CacheKey) -> Result<Option<Arc<Self::SF>>>;

    async fn insert(&self, key: Arc<CacheKey>, tile: TypedRasterTile2D) -> Result<()>;
}

trait EvictionStrategy: Send + Sync + 'static {
    fn clear(&mut self);
    fn record_access(&mut self, key: &Arc<CacheKey>, size: usize, cache_hint: CacheHint);
    fn record_removal(&mut self, key: &Arc<CacheKey>);

    fn record_hit(&mut self, key: &CacheKey);

    fn capacity(&self) -> usize;

    fn plan_eviction<F>(
        &self,
        current_size: usize,
        required_space: usize,
        is_pinned: F,
    ) -> Result<EvictionPlan>
    where
        F: FnMut(&Arc<CacheKey>) -> bool;
}

struct EvictionPlan {
    keys_to_remove: Vec<Arc<CacheKey>>,
    freed_bytes: usize,
}

pub struct FifoEvictionStrategy {
    queue: Vec<EvictionStrategyItem>,
    capacity: usize,
}

struct EvictionStrategyItem {
    key: Arc<CacheKey>,
    size: usize,
    cache_hint: CacheHint,
}

impl FifoEvictionStrategy {
    fn new(capacity: usize) -> Self {
        FifoEvictionStrategy {
            queue: Vec::new(),
            capacity,
        }
    }
}

impl EvictionStrategy for FifoEvictionStrategy {
    fn clear(&mut self) {
        self.queue.clear();
    }

    fn record_access(&mut self, key: &Arc<CacheKey>, size: usize, cache_hint: CacheHint) {
        self.queue.push(EvictionStrategyItem {
            key: key.clone(),
            size,
            cache_hint,
        });
    }

    fn record_removal(&mut self, key: &Arc<CacheKey>) {
        self.queue.remove(
            self.queue
                .iter()
                .position(|item| item.key.eq(key))
                .expect("Key must exist in eviction strategy"),
        );
    }

    fn record_hit(&mut self, _key: &CacheKey) {
        // FIFO doesn't track hits
    }

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn plan_eviction<F>(
        &self,
        current_size: usize,
        required_space: usize,
        mut is_pinned: F,
    ) -> Result<EvictionPlan>
    where
        F: FnMut(&Arc<CacheKey>) -> bool,
    {
        let needed = (current_size + required_space).saturating_sub(self.capacity);

        if needed == 0 {
            return Ok(EvictionPlan {
                keys_to_remove: vec![],
                freed_bytes: 0,
            });
        }

        let mut plan = EvictionPlan {
            keys_to_remove: vec![],
            freed_bytes: 0,
        };
        let mut expired_keys = HashSet::new();

        for item in &self.queue {
            if item.cache_hint.is_expired() {
                plan.keys_to_remove.push(item.key.clone());
                expired_keys.insert(item.key.clone());

                if !is_pinned(&item.key) {
                    plan.freed_bytes += item.size;
                }
            }
        }

        if plan.freed_bytes >= needed {
            return Ok(plan);
        }

        for item in self
            .queue
            .iter()
            .filter(|item| !expired_keys.contains(&item.key) && !is_pinned(&item.key))
        {
            plan.keys_to_remove.push(item.key.clone());
            plan.freed_bytes += item.size;

            if plan.freed_bytes >= needed {
                return Ok(plan);
            }
        }

        Ok(plan)
    }
}

pub struct LruEvictionStrategy {
    slab: Vec<Option<LruNode>>,
    free: Vec<usize>,
    index: HashMap<Arc<CacheKey>, usize>,
    head: Option<usize>, // most recently used
    tail: Option<usize>, // least recently used
    capacity: usize,
}

struct LruNode {
    key: Arc<CacheKey>,
    size: usize,
    cache_hint: CacheHint,
    prev: Option<usize>,
    next: Option<usize>,
}

impl LruEvictionStrategy {
    fn new(capacity: usize) -> Self {
        LruEvictionStrategy {
            slab: Vec::new(),
            free: Vec::new(),
            index: HashMap::new(),
            head: None,
            tail: None,
            capacity,
        }
    }

    fn node(&self, idx: usize) -> &LruNode {
        self.slab[idx].as_ref().expect("slot must be occupied")
    }

    fn node_mut(&mut self, idx: usize) -> &mut LruNode {
        self.slab[idx].as_mut().expect("slot must be occupied")
    }

    fn detach(&mut self, idx: usize) {
        let (prev, next) = {
            let node = self.node(idx);
            (node.prev, node.next)
        };

        match prev {
            Some(p) => self.node_mut(p).next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.node_mut(n).prev = prev,
            None => self.tail = prev,
        }
    }

    fn attach_front(&mut self, idx: usize) {
        let old_head = self.head;

        {
            let node = self.node_mut(idx);
            node.prev = None;
            node.next = old_head;
        }

        match old_head {
            Some(h) => self.node_mut(h).prev = Some(idx),
            None => self.tail = Some(idx),
        }

        self.head = Some(idx);
    }
}

impl EvictionStrategy for LruEvictionStrategy {
    fn clear(&mut self) {
        *self = Self::new(self.capacity);
    }

    fn record_access(&mut self, key: &Arc<CacheKey>, size: usize, cache_hint: CacheHint) {
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None => {
                self.slab.push(None);
                self.slab.len() - 1
            }
        };

        self.slab[idx] = Some(LruNode {
            key: key.clone(),
            size,
            cache_hint,
            prev: None,
            next: None,
        });
        self.index.insert(key.clone(), idx);
        self.attach_front(idx);
    }

    fn record_removal(&mut self, key: &Arc<CacheKey>) {
        let idx = self
            .index
            .remove(key)
            .expect("Key must exist in eviction strategy");

        self.detach(idx);
        self.slab[idx] = None;
        self.free.push(idx);
    }

    fn record_hit(&mut self, key: &CacheKey) {
        if let Some(&idx) = self.index.get(key) {
            self.detach(idx);
            self.attach_front(idx);
        }
    }

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn plan_eviction<F>(
        &self,
        current_size: usize,
        required_space: usize,
        mut is_pinned: F,
    ) -> Result<EvictionPlan>
    where
        F: FnMut(&Arc<CacheKey>) -> bool,
    {
        let needed = (current_size + required_space).saturating_sub(self.capacity);

        if needed == 0 {
            return Ok(EvictionPlan {
                keys_to_remove: vec![],
                freed_bytes: 0,
            });
        }

        let mut plan = EvictionPlan {
            keys_to_remove: vec![],
            freed_bytes: 0,
        };
        let mut expired_keys = HashSet::new();

        let mut cursor = self.head;
        while let Some(idx) = cursor {
            let node = self.node(idx);

            if node.cache_hint.is_expired() {
                plan.keys_to_remove.push(node.key.clone());
                expired_keys.insert(node.key.clone());

                if !is_pinned(&node.key) {
                    plan.freed_bytes += node.size;
                }
            }

            cursor = node.next;
        }

        if plan.freed_bytes >= needed {
            return Ok(plan);
        }

        let mut cursor = self.tail;
        while let Some(idx) = cursor {
            let node = self.node(idx);

            if !expired_keys.contains(&node.key) && !is_pinned(&node.key) {
                plan.keys_to_remove.push(node.key.clone());
                plan.freed_bytes += node.size;

                if plan.freed_bytes >= needed {
                    return Ok(plan);
                }
            }

            cursor = node.prev;
        }

        Ok(plan)
    }
}

#[cfg(test)]
mod eviction_strategy_tests {
    use super::{CacheKey, EvictionStrategy, FifoEvictionStrategy, LruEvictionStrategy, TileIndex};
    use geoengine_datatypes::primitives::{CacheExpiration, CacheHint, TimeInterval};
    use std::sync::Arc;

    fn expired_hint() -> CacheHint {
        CacheHint::with_created_and_expires(
            geoengine_datatypes::primitives::DateTime::new_utc(2000, 1, 1, 0, 0, 0),
            CacheExpiration::from(geoengine_datatypes::primitives::DateTime::new_utc(
                2000, 1, 1, 0, 0, 0,
            )),
        )
    }

    fn key(name: &str) -> CacheKey {
        CacheKey::Tile((
            crate::engine::CanonicOperatorName::new(&name).expect("must serialize"),
            0u32,
            TimeInterval::default(),
            TileIndex::from([0, 0]),
            [512, 512],
        ))
    }

    #[test]
    fn fifo_evicts_expired_pinned_key_without_counting_its_bytes_as_freed() {
        let mut strategy = FifoEvictionStrategy::new(100);
        let key_a = key("a");
        let key_b = key("b");

        let key_a_arc = Arc::new(key_a.clone());
        let key_b_arc = Arc::new(key_b.clone());
        strategy.record_access(&key_a_arc, 40, expired_hint());
        strategy.record_access(&key_b_arc, 60, CacheHint::max_duration());

        let plan = strategy
            .plan_eviction(100, 50, |k| k.as_ref() == &key_a)
            .unwrap();

        assert_eq!(plan.keys_to_remove, vec![key_a_arc, key_b_arc]);
        assert_eq!(plan.freed_bytes, 60);
    }

    #[test]
    fn fifo_expired_unpinned_key_alone_can_satisfy_required_space() {
        let mut strategy = FifoEvictionStrategy::new(100);
        let key_a = key("a");
        let key_b = key("b");

        let key_a_arc = Arc::new(key_a.clone());
        let key_b_arc = Arc::new(key_b.clone());
        strategy.record_access(&key_a_arc, 40, expired_hint());
        strategy.record_access(&key_b_arc, 60, CacheHint::max_duration());

        let plan = strategy.plan_eviction(100, 30, |_| false).unwrap();

        assert_eq!(plan.keys_to_remove, vec![key_a_arc]);
        assert_eq!(plan.freed_bytes, 40);
    }

    #[test]
    fn lru_evicts_expired_pinned_key_without_counting_its_bytes_as_freed() {
        let mut strategy = LruEvictionStrategy::new(100);
        let key_a = key("a");
        let key_b = key("b");
        let key_c = key("c");

        let key_a_arc = Arc::new(key_a.clone());
        let key_b_arc = Arc::new(key_b.clone());
        let key_c_arc = Arc::new(key_c.clone());
        strategy.record_access(&key_a_arc, 40, expired_hint());
        strategy.record_access(&key_b_arc, 30, CacheHint::max_duration());
        strategy.record_access(&key_c_arc, 30, CacheHint::max_duration());

        strategy.record_hit(&key_c);

        let plan = strategy
            .plan_eviction(100, 20, |k| k.as_ref() == &key_a)
            .unwrap();

        assert_eq!(plan.keys_to_remove, vec![key_a_arc, key_b_arc]);
        assert_eq!(plan.freed_bytes, 30);
    }

    #[test]
    fn fifo_correct_eviction_target_with_partial_cache() {
        let mut strategy = FifoEvictionStrategy::new(100);
        let key_a = key("a");
        let key_b = key("b");

        let key_a_arc = Arc::new(key_a.clone());
        let key_b_arc = Arc::new(key_b.clone());
        strategy.record_access(&key_a_arc, 60, CacheHint::max_duration());
        strategy.record_access(&key_b_arc, 20, CacheHint::max_duration());

        let plan = strategy.plan_eviction(60, 70, |_| false).unwrap();

        assert_eq!(plan.keys_to_remove, vec![key_a_arc]);
        assert_eq!(plan.freed_bytes, 60);
    }

    #[test]
    fn lru_correct_eviction_target_with_partial_cache() {
        let mut strategy = LruEvictionStrategy::new(100);
        let key_a = key("a");
        let key_b = key("b");
        let key_c = key("c");

        let key_a_arc = Arc::new(key_a.clone());
        let key_b_arc = Arc::new(key_b.clone());
        let key_c_arc = Arc::new(key_c.clone());
        strategy.record_access(&key_a_arc, 60, CacheHint::max_duration());
        strategy.record_access(&key_b_arc, 20, CacheHint::max_duration());
        strategy.record_access(&key_c_arc, 10, CacheHint::max_duration());

        strategy.record_hit(&key_c);

        let plan = strategy.plan_eviction(60, 70, |_| false).unwrap();

        assert_eq!(plan.keys_to_remove, vec![key_a_arc]);
        assert_eq!(plan.freed_bytes, 60);
    }
}

struct SizeTrackedEntry<SF> {
    value: SF,
    size: usize,
    total_size: Arc<AtomicUsize>,
}

impl<SF> SizeTrackedEntry<SF> {
    fn new(value: SF, size: usize, total_size: Arc<AtomicUsize>) -> Self {
        total_size.fetch_add(size, Ordering::SeqCst);
        Self {
            value,
            size,
            total_size,
        }
    }
}

impl<SF> std::ops::Deref for SizeTrackedEntry<SF> {
    type Target = SF;

    fn deref(&self) -> &SF {
        &self.value
    }
}

impl<SF> Drop for SizeTrackedEntry<SF> {
    fn drop(&mut self) {
        self.total_size.fetch_sub(self.size, Ordering::SeqCst);
    }
}

/// The entries and their eviction order. Both locks are taken in this order and never held
/// across an `.await`: a future that is not polled again, e.g. in a stream nobody reads, must not
/// keep the cache locked.
pub struct InMemoryCacheStore<SF, ES> {
    cache: RwLock<HashMap<Arc<CacheKey>, Arc<SizeTrackedEntry<SF>>>>,
    eviction_strategy: Mutex<ES>,
    total_size: Arc<AtomicUsize>,
    /// Keys whose value an insert is storing, so that concurrent inserts of the same key, e.g. of
    /// callers that got the same result, store it once. Never locked together with the others.
    storing: DashSet<Arc<CacheKey>>,
    /// See [`NewRasterCacheEnum::block_reads`].
    block_reads: SingleRead<BlockKey, UnitRead>,
    counters: CacheCounters,
}

#[derive(Default)]
struct CacheCounters {
    hits: AtomicU64,
    misses: AtomicU64,
    stored: AtomicU64,
    inserts_joined: AtomicU64,
}

/// What a cache was asked since it was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    /// inserts that stored their value
    pub stored: u64,
    /// inserts of a key that another insert stored or is storing
    pub inserts_joined: u64,
    /// block reads that waited for a read of the same unit another caller had started
    pub reads_joined: u64,
}

impl<SF, ES> InMemoryCacheStore<SF, ES> {
    fn stats(&self) -> CacheStats {
        let counters = &self.counters;
        CacheStats {
            hits: counters.hits.load(Ordering::Relaxed),
            misses: counters.misses.load(Ordering::Relaxed),
            stored: counters.stored.load(Ordering::Relaxed),
            inserts_joined: counters.inserts_joined.load(Ordering::Relaxed),
            reads_joined: self.block_reads.joined(),
        }
    }
}

/// Claims a key in [`InMemoryCacheStore::storing`] and releases it when the insert ends, also if
/// it is cancelled.
struct StoringGuard<'a> {
    storing: &'a DashSet<Arc<CacheKey>>,
    key: Arc<CacheKey>,
}

impl<'a> StoringGuard<'a> {
    /// `None` if another insert stores the key.
    fn claim(storing: &'a DashSet<Arc<CacheKey>>, key: &Arc<CacheKey>) -> Option<Self> {
        let claimed = storing.insert(key.clone());
        claimed.then(|| Self {
            storing,
            key: key.clone(),
        })
    }
}

impl Drop for StoringGuard<'_> {
    fn drop(&mut self) {
        self.storing.remove(&self.key);
    }
}

impl<SF, ES> InMemoryCacheStore<SF, ES> {
    fn clear(&self)
    where
        ES: EvictionStrategy,
    {
        // clearing leaves a consistent state even after a panic
        let mut cache = safe_write_rwlock(&self.cache);
        let mut strategy = safe_lock_mutex(&self.eviction_strategy);
        strategy.clear();
        cache.clear();
    }
}

/// What the cache stores: the tiles of operators and the decoded blocks of files that GDAL
/// sources read.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum CacheKey {
    Tile(TileKey),
    Block(BlockKey),
}

/// The tile size is part of the key, as the same operator can change its tile size, e.g. when its
/// dataset is updated.
type TileKey = (
    CanonicOperatorName,
    Band,
    TimeInterval,
    TileIndex,
    TileShape,
);
type Band = u32;
type TileIndex = GridIdx2D;
type TileShape = [usize; 2];

/// A block of one level of a file band, decoded as one data type.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BlockKey {
    /// the file and everything that changes how it is read, e.g. its band and no-data value
    pub file: Arc<str>,
    /// the level is this many times coarser than the full resolution
    pub factor: NonZeroUsize,
    /// block index, y then x
    pub block: [usize; 2],
    pub data_type: RasterDataType,
}

fn cache_key_byte_size(key: &CacheKey) -> usize {
    std::mem::size_of_val(key)
        + match key {
            CacheKey::Tile(tile) => tile.0.heap_byte_size(),
            CacheKey::Block(block) => block.file.len(),
        }
}

trait StorageFormat: Send + Sync + Sized + 'static {
    fn store(tile: TypedRasterTile2D) -> impl std::future::Future<Output = Result<Self>> + Send;

    /// Takes the entry, not a copy of its value, into the thread that decompresses it.
    fn load(
        entry: Arc<SizeTrackedEntry<Self>>,
    ) -> impl std::future::Future<Output = Result<TypedRasterTile2D>> + Send;

    fn byte_size(&self) -> impl std::future::Future<Output = Result<usize>> + Send;

    fn is_expired(&self) -> impl std::future::Future<Output = bool> + Send;
}

#[derive(Clone)]
pub enum TypedRasterTile2D {
    I8(RasterTile2D<i8>),
    I16(RasterTile2D<i16>),
    I32(RasterTile2D<i32>),
    I64(RasterTile2D<i64>),
    U8(RasterTile2D<u8>),
    U16(RasterTile2D<u16>),
    U32(RasterTile2D<u32>),
    U64(RasterTile2D<u64>),
    F32(RasterTile2D<f32>),
    F64(RasterTile2D<f64>),
}

impl TypedRasterTile2D {
    fn cache_hint(&self) -> CacheHint {
        match self {
            TypedRasterTile2D::I8(tile) => tile.cache_hint,
            TypedRasterTile2D::I16(tile) => tile.cache_hint,
            TypedRasterTile2D::I32(tile) => tile.cache_hint,
            TypedRasterTile2D::I64(tile) => tile.cache_hint,
            TypedRasterTile2D::U8(tile) => tile.cache_hint,
            TypedRasterTile2D::U16(tile) => tile.cache_hint,
            TypedRasterTile2D::U32(tile) => tile.cache_hint,
            TypedRasterTile2D::U64(tile) => tile.cache_hint,
            TypedRasterTile2D::F32(tile) => tile.cache_hint,
            TypedRasterTile2D::F64(tile) => tile.cache_hint,
        }
    }
}

#[derive(Clone)]
pub enum TypedCompressedRasterTile2D {
    I8(CompressedRasterTile2D<i8>),
    I16(CompressedRasterTile2D<i16>),
    I32(CompressedRasterTile2D<i32>),
    I64(CompressedRasterTile2D<i64>),
    U8(CompressedRasterTile2D<u8>),
    U16(CompressedRasterTile2D<u16>),
    U32(CompressedRasterTile2D<u32>),
    U64(CompressedRasterTile2D<u64>),
    F32(CompressedRasterTile2D<f32>),
    F64(CompressedRasterTile2D<f64>),
}

impl StorageFormat for TypedCompressedRasterTile2D {
    async fn store(tile: TypedRasterTile2D) -> Result<Self> {
        tokio::task::spawn_blocking(move || match tile {
            TypedRasterTile2D::I8(tile) => Ok(TypedCompressedRasterTile2D::I8(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::I16(tile) => Ok(TypedCompressedRasterTile2D::I16(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::I32(tile) => Ok(TypedCompressedRasterTile2D::I32(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::I64(tile) => Ok(TypedCompressedRasterTile2D::I64(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::U8(tile) => Ok(TypedCompressedRasterTile2D::U8(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::U16(tile) => Ok(TypedCompressedRasterTile2D::U16(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::U32(tile) => Ok(TypedCompressedRasterTile2D::U32(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::U64(tile) => Ok(TypedCompressedRasterTile2D::U64(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::F32(tile) => Ok(TypedCompressedRasterTile2D::F32(
                CompressedRasterTile2D::compress_tile(tile),
            )),
            TypedRasterTile2D::F64(tile) => Ok(TypedCompressedRasterTile2D::F64(
                CompressedRasterTile2D::compress_tile(tile),
            )),
        })
        .await
        .map_err(|source| CacheError::CouldNotRunCompressionTask { source })?
    }

    async fn load(entry: Arc<SizeTrackedEntry<Self>>) -> Result<TypedRasterTile2D> {
        tokio::task::spawn_blocking(move || match &entry.value {
            TypedCompressedRasterTile2D::I8(compressed) => Ok(TypedRasterTile2D::I8(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::I16(compressed) => Ok(TypedRasterTile2D::I16(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::I32(compressed) => Ok(TypedRasterTile2D::I32(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::I64(compressed) => Ok(TypedRasterTile2D::I64(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::U8(compressed) => Ok(TypedRasterTile2D::U8(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::U16(compressed) => Ok(TypedRasterTile2D::U16(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::U32(compressed) => Ok(TypedRasterTile2D::U32(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::U64(compressed) => Ok(TypedRasterTile2D::U64(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::F32(compressed) => Ok(TypedRasterTile2D::F32(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
            TypedCompressedRasterTile2D::F64(compressed) => Ok(TypedRasterTile2D::F64(
                CompressedRasterTile2D::decompress_tile(compressed)?,
            )),
        })
        .await
        .map_err(|source| CacheError::CouldNotRunDecompressionTask { source })?
    }

    fn byte_size(&self) -> impl std::future::Future<Output = Result<usize>> + Send {
        let size = match self {
            TypedCompressedRasterTile2D::I8(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::I16(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::I32(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::I64(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::U8(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::U16(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::U32(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::U64(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::F32(compressed) => compressed.byte_size(),
            TypedCompressedRasterTile2D::F64(compressed) => compressed.byte_size(),
        };
        std::future::ready(Ok(size))
    }

    fn is_expired(&self) -> impl std::future::Future<Output = bool> + Send {
        let expired = match self {
            TypedCompressedRasterTile2D::I8(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::I16(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::I32(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::I64(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::U8(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::U16(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::U32(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::U64(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::F32(compressed) => compressed.cache_hint.is_expired(),
            TypedCompressedRasterTile2D::F64(compressed) => compressed.cache_hint.is_expired(),
        };
        std::future::ready(expired)
    }
}

#[async_trait]
impl<SF, ES> CacheStore for InMemoryCacheStore<SF, ES>
where
    SF: StorageFormat,
    ES: EvictionStrategy,
{
    type SF = SizeTrackedEntry<SF>;
    type ES = ES;

    async fn get(&self, key: &CacheKey) -> Result<Option<Arc<Self::SF>>> {
        let hit = {
            let cache = safe_read_rwlock(&self.cache);
            cache.get(key).map(Arc::clone)
        };

        if let Some(entry) = &hit {
            if entry.value.is_expired().await {
                let mut cache = safe_write_rwlock(&self.cache);
                let mut eviction_strategy = safe_lock_mutex(&self.eviction_strategy);

                if cache.contains_key(key) {
                    let arc_key = Arc::new(key.clone());
                    cache.remove(key);
                    eviction_strategy.record_removal(&arc_key);
                }

                self.counters.misses.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }

            safe_lock_mutex(&self.eviction_strategy).record_hit(key);
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.misses.fetch_add(1, Ordering::Relaxed);
        }

        Ok(hit)
    }

    async fn insert(&self, key: Arc<CacheKey>, tile: TypedRasterTile2D) -> Result<()> {
        {
            let cache = safe_read_rwlock(&self.cache);
            if cache.contains_key(&key) {
                safe_lock_mutex(&self.eviction_strategy).record_hit(&key);
                self.counters.inserts_joined.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
        }
        let Some(_storing) = StoringGuard::claim(&self.storing, &key) else {
            self.counters.inserts_joined.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        };

        let cache_hint = tile.cache_hint();
        let value = SF::store(tile).await?;
        let value_size = value.byte_size().await?;

        let key_size = cache_key_byte_size(&key);
        let required_space = value_size + key_size;

        let mut cache = safe_write_rwlock(&self.cache);
        if cache.contains_key(&key) {
            self.counters.inserts_joined.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let mut eviction_strategy = safe_lock_mutex(&self.eviction_strategy);
        let current_size = self.total_size.load(Ordering::SeqCst);

        let eviction_plan =
            eviction_strategy.plan_eviction(current_size, required_space, |key| {
                cache.get(key).is_none_or(|sf| Arc::strong_count(sf) > 1)
            })?;

        let needed = (current_size + required_space).saturating_sub(eviction_strategy.capacity());
        if eviction_plan.freed_bytes < needed {
            return Err(CacheError::NotEnoughSpaceInCache.into());
        }

        for evict_key in eviction_plan.keys_to_remove {
            cache.remove(&evict_key);
            eviction_strategy.record_removal(&evict_key);
        }

        eviction_strategy.record_access(&key, required_space, cache_hint);
        cache.insert(
            key,
            Arc::new(SizeTrackedEntry::new(
                value,
                required_space,
                self.total_size.clone(),
            )),
        );
        self.counters.stored.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// Tiles a query looks up or computes at the same time, like the read-ahead of the GDAL sources.
const TILE_READ_AHEAD: usize = 16;

pub struct RasterCacheOperator<Source>
where
    Source: InitializedRasterOperator,
{
    source: Source,
}

impl<Source> RasterCacheOperator<Source>
where
    Source: InitializedRasterOperator,
{
    pub fn wrap_operator(source: Source) -> RasterCacheOperator<Source> {
        Self { source }
    }
}

struct WorkItem {
    band: Band,
    tile_info: TileInformation,
}

impl<Source> InitializedRasterOperator for RasterCacheOperator<Source>
where
    Source: InitializedRasterOperator,
{
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.source.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source_qp = self.source.query_processor()?;

        Ok(match source_qp {
            TypedRasterQueryProcessor::U8(s) => TypedRasterQueryProcessor::U8(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::U16(s) => TypedRasterQueryProcessor::U16(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::U32(s) => TypedRasterQueryProcessor::U32(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::U64(s) => TypedRasterQueryProcessor::U64(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::I8(s) => TypedRasterQueryProcessor::I8(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::I16(s) => TypedRasterQueryProcessor::I16(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::I32(s) => TypedRasterQueryProcessor::I32(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::I64(s) => TypedRasterQueryProcessor::I64(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::F32(s) => TypedRasterQueryProcessor::F32(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
            TypedRasterQueryProcessor::F64(s) => TypedRasterQueryProcessor::F64(
                RasterCacheQueryProcessor::boxed_new(s, self.canonic_name()),
            ),
        })
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.source.canonic_name()
    }

    fn name(&self) -> &'static str {
        self.source.name()
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.source.path()
    }

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.source.optimize(resolution)
    }
}

struct RasterCacheQueryProcessor<T>
where
    T: Pixel + SupportedRasterDataType,
{
    source: BoxRasterQueryProcessor<T>,
    canonic_operator_name: CanonicOperatorName,
}
impl<T> RasterCacheQueryProcessor<T>
where
    T: Pixel + SupportedRasterDataType,
{
    fn boxed_new(
        source: BoxRasterQueryProcessor<T>,
        canonic_operator_name: CanonicOperatorName,
    ) -> BoxRasterQueryProcessor<T> {
        // the same operator can change its tile origin, e.g. when its dataset is updated
        let canonic_operator_name =
            canonic_operator_name.with_tile_origin(&source.result_descriptor().spatial_grid);
        Box::new(Self {
            source,
            canonic_operator_name,
        })
    }

    fn result_stream<'a>(
        &'a self,
        time_intervals: Pin<Box<dyn Stream<Item = Result<TimeInterval>> + Send + 'a>>,
        work: Vec<WorkItem>,
        ctx: &'a dyn QueryContext,
    ) -> Pin<Box<dyn Stream<Item = Result<RasterTile2D<T>>> + Send + 'a>> {
        let work = Arc::new(work);

        Box::pin(time_intervals.flat_map(
            move |time_interval| -> Pin<
                Box<dyn Stream<Item=Result<RasterTile2D<T>>> + Send + 'a>,
            >   {
                let work = work.clone();

                let time_interval = match time_interval {
                    Ok(time_interval) => time_interval,
                    Err(err) => {
                        let message = err.to_string();

                        return Box::pin(stream::iter(
                            iter::once(0).chain(1..work.len()).map(move |_| {
                                Err(CacheError::TimeQueryFailed { message: message.clone() }.into())
                            })
                        ));
                    }
                };

                Box::pin(
                    stream::iter(0..work.len())
                        .map(move |idx| {
                            let work = work.clone();
                            async move { self.cached_tile(&work[idx], time_interval, ctx).await }
                        })
                        .buffered(TILE_READ_AHEAD),
                )
            },
        ))
    }

    async fn cached_tile(
        &self,
        job: &WorkItem,
        time_interval: TimeInterval,
        ctx: &dyn QueryContext,
    ) -> Result<RasterTile2D<T>> {
        let key = CacheKey::Tile((
            self.canonic_operator_name.clone(),
            job.band,
            time_interval,
            job.tile_info.global_upper_left_pixel_idx(),
            job.tile_info.tile_size.into_inner(),
        ));

        let cache_store = ctx
            .new_raster_cache()
            .expect("Cache should have been created for this operator");

        if let Some(stored_tile) = cache_store.get(&key).await? {
            tracing::trace!("Cache HIT for tile {:?}", key);
            return T::map_enum_to_tile(StorageFormat::load(stored_tile).await?);
        }
        tracing::trace!("Cache MISS for tile {:?}", key);

        let mut stream = self
            .source
            .query(
                RasterQueryRectangle::new(
                    job.tile_info.global_pixel_bounds(),
                    time_interval,
                    BandSelection::new_single(job.band),
                ),
                ctx,
            )
            .await?;
        let tile = stream
            .next()
            .await
            .ok_or(CacheError::SourceProducedNoTile)??;

        let tile_to_cache = T::map_tile_to_enum(tile.clone());
        if let Err(err) = cache_store.insert(key, tile_to_cache).await {
            tracing::warn!("Failed to populate raster cache: {err}");
        }
        Ok(tile)
    }
}
#[async_trait]
impl<T> QueryProcessor for RasterCacheQueryProcessor<T>
where
    T: Pixel + SupportedRasterDataType,
{
    type Output = RasterTile2D<T>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let result_descriptor = self.result_descriptor();

        let time_intervals = self.time_query(query.time_interval(), ctx).await?;
        let bands = query.attributes().clone();

        let tile_info_iterator = result_descriptor
            .tiling_grid_definition()
            .generate_data_tiling_strategy()
            .tile_information_iterator_from_pixel_bounds(query.spatial_bounds());

        let work: Vec<WorkItem> = tile_info_iterator
            .flat_map(|tile_info| {
                bands
                    .as_vec()
                    .into_iter()
                    .map(move |band| WorkItem { band, tile_info })
            })
            .collect();

        let res = self.result_stream(time_intervals, work, ctx);

        Ok(res)
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.source.result_descriptor()
    }
}
#[async_trait]
impl<T> RasterQueryProcessor for RasterCacheQueryProcessor<T>
where
    T: Pixel + SupportedRasterDataType,
{
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.source.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
        self.source.footprint_query(query, detail, ctx).await
    }
}

/// Converts between the values of one pixel type and the enums over all pixel types that the cache
/// stores: tiles as [`TypedRasterTile2D`], block units as [`UnitRead`]. Implemented for all
/// [`Pixel`] types; the conversion back fails if the enum holds another pixel type.
pub trait SupportedRasterDataType {
    fn map_enum_to_tile(tile: TypedRasterTile2D) -> Result<RasterTile2D<Self>>
    where
        Self: Sized;

    fn map_tile_to_enum(tile: RasterTile2D<Self>) -> TypedRasterTile2D
    where
        Self: Sized;

    fn map_unit_to_enum(unit: UnitResult<Self>) -> UnitRead
    where
        Self: Sized + Pixel;

    /// # Errors
    /// Returns an error if the unit has another pixel type; unreachable for units read under a
    /// [`BlockKey`], whose data type is the pixel type.
    fn map_enum_to_unit(unit: UnitRead) -> Result<UnitResult<Self>>
    where
        Self: Sized + Pixel;
}

macro_rules! supported_raster_data_type_impl {
    ( $($ty:ty, $variant:ident),* ) => {
        $(
            impl SupportedRasterDataType for $ty {
                fn map_enum_to_tile(tile: TypedRasterTile2D) -> Result<RasterTile2D<Self>> {
                    match tile {
                        TypedRasterTile2D::$variant(tile) => Ok(tile),
                        _ => Err(CacheError::InvalidTypeForRetrieval.into()),
                    }
                }

                fn map_tile_to_enum(tile: RasterTile2D<Self>) -> TypedRasterTile2D {
                    return TypedRasterTile2D::$variant(tile);
                }

                fn map_unit_to_enum(unit: UnitResult<Self>) -> UnitRead {
                    UnitRead::$variant(unit)
                }

                fn map_enum_to_unit(unit: UnitRead) -> Result<UnitResult<Self>> {
                    match unit {
                        UnitRead::$variant(unit) => Ok(unit),
                        _ => Err(CacheError::InvalidTypeForRetrieval.into()),
                    }
                }
            }
        )*
    };
}

supported_raster_data_type_impl!(
    i8, I8, i16, I16, i32, I32, i64, I64, u8, U8, u16, U16, u32, U32, u64, U64, f32, F32, f64, F64
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        ChunkByteSize, MockExecutionContext, RasterBandDescriptors, RasterOperator,
        SpatialGridDescriptor, TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use geoengine_datatypes::primitives::{Coordinate2D, TimeInstance};
    use geoengine_datatypes::raster::{
        BoundedGrid, GeoTransform, Grid2D, GridIdx2D, GridOrEmpty2D, MaskedGrid2D, RasterDataType,
        TileIdx, TileSize, TilingSpecification,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use std::str::FromStr;

    fn make_cache_key(band: u32, idx: isize) -> CacheKey {
        CacheKey::Tile((
            CanonicOperatorName::new(&"test_op").unwrap(),
            band,
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2014-01-01T00:00:00.000Z").unwrap(),
                TimeInstance::from_str("2014-01-02T00:00:00.000Z").unwrap(),
            ),
            GridIdx2D::new([idx, 0]),
            [512, 512],
        ))
    }

    #[test]
    fn test_cache_enum_variants() {
        let _fifo = NewRasterCacheEnum::new_fifo(1_000_000);
        let _lru = NewRasterCacheEnum::new_lru(1_000_000);
    }

    #[test]
    fn test_cache_key_byte_size_includes_operator_name_heap_size() {
        let key = make_cache_key(0, 0);
        let CacheKey::Tile(tile_key) = &key else {
            unreachable!("a tile key")
        };

        assert_eq!(
            cache_key_byte_size(&key),
            std::mem::size_of_val(&key) + tile_key.0.heap_byte_size()
        );
        assert!(cache_key_byte_size(&key) > std::mem::size_of_val(&key));
    }

    #[tokio::test]
    async fn test_cache_miss_returns_none() {
        let cache = NewRasterCacheEnum::new_lru(1_000_000);
        let key = make_cache_key(0, 0);
        let retrieved = cache.get(&key).await.unwrap();
        assert!(retrieved.is_none(), "Non-existent key should return None");
    }

    #[tokio::test]
    async fn test_concurrent_cache_operations() {
        let cache = Arc::new(NewRasterCacheEnum::new_lru(10_000_000));
        let mut handles = Vec::new();

        for i in 0..10 {
            let cache_clone = cache.clone();
            let handle = tokio::spawn(async move {
                let key = make_cache_key(0, i as isize);
                let result = cache_clone.get(&key).await.unwrap();
                assert!(result.is_none(), "Concurrent access should work safely");
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await.unwrap();
        }
    }

    fn make_tile(fill_value: u8, cache_hint: CacheHint) -> TypedRasterTile2D {
        let grid: GridOrEmpty2D<u8> = Grid2D::new_filled([2, 2].into(), fill_value).into();
        TypedRasterTile2D::U8(RasterTile2D::new(
            TimeInterval::default(),
            TileIdx::new_y_x(0, 0),
            0,
            GeoTransform::test_default(),
            grid,
            cache_hint,
        ))
    }

    #[tokio::test]
    async fn it_skips_storing_a_key_that_another_insert_stores() {
        let cache = NewRasterCacheEnum::new_lru(1 << 20);
        let NewRasterCacheEnum::InMemoryCompressedRasterTile2DLru(lru) = &cache else {
            unreachable!("new_lru builds an LRU cache");
        };
        let key = make_cache_key(0, 0);

        let other_insert = StoringGuard::claim(&lru.store.storing, &Arc::new(key.clone())).unwrap();
        cache
            .insert(key.clone(), make_tile(1, CacheHint::max_duration()))
            .await
            .unwrap();
        assert!(cache.get(&key).await.unwrap().is_none());

        drop(other_insert);
        cache
            .insert(key.clone(), make_tile(1, CacheHint::max_duration()))
            .await
            .unwrap();
        assert!(cache.get(&key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn it_clears_tiles_and_preserves_pinned_accounting() {
        for cache in [
            NewRasterCacheEnum::new_fifo(1_000_000),
            NewRasterCacheEnum::new_lru(1_000_000),
        ] {
            let key = make_cache_key(0, 0);
            cache
                .insert(key.clone(), make_tile(1, CacheHint::max_duration()))
                .await
                .unwrap();
            let pinned = cache.get(&key).await.unwrap().unwrap();
            let size = cache.byte_size();
            assert!(size > 0);
            cache.clear();
            assert!(cache.get(&key).await.unwrap().is_none());
            assert_eq!(cache.byte_size(), size);
            drop(pinned);
            assert_eq!(cache.byte_size(), 0);
            cache
                .insert(key.clone(), make_tile(2, CacheHint::max_duration()))
                .await
                .unwrap();
            assert!(cache.get(&key).await.unwrap().is_some());
            cache.clear();
            assert_eq!(cache.byte_size(), 0);
        }
    }

    async fn tile_byte_size(tile: &TypedRasterTile2D) -> usize {
        let probe = NewRasterCacheEnum::new_fifo(usize::MAX / 2);
        probe
            .insert(make_cache_key(0, 0), tile.clone())
            .await
            .unwrap();
        probe.byte_size()
    }

    async fn assert_insert_and_get_roundtrip(make_cache: impl Fn(usize) -> NewRasterCacheEnum) {
        let tile = make_tile(42, CacheHint::max_duration());
        let size = tile_byte_size(&tile).await;
        let cache = make_cache(size);
        let key = make_cache_key(0, 0);

        cache.insert(key.clone(), tile.clone()).await.unwrap();

        let entry = cache
            .get(&key)
            .await
            .unwrap()
            .expect("tile should be cached");
        let loaded = StorageFormat::load(entry).await.unwrap();

        match (loaded, tile) {
            (TypedRasterTile2D::U8(loaded), TypedRasterTile2D::U8(original)) => {
                assert_eq!(loaded, original);
            }
            _ => panic!("unexpected tile type"),
        }
        assert_eq!(cache.byte_size(), size);
    }

    #[tokio::test]
    async fn it_counts_hits_misses_and_joined_inserts() {
        let cache = NewRasterCacheEnum::new_lru(1 << 20);
        let key = make_cache_key(0, 0);
        let tile = make_tile(42, CacheHint::max_duration());

        assert!(cache.get(&key).await.unwrap().is_none());
        cache.insert(key.clone(), tile.clone()).await.unwrap();
        cache.insert(key.clone(), tile).await.unwrap();
        assert!(cache.get(&key).await.unwrap().is_some());

        assert_eq!(
            cache.stats(),
            CacheStats {
                hits: 1,
                misses: 1,
                stored: 1,
                inserts_joined: 1,
                reads_joined: 0,
            }
        );
    }

    #[tokio::test]
    async fn test_insert_and_get_roundtrip_fifo() {
        assert_insert_and_get_roundtrip(NewRasterCacheEnum::new_fifo).await;
    }

    #[tokio::test]
    async fn test_insert_and_get_roundtrip_lru() {
        assert_insert_and_get_roundtrip(NewRasterCacheEnum::new_lru).await;
    }

    #[tokio::test]
    async fn test_fifo_evicts_oldest_insertion_ignoring_recent_access() {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());
        let tile_c = make_tile(3, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);
        let key_c = make_cache_key(0, 2);

        let cache = NewRasterCacheEnum::new_fifo(size_a + size_b);

        cache.insert(key_a.clone(), tile_a).await.unwrap();
        cache.insert(key_b.clone(), tile_b).await.unwrap();

        assert!(cache.get(&key_a).await.unwrap().is_some());

        cache.insert(key_c.clone(), tile_c).await.unwrap();

        assert!(
            cache.get(&key_a).await.unwrap().is_none(),
            "FIFO must evict the oldest-inserted entry even though it was just accessed"
        );
        assert!(cache.get(&key_c).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_lru_evicts_least_recently_used_not_oldest() {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());
        let tile_c = make_tile(3, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);
        let key_c = make_cache_key(0, 2);

        let cache = NewRasterCacheEnum::new_lru(size_a + size_b);

        cache.insert(key_a.clone(), tile_a).await.unwrap();
        cache.insert(key_b.clone(), tile_b).await.unwrap();

        assert!(cache.get(&key_a).await.unwrap().is_some());

        cache.insert(key_c.clone(), tile_c).await.unwrap();

        assert!(
            cache.get(&key_b).await.unwrap().is_none(),
            "LRU must evict the least recently used entry, not the oldest-inserted one"
        );
        assert!(cache.get(&key_a).await.unwrap().is_some());
        assert!(cache.get(&key_c).await.unwrap().is_some());
    }

    async fn assert_pinned_entry_blocks_eviction_until_dropped(
        make_cache: impl Fn(usize) -> NewRasterCacheEnum,
    ) {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);

        let cache = make_cache(size_a.max(size_b));

        cache.insert(key_a.clone(), tile_a).await.unwrap();

        let pinned = cache
            .get(&key_a)
            .await
            .unwrap()
            .expect("A should be cached");
        assert!(
            Arc::strong_count(&pinned) > 1,
            "the cache and the held reference should both own an Arc to the entry"
        );

        assert!(
            cache.insert(key_b.clone(), tile_b.clone()).await.is_err(),
            "insert must fail while the only evictable entry is pinned"
        );
        assert!(
            cache.get(&key_a).await.unwrap().is_some(),
            "a failed insert must not disturb the still-pinned entry"
        );

        drop(pinned);

        cache.insert(key_b.clone(), tile_b).await.unwrap();

        assert!(
            cache.get(&key_a).await.unwrap().is_none(),
            "A should now have been evicted to make room for B"
        );
        assert!(cache.get(&key_b).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_pinned_entry_blocks_eviction_until_dropped_fifo() {
        assert_pinned_entry_blocks_eviction_until_dropped(NewRasterCacheEnum::new_fifo).await;
    }

    #[tokio::test]
    async fn test_pinned_entry_blocks_eviction_until_dropped_lru() {
        assert_pinned_entry_blocks_eviction_until_dropped(NewRasterCacheEnum::new_lru).await;
    }

    async fn assert_repeated_insert_of_same_key_does_not_corrupt_eviction_state(
        make_cache: impl Fn(usize) -> NewRasterCacheEnum,
    ) {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);

        let cache = make_cache(size_a.max(size_b));

        cache.insert(key_a.clone(), tile_a.clone()).await.unwrap();
        cache.insert(key_a.clone(), tile_a.clone()).await.unwrap();

        assert_eq!(
            cache.byte_size(),
            size_a,
            "re-inserting the same key must not double-count its bytes"
        );

        cache.insert(key_b.clone(), tile_b).await.unwrap();

        assert!(cache.get(&key_a).await.unwrap().is_none());
        assert!(cache.get(&key_b).await.unwrap().is_some());
        assert_eq!(cache.byte_size(), size_b);
    }

    #[tokio::test]
    async fn test_repeated_insert_of_same_key_does_not_corrupt_eviction_state_fifo() {
        assert_repeated_insert_of_same_key_does_not_corrupt_eviction_state(
            NewRasterCacheEnum::new_fifo,
        )
        .await;
    }

    #[tokio::test]
    async fn test_repeated_insert_of_same_key_does_not_corrupt_eviction_state_lru() {
        assert_repeated_insert_of_same_key_does_not_corrupt_eviction_state(
            NewRasterCacheEnum::new_lru,
        )
        .await;
    }

    #[tokio::test]
    async fn test_expired_entry_lazy_evicted_on_get() {
        let tile_a = make_tile(1, CacheHint::seconds(0));
        let tile_b = make_tile(2, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);

        let cache = NewRasterCacheEnum::new_lru(size_a + size_b);

        cache.insert(key_a.clone(), tile_a).await.unwrap();
        assert_eq!(
            cache.byte_size(),
            size_a,
            "tile_a should be cached initially"
        );

        cache.insert(key_b.clone(), tile_b).await.unwrap();
        assert_eq!(
            cache.byte_size(),
            size_a + size_b,
            "both tiles should be cached"
        );

        let result = cache.get(&key_a).await.unwrap();
        assert!(result.is_none(), "expired entries are never served");

        assert_eq!(
            cache.byte_size(),
            size_b,
            "expired entry bytes should be freed"
        );

        assert!(cache.get(&key_a).await.unwrap().is_none());
        assert_eq!(cache.byte_size(), size_b);
    }

    #[tokio::test]
    async fn test_failed_insert_with_existing_key_does_not_corrupt_eviction_state() {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());
        let tile_b2 = make_tile(2, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);

        let cache = NewRasterCacheEnum::new_lru(size_a.max(size_b));

        cache.insert(key_a.clone(), tile_a).await.unwrap();

        let pinned = cache.get(&key_a).await.unwrap().unwrap();
        assert!(Arc::strong_count(&pinned) > 1);

        let cache_size_before = cache.byte_size();
        let result = cache.insert(key_b.clone(), tile_b).await;
        assert!(
            result.is_err(),
            "insert should fail when only pinned entries can be evicted"
        );

        assert!(
            cache.get(&key_a).await.unwrap().is_some(),
            "failed insert must not evict the pinned entry"
        );

        assert_eq!(
            cache.byte_size(),
            cache_size_before,
            "cache size should be unchanged after failed insert"
        );

        drop(pinned);

        cache.insert(key_b.clone(), tile_b2).await.unwrap();
        assert!(cache.get(&key_b).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_partial_cache_eviction_deficit_calculation() {
        let tile_a = make_tile(1, CacheHint::max_duration());
        let tile_b = make_tile(2, CacheHint::max_duration());
        let tile_c = make_tile(3, CacheHint::max_duration());

        let size_a = tile_byte_size(&tile_a).await;
        let size_b = tile_byte_size(&tile_b).await;
        let size_c = tile_byte_size(&tile_c).await;

        let key_a = make_cache_key(0, 0);
        let key_b = make_cache_key(0, 1);
        let key_c = make_cache_key(0, 2);

        let capacity = size_a + size_b + size_c;
        let cache = NewRasterCacheEnum::new_lru(capacity);

        cache.insert(key_a.clone(), tile_a).await.unwrap();
        assert_eq!(cache.byte_size(), size_a);

        cache.insert(key_b.clone(), tile_b).await.unwrap();
        assert_eq!(cache.byte_size(), size_a + size_b);

        cache.insert(key_c.clone(), tile_c).await.unwrap();
        assert_eq!(cache.byte_size(), size_a + size_b + size_c);

        assert!(
            cache.get(&key_a).await.unwrap().is_some(),
            "A should still be in cache after C was added (all fit)"
        );
        assert!(
            cache.get(&key_b).await.unwrap().is_some(),
            "B should still be in cache after C was added (all fit)"
        );
        assert!(
            cache.get(&key_c).await.unwrap().is_some(),
            "C should be in cache"
        );
    }

    fn mock_source_with_fill_value(
        fill_value: u8,
    ) -> (
        TypedRasterOperator,
        RasterTile2D<u8>,
        GridBoundingBox2D,
        TilingSpecification,
    ) {
        let tile_size = TileSize::new_unchecked(2, 2);
        let tiling_specification = TilingSpecification::new(tile_size);
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.);

        let raster: MaskedGrid2D<u8> =
            Grid2D::new_filled(tile_size.grid_shape(), fill_value).into();

        let raster_tile = RasterTile2D::new_with_tile_info(
            TimeInterval::default(),
            TileInformation {
                global_geo_transform: geo_transform,
                tile_position: TileIdx::new_y_x(0, 0),
                tile_size,
            },
            0,
            raster.into(),
            CacheHint::max_duration(),
        );

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                geo_transform,
                tile_size.grid_shape().bounding_box(),
                TileSize::new_unchecked(256, 256),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let source = MockRasterSource {
            params: MockRasterSourceParams {
                data: vec![raster_tile.clone()],
                result_descriptor,
            },
        }
        .typed();

        (
            source,
            raster_tile,
            tile_size.grid_shape().bounding_box(),
            tiling_specification,
        )
    }

    /// After the tile size of the same operator changed, e.g. by an update of its dataset, the cache
    /// serves no tiles of the old size.
    #[tokio::test]
    async fn it_keeps_tiles_of_another_size_apart() {
        use crate::mock::MockRasterSourceProcessor;

        let bounds = GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap();
        let name = CanonicOperatorName::new(&"same_operator").unwrap();
        let cached = |tile_size: TileSize| {
            let mut result_descriptor = RasterResultDescriptor::with_datatype_and_num_bands(
                RasterDataType::U8,
                1,
                bounds,
                GeoTransform::test_default(),
                TimeDescriptor::new_irregular(Some(TimeInterval::default())),
            );
            result_descriptor.spatial_grid =
                result_descriptor.spatial_grid.with_tile_size(tile_size);
            // a tile to cache; the empty tiles of the mock are not cached
            let tile = RasterTile2D::new(
                TimeInterval::default(),
                [0, 0].into(),
                0,
                GeoTransform::test_default(),
                geoengine_datatypes::raster::GridOrEmpty::new_empty_shape(tile_size.grid_shape()),
                CacheHint::max_duration(),
            );
            RasterCacheQueryProcessor::boxed_new(
                MockRasterSourceProcessor::<u8> {
                    result_descriptor,
                    data: vec![tile],
                    tiling_specification: TilingSpecification::new(tile_size),
                }
                .boxed(),
                name.clone(),
            )
        };
        let exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();

        for tile_size in [TileSize::new_unchecked(2, 2), TileSize::new_unchecked(4, 4)] {
            let tiles = cached(tile_size)
                .query(
                    RasterQueryRectangle::new(
                        bounds,
                        TimeInterval::default(),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            assert!(!tiles.is_empty());
            for tile in tiles {
                assert_eq!(tile.unwrap().tile_information().tile_size, tile_size);
            }
        }
    }

    /// After the tile origin of the same operator changed, e.g. by an update of its dataset, the
    /// cache serves no tiles of the old origin, whose pixel indices mean other pixels.
    #[tokio::test]
    async fn it_keeps_tiles_of_another_tile_origin_apart() {
        use crate::mock::MockRasterSourceProcessor;
        use geoengine_datatypes::primitives::Coordinate2D;

        let bounds = GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap();
        let name = CanonicOperatorName::new(&"same_operator").unwrap();
        let tile_size = TileSize::new_unchecked(2, 2);
        let cached = |tile_origin: Option<Coordinate2D>| {
            let mut result_descriptor = RasterResultDescriptor::with_datatype_and_num_bands(
                RasterDataType::U8,
                1,
                bounds,
                GeoTransform::test_default(),
                TimeDescriptor::new_irregular(Some(TimeInterval::default())),
            );
            result_descriptor.spatial_grid = result_descriptor
                .spatial_grid
                .with_tile_size(tile_size)
                .with_tile_origin(tile_origin);
            let geo_transform = result_descriptor
                .tiling_grid_definition()
                .tiling_geo_transform();
            let tile = RasterTile2D::new(
                TimeInterval::default(),
                [0, 0].into(),
                0,
                geo_transform,
                geoengine_datatypes::raster::GridOrEmpty::new_empty_shape(tile_size.grid_shape()),
                CacheHint::max_duration(),
            );
            let processor = RasterCacheQueryProcessor::boxed_new(
                MockRasterSourceProcessor::<u8> {
                    result_descriptor,
                    data: vec![tile],
                    tiling_specification: TilingSpecification::new(tile_size),
                }
                .boxed(),
                name.clone(),
            );
            (processor, geo_transform)
        };
        let exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();

        for tile_origin in [None, Some(Coordinate2D::new(1., -1.))] {
            let (processor, geo_transform) = cached(tile_origin);
            let tiles = processor
                .query(
                    RasterQueryRectangle::new(
                        bounds,
                        TimeInterval::default(),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;
            assert!(!tiles.is_empty());
            for tile in tiles {
                assert_eq!(tile.unwrap().global_geo_transform, geo_transform);
            }
        }
    }

    #[tokio::test]
    async fn test_raster_cache_operator_populates_cache_with_correct_content_on_miss() {
        let (source, expected_tile, query_bounds, tiling_specification) =
            mock_source_with_fill_value(7);

        let exe_ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);
        let initialized_source = source
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let cached_op = RasterCacheOperator::wrap_operator(initialized_source);
        let cache_key = CacheKey::Tile((
            cached_op.canonic_name(),
            0u32,
            TimeInterval::default(),
            GridIdx2D::new([0, 0]),
            [2, 2],
        ));

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            None,
            None,
            None,
        );

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();
        let query_rectangle = RasterQueryRectangle::new(
            query_bounds,
            TimeInterval::default(),
            BandSelection::new_single(0),
        );

        let tiles = processor
            .query(query_rectangle, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::util::Result<Vec<_>>>()
            .unwrap();

        assert_eq!(tiles, vec![expected_tile.clone()]);

        // Verify the tile is actually in the cache after the miss
        let tile_cache = query_ctx
            .new_raster_cache()
            .expect("cache should be available in query context");
        let cached_compressed = tile_cache
            .get(&cache_key)
            .await
            .expect("cache lookup should succeed")
            .expect("tile should be cached after query");

        let cached_tile_typed = StorageFormat::load(cached_compressed)
            .await
            .expect("decompression should succeed");
        match cached_tile_typed {
            TypedRasterTile2D::U8(cached_u8_tile) => {
                assert_eq!(
                    cached_u8_tile, expected_tile,
                    "cached tile must match source tile"
                );
            }
            _ => panic!("expected U8 tile type in cache"),
        }
    }

    #[tokio::test]
    async fn test_raster_cache_operator_hit_is_served_from_cache_and_bypasses_source() {
        let (source, source_tile, query_bounds, tiling_specification) =
            mock_source_with_fill_value(7);

        let exe_ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);
        let initialized_source = source
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let cached_op = RasterCacheOperator::wrap_operator(initialized_source);
        let key = CacheKey::Tile((
            cached_op.canonic_name(),
            0u32,
            TimeInterval::default(),
            GridIdx2D::new([0, 0]),
            [2, 2],
        ));

        let poisoned_tile = make_tile(99, CacheHint::max_duration());

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            None,
            None,
            None,
        );

        let tile_cache = query_ctx
            .new_raster_cache()
            .expect("cache should be available in query context");
        tile_cache.insert(key, poisoned_tile.clone()).await.unwrap();

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();
        let query_rectangle = RasterQueryRectangle::new(
            query_bounds,
            TimeInterval::default(),
            BandSelection::new_single(0),
        );

        let tiles = processor
            .query(query_rectangle, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<crate::util::Result<Vec<_>>>()
            .unwrap();

        assert_eq!(tiles.len(), 1);
        assert_ne!(
            tiles[0], source_tile,
            "a cache hit must not fall back to recomputing from the (correct) source"
        );
        match poisoned_tile {
            TypedRasterTile2D::U8(poisoned) => {
                assert_eq!(
                    tiles[0], poisoned,
                    "a cache hit must serve exactly the cached entry"
                );
            }
            _ => panic!("unexpected tile type"),
        }
    }
}
