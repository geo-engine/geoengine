use std::{
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use crate::{
    cache::{new_raster_cache::ChildQueryPlanning, shared_cache::SharedCache},
    error,
    meta::quota::QuotaChecker,
    source::gdal_worker_process::{GdalProcessPool, GdalProcessPoolAccess},
    util::create_rayon_thread_pool,
};
use crate::{meta::quota::QuotaTracking, util::Result};
use futures::Stream;
use geoengine_datatypes::{
    primitives::CacheTtlSeconds, raster::TilingSpecification, util::test::TestDefault,
};
use pin_project::pin_project;
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

/// Defines the size in bytes of a vector data chunk
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct ChunkByteSize(usize);

/// GDAL tile reads that a source keeps in flight per query
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct GdalReadAhead {
    pub gdal_source: usize,
    pub multi_band_gdal_source: usize,
}

impl Default for GdalReadAhead {
    fn default() -> Self {
        Self {
            gdal_source: 4,
            multi_band_gdal_source: 16,
        }
    }
}

/// The parallelism available to a query, shared by all of its operators, so a chain of nested
/// operators adds up instead of multiplying its fanout.
///
/// Work beyond what an operator needs to make progress takes a [`ParallelismPermit`], which never
/// waits. The needed work runs even at 0 permits, e.g. one sub-query of each raster sub-query
/// adapter; otherwise an inner adapter could wait forever for the permits of an outer one.
///
/// So this is not a strict limit: the permits plus the needed work of every running operator run
/// at once. Below an operator with several inputs, e.g. a `RasterStacker` of reprojections, each
/// input does its needed work for each parallel sub-query above it.
pub struct QueryParallelism {
    available: Arc<AtomicUsize>,
}

/// One unit of optional work; goes back to the counter when dropped.
pub struct ParallelismPermit(Arc<AtomicUsize>);

impl Drop for ParallelismPermit {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl QueryParallelism {
    /// `available_per_query` units of work of the query run at once in a chain of operators,
    /// counting its needed one.
    pub fn new(available_per_query: NonZeroUsize) -> Self {
        Self {
            // the needed work takes no permit, so the counter holds the rest
            available: Arc::new(AtomicUsize::new(available_per_query.get() - 1)),
        }
    }

    /// A permit, or `None` when the query's parallelism is in use.
    pub fn try_acquire(&self) -> Option<ParallelismPermit> {
        // Relaxed: the counter guards no other data, it only bounds the amount of work
        self.available
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .ok()?;
        Some(ParallelismPermit(self.available.clone()))
    }
}

/// Sequential, like the default of `[query_context] available_parallelism_per_query`.
impl Default for QueryParallelism {
    fn default() -> Self {
        Self::new(NonZeroUsize::MIN)
    }
}

/// The parallelism of `GEOENGINE__QUERY_CONTEXT__AVAILABLE_PARALLELISM_PER_QUERY`, or 1 if unset,
/// so that CI runs the tests again with parallel sub-queries.
impl TestDefault for QueryParallelism {
    fn test_default() -> Self {
        let available_per_query =
            std::env::var("GEOENGINE__QUERY_CONTEXT__AVAILABLE_PARALLELISM_PER_QUERY").map_or(
                NonZeroUsize::MIN,
                |value| {
                    value.parse().expect(
                        "GEOENGINE__QUERY_CONTEXT__AVAILABLE_PARALLELISM_PER_QUERY must be a number above 0",
                    )
                },
            );
        Self::new(available_per_query)
    }
}

impl ChunkByteSize {
    pub const MIN: ChunkByteSize = ChunkByteSize(usize::MIN);
    pub const MAX: ChunkByteSize = ChunkByteSize(usize::MAX);

    pub fn new(cbs: usize) -> Self {
        ChunkByteSize(cbs)
    }

    pub fn bytes(self) -> usize {
        self.0
    }
}

impl From<usize> for ChunkByteSize {
    fn from(size: usize) -> Self {
        ChunkByteSize(size)
    }
}

impl From<ChunkByteSize> for usize {
    fn from(cbs: ChunkByteSize) -> Self {
        cbs.0
    }
}

impl TestDefault for ChunkByteSize {
    fn test_default() -> Self {
        Self(1024 * 1024)
    }
}

pub trait QueryContext: Send + Sync + GdalProcessPoolAccess {
    fn chunk_byte_size(&self) -> ChunkByteSize;

    /// The most boxes a footprint of one time step keeps. More are merged.
    fn footprint_boxes_per_step_limit(&self) -> usize;
    /// The most output tiles whose source an operator visits for a footprint query. Above, it
    /// answers that the data may be anywhere.
    fn footprint_tiles_limit(&self) -> usize;
    fn tiling_specification(&self) -> TilingSpecification;
    fn thread_pool(&self) -> &Arc<ThreadPool>;
    fn default_cache_ttl(&self) -> CacheTtlSeconds;
    fn parallelism(&self) -> &QueryParallelism;
    /// The child queries that the raster cache operators of this query compute at once. A budget
    /// of its own beside [`Self::parallelism`], so the cache can compute its misses in parallel
    /// while the other operators stay sequential. One per query, so nested caches add up instead
    /// of multiplying.
    fn raster_cache_parallelism(&self) -> &QueryParallelism;

    fn gdal_read_ahead(&self) -> GdalReadAhead {
        GdalReadAhead::default()
    }

    fn quota_tracking(&self) -> Option<&QuotaTracking>;

    fn quota_checker(&self) -> Option<&QuotaChecker>;

    fn cache(&self) -> Option<Arc<SharedCache>>;

    fn new_raster_cache(&self) -> Option<Arc<crate::cache::new_raster_cache::NewRasterCacheEnum>> {
        None
    }

    /// The runtime that runs query tasks, see [`crate::util::spawn_query`].
    fn processing_runtime(&self) -> tokio::runtime::Handle;

    fn abort_registration(&self) -> &QueryAbortRegistration;
    fn abort_trigger(&mut self) -> Result<QueryAbortTrigger>;

    fn gdal_process_pool(&self) -> &Arc<GdalProcessPool> {
        self.get_gdal_pool()
    }
}

/// This type allow wrapping multiple streams with `QueryAbortWrapper`s that
/// can all be aborted at the same time using the corresponding `QueryAbortTrigger`.
pub struct QueryAbortRegistration {
    token: CancellationToken,
}

impl QueryAbortRegistration {
    pub fn new() -> (Self, QueryAbortTrigger) {
        let token = CancellationToken::new();

        (
            Self {
                token: token.clone(),
            },
            QueryAbortTrigger { token },
        )
    }

    /// Wraps a query result stream so that it yields `Error::QueryCanceled` when the query is
    /// aborted, instead of ending silently. This way the cancellation propagates through stream
    /// combinators like `try_fold` and the query tree stops producing output.
    pub fn wrap<S, T>(&self, stream: S) -> QueryAbortWrapper<S>
    where
        S: Stream<Item = Result<T>>,
    {
        QueryAbortWrapper {
            cancelled: self.token.clone().cancelled_owned(),
            inner: stream,
            ended: false,
        }
    }
}

/// This type wraps a stream and yields `Error::QueryCanceled` when the query is aborted using
/// the corresponding `QueryAbortTrigger` from its `QueryAbortRegistration`. After the error, the
/// stream ends.
#[pin_project]
pub struct QueryAbortWrapper<S> {
    #[pin]
    cancelled: WaitForCancellationFutureOwned,
    #[pin]
    inner: S,
    ended: bool,
}

impl<S, T> Stream for QueryAbortWrapper<S>
where
    S: Stream<Item = Result<T>>,
{
    type Item = Result<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();

        if *this.ended {
            return Poll::Ready(None);
        }

        // Check the cancellation token before polling the inner stream so that no further items
        // are requested after an abort. Polling also registers a waker, so `cancel()` will
        // re-invoke this future.
        if this.cancelled.poll(cx).is_ready() {
            *this.ended = true;
            return Poll::Ready(Some(Err(error::Error::QueryCanceled)));
        }

        match this.inner.poll_next(cx) {
            Poll::Ready(None) => {
                *this.ended = true;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(error::Error::QueryCanceled))) => {
                // the stream ends after a cancellation so that no further items are requested
                *this.ended = true;
                Poll::Ready(Some(Err(error::Error::QueryCanceled)))
            }
            other => other,
        }
    }
}

/// This type allows aborting all streams that were wrapped using the corresponding
/// `QueryAbortRegistration`.
///
/// Dropping the trigger cancels the query, just like the `Trigger` of the formerly used
/// `stream-cancel` crate did. This way, a trigger that is dropped by mistake on some
/// error path cannot leak a still-running query. Use [`QueryAbortTrigger::abort`] to
/// make the cancellation explicit.
pub struct QueryAbortTrigger {
    token: CancellationToken,
}

impl QueryAbortTrigger {
    pub fn abort(self) {
        self.token.cancel();
    }
}

impl Drop for QueryAbortTrigger {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

pub struct MockQueryContext {
    pub default_cache_ttl: CacheTtlSeconds,
    pub chunk_byte_size: ChunkByteSize,
    pub footprint_boxes_per_step_limit: usize,
    /// see [`QueryContext::footprint_tiles_limit`]
    pub footprint_tiles_limit: usize,
    pub tiling_specification: TilingSpecification,
    pub thread_pool: Arc<ThreadPool>,
    pub parallelism: QueryParallelism,
    /// see [`QueryContext::raster_cache_parallelism`]
    pub raster_cache_parallelism: QueryParallelism,

    pub cache: Option<Arc<SharedCache>>,
    pub quota_tracking: Option<QuotaTracking>,
    pub quota_checker: Option<QuotaChecker>,
    pub new_raster_cache: Option<Arc<crate::cache::new_raster_cache::NewRasterCacheEnum>>,
    /// see [`QueryContext::gdal_read_ahead`]; the server reads it from `[query_context]`
    pub gdal_read_ahead: GdalReadAhead,

    pub abort_registration: QueryAbortRegistration,
    pub abort_trigger: Option<QueryAbortTrigger>,

    /// see [`QueryContext::processing_runtime`]; the constructors use the current runtime
    pub processing_runtime: tokio::runtime::Handle,

    gdal_process_pool: Arc<GdalProcessPool>,
}

impl MockQueryContext {
    pub(super) fn new(
        chunk_byte_size: ChunkByteSize,
        tiling_specification: TilingSpecification,
        thread_pool: Arc<ThreadPool>,
        gdal_process_pool: Arc<GdalProcessPool>,
        default_cache_ttl: CacheTtlSeconds,
    ) -> Self {
        let (abort_registration, abort_trigger) = QueryAbortRegistration::new();
        Self {
            chunk_byte_size,
            footprint_boxes_per_step_limit: super::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
            footprint_tiles_limit: super::DEFAULT_FOOTPRINT_TILES_LIMIT,
            tiling_specification,
            default_cache_ttl,
            thread_pool,
            parallelism: QueryParallelism::test_default(),
            raster_cache_parallelism: QueryParallelism::new(
                ChildQueryPlanning::default().parallel_child_queries,
            ),
            cache: None,
            quota_checker: None,
            quota_tracking: None,
            new_raster_cache: Some(Arc::new(
                crate::cache::new_raster_cache::NewRasterCacheEnum::new_fifo(1_073_741_824),
            )),
            gdal_read_ahead: GdalReadAhead::default(),
            abort_registration,
            abort_trigger: Some(abort_trigger),
            processing_runtime: tokio::runtime::Handle::current(),
            gdal_process_pool,
        }
    }

    pub(super) fn new_with_query_extensions(
        chunk_byte_size: ChunkByteSize,
        tiling_specification: TilingSpecification,
        gdal_process_pool: Arc<GdalProcessPool>,
        default_cache_ttl: CacheTtlSeconds,
        cache: Option<Arc<SharedCache>>,
        quota_tracking: Option<QuotaTracking>,
        quota_checker: Option<QuotaChecker>,
    ) -> Self {
        let (abort_registration, abort_trigger) = QueryAbortRegistration::new();
        Self {
            chunk_byte_size,
            footprint_boxes_per_step_limit: super::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
            footprint_tiles_limit: super::DEFAULT_FOOTPRINT_TILES_LIMIT,
            tiling_specification,
            default_cache_ttl,
            thread_pool: create_rayon_thread_pool(0),
            parallelism: QueryParallelism::test_default(),
            raster_cache_parallelism: QueryParallelism::new(
                ChildQueryPlanning::default().parallel_child_queries,
            ),
            cache,
            quota_checker,
            quota_tracking,
            new_raster_cache: Some(Arc::new(
                crate::cache::new_raster_cache::NewRasterCacheEnum::new_fifo(1_073_741_824),
            )),
            gdal_read_ahead: GdalReadAhead::default(),
            abort_registration,
            abort_trigger: Some(abort_trigger),
            processing_runtime: tokio::runtime::Handle::current(),
            gdal_process_pool,
        }
    }

    pub(super) fn with_chunk_size_and_thread_count(
        chunk_byte_size: ChunkByteSize,
        tiling_specification: TilingSpecification,
        num_threads: usize,
        gdal_process_pool: Arc<GdalProcessPool>,
        default_cache_ttl: CacheTtlSeconds,
    ) -> Self {
        let (abort_registration, abort_trigger) = QueryAbortRegistration::new();
        Self {
            chunk_byte_size,
            footprint_boxes_per_step_limit: super::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
            footprint_tiles_limit: super::DEFAULT_FOOTPRINT_TILES_LIMIT,
            tiling_specification,
            default_cache_ttl,
            thread_pool: create_rayon_thread_pool(num_threads),
            parallelism: QueryParallelism::test_default(),
            raster_cache_parallelism: QueryParallelism::new(
                ChildQueryPlanning::default().parallel_child_queries,
            ),
            gdal_process_pool,
            cache: None,
            quota_checker: None,
            quota_tracking: None,
            new_raster_cache: Some(Arc::new(
                crate::cache::new_raster_cache::NewRasterCacheEnum::new_fifo(1_073_741_824),
            )),
            gdal_read_ahead: GdalReadAhead::default(),
            abort_registration,
            abort_trigger: Some(abort_trigger),
            processing_runtime: tokio::runtime::Handle::current(),
        }
    }
}

impl QueryContext for MockQueryContext {
    fn chunk_byte_size(&self) -> ChunkByteSize {
        self.chunk_byte_size
    }

    fn footprint_boxes_per_step_limit(&self) -> usize {
        self.footprint_boxes_per_step_limit
    }

    fn footprint_tiles_limit(&self) -> usize {
        self.footprint_tiles_limit
    }

    fn processing_runtime(&self) -> tokio::runtime::Handle {
        self.processing_runtime.clone()
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.thread_pool
    }

    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.default_cache_ttl
    }

    fn gdal_read_ahead(&self) -> GdalReadAhead {
        self.gdal_read_ahead
    }

    fn parallelism(&self) -> &QueryParallelism {
        &self.parallelism
    }

    fn raster_cache_parallelism(&self) -> &QueryParallelism {
        &self.raster_cache_parallelism
    }

    fn abort_registration(&self) -> &QueryAbortRegistration {
        &self.abort_registration
    }

    fn abort_trigger(&mut self) -> Result<QueryAbortTrigger> {
        self.abort_trigger
            .take()
            .ok_or(error::Error::AbortTriggerAlreadyUsed)
    }

    fn tiling_specification(&self) -> TilingSpecification {
        self.tiling_specification
    }

    fn quota_tracking(&self) -> Option<&QuotaTracking> {
        self.quota_tracking.as_ref()
    }

    fn quota_checker(&self) -> Option<&QuotaChecker> {
        self.quota_checker.as_ref()
    }

    fn cache(&self) -> Option<Arc<SharedCache>> {
        self.cache.clone()
    }

    fn new_raster_cache(&self) -> Option<Arc<crate::cache::new_raster_cache::NewRasterCacheEnum>> {
        self.new_raster_cache.clone()
    }
}

impl GdalProcessPoolAccess for MockQueryContext {
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        &self.gdal_process_pool
    }

    fn read_status_listener(
        &self,
    ) -> Arc<dyn crate::source::gdal_worker_process::ReadStatusListener> {
        crate::source::gdal_worker_process::noop_read_status_listener()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream::{self, StreamExt};

    #[tokio::test]
    async fn it_yields_query_canceled_error_when_aborted() {
        let (registration, trigger) = QueryAbortRegistration::new();
        let mut stream = Box::pin(registration.wrap(stream::iter(vec![Ok(1), Ok(2)])));

        assert!(matches!(stream.next().await, Some(Ok(1))));

        trigger.abort();

        assert!(matches!(
            stream.next().await,
            Some(Err(error::Error::QueryCanceled))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn it_errors_before_polling_inner_when_already_aborted() {
        let (registration, trigger) = QueryAbortRegistration::new();
        trigger.abort();

        let mut stream = Box::pin(registration.wrap(stream::pending::<Result<i32>>()));

        assert!(matches!(
            stream.next().await,
            Some(Err(error::Error::QueryCanceled))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn it_cancels_when_trigger_is_dropped() {
        let (registration, trigger) = QueryAbortRegistration::new();
        drop(trigger);

        let mut stream = Box::pin(registration.wrap(stream::pending::<Result<i32>>()));

        assert!(matches!(
            stream.next().await,
            Some(Err(error::Error::QueryCanceled))
        ));
        assert!(stream.next().await.is_none());
    }

    #[tokio::test]
    async fn it_ends_when_inner_yields_query_canceled() {
        let (registration, _trigger) = QueryAbortRegistration::new();

        let inner = stream::iter(vec![Ok(1), Err(error::Error::QueryCanceled), Ok(2)]);
        let mut stream = Box::pin(registration.wrap(inner));

        assert!(matches!(stream.next().await, Some(Ok(1))));
        assert!(matches!(
            stream.next().await,
            Some(Err(error::Error::QueryCanceled))
        ));
        assert!(stream.next().await.is_none());
    }

    #[test]
    fn it_hands_out_up_to_the_available_parallelism() {
        assert!(
            QueryParallelism::new(NonZeroUsize::MIN)
                .try_acquire()
                .is_none()
        );

        let parallelism = QueryParallelism::new(NonZeroUsize::new(3).unwrap());
        // the guaranteed one plus 2 permits = 3
        let held = [parallelism.try_acquire(), parallelism.try_acquire()];
        assert!(held.iter().all(Option::is_some));
        assert!(parallelism.try_acquire().is_none());

        drop(held);
        assert!(parallelism.try_acquire().is_some());
    }
}
