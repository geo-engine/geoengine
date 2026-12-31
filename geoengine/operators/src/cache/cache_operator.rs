use super::cache_chunks::CacheElementSpatialBounds;
use super::error::CacheError;
use super::shared_cache::CacheElement;
use crate::adapters::FeatureCollectionChunkMerger;
use crate::cache::shared_cache::{AsyncCache, SharedCache};
use crate::engine::{
    CanonicOperatorName, ChunkByteSize, InitializedRasterOperator, InitializedVectorOperator,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterQueryProcessor,
    RasterResultDescriptor, ResultDescriptor, TypedRasterQueryProcessor,
};
use crate::error::Error;
use crate::util::Result;
use async_trait::async_trait;
use futures::stream::{BoxStream, FusedStream};
use futures::{Stream, StreamExt, TryStreamExt, ready};
use geoengine_datatypes::collections::{FeatureCollection, FeatureCollectionInfos};
use geoengine_datatypes::primitives::{
    BandSelection, Geometry, QueryAttributeSelection, QueryRectangle, RasterQueryRectangle,
    VectorQueryRectangle,
};
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel, RasterTile2D};
use geoengine_datatypes::util::arrow::ArrowTyped;
use geoengine_error::ErrorReport;
use pin_project::{pin_project, pinned_drop};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// A cache operator that caches the results of its source operator
pub struct InitializedCacheOperator<S> {
    source: S,
}

impl<S> InitializedCacheOperator<S> {
    pub fn new(source: S) -> Self {
        Self { source }
    }
}

#[async_trait::async_trait]
impl InitializedRasterOperator for InitializedCacheOperator<Box<dyn InitializedRasterOperator>> {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.source.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let processor_result = self.source.query_processor();
        match processor_result {
            Ok(p) => {
                let res_processor = match p {
                    TypedRasterQueryProcessor::U8(p) => TypedRasterQueryProcessor::U8(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::U16(p) => TypedRasterQueryProcessor::U16(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::U32(p) => TypedRasterQueryProcessor::U32(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::U64(p) => TypedRasterQueryProcessor::U64(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::I8(p) => TypedRasterQueryProcessor::I8(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::I16(p) => TypedRasterQueryProcessor::I16(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::I32(p) => TypedRasterQueryProcessor::I32(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::I64(p) => TypedRasterQueryProcessor::I64(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::F32(p) => TypedRasterQueryProcessor::F32(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                    TypedRasterQueryProcessor::F64(p) => TypedRasterQueryProcessor::F64(Box::new(
                        CacheQueryProcessor::new(p, self.source.canonic_name()),
                    )),
                };
                tracing::debug!(event = "query processor created");
                Ok(res_processor)
            }
            Err(err) => {
                tracing::debug!(event = "query processor failed");
                Err(err)
            }
        }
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

    async fn optimize(
        &self,
        resolution: geoengine_datatypes::primitives::SpatialResolution,
    ) -> Result<crate::engine::TypedRasterOperator, crate::optimization::OptimizationError> {
        self.source.optimize(resolution).await
    }
}

#[async_trait::async_trait]
impl InitializedVectorOperator for InitializedCacheOperator<Box<dyn InitializedVectorOperator>> {
    fn result_descriptor(&self) -> &crate::engine::VectorResultDescriptor {
        self.source.result_descriptor()
    }

    fn query_processor(&self) -> Result<crate::engine::TypedVectorQueryProcessor> {
        let processor_result = self.source.query_processor();
        match processor_result {
            Ok(p) => {
                let res_processor = match p {
                    crate::engine::TypedVectorQueryProcessor::Data(p) => {
                        crate::engine::TypedVectorQueryProcessor::Data(Box::new(
                            CacheQueryProcessor::new(p, self.source.canonic_name()),
                        ))
                    }
                    crate::engine::TypedVectorQueryProcessor::MultiPoint(p) => {
                        crate::engine::TypedVectorQueryProcessor::MultiPoint(Box::new(
                            CacheQueryProcessor::new(p, self.source.canonic_name()),
                        ))
                    }
                    crate::engine::TypedVectorQueryProcessor::MultiLineString(p) => {
                        crate::engine::TypedVectorQueryProcessor::MultiLineString(Box::new(
                            CacheQueryProcessor::new(p, self.source.canonic_name()),
                        ))
                    }
                    crate::engine::TypedVectorQueryProcessor::MultiPolygon(p) => {
                        crate::engine::TypedVectorQueryProcessor::MultiPolygon(Box::new(
                            CacheQueryProcessor::new(p, self.source.canonic_name()),
                        ))
                    }
                };
                tracing::debug!(event = "query processor created");

                Ok(res_processor)
            }
            Err(err) => {
                tracing::debug!(event = "query processor failed");
                Err(err)
            }
        }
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

    async fn optimize(
        &self,
        resolution: geoengine_datatypes::primitives::SpatialResolution,
    ) -> Result<crate::engine::TypedVectorOperator, crate::optimization::OptimizationError> {
        self.source.optimize(resolution).await
    }
}

/// A cache operator that caches the results of its source operator
struct CacheQueryProcessor<P, E, Q, U, R>
where
    E: CacheElement + Send + Sync + 'static,
    P: QueryProcessor<Output = E, SpatialBounds = Q, Selection = U, ResultDescription = R>,
{
    processor: P,
    cache_key: CanonicOperatorName,
}

impl<P, E, Q, U, R> CacheQueryProcessor<P, E, Q, U, R>
where
    E: CacheElement + Send + Sync + 'static,
    P: QueryProcessor<Output = E, SpatialBounds = Q, Selection = U, ResultDescription = R> + Sized,
{
    pub fn new(processor: P, cache_key: CanonicOperatorName) -> Self {
        CacheQueryProcessor {
            processor,
            cache_key,
        }
    }
}

#[async_trait]
impl<P, E, S, U, R> QueryProcessor for CacheQueryProcessor<P, E, S, U, R>
where
    P: QueryProcessor<Output = E, SpatialBounds = S, Selection = U, ResultDescription = R> + Sized,
    S: Clone + Send + Sync + 'static,
    U: QueryAttributeSelection,
    E: CacheElement<Query = QueryRectangle<S, U>>
        + Send
        + Sync
        + 'static
        + ResultStreamWrapper
        + Clone,
    E::ResultStream: Stream<Item = Result<E, CacheError>> + Send + Sync + 'static,
    SharedCache: AsyncCache<E>,
    R: ResultDescriptor<QueryRectangleSpatialBounds = S, QueryRectangleAttributeSelection = U>,
{
    type Output = E;
    type SpatialBounds = S;
    type Selection = U;
    type ResultDescription = R;

    async fn _query<'a>(
        &'a self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let shared_cache = ctx
            .cache()
            .expect("`SharedCache` extension should be set during `ProContext` creation");

        let cache_result = shared_cache.query_cache(&self.cache_key, &query).await;

        if let Ok(Some(cache_result)) = cache_result {
            // cache hit
            tracing::debug!("cache hit for operator {}", self.cache_key);

            let wrapped_result_steam =
                E::wrap_result_stream(cache_result, ctx.chunk_byte_size(), query.clone());

            return Ok(wrapped_result_steam);
        }

        // cache miss
        tracing::debug!("cache miss for operator {}", self.cache_key);
        let source_stream = self.processor.query(query.clone(), ctx).await?;

        let query_id = shared_cache.insert_query(&self.cache_key, &query).await;

        if let Err(e) = query_id {
            tracing::debug!("could not insert query into cache: {e}");
            return Ok(source_stream);
        }

        let query_id = query_id.expect("query_id should be set because of the previous check");

        // lazily insert tiles into the cache as they are produced
        let (stream_event_sender, mut stream_event_receiver) = unbounded_channel();

        let cache_key = self.cache_key.clone();
        let tile_cache = shared_cache.clone();
        crate::util::spawn(async move {
            while let Some(event) = stream_event_receiver.recv().await {
                match event {
                    SourceStreamEvent::Element(tile) => {
                        let result = tile_cache
                            .insert_query_element(&cache_key, &query_id, tile)
                            .await;
                        tracing::trace!(
                            "inserted tile into cache for cache key {cache_key} and query id {query_id}. result: {result:?}"
                        );
                    }
                    SourceStreamEvent::Abort => {
                        tile_cache.abort_query(&cache_key, &query_id).await;
                        tracing::debug!(
                            "aborted cache insertion for cache key {cache_key} and query id {query_id}"
                        );
                    }
                    SourceStreamEvent::Finished => {
                        let result = tile_cache.finish_query(&cache_key, &query_id).await;
                        tracing::debug!(
                            "finished cache insertion for cache key {cache_key} and query id {query_id}, result: {result:?}"
                        );
                    }
                }
            }
        });

        let output_stream = CacheOutputStream {
            source: source_stream,
            stream_event_sender,
            finished: false,
            pristine: true,
        };

        Ok(Box::pin(output_stream))
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.processor.result_descriptor()
    }
}

#[async_trait]
impl<T, P> RasterQueryProcessor
    for CacheQueryProcessor<
        P,
        RasterTile2D<T>,
        GridBoundingBox2D,
        BandSelection,
        RasterResultDescriptor,
    >
where
    P: RasterQueryProcessor<RasterType = T> + Sized,
    SharedCache: AsyncCache<RasterTile2D<T>>,
    T: Pixel + Send + Sync + 'static,
    RasterTile2D<T>: CacheElement<Query = RasterQueryRectangle> + Send + Sync + 'static,
    <RasterTile2D<T> as CacheElement>::ResultStream:
        Stream<Item = Result<RasterTile2D<T>, CacheError>> + Send + Sync + 'static,
{
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        self.processor.time_query(query, ctx).await // TODO: investigate if we can use caching here?
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
        self.processor.footprint_query(query, detail, ctx).await
    }
}

enum SourceStreamEvent<E: CacheElement> {
    Element(E),
    Abort,
    Finished,
}

/// Custom stream that lazily puts the produced tile in the cache and finishes the cache entry when the source stream completes
#[pin_project(PinnedDrop, project = CacheOutputStreamProjection)]
struct CacheOutputStream<S, E>
where
    S: Stream<Item = Result<E>>,
    E: CacheElement + Clone,
{
    #[pin]
    source: S,
    stream_event_sender: UnboundedSender<SourceStreamEvent<E>>,
    finished: bool,
    pristine: bool,
}

impl<S, E> Stream for CacheOutputStream<S, E>
where
    S: Stream<Item = Result<E>>,
    E: CacheElement + Clone,
{
    type Item = Result<E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();

        let next = ready!(this.source.poll_next(cx));

        if let Some(element) = &next {
            *this.pristine = false;
            if let Ok(element) = element {
                // ignore the result. The receiver shold never drop prematurely, but if it does we don't want to crash
                let r = this
                    .stream_event_sender
                    .send(SourceStreamEvent::Element(element.clone()));
                if let Err(e) = r {
                    tracing::warn!("could not send tile to cache: {}", ErrorReport::new(&e));
                }
            } else {
                // ignore the result. The receiver shold never drop prematurely, but if it does we don't want to crash
                let r = this.stream_event_sender.send(SourceStreamEvent::Abort);
                if let Err(e) = r {
                    tracing::warn!("could not send abort to cache: {}", ErrorReport::new(&e));
                }
            }
        } else {
            if *this.pristine {
                // ignore the result. The receiver shold never drop prematurely, but if it does we don't want to crash
                let r = this.stream_event_sender.send(SourceStreamEvent::Abort);
                if let Err(e) = r {
                    tracing::warn!("could not send abort to cache: {}", ErrorReport::new(&e));
                }
            } else {
                // ignore the result. The receiver shold never drop prematurely, but if it does we don't want to crash
                let r = this.stream_event_sender.send(SourceStreamEvent::Finished);
                if let Err(e) = r {
                    tracing::warn!("could not send finished to cache: {}", ErrorReport::new(&e));
                }
                tracing::debug!("stream finished, mark cache entry as finished.");
            }
            *this.finished = true;
        }

        Poll::Ready(next)
    }
}

/// On drop, trigger the removal of the cache entry if it hasn't been finished yet
#[pinned_drop]
impl<S, E> PinnedDrop for CacheOutputStream<S, E>
where
    S: Stream<Item = Result<E>>,
    E: CacheElement + Clone,
{
    fn drop(self: Pin<&mut Self>) {
        if !self.finished {
            // ignore the result. The receiver shold never drop prematurely, but if it does we don't want to crash
            let r = self.stream_event_sender.send(SourceStreamEvent::Abort);
            if let Err(e) = r {
                tracing::debug!("could not send abort to cache: {e}");
            }
        }
    }
}

trait ResultStreamWrapper: CacheElement {
    fn wrap_result_stream<'a>(
        stream: Self::ResultStream,
        chunk_byte_size: ChunkByteSize,
        query: Self::Query,
    ) -> BoxStream<'a, Result<Self>>;
}

impl<G> ResultStreamWrapper for FeatureCollection<G>
where
    G: Geometry + ArrowTyped + Send + Sync + 'static,
    FeatureCollection<G>:
        CacheElement<Query = VectorQueryRectangle> + Send + Sync + CacheElementSpatialBounds,
    Self::ResultStream: FusedStream + Send + Sync,
{
    fn wrap_result_stream<'a>(
        stream: Self::ResultStream,
        chunk_byte_size: ChunkByteSize,
        query: Self::Query,
    ) -> BoxStream<'a, Result<Self>> {
        let filter_stream = stream.filter_map(move |result| {
            let query = query.clone();
            async move {
                result
                    .and_then(|collection| collection.filter_cache_element_entries(&query))
                    .map_err(|source| Error::CacheCantProduceResult {
                        source: source.into(),
                    })
                    .map(|fc| if fc.is_empty() { None } else { Some(fc) })
                    .transpose()
            }
        });

        let merger_stream =
            FeatureCollectionChunkMerger::new(filter_stream, chunk_byte_size.into());
        Box::pin(merger_stream)
    }
}

impl<P> ResultStreamWrapper for RasterTile2D<P>
where
    P: 'static + Pixel,
    RasterTile2D<P>: CacheElement<Query = RasterQueryRectangle>,
    Self::ResultStream: Send + Sync,
{
    fn wrap_result_stream<'a>(
        stream: Self::ResultStream,
        _chunk_byte_size: ChunkByteSize,
        _query: Self::Query,
    ) -> BoxStream<'a, Result<Self>> {
        Box::pin(stream.map_err(|ce| Error::CacheCantProduceResult { source: ce.into() }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        engine::{
            ChunkByteSize, MockExecutionContext, MultipleRasterSources,
            ProcessingGraphOperatorPath, RasterOperator, SingleRasterSource, SingleVectorSource,
            StatisticsWrappingMockExecutionContext,
        },
        meta::quota::{QuotaCheck, QuotaTracking},
        mock::{MockPointSource, MockPointSourceParams},
        processing::{
            Expression, ExpressionParams, RasterStacker, RasterStackerParams, Rasterization,
            RasterizationParams,
        },
        source::{GdalSource, GdalSourceParameters},
        util::gdal::create_ndvi_meta_data_with_cache_ttl,
    };
    use futures::{StreamExt, TryStreamExt};
    use geoengine_datatypes::{
        dataset::{DatasetId, NamedData},
        primitives::{
            BandSelection, CacheTtlSeconds, Coordinate2D, RasterQueryRectangle, SpatialResolution,
            TimeInterval,
        },
        raster::{
            GridBoundingBox2D, RasterDataType, RasterTile2D, RenameBands, TileSize,
            TilesEqualIgnoringCacheHint, TilingSpecification,
        },
        util::{Identifier, test::TestDefault},
    };
    use std::{sync::Arc, time::Duration};
    use uuid::Uuid;

    /// Generous, so that only a cache that is never filled fails. Shorter than the TTL of the tiles.
    const CACHE_FILL_TIMEOUT: Duration = Duration::from_secs(30);
    const CACHE_POLL_INTERVAL: Duration = Duration::from_millis(10);

    /// Tiles are only cached with a cache TTL, which the NDVI test dataset has not
    fn add_cached_ndvi_dataset(exe_ctx: &mut MockExecutionContext) -> NamedData {
        let name = NamedData::with_system_name("ndvi");
        exe_ctx.add_meta_data(
            DatasetId::new().into(),
            name.clone(),
            Box::new(create_ndvi_meta_data_with_cache_ttl(CacheTtlSeconds::new(
                60,
            ))),
        );
        name
    }

    /// Waits until the cache answers `query` on its own, without the source.
    /// The cache is filled asynchronously, which takes longer on a busy machine.
    ///
    /// # Panics
    ///
    /// Panics if the cache does not answer within [`CACHE_FILL_TIMEOUT`].
    async fn wait_until_cached(
        query_ctx: &dyn QueryContext,
        operator: &InitializedCacheOperator<Box<dyn InitializedRasterOperator>>,
        query: RasterQueryRectangle,
    ) {
        let cache = query_ctx.cache().expect("the test sets a cache");
        let cache_key = operator.canonic_name();

        let cache_hit = async {
            while !matches!(
                AsyncCache::<RasterTile2D<u8>>::query_cache(cache.as_ref(), &cache_key, &query)
                    .await,
                Ok(Some(_))
            ) {
                tokio::time::sleep(CACHE_POLL_INTERVAL).await;
            }
        };

        assert!(
            tokio::time::timeout(CACHE_FILL_TIMEOUT, cache_hit)
                .await
                .is_ok(),
            "the cache should answer {query:?} within {CACHE_FILL_TIMEOUT:?}"
        );
    }

    #[tokio::test]
    async fn it_caches() {
        let mut exe_ctx = MockExecutionContext::test_default();

        let ndvi_id = add_cached_ndvi_dataset(&mut exe_ctx);

        let operator = GdalSource {
            params: GdalSourceParameters::new(ndvi_id.clone()),
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        let cached_op = InitializedCacheOperator::new(operator);

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();

        let tile_cache = Arc::new(SharedCache::test_default());

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            Some(tile_cache),
            None,
            None,
        );

        let stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::first(),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let tiles = stream.collect::<Vec<_>>().await;
        let tiles = tiles.into_iter().collect::<Result<Vec<_>>>().unwrap();

        // the cache holds the result, so it does not come from the source
        wait_until_cached(
            &query_ctx,
            &cached_op,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::first(),
            ),
        )
        .await;

        let stream_from_cache = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::first(),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let tiles_from_cache = stream_from_cache.collect::<Vec<_>>().await;
        let tiles_from_cache = tiles_from_cache
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        assert!(tiles.tiles_equal_ignoring_cache_hint(&tiles_from_cache));
    }

    #[tokio::test]
    async fn it_reuses_bands_from_cache_entries() {
        let mut exe_ctx = MockExecutionContext::test_default();

        let ndvi_id = add_cached_ndvi_dataset(&mut exe_ctx);

        let operator = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![
                    GdalSource {
                        params: GdalSourceParameters {
                            data: ndvi_id.clone(),
                            overview_level: None,
                        },
                    }
                    .typed(),
                    Expression {
                        params: ExpressionParams {
                            expression: "2 * A".to_string(),
                            output_type: RasterDataType::U8,
                            output_band: None,
                            map_no_data: false,
                        },
                        sources: SingleRasterSource {
                            raster: GdalSource {
                                params: GdalSourceParameters {
                                    data: ndvi_id.clone(),
                                    overview_level: None,
                                },
                            }
                            .typed(),
                        },
                    }
                    .typed(),
                ],
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        let cached_op = InitializedCacheOperator::new(operator);

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();

        let tile_cache = Arc::new(SharedCache::test_default());

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            Some(tile_cache),
            None,
            None,
        );

        // query the first two bands
        let stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::new(vec![0, 1]).unwrap(),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let tiles = stream.collect::<Vec<_>>().await;
        let tiles = tiles.into_iter().collect::<Result<Vec<_>>>().unwrap();
        // only keep the second band for comparison
        let tiles = tiles
            .into_iter()
            .filter_map(|tile| {
                if tile.band == 1 {
                    //tile.band = 0;
                    Some(tile)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        // the cache holds the result, so it does not come from the source
        wait_until_cached(
            &query_ctx,
            &cached_op,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::new_single(1),
            ),
        )
        .await;

        // now query only the second band
        let stream_from_cache = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::new_single(1),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let tiles_from_cache = stream_from_cache.collect::<Vec<_>>().await;
        let tiles_from_cache = tiles_from_cache
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        assert!(tiles.tiles_equal_ignoring_cache_hint(&tiles_from_cache));
    }

    #[tokio::test]
    async fn it_serves_bands_in_ascending_order_from_cache() {
        let mut exe_ctx = MockExecutionContext::test_default();

        let ndvi_id = add_cached_ndvi_dataset(&mut exe_ctx);

        let stacked_operator = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Rename(vec!["band_0".to_string(), "band_1".to_string()]),
            },
            sources: MultipleRasterSources {
                rasters: vec![
                    GdalSource {
                        params: GdalSourceParameters::new(ndvi_id.clone()),
                    }
                    .typed(),
                    GdalSource {
                        params: GdalSourceParameters::new(ndvi_id.clone()),
                    }
                    .typed(),
                ],
            },
        };

        let operator = stacked_operator
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let cached_op = InitializedCacheOperator::new(operator);

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            Some(Arc::new(SharedCache::test_default())),
            None,
            None,
        );

        let query = |bands: Vec<u32>| {
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::new(bands).unwrap(),
            )
        };

        // fill the cache with an unsorted selection
        let bands_filled = processor
            .query(query(vec![1, 0]), &query_ctx)
            .await
            .unwrap()
            .map_ok(|tile| tile.band)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        // the cache holds the result, so it does not come from the source
        wait_until_cached(
            &query_ctx,
            &cached_op,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::new(vec![0, 1]).unwrap(),
            ),
        )
        .await;

        let bands_from_cache = processor
            .query(query(vec![0, 1]), &query_ctx)
            .await
            .unwrap()
            .map_ok(|tile| tile.band)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_ne!(bands_filled, [] as [u32; 0]);
        assert!(
            bands_filled.chunks(2).all(|bands| bands == [0, 1]),
            "bands must be ascending per tile position"
        );
        assert_eq!(bands_from_cache, bands_filled);
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn it_reuses_multi_band_subset() {
        let mut exe_ctx = MockExecutionContext::test_default();

        let ndvi_id = add_cached_ndvi_dataset(&mut exe_ctx);

        let source_operator_a = GdalSource {
            params: GdalSourceParameters::new(ndvi_id.clone()),
        };

        let source_operator_b = GdalSource {
            params: GdalSourceParameters::new(ndvi_id.clone()),
        };

        let stacked_operator = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Rename(vec!["band_0".to_string(), "band_1".to_string()]),
            },
            sources: MultipleRasterSources {
                rasters: vec![source_operator_a.typed(), source_operator_b.typed()],
            },
        };

        let operator = stacked_operator
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let cached_op = InitializedCacheOperator::new(operator);

        let processor = cached_op.query_processor().unwrap().get_u8().unwrap();

        let tile_cache = Arc::new(SharedCache::test_default());

        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            Some(tile_cache),
            None,
            None,
        );

        // query the first two bands
        let stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::new(vec![0, 1]).unwrap(),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        // now count the tiles per band by folding over the stream
        let tile_per_band_count: (usize, usize) = stream
            .fold((0usize, 0usize), |mut acc, tile_result| async move {
                match tile_result {
                    Ok(tile) => {
                        if tile.band == 0 {
                            acc.0 += 1;
                        } else if tile.band == 1 {
                            acc.1 += 1;
                        }
                    }
                    Err(e) => {
                        panic!("Error in tile stream: {e}")
                    }
                }
                acc
            })
            .await;

        assert!(
            tile_per_band_count.0 > 0,
            "There should be tiles for band 0"
        );
        assert_eq!(
            tile_per_band_count.0, tile_per_band_count.1,
            "Both bands should have the same number of tiles"
        );

        // the cache holds the result, so it does not come from the source
        wait_until_cached(
            &query_ctx,
            &cached_op,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::first_n(1),
            ),
        )
        .await;
        wait_until_cached(
            &query_ctx,
            &cached_op,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                TimeInterval::default(),
                BandSelection::new_single(1),
            ),
        )
        .await;

        // now query only the second band
        let stream_from_cache_0 = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::first_n(1),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let band_0_count = stream_from_cache_0
            .inspect_ok(|tile| {
                assert_eq!(tile.band, 0, "Only band 0 should be present in the result");
            })
            .count()
            .await;

        assert!(
            band_0_count > 0,
            "There should be tiles for band 0 in the cache result"
        );
        assert_eq!(
            band_0_count, tile_per_band_count.0,
            "The number of tiles for band 0 should match the previous query"
        );

        // now query only the second band
        let stream_from_cache_1 = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-90, -180], [89, 179]).unwrap(),
                    TimeInterval::default(),
                    BandSelection::new_single(1),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let band_1_count = stream_from_cache_1
            .inspect_ok(|tile| {
                assert_eq!(tile.band, 1, "Only band 1 should be present in the result");
            })
            .count()
            .await;

        assert!(
            band_1_count > 1,
            "There should be tiles for band 1 in the cache result"
        );
        assert_eq!(
            band_1_count, tile_per_band_count.1,
            "The number of tiles for band 1 should match the previous query"
        );
    }

    struct UnlimitedQuota;

    #[async_trait]
    impl QuotaCheck for UnlimitedQuota {
        async fn ensure_quota_available(&self) -> Result<()> {
            Ok(())
        }
    }

    fn rasterized_points(offset: f64) -> Box<dyn RasterOperator> {
        let points = (0..500)
            .map(|i| {
                let i = f64::from(i);
                Coordinate2D::new(
                    (i * 0.71 + offset) % 350. - 175.,
                    (i * 0.37 + offset) % 170. - 85.,
                )
            })
            .collect();
        let vector = MockPointSource {
            params: MockPointSourceParams::new(points),
        };

        Box::new(Rasterization {
            params: RasterizationParams {
                spatial_resolution: SpatialResolution::new(0.1, 0.1).unwrap(),
                origin_coordinate: (0., 0.).into(),
                density_params: None,
            },
            sources: SingleVectorSource {
                vector: vector.into(),
            },
        })
    }

    /// The raster cache prepares several tiles at once, each of which queries the vector cache. While
    /// the consumer reads one raster, nobody polls the tiles of the other one. They must not keep the
    /// vector cache locked.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_reads_two_rasters_of_cached_vectors_in_turn() {
        let mut inner = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_typed(256.try_into().unwrap(), 256.try_into().unwrap()),
        ));
        inner.default_cache_ttl = CacheTtlSeconds::max();
        let exe_ctx = StatisticsWrappingMockExecutionContext {
            inner,
            cache_raster_operators: true,
            cache_vector_operators: true,
        };
        let (quota_sender, _quota_receiver) = tokio::sync::mpsc::unbounded_channel();
        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            Some(Arc::new(SharedCache::test_default())),
            Some(QuotaTracking::new(
                quota_sender,
                Uuid::new_v4(),
                Uuid::new_v4(),
                Uuid::new_v4(),
            )),
            Some(Box::new(UnlimitedQuota)),
        );
        let query_rectangle = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-900, -1800], [899, 1799]).unwrap(),
            TimeInterval::default(),
            BandSelection::first(),
        );

        let mut processors = Vec::new();
        for offset in [0., 1.3] {
            let operator = rasterized_points(offset)
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
                .await
                .unwrap();
            processors.push(operator.query_processor().unwrap().get_f64().unwrap());
        }
        let first = processors[0]
            .query(query_rectangle.clone(), &query_ctx)
            .await
            .unwrap();
        let second = processors[1]
            .query(query_rectangle, &query_ctx)
            .await
            .unwrap();

        let read_in_turn = async {
            let (mut first, mut second) = (first, second);
            let mut number_of_tiles = 0;
            while let Some(tile) = first.next().await {
                tile.unwrap();
                second.next().await.unwrap().unwrap();
                number_of_tiles += 1;
            }
            number_of_tiles
        };
        let number_of_tiles = tokio::time::timeout(Duration::from_secs(30), read_in_turn)
            .await
            .expect("the tiles that are not polled should not block the others");

        assert_eq!(number_of_tiles, 8 * 16);
    }
}
