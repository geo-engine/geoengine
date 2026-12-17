use crate::adapters::StreamStatisticsAdapter;
use crate::engine::{
    CanonicOperatorName, CreateSpan, InitializedRasterOperator, InitializedVectorOperator,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterQueryProcessor,
    RasterResultDescriptor, ResultDescriptor, TypedRasterOperator, TypedRasterQueryProcessor,
    TypedVectorOperator, TypedVectorQueryProcessor, VectorResultDescriptor,
};
use crate::optimization::OptimizationError;
use crate::util::Result;
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use geoengine_datatypes::primitives::{
    QueryAttributeSelection, QueryRectangle, SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::RasterTile2D;
use geoengine_datatypes::util::ByteSize;
use std::sync::atomic::{AtomicUsize, Ordering};
use tracing::{Level, span};

// A wrapper around an initialized operator that adds statistics and quota tracking
pub struct InitializedOperatorWrapper<S> {
    source: S,
    span: CreateSpan,
}

impl<S> InitializedOperatorWrapper<S> {
    pub fn new(source: S, span: CreateSpan) -> Self {
        Self { source, span }
    }
}

impl InitializedRasterOperator for InitializedOperatorWrapper<Box<dyn InitializedRasterOperator>> {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        tracing::trace!(
            event = "raster result descriptor",
            path = self.source.path().to_string()
        );
        self.source.result_descriptor()
    }

    #[allow(clippy::too_many_lines)]
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let path = self.source.path();
        tracing::debug!(event = "query processor", path = path.to_string());
        let processor_result = self.source.query_processor();
        match processor_result {
            Ok(p) => {
                let path_clone = path.clone();
                let res_processor = match p {
                    TypedRasterQueryProcessor::U8(p) => {
                        TypedRasterQueryProcessor::U8(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::U16(p) => {
                        TypedRasterQueryProcessor::U16(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::U32(p) => {
                        TypedRasterQueryProcessor::U32(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::U64(p) => {
                        TypedRasterQueryProcessor::U64(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::I8(p) => {
                        TypedRasterQueryProcessor::I8(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::I16(p) => {
                        TypedRasterQueryProcessor::I16(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::I32(p) => {
                        TypedRasterQueryProcessor::I32(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::I64(p) => {
                        TypedRasterQueryProcessor::I64(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::F32(p) => {
                        TypedRasterQueryProcessor::F32(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                    TypedRasterQueryProcessor::F64(p) => {
                        TypedRasterQueryProcessor::F64(Box::new(QueryProcessorWrapper::new(
                            p,
                            self.span,
                            path_clone,
                            self.source.name(),
                            self.source.data(),
                        )))
                    }
                };
                tracing::trace!(event = "query processor created");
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

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.source.optimize(resolution)
    }
}

impl InitializedVectorOperator for InitializedOperatorWrapper<Box<dyn InitializedVectorOperator>> {
    fn result_descriptor(&self) -> &VectorResultDescriptor {
        tracing::debug!(event = "vector result descriptor");
        self.source.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        tracing::debug!(event = "query processor");
        let processor_result = self.source.query_processor();
        match processor_result {
            Ok(p) => {
                let result = map_typed_query_processor!(
                    p,
                    p => Box::new(QueryProcessorWrapper::new(p,
                    self.span, self.source.path(), self.source.name(), self.source.data()))
                );
                tracing::debug!(event = "query processor created");
                Ok(result)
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

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedVectorOperator, OptimizationError> {
        self.source.optimize(resolution)
    }
}

// A wrapper around a query processor that adds statistics and quota tracking
struct QueryProcessorWrapper<Q, T>
where
    Q: QueryProcessor<Output = T>,
{
    processor: Q,
    span: CreateSpan,
    path: ProcessingGraphOperatorPath,
    operator_name: &'static str,
    data: Option<String>,
    query_count: AtomicUsize,
}

impl<Q, T> QueryProcessorWrapper<Q, T>
where
    Q: QueryProcessor<Output = T> + Sized,
{
    pub fn new(
        processor: Q,
        span: CreateSpan,
        path: ProcessingGraphOperatorPath,
        operator_name: &'static str,
        data: Option<String>,
    ) -> Self {
        QueryProcessorWrapper {
            processor,
            span,
            path,
            operator_name,
            data,
            query_count: AtomicUsize::new(0),
        }
    }

    pub fn next_query_count(&self) -> usize {
        self.query_count.fetch_add(1, Ordering::SeqCst)
    }
}

#[async_trait]
impl<Q, T, S, A, R> QueryProcessor for QueryProcessorWrapper<Q, T>
where
    Q: QueryProcessor<Output = T, SpatialBounds = S, Selection = A, ResultDescription = R>,
    S: std::fmt::Display + Send + Sync + 'static + Clone + Copy,
    A: QueryAttributeSelection + 'static,
    R: ResultDescriptor<QueryRectangleSpatialBounds = S, QueryRectangleAttributeSelection = A>
        + 'static,
    T: Send + ByteSize,
{
    type Output = T;
    type SpatialBounds = S;
    type Selection = A;
    type ResultDescription = R;

    async fn _query<'a>(
        &'a self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let qc = self.next_query_count();

        // the top level operator creates a new query span for identifying individual queries
        let query_span = if self.path.is_root() {
            let span = span!(
                Level::TRACE,
                "Query",
                query_id = %uuid::Uuid::new_v4()
            );
            Some(span)
        } else {
            None
        };

        let _query_span_enter = query_span.as_ref().map(tracing::Span::enter);

        let quota_checker = ctx
            .quota_checker()
            .expect("`QuotaChecker` extension should be set during `ProContext` creation");

        // TODO: check the quota only once per query and not for every operator
        quota_checker.ensure_quota_available().await?;

        let quota_tracker = ctx
            .quota_tracking()
            .expect("`QuotaTracking` extension should be set during `ProContext` creation")
            .clone();

        let span = (self.span)(&self.path, qc);

        let _enter = span.enter();

        let spbox = query.spatial_bounds();
        let time = query.time_interval();
        tracing::trace!(
            event = %"query_start",
            path = %self.path,
            bbox = %format!("{}", spbox),
            time = %format!("[{},{}]",
                time.start().inner(),
                time.end().inner()
            )
        );

        let stream_result = self.processor.query(query, ctx).await;
        tracing::trace!(event = %"query_ready");

        match stream_result {
            Ok(stream) => {
                tracing::trace!(event = %"query_ok");
                Ok(StreamStatisticsAdapter::new(
                    stream,
                    span.clone(),
                    quota_tracker,
                    self.path.clone(),
                    self.operator_name,
                    self.data.clone(),
                    self.processor
                        .result_descriptor()
                        .quota_units(ctx.tiling_specification().tile_size),
                )
                .boxed())
            }
            Err(err) => {
                tracing::trace!(event = %"query_error");
                Err(err)
            }
        }
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.processor.result_descriptor()
    }
}

#[async_trait]
impl<Q> RasterQueryProcessor for QueryProcessorWrapper<Q, RasterTile2D<Q::RasterType>>
where
    Q: RasterQueryProcessor + QueryProcessor<Output = RasterTile2D<Q::RasterType>>,
{
    type RasterType = Q::RasterType;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.processor.time_query(query, ctx).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        ChunkByteSize, MockExecutionContext, RasterBandDescriptors, RasterOperator,
        SingleRasterSource, SpatialGridDescriptor, StatisticsWrappingMockExecutionContext,
        TimeDescriptor,
    };
    use crate::meta::quota::{QuotaCheck, QuotaMessage, QuotaTracking};
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::processing::{ReTile, ReTileParams};
    use geoengine_datatypes::primitives::{CacheHint, Coordinate2D, RasterQueryRectangle};
    use geoengine_datatypes::raster::{
        GeoTransform, Grid, GridBoundingBox2D, RasterDataType, TileIdx, TileSize,
        TilingSpecification,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;
    use std::collections::HashMap;
    use tokio::sync::mpsc::unbounded_channel;

    struct UnlimitedQuota;

    #[async_trait]
    impl QuotaCheck for UnlimitedQuota {
        async fn ensure_quota_available(&self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn it_charges_a_tile_one_unit_per_service_tile_of_pixels() {
        let service_tile_size = TileSize::new_unchecked(64, 64);
        let exe_ctx = StatisticsWrappingMockExecutionContext {
            inner: MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
                service_tile_size,
            )),
            cache_raster_operators: false,
        };
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.);
        let data = (0..2)
            .flat_map(|y| (0..2).map(move |x| TileIdx::new_y_x(y, x)))
            .map(|tile_position| RasterTile2D::<u8> {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position,
                band: 0,
                global_geo_transform: geo_transform,
                grid_array: Grid::new(
                    service_tile_size.into(),
                    vec![1; service_tile_size.number_of_elements()],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            })
            .collect();
        let source = MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(0, 5))),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        geo_transform,
                        GridBoundingBox2D::new_min_max(0, 127, 0, 127).unwrap(),
                    )
                    .with_tile_size(service_tile_size),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        let retile = ReTile {
            params: ReTileParams {
                tile_size: Some(TileSize::new_unchecked(128, 128)),
                tile_origin: None,
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        let (quota_sender, mut quota_receiver) = unbounded_channel();
        let query_ctx = exe_ctx.mock_query_context_with_query_extensions(
            ChunkByteSize::test_default(),
            None,
            Some(QuotaTracking::new(
                quota_sender,
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
            )),
            Some(Box::new(UnlimitedQuota)),
        );
        let tiles = retile
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap()
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(0, 127, 0, 127).unwrap(),
                    TimeInterval::new_unchecked(0, 5),
                    [0].try_into().unwrap(),
                ),
                &query_ctx,
            )
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        assert_eq!(tiles.len(), 1);

        let mut units = HashMap::<&str, u64>::new();
        while let Ok(QuotaMessage::ComputationUnit(unit)) = quota_receiver.try_recv() {
            *units.entry(unit.operator_name).or_default() += unit.count;
        }
        // four tiles of the service tile size, and one tile of four times its pixels
        assert_eq!(
            units,
            HashMap::from([("MockRasterSource", 4), ("ReTile", 4)])
        );
    }
}
