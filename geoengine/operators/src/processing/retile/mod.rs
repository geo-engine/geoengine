use crate::adapters::{
    FoldTileAccu, FoldTileAccuMut, RasterSubQueryAdapter, SubQueryTileAggregator,
    source_box_mapping, subquery_footprints,
};
use crate::engine::{
    CanonicOperatorName, ExecutionContext, Footprint, FootprintDetail, InitializedRasterOperator,
    InitializedSources, Operator, OperatorName, ProcessingGraphOperatorPath, QueryContext,
    QueryProcessor, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
    SingleRasterSource, TypedRasterOperator, TypedRasterQueryProcessor,
};
use crate::optimization::OptimizationError;
use crate::util::Result;
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, TryFutureExt};
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, RasterQueryRectangle, SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::{
    ChangeGridBounds, GridBlit, GridBoundingBox2D, GridOrEmpty, Pixel, RasterTile2D,
    TileInformation, TileSize,
};
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use std::sync::Arc;

/// The parameters of [`ReTile`].
#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ReTileParams {
    /// The output tile size. If `None`, the configured tile size (`[raster.tiling_specification]`)
    /// is used, not the input's.
    pub tile_size: Option<TileSize>,
}

/// Re-tiles raster data to another tile size, without resampling.
pub type ReTile = Operator<ReTileParams, SingleRasterSource>;

impl OperatorName for ReTile {
    const TYPE_NAME: &'static str = "ReTile";
}

#[async_trait]
impl RasterOperator for ReTile {
    /// The output has the input's spatial grid with the tile size of the parameters.
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        self.params
            .tile_size
            .map(TileSize::check_limits)
            .transpose()?;
        let name = CanonicOperatorName::from(&self);
        let initialized_source = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?;

        Ok(
            InitializedReTile::new(name, path, self.params, initialized_source.raster, context)
                .boxed(),
        )
    }

    span_fn!(ReTile);
}

pub struct InitializedReTile<O: InitializedRasterOperator> {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: ReTileParams,
    output_result_descriptor: RasterResultDescriptor,
    raster_source: O,
}

impl<O: InitializedRasterOperator> InitializedReTile<O> {
    /// Re-tiles the initialized `raster_source`, see [`ReTile::_initialize`].
    pub fn new(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        params: ReTileParams,
        raster_source: O,
        context: &dyn ExecutionContext,
    ) -> Self {
        let in_descriptor = raster_source.result_descriptor();

        let output_tile_size = params
            .tile_size
            .unwrap_or_else(|| context.tiling_specification().tile_size);

        let output_result_descriptor = RasterResultDescriptor {
            spatial_grid: in_descriptor.spatial_grid.with_tile_size(output_tile_size),
            ..in_descriptor.clone()
        };

        Self {
            name,
            path,
            params,
            output_result_descriptor,
            raster_source,
        }
    }
}

impl<O: InitializedRasterOperator> InitializedRasterOperator for InitializedReTile<O> {
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source_processor = self.raster_source.query_processor()?;

        let res = call_on_generic_raster_processor!(
            source_processor,
            p => ReTileProcessor::new(p, self.output_result_descriptor.clone())
            .boxed()
            .into()
        );

        Ok(res)
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.output_result_descriptor
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        ReTile::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        Ok(ReTile {
            params: self.params.clone(),
            sources: SingleRasterSource {
                raster: self.raster_source.optimize(target_resolution)?,
            },
        }
        .typed())
    }
}

pub struct ReTileProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Copy,
{
    source: Q,
    out_result_descriptor: RasterResultDescriptor,
}

impl<Q, P> ReTileProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Copy,
{
    pub fn new(source: Q, out_result_descriptor: RasterResultDescriptor) -> Self {
        Self {
            source,
            out_result_descriptor,
        }
    }

    /// How an output tile reads the source: output pixel `p` is input pixel `p`.
    fn sub_query() -> ReTileSubQuery<P> {
        ReTileSubQuery::new([0, 0])
    }
}

#[async_trait]
impl<Q, P> RasterQueryProcessor for ReTileProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
{
    type RasterType = P;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.source.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.result_descriptor().spatial_grid_descriptor();
        // the same tiling: the tiles are those of the source, as in `_query`
        if in_spatial_grid.has_same_tiling(out_spatial_grid) {
            return self.source.footprint_query(query, detail, ctx).await;
        }
        let tiling_grid = out_spatial_grid.tiling_grid_definition();
        // an output pixel is exactly one input pixel
        let output_bounds = source_box_mapping(
            [0, 0],
            in_spatial_grid
                .tiling_grid_definition()
                .tiling_geo_transform(),
            tiling_grid.tiling_geo_transform(),
            None,
        );
        subquery_footprints(
            &self.source,
            self.result_descriptor(),
            query,
            tiling_grid.generate_data_tiling_strategy(),
            Self::sub_query(),
            detail,
            ctx,
            output_bounds,
        )
        .await
    }
}

#[async_trait]
impl<Q, P> QueryProcessor for ReTileProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
{
    type Output = RasterTile2D<P>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.result_descriptor().spatial_grid_descriptor();

        if in_spatial_grid.has_same_tiling(out_spatial_grid) {
            return self.source.query(query, ctx).await;
        }

        let tiling_strategy = out_spatial_grid
            .tiling_grid_definition()
            .generate_data_tiling_strategy();
        let sub_query = Self::sub_query();

        let time_stream = self.time_query(query.time_interval(), ctx).await?;

        Ok(Box::pin(RasterSubQueryAdapter::<'a, P, _, _, _>::new(
            &self.source,
            query,
            tiling_strategy,
            ctx,
            sub_query,
            time_stream,
        )))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.out_result_descriptor
    }
}

#[derive(Debug, Clone)]
pub struct ReTileSubQuery<T> {
    /// Pixels `[y, x]` around each output tile that it also reads. The tile's grid is larger than
    /// its tile information says, so only its position, time, band and grid may be used.
    halo: [usize; 2],
    _phantom_pixel_type: PhantomData<T>,
}

impl<T> ReTileSubQuery<T> {
    pub fn new(halo: [usize; 2]) -> Self {
        Self {
            halo,
            _phantom_pixel_type: PhantomData,
        }
    }
}

impl<'a, T> SubQueryTileAggregator<'a, T> for ReTileSubQuery<T>
where
    T: Pixel,
{
    type FoldFuture = BoxFuture<'a, Result<ReTileAccu<T>>>;
    type FoldMethod = fn(ReTileAccu<T>, RasterTile2D<T>) -> BoxFuture<'a, Result<ReTileAccu<T>>>;
    type TileAccu = ReTileAccu<T>;
    type TileAccuFuture = BoxFuture<'a, Result<Self::TileAccu>>;

    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture {
        let output_grid =
            GridOrEmpty::new_empty_shape(tile_info.global_pixel_bounds().grown_by(self.halo));
        let pool = pool.clone();
        Box::pin(async move {
            Ok(ReTileAccu {
                output_tile_info: tile_info,
                output_grid,
                // an output tile outside every input, e.g. in a `RasterStacker`'s union grid, gets the query's time
                time: query_rect.time_interval(),
                cache_hint: CacheHint::max_duration(),
                pool,
            })
        })
    }

    /// Queries the input pixels of the output tile and its halo.
    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        Ok(Some(RasterQueryRectangle::new(
            tile_info.global_pixel_bounds().grown_by(self.halo),
            time,
            BandSelection::new_single(band_idx),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod {
        re_tile_fold
    }
}

/// An output tile, starting as no-data, into which the input tiles are copied.
#[derive(Clone, Debug)]
pub struct ReTileAccu<T: Pixel> {
    pub output_tile_info: TileInformation,
    pub output_grid: GridOrEmpty<GridBoundingBox2D, T>,
    pub time: TimeInterval,
    pub cache_hint: CacheHint,
    pub pool: Arc<ThreadPool>,
}

#[async_trait]
impl<T: Pixel> FoldTileAccu for ReTileAccu<T> {
    type RasterType = T;

    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>> {
        Ok(RasterTile2D::new(
            self.time,
            self.output_tile_info.tile_position,
            0,
            self.output_tile_info.global_geo_transform,
            self.output_grid.unbounded(),
            self.cache_hint,
        ))
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.pool
    }
}

impl<T: Pixel> FoldTileAccuMut for ReTileAccu<T> {
    fn set_time(&mut self, time: TimeInterval) {
        self.time = time;
    }

    fn set_cache_hint(&mut self, cache_hint: CacheHint) {
        self.cache_hint = cache_hint;
    }
}

/// Copies the pixels of an input tile that overlap the output tile.
pub fn re_tile_fold<T: Pixel>(
    mut accu: ReTileAccu<T>,
    tile: RasterTile2D<T>,
) -> BoxFuture<'static, Result<ReTileAccu<T>>> {
    crate::util::spawn_blocking_with_thread_pool(accu.pool.clone(), move || {
        accu.set_time(tile.time);
        accu.cache_hint.merge_with(&tile.cache_hint);

        if tile.is_empty() {
            return accu;
        }

        accu.output_grid
            .grid_blit_from(&tile.into_inner_positioned_grid());

        accu
    })
    .map_err(Into::into)
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        ChunkByteSize, MockExecutionContext, RasterBandDescriptors, SpatialGridDescriptor,
        TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use futures::StreamExt;
    use geoengine_datatypes::primitives::Coordinate2D;
    use geoengine_datatypes::raster::TilingSpecification;
    use geoengine_datatypes::raster::{
        GeoTransform, Grid, GridShape2D, RasterDataType, TileIdx, TileSize,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;

    #[tokio::test]
    async fn retile_same_origin_passthrough() {
        let in_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);

        let exe_ctx = MockExecutionContext::new_with_tiling_spec_and_thread_count(
            TilingSpecification::new(TileSize::new_unchecked(4, 4)),
            8,
        );

        let data: Vec<RasterTile2D<u8>> = vec![RasterTile2D {
            time: TimeInterval::new_unchecked(0, 5),
            tile_position: TileIdx::new_y_x(0, 0),
            band: 0,
            global_geo_transform: in_geo_transform,
            grid_array: Grid::new(
                GridShape2D {
                    shape_array: [4, 4],
                },
                vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
            )
            .unwrap()
            .into(),
            properties: Default::default(),
            cache_hint: CacheHint::no_cache(),
        }];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(0, 5))),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                in_geo_transform,
                GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
            )
            .with_tile_size(TileSize::new_unchecked(4, 4)),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let mrs = MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor,
            },
        }
        .typed();

        let retile = ReTile {
            params: ReTileParams { tile_size: None },
            sources: SingleRasterSource { raster: mrs },
        }
        .typed();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context(ChunkByteSize::test_default());

        let op = retile
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let qp = op.query_processor().unwrap().get_u8().unwrap();

        let result = qp
            .raster_query(query_rect, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;

        assert_eq!(result.len(), 1);
        let tile = result[0].as_ref().unwrap();
        let grid = tile.grid_array.clone().into_materialized_masked_grid();
        assert_eq!(
            grid.inner_grid.data,
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
        );
    }

    /// An output tile whose sub-query matched no input tile (e.g. outside the
    /// source extent, or in a `RasterStacker` union grid) must still produce a
    /// tile rather than fail the query.
    #[tokio::test]
    async fn it_folds_to_an_empty_tile_when_no_input_tiles_arrive() {
        use geoengine_datatypes::raster::GridSize;

        let accu = ReTileAccu::<u8> {
            output_tile_info: TileInformation {
                global_geo_transform: GeoTransform::test_default(),
                tile_position: TileIdx::new_y_x(0, 0),
                tile_size: TileSize::new_unchecked(4, 4),
            },
            output_grid: GridOrEmpty::new_empty_shape(
                GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
            ),
            time: TimeInterval::default(),
            cache_hint: CacheHint::max_duration(),
            pool: std::sync::Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap()),
        };

        let tile = accu.into_tile().await.expect("must not fail");

        assert_eq!(tile.time, TimeInterval::default());
        assert_eq!(tile.grid_array.shape_ref().axis_size_y(), 4);
        assert_eq!(tile.grid_array.shape_ref().axis_size_x(), 4);
    }

    /// The value of pixel (y, x) of [`source_8x8`].
    fn value(y: isize, x: isize) -> u8 {
        u8::try_from(y * 8 + x + 1).unwrap()
    }

    /// 8x8 pixels from the origin in tiles of 4x4.
    fn source_8x8() -> TypedRasterOperator {
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);
        let in_tile_size = TileSize::new_unchecked(4, 4);

        let data = (0..2)
            .flat_map(|ty| (0..2).map(move |tx| (ty, tx)))
            .map(|(ty, tx)| RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(ty, tx),
                band: 0,
                global_geo_transform: geo_transform,
                grid_array: Grid::new(
                    in_tile_size.grid_shape(),
                    (0..4)
                        .flat_map(|y| (0..4).map(move |x| value(ty * 4 + y, tx * 4 + x)))
                        .collect(),
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            })
            .collect();

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(0, 5))),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                geo_transform,
                GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
            )
            .with_tile_size(in_tile_size),
            bands: RasterBandDescriptors::new_single_band(),
        };

        MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor,
            },
        }
        .typed()
    }

    /// 4x4 input tiles re-tiled to 3x3: the 8x8 grid does not divide by 3, so the last
    /// row and column of output tiles are partial and must be no-data outside the input.
    #[tokio::test]
    async fn retile_to_a_tile_size_that_does_not_divide_the_grid() {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(4, 4),
        ));
        let qp = retiled(source_8x8(), TileSize::new_unchecked(3, 3), &exe_ctx)
            .await
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();

        let query_ctx = exe_ctx.mock_query_context(ChunkByteSize::test_default());
        let tiles = qp
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                    TimeInterval::new_unchecked(0, 5),
                    [0].try_into().unwrap(),
                ),
                &query_ctx,
            )
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;

        assert_eq!(tiles.len(), 9);
        for tile in tiles {
            let tile = tile.unwrap();
            let [ty, tx] = tile.tile_position.grid_idx().0;
            let grid = tile.grid_array.into_materialized_masked_grid();
            for (i, (pixel, valid)) in grid
                .inner_grid
                .data
                .iter()
                .zip(grid.validity_mask.data.iter())
                .enumerate()
            {
                let (y, x) = (ty * 3 + i as isize / 3, tx * 3 + i as isize % 3);
                if y < 8 && x < 8 {
                    assert!(*valid, "pixel ({y}, {x}) must be valid");
                    assert_eq!(*pixel, value(y, x), "pixel ({y}, {x})");
                } else {
                    assert!(!*valid, "pixel ({y}, {x}) lies outside the input");
                }
            }
        }
    }

    /// A tile with a halo of 1 at the corner of the data: the halo outside the data is no-data.
    #[tokio::test]
    async fn it_reads_a_halo_around_a_tile_at_the_border_of_the_data() {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(4, 4),
        ));
        let source = source_8x8()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();
        let query_ctx = exe_ctx.mock_query_context(ChunkByteSize::test_default());
        let time = TimeInterval::new_unchecked(0, 5);
        let tiles = RasterSubQueryAdapter::<'_, u8, _, _, _>::new(
            &source,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
                time,
                [0].try_into().unwrap(),
            ),
            source
                .result_descriptor()
                .tiling_grid_definition()
                .generate_data_tiling_strategy(),
            &query_ctx,
            ReTileSubQuery::new([1, 1]),
            source.time_query(time, &query_ctx).await.unwrap(),
        )
        .collect::<Vec<_>>()
        .await;

        assert_eq!(tiles.len(), 1);
        let tile = tiles.into_iter().next().unwrap().unwrap();
        assert_eq!(tile.tile_position, TileIdx::new_y_x(0, 0));
        let grid = tile.grid_array.into_materialized_masked_grid();
        assert_eq!(grid.inner_grid.shape.shape_array, [6, 6]);
        for (i, (pixel, valid)) in grid
            .inner_grid
            .data
            .iter()
            .zip(grid.validity_mask.data.iter())
            .enumerate()
        {
            let (y, x) = (i as isize / 6 - 1, i as isize % 6 - 1);
            if y < 0 || x < 0 {
                assert!(!*valid, "pixel ({y}, {x}) lies outside the data");
            } else {
                assert!(*valid, "pixel ({y}, {x}) must be valid");
                assert_eq!(*pixel, value(y, x), "pixel ({y}, {x})");
            }
        }
    }

    #[tokio::test]
    async fn it_keeps_its_parameters_on_an_overview_level() {
        use crate::source::{GdalSource, GdalSourceParameters};
        use crate::util::gdal::add_ndvi_dataset;

        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = GdalSource {
            params: GdalSourceParameters::new(add_ndvi_dataset(&mut exe_ctx)),
        }
        .typed();
        let params = ReTileParams {
            tile_size: Some(TileSize::new_unchecked(256, 256)),
        };
        let initialized = ReTile {
            params: params.clone(),
            sources: SingleRasterSource { raster: ndvi },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        let optimized = initialized
            .optimize(SpatialResolution::new_unchecked(0.4, 0.4))
            .unwrap();
        let TypedRasterOperator::ReTile(optimized_retile) = &optimized else {
            panic!("the optimized operator should be a ReTile, was {optimized:?}");
        };
        assert_eq!(
            serde_json::to_value(&optimized_retile.params).unwrap(),
            serde_json::to_value(&params).unwrap(),
            "optimize keeps the parameters of the user"
        );

        let optimized = optimized
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let grid = optimized.result_descriptor().spatial_grid_descriptor();
        assert_eq!(
            grid.spatial_resolution(),
            SpatialResolution::new_unchecked(0.4, 0.4)
        );
        assert_eq!(grid.tile_size(), TileSize::new_unchecked(256, 256));
    }

    /// `ReTile` changes only the tile size of its input's grid, e.g. not whether it is a source.
    #[tokio::test]
    async fn it_keeps_the_grid_descriptor_of_its_input() {
        let source = SpatialGridDescriptor::source_from_parts(
            GeoTransform::test_default(),
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
        )
        .with_tile_size(TileSize::new_unchecked(64, 64))
        .with_max_overview_level(std::num::NonZeroU32::new(4));
        let exe_ctx = MockExecutionContext::test_default();
        let tile_size = TileSize::new_unchecked(128, 128);

        for in_grid in [source, source.as_derived()] {
            let retiled = ReTile {
                params: ReTileParams {
                    tile_size: Some(tile_size),
                },
                sources: SingleRasterSource {
                    raster: empty_source(in_grid),
                },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

            assert_eq!(
                retiled.result_descriptor().spatial_grid,
                in_grid.with_tile_size(tile_size)
            );
        }
    }

    #[tokio::test]
    async fn it_has_footprints_where_its_tiles_read_data() {
        use crate::engine::footprint_test_util::{
            assert_initialized_footprints_follow_the_data, footprint_test_context,
            one_of_four_tiles_source,
        };

        // twice as wide as the input tiles, so that each output tile reads two input tiles
        assert_initialized_footprints_follow_the_data(
            retiled(
                one_of_four_tiles_source(),
                TileSize::new_unchecked(2, 4),
                &footprint_test_context(),
            )
            .await,
        )
        .await;
    }

    #[tokio::test]
    async fn it_checks_the_limits_of_its_tile_size() {
        let exe_ctx = MockExecutionContext::test_default();
        let grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::test_default(),
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
        );

        for (size, valid) in [(32, false), (64, true), (4096, true), (8192, false)] {
            let result = ReTile {
                params: ReTileParams {
                    tile_size: Some(TileSize::new_unchecked(size, size)),
                },
                sources: SingleRasterSource {
                    raster: empty_source(grid),
                },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await;

            match result {
                Ok(_) => assert!(valid, "{size} is outside the limits"),
                Err(error) => assert!(
                    !valid
                        && matches!(
                            error,
                            crate::error::Error::DataType {
                                source: geoengine_datatypes::error::Error::TileSizeOutOfLimits { .. }
                            }
                        ),
                    "{size}: {error}"
                ),
            }
        }
    }

    /// Re-tiles `source` to `tile_size` without the limits for users of [`ReTile::_initialize`],
    /// for tiles small enough to check their pixels.
    async fn retiled(
        source: TypedRasterOperator,
        tile_size: TileSize,
        exe_ctx: &MockExecutionContext,
    ) -> Box<dyn InitializedRasterOperator> {
        let params = ReTileParams {
            tile_size: Some(tile_size),
        };
        InitializedReTile::new(
            CanonicOperatorName::new_unchecked(&params),
            ProcessingGraphOperatorPath::initialize_root(),
            params,
            source
                .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
                .await
                .unwrap(),
            exe_ctx,
        )
        .boxed()
    }

    fn empty_source(spatial_grid: SpatialGridDescriptor) -> TypedRasterOperator {
        MockRasterSource {
            params: MockRasterSourceParams {
                data: Vec::<RasterTile2D<u8>>::new(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(None),
                    spatial_grid,
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed()
    }
}
