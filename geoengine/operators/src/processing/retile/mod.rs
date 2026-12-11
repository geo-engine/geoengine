use crate::adapters::{
    FoldTileAccu, FoldTileAccuMut, RasterSubQueryAdapter, SubQueryTileAggregator,
    source_box_mapping, subquery_footprints,
};
use crate::engine::{
    CanonicOperatorName, ExecutionContext, Footprint, FootprintDetail, InitializedRasterOperator,
    InitializedSources, Operator, OperatorName, ProcessingGraphOperatorPath, QueryContext,
    QueryProcessor, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
    SingleRasterSource, SpatialGridDescriptor, TypedRasterOperator, TypedRasterQueryProcessor,
};
use crate::optimization::OptimizationError;
use crate::util::Result;
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, TryFutureExt};
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, Coordinate2D, RasterQueryRectangle, SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::{
    BoundedGrid, ChangeGridBounds, GridBlit, GridBoundingBox2D, GridBounds, GridIdx2D, GridOrEmpty,
    Pixel, RasterTile2D, TileInformation, TileSize,
};
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use std::sync::Arc;

/// Re-tiles raster data from one grid layout to another.
///
/// Re-aligns raster tiles between pixel-aligned grids without resampling.
///

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ReTileParams {
    /// Override the output tile size. If `None`, the global tiling specification's tile size is used.
    pub tile_size: Option<TileSize>,
    /// Override the output tiling origin: the tiles are anchored at the pixel edge of the input
    /// nearest to `origin`. If `None`, the dataset's own geo-transform origin is used
    /// (i.e. tiles are aligned to the data's native grid).
    pub origin: Option<Coordinate2D>,
}

pub type ReTile = Operator<ReTileParams, SingleRasterSource>;

impl OperatorName for ReTile {
    const TYPE_NAME: &'static str = "ReTile";
}

#[async_trait]
impl RasterOperator for ReTile {
    /// Initializes the `ReTile` operator.
    ///
    /// Derives the output tiling specification from the input dataset's spatial grid:
    /// - **origin**: the input's pixel edge nearest to `ReTileParams::origin`, or the input dataset's geo-transform origin
    /// - **tile size**: from `ReTileParams::tile_size`, or the configured default tile size
    ///
    /// Computes the output spatial grid (same spatial extent and resolution as input, but
    /// aligned to the new tiling origin) and stores it in the result descriptor.
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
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

/// The initialized (ready-to-execute) form of the `ReTile` operator.
///
/// Stores the output result descriptor, whose spatial grid defines the output
/// tiling (origin and tile size), and the source operator.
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
        let in_spatial_grid = in_descriptor.spatial_grid_descriptor().spatial_grid;

        let output_tile_size = params
            .tile_size
            .unwrap_or_else(|| context.tiling_specification().tile_size);

        let output_spatial_grid = SpatialGridDescriptor::new_source(
            params.origin.map_or(in_spatial_grid, |origin| {
                in_spatial_grid.with_moved_origin_to_nearest_grid_edge(origin)
            }),
            output_tile_size,
        );

        let output_result_descriptor = RasterResultDescriptor {
            spatial_reference: in_descriptor.spatial_reference,
            data_type: in_descriptor.data_type,
            time: in_descriptor.time,
            spatial_grid: output_spatial_grid,
            bands: in_descriptor.bands.clone(),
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

/// The query-time processor for `ReTile`. Produces tiles on the tiling of its output
/// result descriptor and delegates to `RasterSubQueryAdapter` for the actual
/// tile-level re-mapping.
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

    /// How an output tile reads the source: output pixel `p` is input pixel `p + shift`.
    fn sub_query(&self) -> ReTileSubQuery<P> {
        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.out_result_descriptor.spatial_grid_descriptor();
        // The grids are pixel-aligned (checked on initialization), so output pixel `p` is
        // input pixel `p + shift`. Integer math avoids float rounding at tile edges.
        let shift = in_spatial_grid.geo_transform().coordinate_to_grid_idx_2d(
            out_spatial_grid
                .geo_transform()
                .grid_idx_to_pixel_center_coordinate_2d(GridIdx2D::new([0, 0])),
        );
        ReTileSubQuery {
            shift,
            _phantom_pixel_type: PhantomData,
        }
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
            in_spatial_grid.tiling_grid_definition().geo_transform,
            tiling_grid.geo_transform,
            None,
        );
        subquery_footprints(
            &self.source,
            self.result_descriptor(),
            query,
            tiling_grid.tiling_strategy(),
            self.sub_query(),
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

        let tiling_strategy = out_spatial_grid.tiling_strategy();
        let sub_query = self.sub_query();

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

/// Sub-query implementation that bridges the output tile grid to input queries.
///
/// Input and output have the same pixel size and pixel-aligned origins, so output pixel
/// `p` is input pixel `p + shift`: each output tile queries its shifted bounds and
/// `re_tile_fold` copies the input pixels back, without interpolation.
#[derive(Debug, Clone)]
pub struct ReTileSubQuery<T> {
    /// Offset from output to input pixel indices.
    shift: GridIdx2D,
    _phantom_pixel_type: PhantomData<T>,
}

impl<'a, T> SubQueryTileAggregator<'a, T> for ReTileSubQuery<T>
where
    T: Pixel,
{
    type FoldFuture = BoxFuture<'a, Result<ReTileAccu<T>>>;
    type FoldMethod = fn(ReTileAccu<T>, RasterTile2D<T>) -> BoxFuture<'a, Result<ReTileAccu<T>>>;
    type TileAccu = ReTileAccu<T>;
    type TileAccuFuture = BoxFuture<'a, Result<Self::TileAccu>>;

    /// Creates a fresh accumulator for one output tile.
    ///
    /// The output grid starts empty (all no-data). As input tiles are folded in,
    /// their values are mapped to the correct output pixel positions.
    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture {
        let output_grid = GridOrEmpty::new_empty_shape(tile_info.core_pixel_bounds());
        let shift = self.shift;
        let pool = pool.clone();
        Box::pin(async move {
            Ok(ReTileAccu {
                output_tile_info: tile_info,
                output_grid,
                shift,
                // An output tile can fall outside every input's extent (e.g. the
                // union grid of a `RasterStacker`), in which case the fold sees no
                // input tiles. Fall back to the query interval like
                // `AddTileOverlap` rather than failing the query.
                time: Some(query_rect.time_interval()),
                cache_hint: CacheHint::max_duration(),
                pool,
            })
        })
    }

    /// Queries the input pixels of the output tile, i.e. its bounds shifted by `shift`.
    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        let out_bounds = tile_info.core_pixel_bounds();
        let input_pixel_bounds = GridBoundingBox2D::new_unchecked(
            out_bounds.min_index() + self.shift,
            out_bounds.max_index() + self.shift,
        );

        Ok(Some(RasterQueryRectangle::new(
            input_pixel_bounds,
            time,
            BandSelection::new_single(band_idx),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod {
        re_tile_fold
    }
}

/// Accumulator for the fold-based re-tiling.
///
/// Created for each output tile. Starts as an empty (no-data) grid of the output tile's
/// size. Input tiles are blitted into it.
#[derive(Clone, Debug)]
pub struct ReTileAccu<T: Pixel> {
    pub output_tile_info: TileInformation,
    pub output_grid: GridOrEmpty<GridBoundingBox2D, T>,
    /// Offset from output to input pixel indices.
    pub shift: GridIdx2D,
    pub time: Option<TimeInterval>,
    pub cache_hint: CacheHint,
    pub pool: Arc<ThreadPool>,
}

#[async_trait]
impl<T: Pixel> FoldTileAccu for ReTileAccu<T> {
    type RasterType = T;

    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>> {
        let time = self.time.unwrap_or_default();
        let output_tile = RasterTile2D::new_with_tile_info(
            time,
            self.output_tile_info,
            0,
            self.output_grid.unbounded(),
            self.cache_hint,
        );
        Ok(output_tile)
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.pool
    }
}

impl<T: Pixel> FoldTileAccuMut for ReTileAccu<T> {
    fn set_time(&mut self, time: TimeInterval) {
        self.time = Some(time);
    }

    fn set_cache_hint(&mut self, cache_hint: CacheHint) {
        self.cache_hint = cache_hint;
    }
}

/// Fold function that copies an input tile into the output tile.
///
/// Input and output have the same pixel size and pixel-aligned origins, so this is a
/// blit of the overlapping pixels after an integer index shift; no interpolation.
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

        let shift = accu.shift;
        let in_bounds = tile.bounding_box();
        let in_tile_grid = tile
            .into_inner_positioned_grid()
            .set_grid_bounds(GridBoundingBox2D::new_unchecked(
                in_bounds.min_index() - shift,
                in_bounds.max_index() - shift,
            ))
            .expect("shifting valid bounds keeps them valid");

        accu.output_grid.grid_blit_from(&in_tile_grid);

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
    use geoengine_datatypes::raster::{
        GeoTransform, Grid, GridShape2D, RasterDataType, SpatialGridDefinition, TileIdx, TileSize,
    };
    use geoengine_datatypes::raster::{TileOverlap, TilingSpecification};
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
            overlap: TileOverlap::zero(),
        }];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(0, 5))),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                in_geo_transform,
                GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
                TileSize::new_unchecked(4, 4),
            ),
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
            params: ReTileParams {
                tile_size: None,
                origin: None,
            },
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
                overlap: TileOverlap::zero(),
                global_geo_transform: GeoTransform::test_default(),
                tile_position: TileIdx::new_y_x(0, 0),
                tile_size: TileSize::new_unchecked(4, 4),
            },
            output_grid: GridOrEmpty::new_empty_shape(
                GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
            ),
            shift: GridIdx2D::new([0, 0]),
            time: None,
            cache_hint: CacheHint::max_duration(),
            pool: std::sync::Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap()),
        };

        let tile = accu.into_tile().await.expect("must not fail");

        assert_eq!(tile.time, TimeInterval::default());
        assert_eq!(tile.grid_array.shape_ref().axis_size_y(), 4);
        assert_eq!(tile.grid_array.shape_ref().axis_size_x(), 4);
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn retile_different_origin() {
        // Input: origin (0,0), 2x2 tiles of 4x4 pixels each → 8x8 pixel grid
        // Output: origin (2, -2), same tile size
        let in_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);
        let tile_size = TileSize::new_unchecked(4, 4);

        let exe_ctx = MockExecutionContext::new_with_tiling_spec_and_thread_count(
            TilingSpecification::new(tile_size),
            8,
        );

        // 2x2 input tiles covering [0,7] x [0,7]
        let data: Vec<RasterTile2D<u8>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size.grid_shape(),
                    vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
                overlap: TileOverlap::zero(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size.grid_shape(),
                    vec![
                        21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
                overlap: TileOverlap::zero(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size.grid_shape(),
                    vec![
                        41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
                overlap: TileOverlap::zero(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size.grid_shape(),
                    vec![
                        61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
                overlap: TileOverlap::zero(),
            },
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(0, 5))),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                in_geo_transform,
                GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                TileSize::new_unchecked(4, 4),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let mrs = MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor,
            },
        }
        .typed();

        let new_origin = Coordinate2D::new(2.0, -2.0);
        let retile = ReTile {
            params: ReTileParams {
                tile_size: None,
                origin: Some(new_origin),
            },
            sources: SingleRasterSource { raster: mrs },
        }
        .typed();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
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

        // Output tile (0,0) with origin (2, -2) covers input pixels [2,5] x [2,5]:
        //   (0,0)→(2,2)=11  (0,1)→(2,3)=12  (0,2)→(2,4)=29  (0,3)→(2,5)=30
        //   (1,0)→(3,2)=15  (1,1)→(3,3)=16  (1,2)→(3,4)=33  (1,3)→(3,5)=34
        //   (2,0)→(4,2)=43  (2,1)→(4,3)=44  (2,2)→(4,4)=61  (2,3)→(4,5)=62
        //   (3,0)→(5,2)=47  (3,1)→(5,3)=48  (3,2)→(5,4)=65  (3,3)→(5,5)=66
        //
        // Input tile (1,1) data layout (4x4):
        //   row 0: 61, 62, 63, 64   (global pixels row 4, cols 4-7)
        //   row 1: 65, 66, 67, 68   (global pixels row 5, cols 4-7)
        //   row 2: 69, 70, 71, 72   (global pixels row 6, cols 4-7)
        //   row 3: 73, 74, 75, 76   (global pixels row 7, cols 4-7)
        let expected_tile_data = vec![
            11, 12, 29, 30, 15, 16, 33, 34, 43, 44, 61, 62, 47, 48, 65, 66,
        ];

        assert!(!result.is_empty(), "should have at least one tile");

        let matching = result.iter().find(|t| {
            let tile = t.as_ref().unwrap();
            let grid = tile.grid_array.clone().into_materialized_masked_grid();
            grid.inner_grid.data == expected_tile_data
        });

        assert!(
            matching.is_some(),
            "Expected tile with data {:?} not found. Got tiles: {:?}",
            expected_tile_data,
            result
                .iter()
                .map(|t| t
                    .as_ref()
                    .unwrap()
                    .grid_array
                    .clone()
                    .into_materialized_masked_grid()
                    .inner_grid
                    .data)
                .collect::<Vec<_>>()
        );
    }

    /// 4x4 input tiles re-tiled to 3x3: the 8x8 grid does not divide by 3, so the last
    /// row and column of output tiles are partial and must be no-data outside the input.
    #[tokio::test]
    async fn retile_to_a_tile_size_that_does_not_divide_the_grid() {
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);
        let in_tile_size = TileSize::new_unchecked(4, 4);
        let value = |y: isize, x: isize| u8::try_from(y * 8 + x + 1).unwrap();

        let data = (0..2)
            .flat_map(|ty| (0..2).map(move |tx| (ty, tx)))
            .map(|(ty, tx)| RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(ty, tx),
                band: 0,
                global_geo_transform: geo_transform,
                overlap: TileOverlap::zero(),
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
                in_tile_size,
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let retile = ReTile {
            params: ReTileParams {
                tile_size: Some(TileSize::new_unchecked(3, 3)),
                origin: None,
            },
            sources: SingleRasterSource {
                raster: MockRasterSource {
                    params: MockRasterSourceParams {
                        data,
                        result_descriptor,
                    },
                }
                .typed(),
            },
        }
        .typed();

        let exe_ctx =
            MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(in_tile_size));
        let qp = retile
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap()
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

    /// Initializes a `ReTile` with `origin` over an empty source of `grid`.
    async fn retiled_grid(
        grid: SpatialGridDefinition,
        origin: Coordinate2D,
    ) -> SpatialGridDefinition {
        let source = MockRasterSource::<u8> {
            params: MockRasterSourceParams {
                data: vec![],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        grid.geo_transform(),
                        grid.grid_bounds(),
                        TileSize::new_unchecked(4, 4),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        ReTile {
            params: ReTileParams {
                tile_size: None,
                origin: Some(origin),
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &MockExecutionContext::test_default(),
        )
        .await
        .unwrap()
        .result_descriptor()
        .spatial_grid_descriptor()
        .spatial_grid
    }

    #[tokio::test]
    async fn it_anchors_the_tiles_at_the_nearest_pixel_edge() {
        let input = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.),
            GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
        );

        let output = retiled_grid(input, Coordinate2D::new(2.4, -1.6)).await;

        assert_eq!(
            output.geo_transform().origin_coordinate,
            Coordinate2D::new(2., -2.)
        );
        assert_eq!(
            output.grid_bounds(),
            GridBoundingBox2D::new_min_max(-2, 5, -2, 5).unwrap()
        );
        assert_eq!(output.spatial_partition(), input.spatial_partition());
    }

    #[tokio::test]
    async fn it_keeps_the_number_of_pixels_for_an_origin_one_pixel_off() {
        let input = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(-180., 90.), 0.1, -0.1),
            GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap(),
        );

        let output = retiled_grid(input, Coordinate2D::new(-180.1, 90.)).await;

        assert_eq!(
            output.grid_bounds(),
            GridBoundingBox2D::new_min_max(0, 1799, 1, 3600).unwrap()
        );
    }

    #[tokio::test]
    async fn it_initializes_on_an_overview_level_with_an_origin_one_pixel_off() {
        use crate::source::{GdalSource, GdalSourceParameters};
        use crate::util::gdal::add_ndvi_dataset;

        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = GdalSource {
            params: GdalSourceParameters::new(add_ndvi_dataset(&mut exe_ctx)),
        }
        .typed();
        let params = ReTileParams {
            tile_size: None,
            origin: Some(Coordinate2D::new(-180.1, 90.)),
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
        let overview = GeoTransform::new_unchecked(Coordinate2D::new(-180., 90.), 0.4, -0.4);
        assert!(
            overview.is_valid_pixel_edge(grid.geo_transform().origin_coordinate),
            "the output origin is a pixel edge of the overview grid"
        );
    }

    #[tokio::test]
    async fn it_has_footprints_where_its_tiles_read_data() {
        use crate::engine::footprint_test_util::{
            assert_footprints_follow_the_data, one_of_four_tiles_source,
        };

        // moved by one pixel, so that each output tile reads two input tiles
        assert_footprints_follow_the_data(
            ReTile {
                params: ReTileParams {
                    tile_size: Some(TileSize::new_unchecked(2, 2)),
                    origin: Some(Coordinate2D::new(1., -1.)),
                },
                sources: one_of_four_tiles_source().into(),
            }
            .typed(),
        )
        .await;
    }
}
