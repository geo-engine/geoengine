use crate::adapters::{
    FoldTileAccu, FoldTileAccuMut, RasterSubQueryAdapter, SubQueryTileAggregator,
};
use crate::engine::SpatialGridDescriptor;
use crate::engine::{
    CanonicOperatorName, ExecutionContext, InitializedRasterOperator, InitializedSources, Operator,
    OperatorName, ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterOperator,
    RasterQueryProcessor, RasterResultDescriptor, SingleRasterSource,
};
use crate::processing::{InitializedWarp, WarpOrigin, WarpParams};
use crate::util::Result;
use async_trait::async_trait;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{Future, FutureExt, TryFuture, TryFutureExt};
use geoengine_datatypes::primitives::{BandSelection, CacheHint, Coordinate2D};
use geoengine_datatypes::primitives::{RasterQueryRectangle, SpatialResolution, TimeInterval};
use geoengine_datatypes::raster::{
    ChangeGridBounds, GeoTransform, GridBoundingBox2D, GridBoundingBoxExt, GridContains, GridIdx2D,
    GridIndexAccess, GridOrEmpty, PIXEL_EDGE_TOLERANCE, Pixel, RasterTile2D, TileInformation,
    UpdateIndexedElementsParallel,
};
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use snafu::{Snafu, ensure};
use std::marker::PhantomData;
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub struct DownsamplingParams {
    pub sampling_method: DownsamplingMethod,
    pub output_resolution: DownsamplingResolution,
    pub output_origin_reference: Option<Coordinate2D>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub struct Fraction {
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum DownsamplingResolution {
    Resolution(SpatialResolution),
    Fraction(Fraction),
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub enum DownsamplingMethod {
    NearestNeighbor,
    // Mean,
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), context(suffix(false)), module(error))]
pub enum DownsamplingError {
    #[snafu(display("The fraction used to downsample must be >= 1, was {f}."))]
    FractionMustBeOneOrLarger { f: f64 },
    #[snafu(display("The output resolution must be higher than the input resolution."))]
    OutputMustBeLowerResolutionThanInput {
        input: SpatialResolution,
        output: SpatialResolution,
    },
}

pub type Downsampling = Operator<DownsamplingParams, SingleRasterSource>;

impl OperatorName for Downsampling {
    const TYPE_NAME: &'static str = "Downsampling";
}

#[async_trait]
impl RasterOperator for Downsampling {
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
        let raster_source = initialized_source.raster;

        let out_grid = downsampled_spatial_grid(
            *raster_source.result_descriptor().spatial_grid_descriptor(),
            &self.params,
        )?;

        // `Warp` with nearest neighbour does the same, onto the grid computed above
        let DownsamplingMethod::NearestNeighbor = self.params.sampling_method;
        let warp_params = WarpParams {
            target_spatial_reference: None,
            output_resolution: Some(out_grid.spatial_resolution()),
            output_origin_reference: self.params.output_origin_reference,
            ..WarpParams::default()
        };

        InitializedWarp::with_output_grid(
            WarpOrigin {
                name,
                path,
                operator_name: Downsampling::TYPE_NAME,
                always_reproject: false,
            },
            raster_source,
            warp_params,
            out_grid,
            context,
        )
        .map(InitializedRasterOperator::boxed)
    }

    span_fn!(Downsampling);
}

/// The grid that `Downsampling` with `params` puts a raster with the grid `in_spatial_grid` on.
///
/// # Errors
/// If the output would be finer than the input in an axis, or a fraction is smaller than one.
pub fn downsampled_spatial_grid(
    in_spatial_grid: SpatialGridDescriptor,
    params: &DownsamplingParams,
) -> Result<SpatialGridDescriptor> {
    let output_resolution = match params.output_resolution {
        DownsamplingResolution::Resolution(res) => {
            ensure!(
                res.x().abs() >= in_spatial_grid.spatial_resolution().x().abs(),
                error::OutputMustBeLowerResolutionThanInput {
                    input: in_spatial_grid.spatial_resolution(),
                    output: res
                }
            );
            ensure!(
                res.y().abs() >= in_spatial_grid.spatial_resolution().y().abs(), // TODO: allow neg y size in SpatialResolution
                error::OutputMustBeLowerResolutionThanInput {
                    input: in_spatial_grid.spatial_resolution(),
                    output: res
                }
            );
            res
        }

        DownsamplingResolution::Fraction(fraction) => {
            ensure!(
                fraction.x >= 1.0,
                error::FractionMustBeOneOrLarger { f: fraction.x }
            );
            ensure!(
                fraction.y >= 1.0,
                error::FractionMustBeOneOrLarger { f: fraction.y }
            );

            SpatialResolution::new_unchecked(
                in_spatial_grid.spatial_resolution().x().get() * fraction.x,
                in_spatial_grid.spatial_resolution().y().get() * fraction.y, // TODO: allow negative size
            )
        }
    };

    Ok(if let Some(oc) = params.output_origin_reference {
        in_spatial_grid
            .with_moved_origin_to_nearest_grid_edge(oc)
            .replace_origin(oc)
            .with_changed_resolution(output_resolution)
    } else {
        in_spatial_grid.with_changed_resolution(output_resolution)
    })
}

pub struct DownsampleProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Copy,
{
    source: Q,
    out_result_descriptor: RasterResultDescriptor,
}

impl<Q, P> DownsampleProcessor<Q, P>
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
}

impl<Q, P> DownsampleProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
{
    /// How a tile of the output is computed from the source
    fn sub_query<'a>(
        &self,
    ) -> impl crate::adapters::SubQueryTileAggregator<'a, P> + 'static + use<'a, Q, P> {
        DownsampleSubQuery::<_, P> {
            grids: ResamplingGrids::new(
                self.source.result_descriptor().spatial_grid_descriptor(),
                self.result_descriptor().spatial_grid_descriptor(),
            ),
            fold_fn: fold_future,
            _phantom_pixel_type: PhantomData,
        }
    }
}

#[async_trait]
impl<Q, P> RasterQueryProcessor for DownsampleProcessor<Q, P>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
{
    type RasterType = P;

    async fn _time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        self.source.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<'a, Result<crate::engine::Footprint>>> {
        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.result_descriptor().spatial_grid_descriptor();
        // the same grid: the tiles are those of the source, as in `_query`
        if in_spatial_grid == out_spatial_grid {
            return self.source.footprint_query(query, detail, ctx).await;
        }
        let tiling_grid = out_spatial_grid.tiling_grid_definition();
        // an output pixel reads the input pixel under it and at most its neighbours
        let output_bounds = crate::adapters::source_box_mapping(
            [1, 1],
            in_spatial_grid
                .tiling_grid_definition()
                .tiling_geo_transform(),
            tiling_grid.tiling_geo_transform(),
            None,
        );
        crate::adapters::subquery_footprints(
            &self.source,
            self.result_descriptor(),
            query,
            tiling_grid.generate_data_tiling_strategy(),
            self.sub_query(),
            detail,
            ctx,
            output_bounds,
        )
        .await
    }
}

#[async_trait]
impl<Q, P> QueryProcessor for DownsampleProcessor<Q, P>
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
        // do not interpolate if the source resolution is already fine enough

        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.result_descriptor().spatial_grid_descriptor();

        // if the output resolution is the same as the input resolution, we can just forward the query // TODO: except the origin changes?
        if in_spatial_grid == out_spatial_grid {
            return self.source.query(query, ctx).await;
        }

        let tiling_grid_definition = out_spatial_grid.tiling_grid_definition();
        // This is the tiling strategy we want to fill
        let tiling_strategy: geoengine_datatypes::raster::TilingStrategy =
            tiling_grid_definition.generate_data_tiling_strategy();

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

/// The input and output tilings of a resampling as without tile origins, and the shifts of the
/// pixel indices into them (see
/// [`geoengine_datatypes::raster::TilingSpatialGridDefinition::without_tile_origin`]): positions
/// are computed on them, so the input pixels an output pixel reads do not depend on the tile origins.
#[derive(Debug, Clone, Copy)]
pub struct ResamplingGrids {
    pub input: GeoTransform,
    /// the pixel index in `input` minus the index in the input's tiling
    pub input_shift: GridIdx2D,
    pub output: GeoTransform,
    /// the pixel index in `output` minus the index in the output's tiling
    pub output_shift: GridIdx2D,
}

impl ResamplingGrids {
    pub fn new(input: &SpatialGridDescriptor, output: &SpatialGridDescriptor) -> Self {
        let (input, input_shift) = input.tiling_grid_definition().without_tile_origin();
        let (output, output_shift) = output.tiling_grid_definition().without_tile_origin();
        Self {
            input: input.tiling_geo_transform(),
            input_shift,
            output: output.tiling_geo_transform(),
            output_shift,
        }
    }

    /// The pixels of `input` under the pixels `output_bounds` of the output's tiling.
    pub fn input_bounds(&self, output_bounds: GridBoundingBox2D) -> GridBoundingBox2D {
        self.input.spatial_to_grid_bounds(
            &self
                .output
                .grid_to_spatial_bounds(&output_bounds.shift_by_offset(self.output_shift)),
        )
    }
}

#[derive(Debug, Clone)]
pub struct DownsampleSubQuery<F, T> {
    grids: ResamplingGrids,
    fold_fn: F,
    _phantom_pixel_type: PhantomData<T>,
}

impl<'a, T, FoldM, FoldF> SubQueryTileAggregator<'a, T> for DownsampleSubQuery<FoldM, T>
where
    T: Pixel,
    FoldM: Send + Sync + 'a + Clone + Fn(DownsampleAccu<T>, RasterTile2D<T>) -> FoldF,
    FoldF: Send + TryFuture<Ok = DownsampleAccu<T>, Error = crate::error::Error>,
{
    type FoldFuture = FoldF;

    type FoldMethod = FoldM;

    type TileAccu = DownsampleAccu<T>;
    type TileAccuFuture = BoxFuture<'a, Result<Self::TileAccu>>;

    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture {
        create_accu(self.grids, tile_info, &query_rect, pool.clone()).boxed()
    }

    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        let input_pixel_bounds = self
            .grids
            .input_bounds(tile_info.global_pixel_bounds())
            .shift_by_offset(-self.grids.input_shift);

        Ok(Some(RasterQueryRectangle::new(
            input_pixel_bounds,
            time,
            BandSelection::new_single(band_idx),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod {
        self.fold_fn.clone()
    }
}

#[derive(Clone, Debug)]
pub struct DownsampleAccu<T: Pixel> {
    pub output_tile_info: TileInformation,
    pub output_grid: GridOrEmpty<GridBoundingBox2D, T>,
    pub grids: ResamplingGrids,

    pub time: Option<TimeInterval>,
    pub cache_hint: CacheHint,
    pub pool: Arc<ThreadPool>,
}

impl<T: Pixel> DownsampleAccu<T> {
    pub fn new(
        output_tile_info: TileInformation,
        grids: ResamplingGrids,
        time: Option<TimeInterval>,
        cache_hint: CacheHint,
        pool: Arc<ThreadPool>,
    ) -> Self {
        DownsampleAccu {
            output_tile_info,
            output_grid: GridOrEmpty::new_empty_shape(output_tile_info.global_pixel_bounds()),
            grids,
            time,
            cache_hint,
            pool,
        }
    }
}

#[async_trait]
impl<T: Pixel> FoldTileAccu for DownsampleAccu<T> {
    type RasterType = T;

    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>> {
        // TODO: later do conversation of accu into tile here

        let output_tile = RasterTile2D::new_with_tile_info(
            self.time.expect("there is at least one input"),
            self.output_tile_info,
            0, // TODO: need band?
            self.output_grid.unbounded(),
            self.cache_hint,
        );

        Ok(output_tile)
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.pool
    }
}

impl<T: Pixel> FoldTileAccuMut for DownsampleAccu<T> {
    fn set_time(&mut self, time: TimeInterval) {
        self.time = Some(time);
    }

    fn set_cache_hint(&mut self, cache_hint: CacheHint) {
        self.cache_hint = cache_hint;
    }
}

pub fn create_accu<T: Pixel>(
    grids: ResamplingGrids,
    tile_info: TileInformation,
    _query_rect: &RasterQueryRectangle,
    pool: Arc<ThreadPool>,
) -> impl Future<Output = Result<DownsampleAccu<T>>> + use<T> {
    crate::util::spawn_blocking(move || {
        DownsampleAccu::new(
            tile_info,
            grids,
            None,
            CacheHint::max_duration(),
            pool.clone(),
        )
    })
    .map_err(From::from)
}

pub fn fold_future<T>(
    accu: DownsampleAccu<T>,
    tile: RasterTile2D<T>,
) -> impl Future<Output = Result<DownsampleAccu<T>>>
where
    T: Pixel,
{
    crate::util::spawn_blocking_with_thread_pool(accu.pool.clone(), || fold_impl(accu, tile)).then(
        |x| async move {
            match x {
                Ok(r) => Ok(r),
                Err(e) => Err(e.into()),
            }
        },
    )
}

pub fn fold_impl<T>(mut accu: DownsampleAccu<T>, tile: RasterTile2D<T>) -> DownsampleAccu<T>
where
    T: Pixel,
{
    let _span = tracing::debug_span!("downsample_fold").entered();

    // get the time now because it is not known when the accu was created
    accu.set_time(tile.time);
    accu.cache_hint.merge_with(&tile.cache_hint);

    // TODO: add a skip if both tiles are empty?
    if tile.is_empty() {
        // TODO: and ignore no-data.
        return accu;
    }

    // copy all input tiles into the accu to have all data for interpolation
    let mut accu_tile = accu.output_grid.into_materialized_masked_grid();
    let grids = accu.grids;
    let in_tile_grid = tile
        .into_inner_positioned_grid()
        .shift_by_offset(grids.input_shift);
    // a center on a source pixel edge, as at 2×, takes the pixel right of and below the edge,
    // whatever the float noise
    let edge_tolerance = Coordinate2D::new(
        grids.input.x_pixel_size().get() * PIXEL_EDGE_TOLERANCE,
        grids.input.y_pixel_size().get() * PIXEL_EDGE_TOLERANCE,
    );

    let map_fn = |grid_idx: GridIdx2D, current_value: Option<T>| -> Option<T> {
        let accu_pixel_coord = grids
            .output
            .grid_idx_to_pixel_center_coordinate_2d(grid_idx + grids.output_shift); // use center coordinate similar to ArcGIS
        let source_pixel_idx = grids
            .input
            .coordinate_to_grid_idx_2d(accu_pixel_coord + edge_tolerance);

        if in_tile_grid.contains(&source_pixel_idx) {
            in_tile_grid.get_at_grid_index_unchecked(source_pixel_idx)
        } else {
            current_value
        }
    };

    accu_tile.update_indexed_elements_parallel(map_fn);

    accu.output_grid = accu_tile.into();

    accu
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
    use geoengine_datatypes::primitives::TimeStep;
    use geoengine_datatypes::raster::{
        Grid, GridShape2D, RasterDataType, TileIdx, TileSize, TilingSpecification,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn nearest_neighbor_4() {
        // In this test, 2x2 tiles with 4x4 pixels are downsampled using nearest neighbor to one tile with 4x4 pixels. The resolution is now 1/2 of the original resolution.
        // The test uses the following input:
        //
        // _1, _2, _3, _4 | 21, 22, 23, 24
        // _5, _6, _7, _8 | 25, 26, 27, 28
        // _9, 10, 11, 12 | 29, 30, 31, 32
        // 13, 14, 15, 16 | 33, 34, 35, 36
        // ---------------+---------------
        // 41, 42, 43, 44 | 61, 62, 63, 64
        // 45, 46, 47, 48 | 65, 66, 67, 68
        // 49, 50, 51, 52 | 69, 70, 71, 72
        // 53, 54, 55, 56 | 73, 74, 75, 76
        //
        // The input is downsampled to:
        //
        // _6. _8, 26, 28
        // 14, 16, 33, 36
        // 46, 48, 66, 68
        // 54, 56, 74, 76
        //
        // The center of each pixel is mapped to a coordinate. Then, for this coordinate the nearest pixel center is selected.
        // In this case, we have the special case that the pixel center of the target pixel hits the edge between two original pixels.
        // The pixel which "owns" the edge is selected because pixels are defiend from the upper left edge.
        // E.g. _6 is selected for the first pixel since it owns the edge between _1, _2, _5_ and _6.

        let in_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);
        let out_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 2.0, -2.0);
        let tile_size = GridShape2D {
            shape_array: [4, 4],
        };

        let exe_ctx = MockExecutionContext::new_with_tiling_spec_and_thread_count(
            TilingSpecification::new(TileSize::new_unchecked(tile_size.y(), tile_size.x())),
            8,
        );

        let data: Vec<RasterTile2D<u8>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size,
                    vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size,
                    vec![
                        21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size,
                    vec![
                        41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(
                    tile_size,
                    vec![
                        61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76,
                    ],
                )
                .unwrap()
                .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_regular_with_epoch(
                Some(
                    TimeInterval::new(
                        data.first().unwrap().time.start(),
                        data.last().unwrap().time.end(),
                    )
                    .unwrap(),
                ),
                TimeStep::millis(5).unwrap(),
            ),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                in_geo_transform,
                GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                TileSize::new_unchecked(256, 256),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let mrs1 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data.clone(),
                result_descriptor: result_descriptor.clone(),
            },
        }
        .typed();

        let downsampler = Downsampling {
            params: DownsamplingParams {
                sampling_method: DownsamplingMethod::NearestNeighbor,
                output_origin_reference: None,
                output_resolution: DownsamplingResolution::Resolution(
                    SpatialResolution::new_unchecked(
                        out_geo_transform.x_pixel_size().get(),
                        out_geo_transform.y_pixel_size().get().abs(),
                    ),
                ),
            },
            sources: SingleRasterSource { raster: mrs1 },
        }
        .typed();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context(ChunkByteSize::test_default());

        let op = downsampler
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
        // _6. _8, 26, 28
        // 14, 16, 33, 36
        // 46, 48, 66, 68
        // 54, 56, 74, 76
        assert_eq!(
            grid.inner_grid.data,
            &[6, 8, 26, 28, 14, 16, 34, 36, 46, 48, 66, 68, 54, 56, 74, 76]
        );
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn nearest_neighbor_3() {
        // In this test, 3x3 tiles with 3x3 pixels are downsampled using nearest neighbor to one tile with 3x3 pixels. The resolution is now 1/3 of the original resolution.
        // The test uses the following input:
        //
        // _0, _1, _2 | 10, 11, 12 | 20, 21, 22
        // _3, _4, _5 | 13, 14, 15 | 23, 24, 25
        // _6, _7, _8 | 16, 17, 18 | 26, 27, 28
        // -----------+------------+-----------
        // 30, 31, 32 | 40, 41, 42 | 50, 51, 52
        // 33, 34, 35 | 43, 44, 45 | 53, 54, 55
        // 36, 37, 38 | 46, 47, 48 | 56, 57, 58
        // -----------+------------+-----------
        // 60, 61, 62 | 70, 71, 72 | 80, 81, 82
        // 63, 64, 65 | 73, 74, 75 | 83, 84, 85
        // 66, 67, 68 | 76, 77, 78 | 86, 87, 88
        //
        // The input is downsampled to:
        //
        // _4. 14, 24
        // 34, 44, 54
        // 64, 74, 84
        //
        // The center of each pixel is mapped to a coordinate. Then, for this coordinate the nearest pixel center is selected.
        // In this case, each pixel corresponds to the center of the corresponding tile.
        // E.g. _4 is selected for the first pixel since it is in the center of the tile.

        let in_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 1.0, -1.0);
        let out_geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0.0, 0.0), 3.0, -3.0);
        let tile_size = GridShape2D {
            shape_array: [3, 3],
        };

        let exe_ctx = MockExecutionContext::new_with_tiling_spec_and_thread_count(
            TilingSpecification::new(TileSize::new_unchecked(tile_size.y(), tile_size.x())),
            8,
        );

        let data: Vec<RasterTile2D<u8>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![0, 1, 2, 3, 4, 5, 6, 7, 8])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![10, 11, 12, 13, 14, 15, 16, 17, 18])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(0, 2),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![20, 21, 22, 23, 24, 25, 26, 27, 28])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![30, 31, 32, 33, 34, 35, 36, 37, 38])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![40, 41, 42, 43, 44, 45, 46, 47, 48])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(1, 2),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![50, 51, 52, 53, 54, 55, 56, 57, 58])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(2, 0),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![60, 61, 62, 63, 64, 65, 66, 67, 68])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(2, 1),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![70, 71, 72, 73, 74, 75, 76, 77, 78])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(2, 2),
                band: 0,
                global_geo_transform: in_geo_transform,
                grid_array: Grid::new(tile_size, vec![80, 81, 82, 83, 84, 85, 86, 87, 88])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_regular_with_epoch(
                Some(
                    TimeInterval::new(
                        data.first().unwrap().time.start(),
                        data.last().unwrap().time.end(),
                    )
                    .unwrap(),
                ),
                TimeStep::millis(5).unwrap(),
            ),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                in_geo_transform,
                GridBoundingBox2D::new_min_max(0, 8, 0, 8).unwrap(),
                TileSize::new_unchecked(256, 256),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let mrs1 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data.clone(),
                result_descriptor: result_descriptor.clone(),
            },
        }
        .typed();

        let downsampler = Downsampling {
            params: DownsamplingParams {
                sampling_method: DownsamplingMethod::NearestNeighbor,
                output_origin_reference: None,
                output_resolution: DownsamplingResolution::Resolution(
                    SpatialResolution::new_unchecked(
                        out_geo_transform.x_pixel_size().get(),
                        out_geo_transform.y_pixel_size().get().abs(),
                    ),
                ),
            },
            sources: SingleRasterSource { raster: mrs1 },
        }
        .typed();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(0, 2, 0, 2).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context(ChunkByteSize::test_default());

        let op = downsampler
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
        // _4. 14, 24
        // 34, 44, 54
        // 64, 74, 84

        assert_eq!(grid.inner_grid.data, &[4, 14, 24, 34, 44, 54, 64, 74, 84]);
    }

    #[tokio::test]
    async fn it_has_footprints_where_its_tiles_read_data() {
        use crate::engine::footprint_test_util::{
            assert_footprints_follow_the_data, one_of_four_tiles_source,
        };

        assert_footprints_follow_the_data(
            Downsampling {
                params: DownsamplingParams {
                    sampling_method: DownsamplingMethod::NearestNeighbor,
                    output_resolution: DownsamplingResolution::Resolution(
                        SpatialResolution::new_unchecked(2., 2.),
                    ),
                    output_origin_reference: None,
                },
                sources: one_of_four_tiles_source().into(),
            }
            .typed(),
        )
        .await;
    }

    /// A coarse pixel center on a source pixel edge, as at 2×, takes the pixel right of and below
    /// the edge, also where float noise puts it a hair left of it: the center of column -2 of 0.2°
    /// pixels, -0.3°, is -3.0000000000000004 columns of 0.1°.
    #[test]
    fn it_takes_the_pixel_right_of_and_below_an_edge() {
        let grids = ResamplingGrids {
            input: GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 0.1, -0.1),
            input_shift: GridIdx2D::new([0, 0]),
            output: GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 0.2, -0.2),
            output_shift: GridIdx2D::new([0, 0]),
        };
        // rows 0..=3, columns -4..=-1, with the values 10 * row + column + 4
        let input = RasterTile2D::new_with_tile_info(
            TimeInterval::new_unchecked(0, 5),
            TileInformation {
                tile_position: TileIdx::new_y_x(0, -1),
                tile_size: TileSize::new_unchecked(4, 4),
                global_geo_transform: grids.input,
            },
            0,
            Grid::new(
                [4, 4].into(),
                (0..4u8)
                    .flat_map(|y| (0..4).map(move |x| 10 * y + x))
                    .collect(),
            )
            .unwrap()
            .into(),
            CacheHint::no_cache(),
        );
        // rows 0..=1, columns -2..=-1
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().build().unwrap());
        let accu = DownsampleAccu::new(
            TileInformation {
                tile_position: TileIdx::new_y_x(0, -1),
                tile_size: TileSize::new_unchecked(2, 2),
                global_geo_transform: grids.output,
            },
            grids,
            None,
            CacheHint::max_duration(),
            pool.clone(),
        );

        let output = pool
            .install(|| fold_impl(accu, input))
            .output_grid
            .into_materialized_masked_grid();

        // the input pixels (1, -3), (1, -1), (3, -3) and (3, -1)
        assert_eq!(output.inner_grid.data, [11, 13, 31, 33]);
    }

    /// Where the tiles are cut never changes the pixels: the NDVI downsampled with its tiles
    /// starting at any of `TEST_TILE_ORIGINS` is the NDVI downsampled, at 2×, 3× and 2.5×.
    #[tokio::test]
    async fn it_downsamples_alike_for_every_tile_origin() {
        let mut differing = vec![];
        for fraction in [2., 3., 2.5] {
            let counts = crate::processing::retile::differing_pixels_per_tile_origin(|raster| {
                Downsampling {
                    params: DownsamplingParams {
                        sampling_method: DownsamplingMethod::NearestNeighbor,
                        output_resolution: DownsamplingResolution::Fraction(Fraction {
                            x: fraction,
                            y: fraction,
                        }),
                        output_origin_reference: None,
                    },
                    sources: SingleRasterSource { raster },
                }
                .typed()
            })
            .await;
            differing.push((fraction, counts));
        }
        assert!(
            differing
                .iter()
                .all(|(_, counts)| counts.iter().all(|&count| count == 0)),
            "{differing:?}"
        );
    }
}
