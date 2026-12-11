use std::marker::PhantomData;
use std::sync::Arc;

use crate::adapters::{
    FoldTileAccu, FoldTileAccuMut, RasterSubQueryAdapter, SubQueryTileAggregator,
};
use crate::engine::SpatialGridDescriptor;
use crate::engine::{
    CanonicOperatorName, ExecutionContext, InitializedRasterOperator, InitializedSources, Operator,
    OperatorName, ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterOperator,
    RasterQueryProcessor, RasterResultDescriptor, SingleRasterSource, TypedRasterOperator,
    TypedRasterQueryProcessor,
};
use crate::optimization::{OptimizableOperator, OptimizationError};
use crate::processing::{
    Downsampling, DownsamplingMethod, DownsamplingParams, DownsamplingResolution, Fraction,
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
    Bilinear, ChangeGridBounds, GeoTransform, GridBlit, GridBoundingBox2D, GridOrEmpty,
    InterpolationAlgorithm, NearestNeighbor, Pixel, RasterTile2D, TileInformation,
};
use geoengine_datatypes::util::PositiveFiniteF64;
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use snafu::{Snafu, ensure};

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct InterpolationParams {
    pub interpolation: InterpolationMethod,
    pub output_resolution: InterpolationResolution,
    pub output_origin_reference: Option<Coordinate2D>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum InterpolationResolution {
    Resolution(SpatialResolution),
    Fraction(Fraction),
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub enum InterpolationMethod {
    NearestNeighbor,
    BiLinear,
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), context(suffix(false)), module(error))]
pub enum InterpolationError {
    #[snafu(display("The fraction used to interpolate must be >= 1, was {f}."))]
    FractionMustBeOneOrLarger { f: f64 },
    #[snafu(display("The output resolution must be higher than the input resolution."))]
    OutputMustBeHigherResolutionThanInput {
        input: SpatialResolution,
        output: SpatialResolution,
    },
}

pub type Interpolation = Operator<InterpolationParams, SingleRasterSource>;

impl OperatorName for Interpolation {
    const TYPE_NAME: &'static str = "Interpolation";
}

#[async_trait]
impl RasterOperator for Interpolation {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let name = CanonicOperatorName::from(&self);

        let initialized_sources = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?;
        let raster_source = initialized_sources.raster;

        match self.params.interpolation {
            // `Warp` with nearest neighbour does the same, onto the grid of `Interpolation`
            InterpolationMethod::NearestNeighbor => {
                let out_grid = interpolated_spatial_grid(
                    *raster_source.result_descriptor().spatial_grid_descriptor(),
                    &self.params,
                )?;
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
                        operator_name: Interpolation::TYPE_NAME,
                        always_reproject: false,
                    },
                    raster_source,
                    warp_params,
                    out_grid,
                    context,
                )
                .map(InitializedRasterOperator::boxed)
            }
            InterpolationMethod::BiLinear => InitializedInterpolation::new_with_source_and_params(
                name,
                path,
                raster_source,
                &self.params,
            )
            .map(InitializedRasterOperator::boxed),
        }
    }

    span_fn!(Interpolation);
}

/// The grid that `Interpolation` with `params` puts a raster with the grid `in_spatial_grid` on.
///
/// # Errors
/// If the output would be coarser than the input in an axis, or a fraction is smaller than one.
pub fn interpolated_spatial_grid(
    in_spatial_grid: SpatialGridDescriptor,
    params: &InterpolationParams,
) -> Result<SpatialGridDescriptor> {
    let output_resolution = match params.output_resolution {
        InterpolationResolution::Resolution(res) => {
            ensure!(
                res.x().abs() <= in_spatial_grid.spatial_resolution().x().abs(),
                error::OutputMustBeHigherResolutionThanInput {
                    input: in_spatial_grid.spatial_resolution(),
                    output: res
                }
            );
            ensure!(
                res.y().abs() <= in_spatial_grid.spatial_resolution().y().abs(),
                error::OutputMustBeHigherResolutionThanInput {
                    input: in_spatial_grid.spatial_resolution(),
                    output: res
                }
            );
            res
        }

        InterpolationResolution::Fraction(fraction) => {
            ensure!(
                fraction.x >= 1.0,
                error::FractionMustBeOneOrLarger { f: fraction.x }
            );
            ensure!(
                fraction.y >= 1.0,
                error::FractionMustBeOneOrLarger { f: fraction.y }
            );

            SpatialResolution::new_unchecked(
                in_spatial_grid.spatial_resolution().x().get() / fraction.x,
                in_spatial_grid.spatial_resolution().y().get() / fraction.y,
            )
        }
    };

    Ok(if let Some(oc) = params.output_origin_reference {
        in_spatial_grid
            .with_changed_resolution(output_resolution)
            .with_moved_origin_to_nearest_grid_edge(oc)
            .replace_origin(oc)
    } else {
        in_spatial_grid.with_changed_resolution(output_resolution)
    })
}

/// An `Interpolation` with `BiLinear`; with `NearestNeighbor`, it initializes to an
/// [`InitializedWarp`].
pub struct InitializedInterpolation<O: InitializedRasterOperator> {
    name: CanonicOperatorName,
    output_result_descriptor: RasterResultDescriptor,
    raster_source: O,
    path: ProcessingGraphOperatorPath,
    interpolation_method: InterpolationMethod,
}

impl<O: InitializedRasterOperator> InitializedInterpolation<O> {
    pub fn new_with_source_and_params(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        raster_source: O,
        params: &InterpolationParams,
    ) -> Result<Self> {
        let in_descriptor = raster_source.result_descriptor();
        in_descriptor.ensure_no_tile_overlap(Interpolation::TYPE_NAME)?;
        let out_spatial_grid =
            interpolated_spatial_grid(*in_descriptor.spatial_grid_descriptor(), params)?;

        let out_descriptor = RasterResultDescriptor {
            spatial_reference: in_descriptor.spatial_reference,
            data_type: in_descriptor.data_type,
            time: in_descriptor.time,
            spatial_grid: out_spatial_grid,
            bands: in_descriptor.bands.clone(),
        };

        let initialized_operator = InitializedInterpolation {
            name,
            path,
            output_result_descriptor: out_descriptor,
            raster_source,
            interpolation_method: params.interpolation,
        };

        Ok(initialized_operator)
    }
}

impl<O: InitializedRasterOperator> InitializedRasterOperator for InitializedInterpolation<O> {
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source_processor = self.raster_source.query_processor()?;

        let res = call_on_generic_raster_processor!(
            source_processor, p => match self.interpolation_method  {
                InterpolationMethod::NearestNeighbor => InterploationProcessor::<_,_, NearestNeighbor>::new(
                        p,
                        self.output_result_descriptor.clone(),
                    ).boxed()
                    .into(),
                InterpolationMethod::BiLinear =>InterploationProcessor::<_,_, Bilinear>::new(
                        p,
                        self.output_result_descriptor.clone(),
                    ).boxed()
                    .into(),
            }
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
        Interpolation::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.ensure_resolution_is_compatible_for_optimization(target_resolution)?;

        let out_descriptor = self.result_descriptor();
        let in_descriptor = self.raster_source.result_descriptor();

        let input_resolution = in_descriptor.spatial_grid.spatial_resolution();

        let new_origin = if in_descriptor.spatial_grid.geo_transform().origin_coordinate
            == out_descriptor
                .spatial_grid
                .geo_transform()
                .origin_coordinate
        {
            None
        } else {
            Some(
                out_descriptor
                    .spatial_grid
                    .geo_transform()
                    .origin_coordinate,
            )
        };

        if input_resolution == target_resolution {
            // special case where interpolation becomes redundant, unless it also regrids

            // TODO: source does not need to be optimized, but we need it as an `RasterOperator` and not `InitializedRasterOperator`
            let optimzed_source = self.raster_source.optimize(target_resolution)?;

            if new_origin.is_some() {
                return Ok(Interpolation {
                    params: InterpolationParams {
                        interpolation: self.interpolation_method,
                        output_resolution: InterpolationResolution::Resolution(target_resolution),
                        output_origin_reference: new_origin,
                    },
                    sources: SingleRasterSource {
                        raster: optimzed_source,
                    },
                }
                .typed());
            }
            return Ok(optimzed_source);
        }

        // snap the input resolution to an overview level
        let mut snapped_input_resolution = input_resolution;

        // stops if the resolution would overflow
        while let Some(next_resolution) =
            snapped_input_resolution.checked_mul(PositiveFiniteF64::TWO)
            && next_resolution < target_resolution
        {
            snapped_input_resolution = next_resolution;
        }

        let optimzed_source = self.raster_source.optimize(snapped_input_resolution)?;

        if snapped_input_resolution < target_resolution {
            // result must be coarser than the source, so we need to convert to Downsampling
            return Ok(Downsampling {
                params: DownsamplingParams {
                    sampling_method: DownsamplingMethod::NearestNeighbor,
                    output_resolution: DownsamplingResolution::Resolution(target_resolution),
                    output_origin_reference: new_origin,
                },
                sources: SingleRasterSource {
                    raster: optimzed_source,
                },
            }
            .typed());
        }

        // target resolution is still finer than what the source produces
        debug_assert!(snapped_input_resolution > target_resolution);

        Ok(Interpolation {
            params: InterpolationParams {
                interpolation: self.interpolation_method,
                output_resolution: InterpolationResolution::Resolution(target_resolution),
                output_origin_reference: new_origin,
            },
            sources: SingleRasterSource {
                raster: optimzed_source,
            },
        }
        .typed())
    }
}

pub struct InterploationProcessor<Q, P, I>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
    I: InterpolationAlgorithm<GridBoundingBox2D, P>,
{
    source: Q,
    out_result_descriptor: RasterResultDescriptor,
    interpolation: PhantomData<I>,
}

impl<Q, P, I> InterploationProcessor<Q, P, I>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
    I: InterpolationAlgorithm<GridBoundingBox2D, P>,
{
    pub fn new(source: Q, out_result_descriptor: RasterResultDescriptor) -> Self {
        Self {
            source,
            out_result_descriptor,
            interpolation: PhantomData,
        }
    }
}

#[async_trait]
impl<Q, P, I> QueryProcessor for InterploationProcessor<Q, P, I>
where
    Q: RasterQueryProcessor<RasterType = P> + Send + Sync,
    P: Pixel,
    I: InterpolationAlgorithm<GridBoundingBox2D, P>,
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
            tiling_grid_definition.tiling_strategy();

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

impl<Q, P, I> InterploationProcessor<Q, P, I>
where
    P: Pixel,
    Q: RasterQueryProcessor<RasterType = P> + Send + Sync,
    I: InterpolationAlgorithm<GridBoundingBox2D, P>,
{
    /// How a tile of the output is computed from the source
    fn sub_query<'a>(
        &self,
    ) -> impl crate::adapters::SubQueryTileAggregator<'a, P> + 'static + use<'a, Q, P, I> {
        let in_spatial_grid = self.source.result_descriptor().spatial_grid_descriptor();
        let out_spatial_grid = self.result_descriptor().spatial_grid_descriptor();
        InterpolationSubQuery::<_, P, I> {
            input_geo_transform: in_spatial_grid.tiling_grid_definition().geo_transform,
            output_geo_transform: out_spatial_grid.tiling_grid_definition().geo_transform,
            fold_fn: fold_future,
            phantom: PhantomData,
            _phantom_pixel_type: PhantomData,
        }
    }
}

#[async_trait]
impl<Q, P, I> RasterQueryProcessor for InterploationProcessor<Q, P, I>
where
    P: Pixel,
    Q: RasterQueryProcessor<RasterType = P> + Send + Sync,
    I: InterpolationAlgorithm<GridBoundingBox2D, P>,
{
    type RasterType = P;

    async fn _time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>>
    {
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
            in_spatial_grid.tiling_grid_definition().geo_transform,
            tiling_grid.geo_transform,
            None,
        );
        crate::adapters::subquery_footprints(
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

#[derive(Debug, Clone)]
pub struct InterpolationSubQuery<F, T, I> {
    input_geo_transform: GeoTransform,
    output_geo_transform: GeoTransform, // TODO remove because in adapter?
    fold_fn: F,
    phantom: PhantomData<I>,
    _phantom_pixel_type: PhantomData<T>,
}

impl<'a, T, FoldM, FoldF, I> SubQueryTileAggregator<'a, T> for InterpolationSubQuery<FoldM, T, I>
where
    T: Pixel,
    FoldM: Send + Sync + 'a + Clone + Fn(InterpolationAccu<T, I>, RasterTile2D<T>) -> FoldF,
    FoldF: Send + TryFuture<Ok = InterpolationAccu<T, I>, Error = crate::error::Error>,
    I: InterpolationAlgorithm<GridBoundingBox2D, T>,
{
    type FoldFuture = FoldF;

    type FoldMethod = FoldM;

    type TileAccu = InterpolationAccu<T, I>;
    type TileAccuFuture = BoxFuture<'a, Result<Self::TileAccu>>;

    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture {
        create_accu(
            self.input_geo_transform,
            self.output_geo_transform,
            tile_info,
            &query_rect,
            pool.clone(),
        )
        .boxed()
    }

    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        // enlarge the spatial bounds in order to have the neighbor pixels for the interpolation

        let tile_pixel_bounds = tile_info.core_pixel_bounds();
        let tile_spatial_bounds = self
            .output_geo_transform
            .grid_to_spatial_bounds(&tile_pixel_bounds);
        let input_pixel_bounds = self
            .input_geo_transform
            .spatial_to_grid_bounds(&tile_spatial_bounds);
        let enlarged_input_pixel_bounds = GridBoundingBox2D::new(
            [
                input_pixel_bounds.y_min() - 1,
                input_pixel_bounds.x_min() - 1,
            ],
            [
                input_pixel_bounds.y_max() + 1,
                input_pixel_bounds.x_max() + 1,
            ],
        )
        .expect("max bounds must be larger then min bounds already");

        Ok(Some(RasterQueryRectangle::new(
            enlarged_input_pixel_bounds,
            time,
            BandSelection::new_single(band_idx),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod {
        self.fold_fn.clone()
    }
}

#[derive(Clone, Debug)]
pub struct InterpolationAccu<T: Pixel, I: InterpolationAlgorithm<GridBoundingBox2D, T>> {
    pub output_info: TileInformation,
    pub input_tile: GridOrEmpty<GridBoundingBox2D, T>,
    pub input_geo_transform: GeoTransform,
    pub time: TimeInterval,
    pub cache_hint: CacheHint,
    pub pool: Arc<ThreadPool>,
    phantom: PhantomData<I>,
}

impl<T: Pixel, I: InterpolationAlgorithm<GridBoundingBox2D, T>> InterpolationAccu<T, I> {
    pub fn new(
        input_tile: GridOrEmpty<GridBoundingBox2D, T>,
        input_geo_transform: GeoTransform,
        time: TimeInterval,
        cache_hint: CacheHint,
        output_info: TileInformation,
        pool: Arc<ThreadPool>,
    ) -> Self {
        InterpolationAccu {
            input_tile,
            input_geo_transform,
            time,
            cache_hint,
            output_info,
            pool,
            phantom: Default::default(),
        }
    }
}

#[async_trait]
impl<T: Pixel, I: InterpolationAlgorithm<GridBoundingBox2D, T>> FoldTileAccu
    for InterpolationAccu<T, I>
{
    type RasterType = T;

    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>> {
        // now that we collected all the input tile pixels we perform the actual interpolation

        let output_tile = crate::util::spawn_blocking_with_thread_pool(self.pool, move || {
            let _span = tracing::debug_span!("interpolate").entered();
            I::interpolate(
                self.input_geo_transform,
                &self.input_tile,
                self.output_info.global_geo_transform,
                self.output_info.core_pixel_bounds(),
            )
        })
        .await??;

        let output_tile = RasterTile2D::new_with_tile_info(
            self.time,
            self.output_info,
            0,
            output_tile.unbounded(),
            self.cache_hint,
        );

        Ok(output_tile)
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.pool
    }
}

impl<T: Pixel, I: InterpolationAlgorithm<GridBoundingBox2D, T>> FoldTileAccuMut
    for InterpolationAccu<T, I>
{
    fn set_time(&mut self, time: TimeInterval) {
        self.time = time;
    }

    fn set_cache_hint(&mut self, cache_hint: CacheHint) {
        self.cache_hint = cache_hint;
    }
}

pub fn create_accu<T: Pixel, I: InterpolationAlgorithm<GridBoundingBox2D, T>>(
    input_geo_transform: GeoTransform,
    output_geo_transform: GeoTransform,
    tile_info: TileInformation,
    query_rect: &RasterQueryRectangle,
    pool: Arc<ThreadPool>,
) -> impl Future<Output = Result<InterpolationAccu<T, I>>> + use<T, I> {
    let query_rect = query_rect.clone();

    // create an accumulator as a single tile that fits all the input tiles
    let time_interval = query_rect.time_interval();

    crate::util::spawn_blocking(move || {
        let tile_pixel_bounds = tile_info.core_pixel_bounds();
        let tile_spatial_bounds = output_geo_transform.grid_to_spatial_bounds(&tile_pixel_bounds);
        let input_pixel_bounds = input_geo_transform.spatial_to_grid_bounds(&tile_spatial_bounds);
        let enlarged_input_pixel_bounds = GridBoundingBox2D::new(
            [
                input_pixel_bounds.y_min() - 1,
                input_pixel_bounds.x_min() - 1,
            ],
            [
                input_pixel_bounds.y_max() + 1,
                input_pixel_bounds.x_max() + 1,
            ],
        )
        .expect("max bounds must be larger then min bounds already");

        // create a non-aligned (w.r.t. the tiling specification) grid by setting the origin to the top-left of the tile and the tile-index to [0, 0]
        let grid = GridOrEmpty::new_empty_shape(enlarged_input_pixel_bounds);

        InterpolationAccu::new(
            grid,
            input_geo_transform,
            time_interval,
            CacheHint::max_duration(),
            tile_info,
            pool,
        )
    })
    .map_err(From::from)
}

pub fn fold_future<T, I>(
    accu: InterpolationAccu<T, I>,
    tile: RasterTile2D<T>,
) -> impl Future<Output = Result<InterpolationAccu<T, I>>>
where
    T: Pixel,
    I: InterpolationAlgorithm<GridBoundingBox2D, T>,
{
    crate::util::spawn_blocking(|| fold_impl(accu, tile)).then(|x| async move {
        match x {
            Ok(r) => Ok(r),
            Err(e) => Err(e.into()),
        }
    })
}

pub fn fold_impl<T, I>(
    mut accu: InterpolationAccu<T, I>,
    tile: RasterTile2D<T>,
) -> InterpolationAccu<T, I>
where
    T: Pixel,
    I: InterpolationAlgorithm<GridBoundingBox2D, T>,
{
    // get the time now because it is not known when the accu was created
    accu.set_time(tile.time);
    accu.cache_hint.merge_with(&tile.cache_hint);

    // TODO: add a skip if both tiles are empty?

    let _span = tracing::debug_span!("interpolation_fold").entered();

    // copy all input tiles into the accu to have all data for interpolation
    let in_tile = &tile.into_inner_positioned_grid();

    accu.input_tile.grid_blit_from(in_tile);

    accu
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use geoengine_datatypes::raster::{TileIdx, TileOverlap, TileSize};
    use geoengine_datatypes::{
        primitives::{
            Coordinate2D, RasterQueryRectangle, SpatialResolution, TimeInterval, TimeStep,
        },
        raster::{
            Grid2D, GridOrEmpty, GridShape2D, RasterDataType, RasterTile2D, RenameBands,
            TileInformation, TilingSpecification,
        },
        spatial_reference::SpatialReference,
        util::test::TestDefault,
    };

    use crate::{
        engine::{
            MockExecutionContext, MultipleRasterSources, RasterBandDescriptors, RasterOperator,
            RasterResultDescriptor, SpatialGridDescriptor, TimeDescriptor,
        },
        mock::{MockRasterSource, MockRasterSourceParams},
        processing::{RasterStacker, RasterStackerParams},
    };

    #[tokio::test]
    async fn nearest_neighbor_operator() -> Result<()> {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(2, 2),
        ));

        // test raster:
        // [0, 10)
        // || 1 | 2 || 3 | 4 ||
        // || 5 | 6 || 7 | 8 ||
        //
        // [10, 20)
        // || 8 | 7 || 6 | 5 ||
        // || 4 | 3 || 2 | 1 ||

        // exptected raster:
        // [0, 10)
        // ||1 | 1 || 2 | 2 ||
        // ||1 | 1 || 2 | 2 ||
        // ||5 | 5 || 6 | 6 ||
        // ||5 | 5 || 6 | 6 ||

        let raster = make_raster(CacheHint::max_duration());

        let operator = Interpolation {
            params: InterpolationParams {
                interpolation: InterpolationMethod::NearestNeighbor,
                output_resolution: InterpolationResolution::Resolution(
                    SpatialResolution::zero_point_five(),
                ),
                output_origin_reference: None,
            },
            sources: SingleRasterSource { raster },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await?;

        let processor = operator.query_processor()?.get_i8().unwrap();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-4, 0], [-1, 7]).unwrap(),
            TimeInterval::new_unchecked(0, 20),
            BandSelection::first(),
        );
        let query_ctx = exe_ctx.mock_query_context(TestDefault::test_default());

        let result_stream = processor.query(query_rect, &query_ctx).await?;

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;
        let result = result.into_iter().collect::<Result<Vec<_>>>()?;

        let mut times: Vec<TimeInterval> = vec![TimeInterval::new_unchecked(0, 10); 8];
        times.append(&mut vec![TimeInterval::new_unchecked(10, 20); 8]);

        let data = vec![
            vec![1; 4],
            vec![2; 4],
            vec![3; 4],
            vec![4; 4],
            vec![5; 4],
            vec![6; 4],
            vec![7; 4],
            vec![8; 4],
            vec![8; 4],
            vec![7; 4],
            vec![6; 4],
            vec![5; 4],
            vec![4; 4],
            vec![3; 4],
            vec![2; 4],
            vec![1; 4],
        ];

        let valid = vec![
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
        ];

        for (i, tile) in result.into_iter().enumerate() {
            let tile = tile.into_materialized_tile();
            assert_eq!(tile.time, times[i]);
            assert_eq!(tile.grid_array.validity_mask.data, valid[i]);
            assert_eq!(tile.grid_array.inner_grid.data, data[i]);
        }

        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    fn make_raster(cache_hint: CacheHint) -> TypedRasterOperator {
        // test raster:
        // [0, 10)
        // || 1 | 2 || 3 | 4 ||
        // || 5 | 6 || 7 | 8 ||
        //
        // [10, 20)
        // || 8 | 7 || 6 | 5 ||
        // || 4 | 3 || 2 | 1 ||
        let raster_tiles = vec![
            // we need to add no-data tiles explicit to force the cahe_hint from the mock source!
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::<i8>::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::from(Grid2D::new([2, 2].into(), vec![1, 2, 5, 6]).unwrap()),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::from(Grid2D::new([2, 2].into(), vec![3, 4, 7, 8]).unwrap()),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(0, 10),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-2, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::from(Grid2D::new([2, 2].into(), vec![8, 7, 4, 3]).unwrap()),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::from(Grid2D::new([2, 2].into(), vec![6, 5, 2, 1]).unwrap()),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(-1, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, -1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 0),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 1),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
            RasterTile2D::new_with_tile_info(
                TimeInterval::new_unchecked(10, 20),
                TileInformation {
                    overlap: TileOverlap::zero(),
                    tile_position: TileIdx::new_y_x(0, 2),
                    tile_size: TileSize::new_unchecked(2, 2),
                    global_geo_transform: TestDefault::test_default(),
                },
                0,
                GridOrEmpty::new_empty_shape(GridShape2D::new([2, 2])),
                cache_hint,
            ),
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::I8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_regular_with_epoch(
                Some(
                    TimeInterval::new(
                        raster_tiles.first().unwrap().time.start(),
                        raster_tiles.last().unwrap().time.end(),
                    )
                    .unwrap(),
                ),
                TimeStep::millis(10).unwrap(),
            ),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1.0, -1.0),
                GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                TileSize::new_unchecked(256, 256),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        MockRasterSource {
            params: MockRasterSourceParams {
                data: raster_tiles,
                result_descriptor,
            },
        }
        .typed()
    }

    #[tokio::test]
    async fn it_attaches_cache_hint() -> Result<()> {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(2, 2),
        ));

        let cache_hint = CacheHint::seconds(1234);
        let raster = make_raster(cache_hint);

        let operator = Interpolation {
            params: InterpolationParams {
                interpolation: InterpolationMethod::NearestNeighbor,
                output_resolution: InterpolationResolution::Resolution(
                    SpatialResolution::zero_point_five(),
                ),
                output_origin_reference: None,
            },
            sources: SingleRasterSource { raster },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await?;

        let processor = operator.query_processor()?.get_i8().unwrap();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
            TimeInterval::new_unchecked(0, 20),
            BandSelection::first(),
        );
        let query_ctx = exe_ctx.mock_query_context_test_default();

        let result_stream = processor.query(query_rect, &query_ctx).await?;

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;
        let result = result.into_iter().collect::<Result<Vec<_>>>()?;

        for tile in result {
            // dbg!(tile.time, tile.grid_array);
            assert_eq!(tile.cache_hint.expires(), cache_hint.expires());
        }

        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_interpolates_multiple_bands() -> Result<()> {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(2, 2),
        ));
        let operator = Interpolation {
            params: InterpolationParams {
                interpolation: InterpolationMethod::NearestNeighbor,
                output_resolution: InterpolationResolution::Resolution(
                    SpatialResolution::zero_point_five(),
                ),
                output_origin_reference: None,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        output_origin: None,
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![
                            make_raster(CacheHint::max_duration()),
                            make_raster(CacheHint::max_duration()),
                        ],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await?;

        let processor = operator.query_processor()?.get_i8().unwrap();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-4, 0], [-1, 7]).unwrap(),
            TimeInterval::new_unchecked(0, 20),
            [0, 1].try_into().unwrap(),
        );
        let query_ctx = exe_ctx.mock_query_context(TestDefault::test_default());

        let result_stream = processor.query(query_rect, &query_ctx).await?;

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;
        let result = result.into_iter().collect::<Result<Vec<_>>>()?;

        let mut times: Vec<TimeInterval> = vec![TimeInterval::new_unchecked(0, 10); 8];
        times.append(&mut vec![TimeInterval::new_unchecked(10, 20); 8]);

        let times = times
            .clone()
            .into_iter()
            .zip(times)
            .flat_map(|(a, b)| vec![a, b])
            .collect::<Vec<_>>();

        let data = vec![
            vec![1; 4],
            vec![2; 4],
            vec![3; 4],
            vec![4; 4],
            vec![5; 4],
            vec![6; 4],
            vec![7; 4],
            vec![8; 4],
            vec![8; 4],
            vec![7; 4],
            vec![6; 4],
            vec![5; 4],
            vec![4; 4],
            vec![3; 4],
            vec![2; 4],
            vec![1; 4],
        ];

        let valid = vec![
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
            vec![true; 4],
        ];

        let data = data
            .clone()
            .into_iter()
            .zip(data)
            .flat_map(|(a, b)| vec![a, b])
            .collect::<Vec<_>>();

        let valid = valid
            .clone()
            .into_iter()
            .zip(valid)
            .flat_map(|(a, b)| vec![a, b])
            .collect::<Vec<_>>();

        for (i, tile) in result.into_iter().enumerate() {
            let tile = tile.into_materialized_tile();
            assert_eq!(tile.time, times[i]);
            assert_eq!(tile.grid_array.inner_grid.data, data[i]);
            assert_eq!(tile.grid_array.validity_mask.data, valid[i]);
        }

        Ok(())
    }

    #[tokio::test]
    async fn it_has_footprints_where_its_tiles_read_data() {
        use crate::engine::footprint_test_util::{
            assert_footprints_follow_the_data, one_of_four_tiles_source,
        };

        for interpolation in [
            InterpolationMethod::NearestNeighbor,
            InterpolationMethod::BiLinear,
        ] {
            assert_footprints_follow_the_data(
                Interpolation {
                    params: InterpolationParams {
                        interpolation,
                        output_resolution: InterpolationResolution::Resolution(
                            SpatialResolution::new_unchecked(0.5, 0.5),
                        ),
                        output_origin_reference: None,
                    },
                    sources: one_of_four_tiles_source().into(),
                }
                .typed(),
            )
            .await;
        }
    }
}
