use crate::{
    adapters::{FoldTileAccu, SubQueryTileAggregator},
    util::{
        Result,
        pixel_aggregation::{PixelAggregator, finish_states, values_to_grid},
        spawn_blocking_with_thread_pool,
    },
};
use async_trait::async_trait;
use futures::TryFuture;
use geoengine_datatypes::{
    primitives::{CacheHint, RasterQueryRectangle, TimeInterval},
    raster::{
        GeoTransform, GridIndexAccess, GridOrEmpty, GridOrEmpty2D, GridShape2D, GridShapeAccess,
        GridSize, MaskedGrid2D, Pixel, RasterTile2D, TileIdx, TileInformation,
    },
};
use rayon::{
    ThreadPool,
    iter::{IndexedParallelIterator, IntoParallelRefMutIterator, ParallelIterator},
};
use std::{marker::PhantomData, sync::Arc};

/// The pixel states of one tile with the aggregator that updates them.
///
/// A trait object, so that the accumulator, the fold and the subquery stream are compiled once per pixel type;
/// only the pixel loops are compiled per aggregator. It is called once per tile, never per pixel.
pub trait TileStates<P: Pixel>: Send + Sync {
    /// Adds the pixels of a tile to the states, allocating them on the first call.
    /// It must be called on the thread pool, since it updates the pixels in parallel.
    fn add(&mut self, grid: &MaskedGrid2D<P>, number_of_pixels: usize);

    /// Whether `add` was called at least once.
    fn has_states(&self) -> bool;

    /// Whether adding no-data leaves every state unchanged.
    fn ignores_no_data(&self) -> bool;

    /// The output values of all pixels, computed in parallel on the current thread pool, or `None` before `add`.
    fn finish(&self) -> Option<Vec<Option<P>>>;

    fn clone_box(&self) -> Box<dyn TileStates<P>>;
}

struct AggregatorStates<P: Pixel, A: PixelAggregator<P>> {
    aggregator: Arc<A>,
    /// The states of the pixels, allocated when the first tile with data arrives
    states: Option<Vec<A::State>>,
    _phantom_pixel_type: PhantomData<P>,
}

impl<P: Pixel, A: PixelAggregator<P> + 'static> TileStates<P> for AggregatorStates<P, A> {
    fn add(&mut self, grid: &MaskedGrid2D<P>, number_of_pixels: usize) {
        let states = self
            .states
            .get_or_insert_with(|| vec![A::State::default(); number_of_pixels]);

        let aggregator = self.aggregator.as_ref();
        states
            .par_iter_mut()
            .enumerate()
            .for_each(|(lin_idx, state)| {
                aggregator.add(state, grid.get_at_grid_index_unchecked(lin_idx));
            });
    }

    fn has_states(&self) -> bool {
        self.states.is_some()
    }

    fn ignores_no_data(&self) -> bool {
        self.aggregator.ignores_no_data()
    }

    fn finish(&self) -> Option<Vec<Option<P>>> {
        self.states
            .as_ref()
            .map(|states| finish_states(self.aggregator.as_ref(), states))
    }

    fn clone_box(&self) -> Box<dyn TileStates<P>> {
        Box::new(Self {
            aggregator: self.aggregator.clone(),
            states: self.states.clone(),
            _phantom_pixel_type: PhantomData,
        })
    }
}

/// A method to fold a tile into the accumulator.
pub async fn subquery_all_tiles_fold_fn<P: Pixel>(
    accu: TileAccumulator<P>,
    tile: RasterTile2D<P>,
) -> Result<TileAccumulator<P>> {
    spawn_blocking_with_thread_pool(accu.pool.clone(), || {
        let mut accu = accu;
        accu.add_tile(tile);
        Ok(accu)
    })
    .await?
}

/// An accumulator for a time series of tiles in the same position.
pub struct TileAccumulator<P: Pixel> {
    states: Box<dyn TileStates<P>>,
    time: TimeInterval,
    tile_position: TileIdx,
    global_geo_transform: GeoTransform,
    tile_shape: GridShape2D,
    /// A tile without any data made all pixels no-data for an aggregator that propagates no-data
    all_no_data: bool,
    pool: Arc<ThreadPool>,
    cache_hint: CacheHint,
}

impl<P: Pixel> Clone for TileAccumulator<P> {
    fn clone(&self) -> Self {
        Self {
            states: self.states.clone_box(),
            time: self.time,
            tile_position: self.tile_position,
            global_geo_transform: self.global_geo_transform,
            tile_shape: self.tile_shape,
            all_no_data: self.all_no_data,
            pool: self.pool.clone(),
            cache_hint: self.cache_hint,
        }
    }
}

impl<P: Pixel> TileAccumulator<P> {
    /// Adds a tile to the accumulator, which represents the aggregate over a time interval that contains the tile.
    ///
    /// It must be called on the thread pool of the accumulator, since it updates the pixels in parallel.
    pub fn add_tile(&mut self, in_tile: RasterTile2D<P>) {
        // TODO: for tiles which are only partially contained in the aggregate time interval, investigate whether the pixels have to be scaled (e.g. if the pixel is a count, assume uniform distribution and divide it by the fraction of time that is contained in the aggregate)".

        // The tile must intersect the time of the query otherwise it includes wrong data
        debug_assert!(
            self.time.intersects(&in_tile.time),
            "Tile time {:?} does not intersect the accumulator/query time {:?}",
            in_tile.time,
            self.time
        );

        debug_assert_eq!(self.tile_shape, in_tile.grid_shape());

        let in_tile_grid = match in_tile.grid_array {
            GridOrEmpty::Grid(grid) => grid,
            GridOrEmpty::Empty(_) => {
                // An empty tile only makes the pixels no-data if no tile with data came before.
                // Later empty tiles are skipped, even if the aggregator propagates no-data.
                if !self.states.has_states() && !self.states.ignores_no_data() {
                    self.all_no_data = true;
                }
                return;
            }
        };

        self.cache_hint.merge_with(&in_tile.cache_hint);

        if self.all_no_data {
            // every pixel is no-data and will stay like this forever
            return;
        }

        self.states
            .add(&in_tile_grid, self.tile_shape.number_of_elements());
    }
}

#[async_trait]
impl<P: Pixel> FoldTileAccu for TileAccumulator<P> {
    type RasterType = P;

    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>> {
        let TileAccumulator {
            states,
            time,
            tile_position,
            global_geo_transform,
            tile_shape,
            all_no_data,
            pool,
            cache_hint,
        } = self;

        let grid: GridOrEmpty2D<P> = if states.has_states() && !all_no_data {
            spawn_blocking_with_thread_pool(pool, move || match states.finish() {
                Some(values) => values_to_grid(tile_shape, &values),
                None => Ok(GridOrEmpty::new_empty_shape(tile_shape)),
            })
            .await??
        } else {
            GridOrEmpty::new_empty_shape(tile_shape)
        };

        Ok(RasterTile2D::new(
            time,
            tile_position,
            0,
            global_geo_transform,
            grid,
            cache_hint,
        ))
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.pool
    }
}

/// A subquery that aggregates a time series of tiles.
pub struct TemporalRasterAggregationSubQuery<FoldFn, P: Pixel> {
    /// The empty states of a tile, cloned for each tile
    pub states: Arc<dyn TileStates<P>>,
    pub fold_fn: FoldFn,
}

impl<FoldFn, P: Pixel> TemporalRasterAggregationSubQuery<FoldFn, P> {
    pub fn new<A: PixelAggregator<P> + 'static>(aggregator: A, fold_fn: FoldFn) -> Self {
        Self {
            states: Arc::new(AggregatorStates {
                aggregator: Arc::new(aggregator),
                states: None,
                _phantom_pixel_type: PhantomData,
            }),
            fold_fn,
        }
    }
}

impl<FoldFn: Clone, P: Pixel> Clone for TemporalRasterAggregationSubQuery<FoldFn, P> {
    fn clone(&self) -> Self {
        Self {
            states: self.states.clone(),
            fold_fn: self.fold_fn.clone(),
        }
    }
}

impl<P, FoldM, FoldF> SubQueryTileAggregator<'_, P> for TemporalRasterAggregationSubQuery<FoldM, P>
where
    P: Pixel,
    FoldM: Send + Sync + 'static + Clone + Fn(TileAccumulator<P>, RasterTile2D<P>) -> FoldF,
    FoldF: Send + TryFuture<Ok = TileAccumulator<P>, Error = crate::error::Error>,
{
    type TileAccu = TileAccumulator<P>;
    type TileAccuFuture = futures::future::Ready<Result<Self::TileAccu>>;

    type FoldFuture = FoldF;

    type FoldMethod = FoldM;

    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture {
        let accu = TileAccumulator {
            states: self.states.clone_box(),
            time: query_rect.time_interval(),
            tile_position: tile_info.tile_position,
            global_geo_transform: tile_info.global_geo_transform,
            tile_shape: tile_info.tile_size.grid_shape(),
            all_no_data: false,
            pool: pool.clone(),
            cache_hint: CacheHint::max_duration(),
        };

        futures::future::ok(accu)
    }

    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        Ok(Some(RasterQueryRectangle::new(
            tile_info.global_pixel_bounds(),
            time, // The time is already snapped by the operator where the time stream is created.
            band_idx.into(),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod {
        self.fold_fn.clone()
    }
}
