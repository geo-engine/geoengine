use super::ApproxProjection;
use super::raster_subquery_reprojection::with_projector;
use crate::engine::{
    Footprint, FootprintBounds, FootprintDetail, ParallelismPermit, QueryContext, QueryParallelism,
    RasterQueryProcessor, RasterResultDescriptor,
};
use crate::error;
use crate::util::Result;
use async_trait::async_trait;
use futures::future::{BoxFuture, TryFutureExt};
use futures::stream::{BoxStream, FuturesOrdered, TryStreamExt};
use futures::{Future, FutureExt, Stream, StreamExt};
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, BandSelectionIter, CacheHint, Coordinate2D, RasterQueryRectangle,
    SpatialPartition2D, TimeInterval,
};
use geoengine_datatypes::raster::{
    GeoTransform, GridBoundingBox2D, GridIntersection, GridOrEmpty, Pixel, RasterTile2D,
    TileInformation, TileInformationBandCrossProductIter, TilingSpecification, TilingStrategy,
};
use geoengine_datatypes::spatial_reference::{
    CoordinateProjection, DefaultCoordinateProjector, SpatialReference,
};
use geoengine_datatypes::util::NonNegativeFiniteF64;
use itertools::Itertools;
use rayon::ThreadPool;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

#[async_trait]
pub trait FoldTileAccu {
    type RasterType: Pixel;
    async fn into_tile(self) -> Result<RasterTile2D<Self::RasterType>>;
    fn thread_pool(&self) -> &Arc<ThreadPool>;
}

pub trait FoldTileAccuMut: FoldTileAccu {
    fn set_time(&mut self, new_time: TimeInterval);
    fn set_cache_hint(&mut self, new_cache_hint: CacheHint);
}

/// Runs sub-queries in order: the guaranteed one always, so every adapter makes progress,
/// further ones while the query's [`QueryParallelism`] has permits. The outermost adapter
/// asks first and gets most of them. Adapters side by side, e.g. the inputs of a
/// `RasterStacker`, each run their guaranteed one.
///
/// A permit is returned when its tile is yielded, not when the sub-query finishes, so
/// finished tiles waiting behind a slow one still count against the available parallelism.
pub struct RasterSubQueryAdapter<'a, P: Pixel> {
    sub_queries: BoxStream<'a, Result<BoxFuture<'a, Result<RasterTile2D<P>>>>>,
    in_flight: FuturesOrdered<BoxFuture<'a, Result<TileWithPermit<P>>>>,
    parallelism: &'a QueryParallelism,
    /// The next sub-query needs no permit. The slot is free again as soon as its tile is
    /// yielded, not only once all parallel sub-queries are done; otherwise N parallelism would
    /// run at N - 1.
    guaranteed_slot_available: bool,
    done: bool,
}

impl<'a, PixelType: Pixel> RasterSubQueryAdapter<'a, PixelType> {
    /// Creates a new adapter.
    pub fn new<RasterProcessor, SubQuery, TimeStream>(
        source_processor: &'a RasterProcessor,
        query_rect_to_answer: RasterQueryRectangle,
        tiling_strategy: TilingStrategy,
        query_ctx: &'a dyn QueryContext,
        sub_query: SubQuery,
        time_stream: TimeStream,
    ) -> Self
    where
        RasterProcessor: RasterQueryProcessor<RasterType = PixelType> + 'a,
        SubQuery: SubQueryTileAggregator<'a, PixelType> + Sync + 'a,
        TimeStream: Stream<Item = Result<TimeInterval>> + Send + 'a,
    {
        let query_bounds = query_rect_to_answer.spatial_bounds();
        let bands = query_rect_to_answer.attributes().clone();
        let sub_query = Arc::new(sub_query);
        let source_data_bounds = source_data_bounds(source_processor, tiling_strategy);
        // order: time, then tile, then band
        let sub_queries = time_stream
            .map_ok(move |time| {
                let tiles_and_bands = TileInformationBandCrossProductIter::new(
                    tiling_strategy.tile_information_iterator_from_pixel_bounds(query_bounds),
                    BandSelectionIter::new(bands.clone()),
                );
                futures::stream::iter(
                    tiles_and_bands.map(move |(tile, band)| Ok((time, tile, band))),
                )
            })
            .try_flatten()
            .map_ok(move |descriptor| {
                process_tile(
                    source_processor,
                    query_ctx,
                    sub_query.clone(),
                    query_rect_to_answer.clone(),
                    source_data_bounds,
                    descriptor,
                )
                .boxed()
            })
            .boxed();

        Self {
            sub_queries,
            in_flight: FuturesOrdered::new(),
            parallelism: query_ctx.parallelism(),
            guaranteed_slot_available: true,
            done: false,
        }
    }

    pub fn box_pin(self) -> BoxStream<'a, Result<RasterTile2D<PixelType>>> {
        self.boxed()
    }
}

/// The tiles of `query` that read the source, each with the area of the source it reads.
fn tile_source_bounds<'a, PixelType, SubQuery>(
    sub_query: &SubQuery,
    tiling_strategy: TilingStrategy,
    query: &RasterQueryRectangle,
) -> Result<Vec<(TileInformation, GridBoundingBox2D)>>
where
    PixelType: Pixel,
    SubQuery: SubQueryTileAggregator<'a, PixelType>,
{
    let Some(band) = query.attributes().as_slice().first().copied() else {
        return Ok(Vec::new());
    };
    let mut tiles = Vec::new();
    for tile in tiling_strategy.tile_information_iterator_from_pixel_bounds(query.spatial_bounds())
    {
        // the sub-queries of a tile differ in time and band, not in space
        if let Some(tile_query) =
            sub_query.tile_query_rectangle(tile, query.clone(), query.time_interval(), band)?
        {
            tiles.push((tile, tile_query.spatial_bounds()));
        }
    }
    Ok(tiles)
}

fn hull(boxes: impl IntoIterator<Item = GridBoundingBox2D>) -> Option<GridBoundingBox2D> {
    boxes.into_iter().reduce(|hull, bounds| {
        GridBoundingBox2D::new_unchecked(
            [
                hull.y_min().min(bounds.y_min()),
                hull.x_min().min(bounds.x_min()),
            ],
            [
                hull.y_max().max(bounds.y_max()),
                hull.x_max().max(bounds.x_max()),
            ],
        )
    })
}

/// The pixel bounds of the data of `source`, on its tiling grid.
fn source_data_bounds<P: RasterQueryProcessor>(
    source: &P,
    tiling_strategy: TilingStrategy,
) -> GridBoundingBox2D {
    descriptor_data_bounds(source.raster_result_descriptor(), tiling_strategy)
}

/// The pixel bounds of the data a raster of `descriptor` describes, on its tiling grid.
fn descriptor_data_bounds(
    descriptor: &RasterResultDescriptor,
    tiling_strategy: TilingStrategy,
) -> GridBoundingBox2D {
    descriptor
        .spatial_grid_descriptor()
        .tiling_grid_definition(TilingSpecification::new(tiling_strategy.tile_size))
        .tiling_spatial_grid_definition()
        .grid_bounds()
}

/// The footprints of a processor that builds its tiles with a [`RasterSubQueryAdapter`] over the
/// time steps of `source`.
///
/// The source is asked where it has data in the area the tiles of `query` read, which are those of
/// the data of `output`, the result of the processor. Above `footprint_tiles_limit` of these tiles,
/// each time step of the source may have data anywhere. `output_bounds` tells for the boxes of the
/// source of one time step in which pixels of the processor their data can end up (see
/// [`source_box_mapping`]), or `None` if it cannot tell; then data can be anywhere in the query.
#[allow(clippy::too_many_arguments)]
pub async fn subquery_footprints<'a, PixelType, RasterProcessor, SubQuery>(
    source: &'a RasterProcessor,
    output: &RasterResultDescriptor,
    query: RasterQueryRectangle,
    tiling_strategy: TilingStrategy,
    sub_query: SubQuery,
    detail: FootprintDetail,
    query_ctx: &'a dyn QueryContext,
    output_bounds: impl Fn(&[GridBoundingBox2D]) -> Option<Vec<GridBoundingBox2D>>
    + Send
    + Sync
    + 'static,
) -> Result<BoxStream<'a, Result<Footprint>>>
where
    PixelType: Pixel,
    RasterProcessor: RasterQueryProcessor<RasterType = PixelType>,
    SubQuery: SubQueryTileAggregator<'a, PixelType> + 'static,
{
    let query_bounds = query.spatial_bounds();
    let data_bounds = source_data_bounds(source, tiling_strategy);
    // a tile outside the data of the output reads nothing, so only those within are visited
    let visited = query_bounds.intersection(&descriptor_data_bounds(output, tiling_strategy));
    if visited.is_some_and(|visited| {
        tiling_strategy.num_tiles_intersecting_grid_bounds(visited)
            > query_ctx.footprint_tiles_limit()
    }) {
        // too many tiles to visit: the data may be anywhere in each time step
        let time_steps = source.time_query(query.time_interval(), query_ctx).await?;
        return Ok(crate::engine::unknown_footprints(time_steps));
    }
    let source_bounds = match visited {
        Some(visited) => {
            let visited_query = RasterQueryRectangle::new(
                visited,
                query.time_interval(),
                query.attributes().clone(),
            );
            // up to `footprint_tiles_limit` sub-queries, each projected for a reprojection: CPU work,
            // which does not run on the async runtime
            let tiles = crate::util::spawn_blocking(move || {
                tile_source_bounds(&sub_query, tiling_strategy, &visited_query)
            })
            .await??;
            hull(tiles.into_iter().map(|(_, source_bounds)| source_bounds))
        }
        None => None,
    }
    .and_then(|source_bounds| source_bounds.intersection(&data_bounds));

    let Some(source_bounds) = source_bounds else {
        // no tile reads data of the source, so no time step has data
        let time_steps = source.time_query(query.time_interval(), query_ctx).await?;
        return Ok(time_steps
            .map_ok(|time| Footprint {
                time,
                bounds: FootprintBounds::empty(),
            })
            .boxed());
    };

    let footprints = source
        .footprint_query(
            RasterQueryRectangle::new(
                source_bounds,
                query.time_interval(),
                query.attributes().clone(),
            ),
            detail,
            query_ctx,
        )
        .await?;
    let max_boxes = query_ctx.footprint_boxes_per_step_limit();
    let output_bounds = Arc::new(output_bounds);

    Ok(footprints
        .and_then(move |Footprint { time, bounds }| {
            let output_bounds = output_bounds.clone();
            async move {
                let bounds = match bounds {
                    FootprintBounds::Unknown => FootprintBounds::Unknown,
                    // projecting the edges of the boxes is CPU work, see above
                    FootprintBounds::Boxes(source_boxes) => {
                        crate::util::spawn_blocking(move || match output_bounds(&source_boxes) {
                            Some(boxes) => FootprintBounds::from_boxes(
                                boxes
                                    .iter()
                                    .filter_map(|bounds| bounds.intersection(&query_bounds)),
                                max_boxes,
                            ),
                            None => FootprintBounds::from_boxes([query_bounds], max_boxes),
                        })
                        .await?
                    }
                };
                Ok(Footprint { time, bounds })
            }
        })
        .boxed())
}

/// The pixels of a processor in which the data of `source_box`, a box of pixels of its source,
/// can end up, or `None` if a corner or edge of the box cannot be projected.
///
/// `source_margin` is how many pixels of the source an output pixel reads beyond the one under
/// it, in y and x, e.g. one for a bilinear interpolation. With another spatial reference,
/// `projection` projects from the source into the grid of `geo_transform`; the edges of the box
/// bend there, so their bounds are found with [`ApproxProjection::line_bounds`] and grown by its
/// error. The result is rounded outwards by one pixel.
fn output_bounds_of_source_box<P: CoordinateProjection>(
    source_box: &GridBoundingBox2D,
    source_margin: [isize; 2],
    source_geo_transform: &GeoTransform,
    geo_transform: &GeoTransform,
    projection: Option<&ApproxProjection<'_, P>>,
    source_poles: &[Coordinate2D],
) -> Option<GridBoundingBox2D> {
    let [margin_y, margin_x] = source_margin;
    let area = source_geo_transform.grid_to_spatial_bounds(&GridBoundingBox2D::new_unchecked(
        [source_box.y_min() - margin_y, source_box.x_min() - margin_x],
        [source_box.y_max() + margin_y, source_box.x_max() + margin_x],
    ));

    let (area, error_px) = match projection {
        None => (area, 0),
        Some(projection) => {
            // around a pole the edges do not bound the interior: a box around the South Pole in a polar
            // projection reaches -90° only inside, not on its edges
            let contains = |pole: &Coordinate2D| {
                (area.upper_left().x..=area.lower_right().x).contains(&pole.x)
                    && (area.lower_right().y..=area.upper_left().y).contains(&pole.y)
            };
            if source_poles.iter().any(contains) {
                return None;
            }
            let corners = [
                area.upper_left(),
                area.upper_right(),
                area.lower_right(),
                area.lower_left(),
            ];
            let mut bounds: Option<(Coordinate2D, Coordinate2D)> = None;
            for (start, end) in corners.into_iter().circular_tuple_windows() {
                let (edge_min, edge_max) = projection.line_bounds(start, end)?;
                bounds = Some(match bounds {
                    None => (edge_min, edge_max),
                    Some((min, max)) => (
                        Coordinate2D::new(min.x.min(edge_min.x), min.y.min(edge_min.y)),
                        Coordinate2D::new(max.x.max(edge_max.x), max.y.max(edge_max.y)),
                    ),
                });
            }
            let (min, max) = bounds?;
            (
                SpatialPartition2D::new((min.x, max.y).into(), (max.x, min.y).into()).ok()?,
                projection.line_bounds_error_px().ceil() as isize,
            )
        }
    };

    let bounds = geo_transform.spatial_to_grid_bounds(&area);
    let grow = error_px + 1;
    Some(GridBoundingBox2D::new_unchecked(
        [bounds.y_min() - grow, bounds.x_min() - grow],
        [bounds.y_max() + grow, bounds.x_max() + grow],
    ))
}

/// The North and South Pole in `srs`, as far as it can show them; a Mercator projection cannot.
fn poles_in(srs: SpatialReference) -> Vec<Coordinate2D> {
    with_projector(SpatialReference::epsg_4326(), srs, |projector| {
        [Coordinate2D::new(0., 90.), Coordinate2D::new(0., -90.)]
            .into_iter()
            .filter_map(|pole| projector.project_coordinate(pole).ok())
            .filter(|pole| pole.x.is_finite() && pole.y.is_finite())
            .collect()
    })
    .unwrap_or_default()
}

/// [`output_bounds_of_source_box`] for the boxes of one time step, as [`subquery_footprints`]
/// takes it. `projection` is the spatial reference of the source, the one of the processor and
/// the largest error of the projection in pixels (see [`ApproxProjection`]), if they differ.
pub fn source_box_mapping(
    source_margin: [isize; 2],
    source_geo_transform: GeoTransform,
    geo_transform: GeoTransform,
    projection: Option<(SpatialReference, SpatialReference, NonNegativeFiniteF64)>,
) -> impl Fn(&[GridBoundingBox2D]) -> Option<Vec<GridBoundingBox2D>> + Send {
    move |source_boxes: &[GridBoundingBox2D]| {
        let map = |projection: Option<&ApproxProjection<'_, DefaultCoordinateProjector>>,
                   source_poles: &[Coordinate2D]| {
            source_boxes
                .iter()
                .map(|source_box| {
                    output_bounds_of_source_box(
                        source_box,
                        source_margin,
                        &source_geo_transform,
                        &geo_transform,
                        projection,
                        source_poles,
                    )
                })
                .collect()
        };
        match projection {
            None => map(None, &[]),
            // a projector cannot move between threads, so the thread's own one is used
            Some((source_srs, srs, max_error_px)) => {
                let source_poles = poles_in(source_srs);
                with_projector(source_srs, srs, |projector| {
                    map(
                        Some(&ApproxProjection::new(
                            projector,
                            &geo_transform,
                            max_error_px,
                        )),
                        &source_poles,
                    )
                })
                .ok()?
            }
        }
    }
}

/// `None`: the adapter's guaranteed sub-query.
type TileWithPermit<P> = (RasterTile2D<P>, Option<ParallelismPermit>);

impl<P: Pixel> Stream for RasterSubQueryAdapter<'_, P> {
    type Item = Result<RasterTile2D<P>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        while !this.done {
            // Each adapter may run one sub-query without a permit, even when none are left:
            // otherwise an inner adapter could wait forever on permits its outer adapter holds.
            // Every further sub-query needs a permit.
            let permit = if this.guaranteed_slot_available {
                None
            } else if let Some(permit) = this.parallelism.try_acquire() {
                Some(permit)
            } else {
                // no permit left; our running guaranteed sub-query wakes us when its tile is ready
                break;
            };

            match this.sub_queries.poll_next_unpin(cx) {
                // on an error the permit is returned before its tile is yielded, which is
                // harmless: the stream ends with that error and starts no more sub-queries
                Poll::Ready(Some(Ok(sub_query))) => {
                    // only taken once pushed: a pending descriptor must not hold the slot
                    this.guaranteed_slot_available = false;
                    this.in_flight
                        .push_back(sub_query.map_ok(|tile| (tile, permit)).boxed());
                }
                Poll::Ready(Some(Err(e))) => {
                    // queued behind the running sub-queries to keep the output order
                    this.in_flight
                        .push_back(futures::future::ready(Err(e)).boxed());
                    this.done = true;
                }
                Poll::Ready(None) => this.done = true,
                // don't return `Pending` yet: in-flight tiles may be ready. The descriptor stream
                // holds our waker, so it wakes us when it has the next descriptor.
                Poll::Pending => break,
            }
        }

        match this.in_flight.poll_next_unpin(cx) {
            Poll::Ready(Some(Err(e))) => {
                this.done = true;
                this.in_flight = FuturesOrdered::new();
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(Some(Ok((tile, permit)))) => {
                if permit.is_none() {
                    this.guaranteed_slot_available = true;
                }
                Poll::Ready(Some(Ok(tile)))
            }
            Poll::Ready(None) if !this.done => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

async fn process_tile<'a, P, R, S>(
    source_processor: &'a R,
    query_ctx: &'a dyn QueryContext,
    sub_query: Arc<S>,
    query_rect: RasterQueryRectangle,
    source_data_bounds: GridBoundingBox2D,
    (time, tile, band): (TimeInterval, TileInformation, u32),
) -> Result<RasterTile2D<P>>
where
    P: Pixel,
    R: RasterQueryProcessor<RasterType = P>,
    S: SubQueryTileAggregator<'a, P> + Sync,
{
    // no query or no source data => an empty tile, without querying the source
    let Some(raster_query_rect) = sub_query
        .tile_query_rectangle(tile, query_rect, time, band)?
        .filter(|rect| {
            rect.spatial_bounds()
                .intersection(&source_data_bounds)
                .is_some()
        })
    else {
        return Ok(RasterTile2D::new_with_tile_info(
            time,
            tile,
            band,
            GridOrEmpty::new_empty_shape(tile.tile_size.grid_shape()),
            CacheHint::max_duration(),
        ));
    };

    let (query, accu) = futures::try_join!(
        source_processor.raster_query(raster_query_rect.clone(), query_ctx),
        sub_query.new_fold_accu(tile, raster_query_rect, query_ctx.thread_pool()),
    )?;
    let accu = query.try_fold(accu, sub_query.fold_method()).await?;
    let mut result = accu.into_tile().await?;
    result.band = band;
    Ok(result)
}

pub trait SubQueryTileAggregator<'a, T>: Send + 'a
where
    T: Pixel,
{
    type FoldFuture: Send + futures::TryFuture<Ok = Self::TileAccu, Error = error::Error>;
    type FoldMethod: 'a
        + Send
        + Sync
        + Clone
        + Fn(Self::TileAccu, RasterTile2D<T>) -> Self::FoldFuture;
    type TileAccu: FoldTileAccu<RasterType = T> + Clone + Send;
    type TileAccuFuture: Send + Future<Output = Result<Self::TileAccu>>;

    fn new_fold_accu(
        &self,
        tile_info: TileInformation,
        query_rect: RasterQueryRectangle,
        pool: &Arc<ThreadPool>,
    ) -> Self::TileAccuFuture;

    fn tile_query_rectangle(
        &self,
        tile_info: TileInformation,
        _query_rect: RasterQueryRectangle,
        time: TimeInterval,
        band_idx: u32,
    ) -> Result<Option<RasterQueryRectangle>> {
        Ok(Some(RasterQueryRectangle::new(
            tile_info.global_pixel_bounds(),
            time,
            band_idx.into(),
        )))
    }

    fn fold_method(&self) -> Self::FoldMethod;

    fn into_raster_subquery_adapter<S, G>(
        self,
        source: &'a S,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
        tiling_strategy: TilingStrategy,
        time_stream: G,
    ) -> RasterSubQueryAdapter<'a, T>
    where
        S: RasterQueryProcessor<RasterType = T>,
        G: Stream<Item = Result<TimeInterval>> + Send + 'a,
        Self: Sized + Sync,
    {
        RasterSubQueryAdapter::new(source, query, tiling_strategy, ctx, self, time_stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        BoxRasterQueryProcessor, MockExecutionContext, MockQueryContext, QueryProcessor,
        RasterBandDescriptors, RasterResultDescriptor, SpatialGridDescriptor, TimeDescriptor,
    };
    use futures::future::{Ready, ready};
    use geoengine_datatypes::primitives::{BandSelection, Coordinate2D, TimeStep};
    use geoengine_datatypes::raster::{
        BoundedGrid, GeoTransform, GridBoundingBox2D, GridIdx2D, GridShape, SpatialGridDefinition,
        TileSize, TilingSpecification,
    };
    use geoengine_datatypes::util::test::TestDefault;
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    fn descriptor(size: usize) -> RasterResultDescriptor {
        RasterResultDescriptor {
            data_type: geoengine_datatypes::raster::RasterDataType::U8,
            spatial_reference: geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326(
            )
            .into(),
            time: TimeDescriptor::new_regular_with_epoch(None, TimeStep::millis(5).unwrap()),
            spatial_grid: SpatialGridDescriptor::new_source(SpatialGridDefinition::new(
                GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
                GridShape::new_2d(size, size).bounding_box(),
            )),
            bands: RasterBandDescriptors::new_single_band(),
        }
    }

    #[derive(Default)]
    struct Concurrency {
        started: AtomicUsize,
        active: AtomicUsize,
        max: AtomicUsize,
    }

    /// Counts how many queries are running at the same time.
    struct CountingLeaf {
        descriptor: RasterResultDescriptor,
        concurrency: Arc<Concurrency>,
    }

    #[async_trait]
    impl QueryProcessor for CountingLeaf {
        type Output = RasterTile2D<u8>;
        type ResultDescription = RasterResultDescriptor;
        type Selection = BandSelection;
        type SpatialBounds = GridBoundingBox2D;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            _ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            let index = self.concurrency.started.fetch_add(1, Ordering::SeqCst);
            let active = self.concurrency.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.concurrency.max.fetch_max(active, Ordering::SeqCst);
            // staggered, so completions wake the adapter one at a time
            tokio::time::sleep(Duration::from_millis(2 + index as u64 % 4)).await;
            self.concurrency.active.fetch_sub(1, Ordering::SeqCst);

            let tile = RasterTile2D::new(
                query.time_interval(),
                [0, 0].into(),
                0,
                TestDefault::test_default(),
                GridOrEmpty::new_empty_shape([2, 2].into()),
                CacheHint::no_cache(),
            );
            Ok(futures::stream::once(ready(Ok(tile))).boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for CountingLeaf {
        type RasterType = u8;

        async fn _time_query<'a>(
            &'a self,
            query: TimeInterval,
            _ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            Ok(futures::stream::once(ready(Ok(query))).boxed())
        }

        async fn _footprint_query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            _detail: crate::engine::FootprintDetail,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
            let time_steps = self.time_query(query.time_interval(), ctx).await?;
            Ok(crate::engine::unknown_footprints(time_steps))
        }
    }

    /// One sub-query adapter level over `inner`.
    struct Nested {
        inner: BoxRasterQueryProcessor<u8>,
        descriptor: RasterResultDescriptor,
        slow_head: bool,
    }

    #[async_trait]
    impl QueryProcessor for Nested {
        type Output = RasterTile2D<u8>;
        type ResultDescription = RasterResultDescriptor;
        type Selection = BandSelection;
        type SpatialBounds = GridBoundingBox2D;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            let tiling_strategy = self
                .descriptor
                .tiling_grid_definition(ctx.tiling_specification())
                .generate_data_tiling_strategy();
            let time_stream = self.inner.time_query(query.time_interval(), ctx).await?;
            Ok(RasterSubQueryAdapter::new(
                &self.inner,
                query,
                tiling_strategy,
                ctx,
                IdentitySubQuery {
                    slow_head: self.slow_head,
                    own_tile_only: false,
                },
                time_stream,
            )
            .box_pin())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for Nested {
        type RasterType = u8;

        async fn _time_query<'a>(
            &'a self,
            query: TimeInterval,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            self.inner.time_query(query, ctx).await
        }

        async fn _footprint_query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            _detail: crate::engine::FootprintDetail,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
            let time_steps = self.time_query(query.time_interval(), ctx).await?;
            Ok(crate::engine::unknown_footprints(time_steps))
        }
    }

    #[derive(Clone)]
    struct IdentityAccu {
        tile: TileInformation,
        time: TimeInterval,
        pool: Arc<ThreadPool>,
    }

    #[async_trait]
    impl FoldTileAccu for IdentityAccu {
        type RasterType = u8;

        async fn into_tile(self) -> Result<RasterTile2D<u8>> {
            Ok(RasterTile2D::new_with_tile_info(
                self.time,
                self.tile,
                0,
                GridOrEmpty::new_empty_shape(self.tile.tile_size.grid_shape()),
                CacheHint::no_cache(),
            ))
        }

        fn thread_pool(&self) -> &Arc<ThreadPool> {
            &self.pool
        }
    }

    struct IdentitySubQuery {
        /// building the accumulator of tile [0, 0], the first output tile, takes 50 ms
        slow_head: bool,
        /// each output tile reads only its own pixels instead of the whole extent
        own_tile_only: bool,
    }

    fn identity_fold(accu: IdentityAccu, _: RasterTile2D<u8>) -> Ready<Result<IdentityAccu>> {
        ready(Ok(accu))
    }

    impl SubQueryTileAggregator<'_, u8> for IdentitySubQuery {
        type FoldFuture = Ready<Result<IdentityAccu>>;
        type FoldMethod = fn(IdentityAccu, RasterTile2D<u8>) -> Self::FoldFuture;
        type TileAccu = IdentityAccu;
        type TileAccuFuture = BoxFuture<'static, Result<IdentityAccu>>;

        fn new_fold_accu(
            &self,
            tile: TileInformation,
            query_rect: RasterQueryRectangle,
            pool: &Arc<ThreadPool>,
        ) -> Self::TileAccuFuture {
            let delay = self.slow_head && tile.tile_position == [0, 0].into();
            let accu = IdentityAccu {
                tile,
                time: query_rect.time_interval(),
                pool: pool.clone(),
            };
            async move {
                if delay {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok(accu)
            }
            .boxed()
        }

        /// Every output tile reads the whole extent, so each inner level has several
        /// sub-queries and per-level fanout would multiply.
        fn tile_query_rectangle(
            &self,
            tile: TileInformation,
            query_rect: RasterQueryRectangle,
            time: TimeInterval,
            band_idx: u32,
        ) -> Result<Option<RasterQueryRectangle>> {
            Ok(Some(RasterQueryRectangle::new(
                if self.own_tile_only {
                    tile.global_pixel_bounds()
                } else {
                    query_rect.spatial_bounds()
                },
                time,
                band_idx.into(),
            )))
        }

        fn fold_method(&self) -> Self::FoldMethod {
            identity_fold
        }
    }

    /// `depth` nested adapters over a counting leaf on a `size`×`size` raster of 2×2 tiles.
    fn nested(
        depth: usize,
        size: usize,
        slow_head: bool,
    ) -> (BoxRasterQueryProcessor<u8>, Arc<Concurrency>) {
        let concurrency = Arc::new(Concurrency::default());
        let mut processor: BoxRasterQueryProcessor<u8> = CountingLeaf {
            descriptor: descriptor(size),
            concurrency: concurrency.clone(),
        }
        .boxed();
        for _ in 0..depth {
            processor = Nested {
                inner: processor,
                descriptor: descriptor(size),
                slow_head,
            }
            .boxed();
        }
        (processor, concurrency)
    }

    fn query_ctx(parallelism: usize) -> MockQueryContext {
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(2, 2),
        ));
        let mut query_ctx = exe_ctx.mock_query_context_test_default();
        query_ctx.parallelism =
            QueryParallelism::new(NonZeroUsize::new(parallelism).expect("a parallelism above 0"));
        // the parallel tests fail if the adapter takes its permits from the cache's budget
        query_ctx.raster_cache_parallelism = QueryParallelism::new(NonZeroUsize::MIN);
        query_ctx
    }

    fn query(size: isize) -> RasterQueryRectangle {
        RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [size - 1, size - 1]).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            BandSelection::first(),
        )
    }

    /// Fails instead of hanging the test run when an adapter stops making progress.
    async fn in_time<F: Future>(future: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(10), future)
            .await
            .expect("the adapter hung")
    }

    /// Runs `depth` nested adapters over a counting leaf, returning the output tile
    /// positions and the highest number of leaf queries that ran at once.
    async fn run_nested(depth: usize, parallelism: usize) -> (Vec<GridIdx2D>, usize) {
        let (processor, concurrency) = nested(depth, 4, false);
        let query_ctx = query_ctx(parallelism);
        let tiles = processor
            .raster_query(query(4), &query_ctx)
            .await
            .unwrap()
            .map(|tile| tile.unwrap().tile_position.grid_idx())
            .collect::<Vec<_>>();

        (in_time(tiles).await, concurrency.max.load(Ordering::SeqCst))
    }

    /// Runs one adapter, each tile reading only its own pixels, over a
    /// `source_size`×`source_size` counting leaf. Returns the tiles and the number of leaf queries.
    async fn run_over_leaf<G>(
        parallelism: usize,
        source_size: usize,
        query_size: isize,
        time_stream: G,
    ) -> (Vec<RasterTile2D<u8>>, usize)
    where
        G: Stream<Item = Result<TimeInterval>> + Send + 'static,
    {
        let concurrency = Arc::new(Concurrency::default());
        let source = CountingLeaf {
            descriptor: descriptor(source_size),
            concurrency: concurrency.clone(),
        };
        let query_ctx = query_ctx(parallelism);
        let tiling_strategy = descriptor(query_size.unsigned_abs())
            .tiling_grid_definition(query_ctx.tiling_specification())
            .generate_data_tiling_strategy();
        let tiles = RasterSubQueryAdapter::new(
            &source,
            query(query_size),
            tiling_strategy,
            &query_ctx,
            IdentitySubQuery {
                slow_head: false,
                own_tile_only: true,
            },
            time_stream,
        )
        .map(Result::unwrap)
        .collect::<Vec<_>>();

        (
            in_time(tiles).await,
            concurrency.started.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn it_does_not_multiply_fanout_when_nested() {
        let (sequential, sequential_max) = run_nested(3, 1).await;
        let (tiles, max) = run_nested(3, 4).await;

        assert_eq!(sequential.len(), 4);
        assert_eq!(sequential_max, 1, "parallelism 1 must run sequentially");
        assert_eq!(tiles, sequential);
        // per-level fanout would run up to 4^3 leaf queries at once
        assert!(max > 1, "expected concurrent sub-queries, got {max}");
        assert!(max <= 4, "fanout multiplied across levels: {max}");
    }

    /// Queries two inputs at the same time, like a `RasterStacker`.
    struct Pair {
        inputs: [BoxRasterQueryProcessor<u8>; 2],
        descriptor: RasterResultDescriptor,
    }

    #[async_trait]
    impl QueryProcessor for Pair {
        type Output = RasterTile2D<u8>;
        type ResultDescription = RasterResultDescriptor;
        type Selection = BandSelection;
        type SpatialBounds = GridBoundingBox2D;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            let [a, b] = &self.inputs;
            let (a, b) = futures::try_join!(
                a.raster_query(query.clone(), ctx),
                b.raster_query(query, ctx)
            )?;
            Ok(a.zip(b).map(|(a, _)| a).boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for Pair {
        type RasterType = u8;

        async fn _time_query<'a>(
            &'a self,
            query: TimeInterval,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            self.inputs[0].time_query(query, ctx).await
        }

        async fn _footprint_query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            _detail: crate::engine::FootprintDetail,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
            let time_steps = self.time_query(query.time_interval(), ctx).await?;
            Ok(crate::engine::unknown_footprints(time_steps))
        }
    }

    #[tokio::test]
    async fn it_runs_the_guaranteed_sub_query_of_each_input_below_parallel_sub_queries() {
        let concurrency = Arc::new(Concurrency::default());
        let input = || {
            Nested {
                inner: CountingLeaf {
                    descriptor: descriptor(4),
                    concurrency: concurrency.clone(),
                }
                .boxed(),
                descriptor: descriptor(4),
                slow_head: false,
            }
            .boxed()
        };
        let processor = Nested {
            inner: Pair {
                inputs: [input(), input()],
                descriptor: descriptor(4),
            }
            .boxed(),
            descriptor: descriptor(4),
            slow_head: false,
        };
        let query_ctx = query_ctx(4);
        let tiles = processor.raster_query(query(4), &query_ctx).await.unwrap();

        assert_eq!(
            in_time(tiles.map(Result::unwrap).collect::<Vec<_>>())
                .await
                .len(),
            4
        );
        // the outer adapter runs 4 sub-queries and holds all permits; below each of them, both
        // inputs run their guaranteed sub-query: 4 × 2 instead of the 4 of a chain
        assert_eq!(concurrency.max.load(Ordering::SeqCst), 8);
    }

    #[tokio::test]
    async fn it_bounds_finished_tiles_waiting_behind_a_slow_one() {
        let (processor, concurrency) = nested(1, 8, true);
        let query_ctx = query_ctx(3);
        let mut tiles = processor.raster_query(query(8), &query_ctx).await.unwrap();

        in_time(tiles.next()).await.unwrap().unwrap();

        // the slow head plus 2 permits; releasing permits on completion instead of on
        // yield would keep starting sub-queries while the head is still running
        let started = concurrency.started.load(Ordering::SeqCst);
        assert!(started > 1, "expected parallel sub-queries, got {started}");
        assert!(
            started <= 3,
            "{started} sub-queries started behind the slow head"
        );
    }

    #[tokio::test]
    async fn it_keeps_full_parallelism_after_the_first_tile() {
        let (processor, concurrency) = nested(1, 8, false);
        let query_ctx = query_ctx(3);
        let mut tiles = processor.raster_query(query(8), &query_ctx).await.unwrap();

        in_time(tiles.next()).await.unwrap().unwrap();
        concurrency.max.store(0, Ordering::SeqCst);
        in_time(tiles.map(Result::unwrap).collect::<Vec<_>>()).await;

        // the guaranteed slot is reused once its tile is yielded, so 3 still run at once
        assert_eq!(concurrency.max.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn it_does_not_deadlock_with_little_parallelism() {
        assert_eq!(run_nested(3, 2).await.0.len(), 4);
    }

    #[tokio::test]
    async fn it_does_not_query_the_source_outside_of_its_data_bounds() {
        for parallelism in [1, 4] {
            let time_stream = futures::stream::once(ready(Ok(query(8).time_interval())));
            let (tiles, started) = run_over_leaf(parallelism, 4, 8, time_stream).await;

            // 16 tiles of 2×2 pixels, of which the 4 inside the 4×4 source data are queried
            assert_eq!(tiles.len(), 16);
            assert_eq!(started, 4);
            // the others are empty and cacheable, unlike the source's `no_cache` tiles
            for tile in &tiles {
                let outside = tile.tile_position.grid_idx().x() >= 2
                    || tile.tile_position.grid_idx().y() >= 2;
                assert_eq!(
                    tile.cache_hint.may_cache(),
                    outside,
                    "{:?}",
                    tile.tile_position
                );
                assert!(tile.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn it_does_not_hang_when_the_time_stream_is_pending() {
        for parallelism in [1, 4] {
            // pending once, like a time stream that waits on I/O
            let time_stream = futures::stream::once(async {
                tokio::task::yield_now().await;
                Ok(query(4).time_interval())
            });
            let (tiles, _) = run_over_leaf(parallelism, 4, 4, time_stream).await;
            assert_eq!(tiles.len(), 4);
        }
    }
}

#[cfg(test)]
mod footprint_tests {
    use super::*;
    use geoengine_datatypes::spatial_reference::SpatialReferenceAuthority;

    #[test]
    fn it_maps_a_source_box_around_a_pole_to_the_whole_query() {
        let south_polar = SpatialReference::new(SpatialReferenceAuthority::Epsg, 3031);
        // 1 km pixels from -2000 km to 2000 km around the South Pole, into a grid of 0.1°
        let mapping = source_box_mapping(
            [0, 0],
            GeoTransform::new_unchecked((-2_000_000., 2_000_000.).into(), 1000., -1000.),
            GeoTransform::new_unchecked((-180., 90.).into(), 0.1, -0.1),
            Some((
                south_polar,
                SpatialReference::epsg_4326(),
                NonNegativeFiniteF64::new(0.5).unwrap(),
            )),
        );

        // the pole lies inside: its edges reach -77° to -81° only, the data reaches -90°
        let around_the_pole = GridBoundingBox2D::new([1000, 1000], [2999, 2999]).unwrap();
        assert_eq!(mapping(&[around_the_pole]), None);

        // a box away from the pole keeps its bounds
        let away = GridBoundingBox2D::new([0, 0], [99, 99]).unwrap();
        assert!(mapping(&[away]).is_some());
    }
}
