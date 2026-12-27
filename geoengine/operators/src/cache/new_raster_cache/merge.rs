//! Answers a query of the raster cache: cached tiles from the cache, missing ones from box queries
//! to the child operator (planned by [`super::plan`]), merged into one stream in Geo Engine's tile
//! order (time, tile row, tile column, band).

use super::TypedRasterTile2D;
use super::plan::{PlanGrid, PlannedBox};
use super::{
    CacheKey, ChildQueryPlanning, NewRasterCacheEnum, SizeTrackedEntry, StorageFormat,
    SupportedRasterDataType, TypedCompressedRasterTile2D,
};
use crate::cache::error::CacheError;
use crate::engine::{
    BoxRasterQueryProcessor, CanonicOperatorName, ParallelismPermit, QueryContext,
};
use crate::util::Result;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle, TimeInterval};
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel, RasterTile2D, TileInformation};
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::task::JoinHandle;

type CachedEntry = Arc<SizeTrackedEntry<TypedCompressedRasterTile2D>>;

/// The set-up of a child query's stream.
type StreamSetup<'a, T> = BoxFuture<'a, Result<BoxStream<'a, Result<RasterTile2D<T>>>>>;

/// What stays the same for the whole query.
pub(super) struct CacheQuery<'a, T: Pixel> {
    pub source: &'a BoxRasterQueryProcessor<T>,
    pub operator: &'a CanonicOperatorName,
    pub ctx: &'a dyn QueryContext,
    pub cache: Arc<NewRasterCacheEnum>,
    pub planning: ChildQueryPlanning,
    /// the query's band selection, in its order
    pub bands: Arc<[u32]>,
    /// the tiles of the query, row by row
    pub tiles: Vec<TileInformation>,
    pub rows: usize,
    pub cols: usize,
}

/// Turns a [`CacheQuery`] into the query's tile stream.
pub(super) fn merged_stream<'a, T>(
    query: CacheQuery<'a, T>,
    time_steps: BoxStream<'a, Result<TimeInterval>>,
) -> BoxStream<'a, Result<RasterTile2D<T>>>
where
    T: Pixel + SupportedRasterDataType,
{
    let merge = Merge {
        query,
        time_steps,
        split_step: None,
        window: None,
    };
    // ends at the first error, after which the plan's state is not reliable
    futures::stream::try_unfold(merge, |mut merge| async move {
        Ok(merge.next_tile().await?.map(|tile| (tile, merge)))
    })
    .boxed()
}

struct Merge<'a, T: Pixel> {
    query: CacheQuery<'a, T>,
    time_steps: BoxStream<'a, Result<TimeInterval>>,
    /// a time step larger than the planning window, and the first of its tile rows that the
    /// windows so far did not cover
    split_step: Option<(TimeInterval, usize)>,
    window: Option<Window<'a, T>>,
}

/// The time steps, or the tile rows of one step, that the cache looks up and plans together.
struct Window<'a, T: Pixel> {
    times: Vec<TimeInterval>,
    /// the tile rows of the query that the window covers
    rows: Range<usize>,
    plan: PlanGrid,
    /// per cell (tile in stream order × band position): the cached entry, taken when it is
    /// emitted. Holding it pins the entry, so it cannot be evicted before its turn.
    hits: Vec<Option<CachedEntry>>,
    /// decompressions of the next cached tiles, in cell order, started ahead of the merge
    loads: VecDeque<(usize, JoinHandle<Result<TypedRasterTile2D>>)>,
    /// the first cell whose cached tile has no load started yet
    next_load: usize,
    /// inserts of new tiles into the cache, which run beside the merge
    inserts: VecDeque<JoinHandle<()>>,
    /// whether the window warned about a tile whose time is not its step's
    warned_time_mismatch: bool,
    /// the open boxes by id: their child streams until they delivered their last tile
    boxes: BTreeMap<usize, OpenBox<'a, T>>,
    next_cell: usize,
}

struct OpenBox<'a, T> {
    stream: BoxStream<'a, Result<RasterTile2D<T>>>,
    /// what the stream produced and the merge has not taken yet
    buffer: VecDeque<Result<RasterTile2D<T>>>,
    /// tiles × bands the stream has yet to produce
    unread: usize,
    /// tiles × bands still to hand to the merge, buffered or unread
    remaining: usize,
    /// the most it buffers: one row of the box (columns × bands), which is what it produces
    /// while the merge serves the boxes beside it
    read_ahead_limit: usize,
    /// The query's permits the box holds: one if it is a stripe beside the box the merge needs,
    /// and one per piece it computes beside the current one. A box with permits reads ahead while
    /// the merge serves the others, so boxes run in parallel within
    /// [`QueryContext::raster_cache_parallelism`]. Other boxes are only polled when the merge needs
    /// their tile; their child reads ahead itself.
    permits: Vec<ParallelismPermit>,
}

impl<'a, T> Merge<'a, T>
where
    T: Pixel + SupportedRasterDataType,
{
    async fn next_tile(&mut self) -> Result<Option<RasterTile2D<T>>> {
        loop {
            match &mut self.window {
                Some(window) if window.next_cell < window.hits.len() => {
                    let tile = window.next_tile(&self.query).await?;
                    return Ok(Some(tile));
                }
                _ => {
                    // the tiles of a finished window are in the cache once its stream ends
                    if let Some(window) = self.window.take() {
                        for insert in window.inserts {
                            let _ = insert.await;
                        }
                    }
                    match self.next_window().await? {
                        Some(window) => self.window = Some(window),
                        None => return Ok(None),
                    }
                }
            }
        }
    }

    /// Reads the next time steps and looks up all of their tiles: as many whole steps as fit the
    /// tile budget, or, for a step larger than it, as many whole tile rows of it, at least one.
    /// `None` after the last step.
    async fn next_window(&mut self) -> Result<Option<Window<'a, T>>> {
        let query = &self.query;
        let budget = query.planning.plan_window_tiles.get();
        let row_tiles = query.cols * query.bands.len();
        let window_rows = (budget / row_tiles.max(1)).max(1);

        let (times, rows) = if window_rows < query.rows {
            let (time, start) = match self.split_step.take() {
                Some(split_step) => split_step,
                None => match self.time_steps.next().await {
                    Some(time) => (time?, 0),
                    None => return Ok(None),
                },
            };
            let end = (start + window_rows).min(query.rows);
            if end < query.rows {
                self.split_step = Some((time, end));
            }
            (vec![time], start..end)
        } else {
            let window_steps = (budget / (query.rows * row_tiles).max(1)).max(1);
            let mut times = Vec::with_capacity(window_steps);
            while times.len() < window_steps {
                match self.time_steps.next().await {
                    Some(time) => times.push(time?),
                    None => break,
                }
            }
            if times.is_empty() {
                return Ok(None);
            }
            (times, 0..query.rows)
        };

        let window_tiles = &query.tiles[rows.start * query.cols..rows.end * query.cols];
        let cells = times.len() * window_tiles.len() * query.bands.len();
        let mut hits = Vec::with_capacity(cells);
        let mut missing_bands = Vec::with_capacity(times.len() * window_tiles.len());
        for &time in &times {
            for tile in window_tiles {
                let mut missing = Vec::new();
                for (position, &band) in query.bands.iter().enumerate() {
                    let entry = query
                        .cache
                        .get(&tile_key(query.operator, band, time, tile))
                        .await?;
                    if entry.is_none() {
                        missing.push(position);
                    }
                    hits.push(entry);
                }
                missing_bands.push(missing);
            }
        }

        // One child query can only span steps that form one interval without gaps. Instants
        // (start = end) never join: the interval from the first to the last would miss the last.
        let joins_previous = std::iter::once(false)
            .chain(times.windows(2).map(|pair| {
                pair[0].end() == pair[1].start()
                    && pair[0].start() < pair[0].end()
                    && pair[1].start() < pair[1].end()
            }))
            .collect();

        let plan = PlanGrid::new(
            [times.len(), rows.len(), query.cols],
            joins_previous,
            missing_bands,
        );

        Ok(Some(Window {
            times,
            rows,
            plan,
            hits,
            loads: VecDeque::new(),
            next_load: 0,
            inserts: VecDeque::new(),
            warned_time_mismatch: false,
            boxes: BTreeMap::new(),
            next_cell: 0,
        }))
    }
}

impl<'a, T> Window<'a, T>
where
    T: Pixel + SupportedRasterDataType,
{
    async fn next_tile(&mut self, query: &CacheQuery<'a, T>) -> Result<RasterTile2D<T>> {
        let cell = self.next_cell;
        let band_position = cell % query.bands.len();
        let tile = cell / query.bands.len();

        self.start_loads(query);
        let result = if self
            .loads
            .front()
            .is_some_and(|(load_cell, _)| *load_cell == cell)
        {
            let (_, load) = self.loads.pop_front().expect("checked above");
            let loaded = load
                .await
                .map_err(|source| CacheError::CouldNotRunDecompressionTask { source })??;
            T::map_enum_to_tile(loaded)?
        } else {
            let id = match self.plan.owner(tile) {
                Some(id) => id,
                None => self.open_box(query, tile).await?,
            };
            self.next_from_box(query, id, tile, band_position).await?
        };

        self.next_cell += 1;
        Ok(result)
    }

    /// Starts decompressing the next cached tiles, up to the read-ahead, so that a warm query
    /// does not wait for one decompression after the other. Decompression runs on Tokio's
    /// blocking pool, like the cache's compression; tasks of a dropped query just finish.
    fn start_loads(&mut self, query: &CacheQuery<'a, T>) {
        while self.loads.len() < query.planning.tile_read_ahead.get()
            && self.next_load < self.hits.len()
        {
            if let Some(entry) = self.hits[self.next_load].take() {
                self.loads
                    .push_back((self.next_load, tokio::spawn(StorageFormat::load(entry))));
            }
            self.next_load += 1;
        }
    }

    /// Plans the box that starts at `tile`, where the merge needs one now, and starts its child
    /// query. With permits, it splits the row into column stripes: boxes side by side are
    /// interleaved, so each produces its part of a row while the merge serves the others, and
    /// they run in parallel with a buffer of one row each.
    async fn open_box(&mut self, query: &CacheQuery<'a, T>, tile: usize) -> Result<usize> {
        let max_open = query.planning.max_open_child_queries.get();
        let run = self.plan.row_run(tile);

        let mut permits = Vec::new();
        // Every stripe but the last is interleaved and must leave a slot free, see `plan`. A child
        // that reads ahead is parallel already: stripes would only add child queries.
        while !query.source.reads_ahead()
            && permits.len() + 1 < run
            && self.boxes.len() + permits.len() + 2 < max_open
        {
            match query.ctx.raster_cache_parallelism().try_acquire() {
                Some(permit) => permits.push(permit),
                None => break,
            }
        }
        let width_limit = run.div_ceil(permits.len() + 1);

        let first = self
            .plan
            .plan_box(tile, self.boxes.len(), max_open, width_limit)
            .expect("the merge can always open a box where it needs one, see `plan`");
        let first_id = first.id;
        let mut planned = vec![(first, None)];

        // the stripes to the right of it, in the same row run
        for permit in permits {
            let Some(next) = self
                .plan
                .next_needing_box(tile)
                .filter(|&next| next < tile + run)
            else {
                break;
            };
            let open = self.boxes.len() + planned.len();
            let Some(stripe) = self.plan.plan_box(next, open, max_open, width_limit) else {
                break;
            };
            planned.push((stripe, Some(permit)));
        }

        let mut setups = Vec::with_capacity(planned.len());
        let mut boxes = Vec::with_capacity(planned.len());
        for (planned, permit) in planned {
            let (piece_permits, setup) = self.box_stream(query, &planned);
            setups.push(setup);
            boxes.push((planned, permit.into_iter().chain(piece_permits).collect()));
        }
        // the first tile waits for the set-up of every stripe, so they set up at once
        let streams = futures::future::try_join_all(setups).await?;

        for ((planned, permits), stream) in boxes.into_iter().zip(streams) {
            let cells = planned.tile_count() * planned.bands.len();
            self.boxes.insert(
                planned.id,
                OpenBox {
                    stream,
                    buffer: VecDeque::new(),
                    unread: cells,
                    remaining: cells,
                    read_ahead_limit: planned.cols.len() * planned.bands.len(),
                    permits,
                },
            );
        }

        Ok(first_id)
    }

    /// The child stream of `planned`. A box one tile wide and one step long, whose child does not
    /// read ahead, cannot be split into stripes. With permits, it is queried in pieces that follow
    /// each other in stream order instead: its rows or, for one tile of a child that does not
    /// compute its bands together, chunks of its bands. Up to
    /// one piece per permit computes beside the current one, each collected whole, so at most
    /// that many pieces are held. Returns the permits it took, which the box holds.
    fn box_stream(
        &self,
        query: &CacheQuery<'a, T>,
        planned: &PlannedBox,
    ) -> (Vec<ParallelismPermit>, StreamSetup<'a, T>) {
        let (source, ctx) = (query.source, query.ctx);
        // one child query over several steps saves more than pieces would gain
        let pieces =
            if query.source.reads_ahead() || planned.cols.len() > 1 || planned.times.len() > 1 {
                1
            } else if planned.rows.len() > 1 {
                planned.rows.len()
            } else if query.source.computes_bands_together() {
                1
            } else {
                planned.bands.len()
            };
        let mut permits: Vec<ParallelismPermit> =
            std::iter::from_fn(|| query.ctx.raster_cache_parallelism().try_acquire())
                .take(pieces - 1)
                .collect();
        if permits.is_empty() {
            query.cache.count_box_query();
            let box_query = self.box_query(query, planned);
            return (
                permits,
                Box::pin(async move { source.query(box_query, ctx).await }),
            );
        }

        let pieces: Vec<RasterQueryRectangle> = if planned.rows.len() > 1 {
            planned
                .rows
                .clone()
                .map(|row| PlannedBox {
                    rows: row..row + 1,
                    ..planned.clone()
                })
                .map(|piece| self.box_query(query, &piece))
                .collect()
        } else {
            planned
                .bands
                .chunks(planned.bands.len().div_ceil(permits.len() + 1))
                .map(|bands| PlannedBox {
                    bands: bands.to_vec(),
                    ..planned.clone()
                })
                .map(|piece| self.box_query(query, &piece))
                .collect()
        };
        // even chunks of bands can be fewer than the permits, e.g. 2 chunks of 2 bands for 3
        permits.truncate(pieces.len() - 1);
        for _ in &pieces {
            query.cache.count_box_query();
        }
        let parallel = permits.len() + 1;
        let stream = futures::stream::iter(pieces)
            .map(move |piece| async move {
                source
                    .query(piece, ctx)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await
            })
            .buffered(parallel)
            .map_ok(|tiles| futures::stream::iter(tiles.into_iter().map(Ok)))
            .try_flatten()
            .boxed();
        (permits, Box::pin(futures::future::ready(Ok(stream))))
    }

    /// Hands out the next tile of box `id`. First polls the boxes that hold permits, and box `id`
    /// in any case, until each is pending or has its buffer full. All streams register the
    /// merge's waker, so a tile that is ready in any of them wakes it.
    fn poll_box(
        &mut self,
        cx: &mut Context<'_>,
        id: usize,
    ) -> Poll<Option<Result<RasterTile2D<T>>>> {
        for (&index, open_box) in &mut self.boxes {
            if index != id && open_box.permits.is_empty() {
                continue;
            }
            while open_box.unread > 0 && open_box.buffer.len() < open_box.read_ahead_limit {
                match open_box.stream.poll_next_unpin(cx) {
                    Poll::Ready(Some(item)) => {
                        open_box.unread -= 1;
                        open_box.buffer.push_back(item);
                    }
                    // fewer tiles than asked for: the merge reports it when it needs one
                    Poll::Ready(None) => open_box.unread = 0,
                    Poll::Pending => break,
                }
            }
        }

        let open_box = self
            .boxes
            .get_mut(&id)
            .expect("a box is open until it delivered its last tile");
        match open_box.buffer.pop_front() {
            Some(item) => Poll::Ready(Some(item)),
            None if open_box.unread == 0 => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    fn box_query(&self, query: &CacheQuery<'a, T>, planned: &PlannedBox) -> RasterQueryRectangle {
        let row = |window_row: usize| (self.rows.start + window_row) * query.cols;
        let upper_left = &query.tiles[row(planned.rows.start) + planned.cols.start];
        let lower_right = &query.tiles[row(planned.rows.end - 1) + planned.cols.end - 1];
        let bounds = GridBoundingBox2D::new_unchecked(
            upper_left.global_upper_left_pixel_idx(),
            lower_right.global_lower_right_pixel_idx(),
        );

        let first = self.times[planned.times.start];
        let time = if planned.times.len() == 1 {
            // exactly the step, as instants have no interval to span
            first
        } else {
            // the planner joins only adjacent steps without gaps
            let last = self.times[planned.times.end - 1];
            TimeInterval::new_unchecked(first.start(), last.end())
        };

        let bands = planned
            .bands
            .iter()
            .map(|&position| query.bands[position])
            .collect();

        RasterQueryRectangle::new(bounds, time, BandSelection::new_unchecked(bands))
    }

    /// Takes the next tile of box `id`, which must be `tile`'s band at `band_position`, and
    /// caches it.
    async fn next_from_box(
        &mut self,
        query: &CacheQuery<'a, T>,
        id: usize,
        tile: usize,
        band_position: usize,
    ) -> Result<RasterTile2D<T>> {
        let delivered = std::future::poll_fn(|cx| self.poll_box(cx, id))
            .await
            .ok_or(CacheError::SourceProducedNoTile)??;

        let open_box = self
            .boxes
            .get_mut(&id)
            .expect("a box is open until it delivered its last tile");
        open_box.remaining -= 1;
        if open_box.remaining == 0 {
            // finished: drop the stream and its permits, so its slot is free for the next box
            self.boxes.remove(&id);
        }

        self.accept(query, delivered, tile, band_position).await
    }

    /// Checks that `delivered` is the tile the stream needs at `tile` and `band_position`,
    /// and starts caching it.
    async fn accept(
        &mut self,
        query: &CacheQuery<'a, T>,
        delivered: RasterTile2D<T>,
        tile: usize,
        band_position: usize,
    ) -> Result<RasterTile2D<T>> {
        let step_tiles = self.rows.len() * query.cols;
        let time = self.times[tile / step_tiles];
        let tile_info = &query.tiles[self.rows.start * query.cols + tile % step_tiles];
        let band = query.bands[band_position];
        // The merge relies on the child's stream order: a tile at another position or band
        // means the order is broken, and it would be cached under another tile's key.
        if delivered.tile_position != tile_info.tile_position || delivered.band != band {
            return Err(CacheError::UnexpectedTileFromSource {
                expected: format!("{time} {:?} band {band}", tile_info.tile_position),
                found: format!(
                    "{} {:?} band {}",
                    delivered.time, delivered.tile_position, delivered.band
                ),
            }
            .into());
        }

        // An operator whose time query does not match its tiles answers a step with another
        // time. Its tile is not this step's tile, so it is passed on, but not cached under the
        // step.
        if delivered.time != time {
            if !self.warned_time_mismatch {
                self.warned_time_mismatch = true;
                tracing::warn!(
                    "Operator {:?} answered time step {time} with tile time {}; its tiles are not cached",
                    query.operator,
                    delivered.time
                );
            }
            return Ok(delivered);
        }

        // Compressing a tile into the cache must not hold up the stream: insert beside it, with
        // at most the read-ahead of inserts at a time, which bounds the tiles held for them.
        while self.inserts.front().is_some_and(JoinHandle::is_finished) {
            self.inserts.pop_front();
        }
        if self.inserts.len() >= query.planning.tile_read_ahead.get()
            && let Some(oldest) = self.inserts.pop_front()
        {
            // a failed insert only costs a recomputation later
            let _ = oldest.await;
        }
        let cache = query.cache.clone();
        let key = tile_key(query.operator, band, time, tile_info);
        let tile = T::map_tile_to_enum(delivered.clone());
        self.inserts.push_back(tokio::spawn(async move {
            if let Err(err) = cache.insert(key, tile).await {
                tracing::warn!("Failed to populate raster cache: {err}");
            }
        }));

        Ok(delivered)
    }
}

fn tile_key(
    operator: &CanonicOperatorName,
    band: u32,
    time: TimeInterval,
    tile: &TileInformation,
) -> CacheKey {
    CacheKey::Tile((
        operator.clone(),
        band,
        time,
        tile.global_upper_left_pixel_idx(),
    ))
}

#[cfg(test)]
mod tests {
    use super::super::{RasterCacheQueryProcessor, TypedRasterTile2D};
    use super::*;
    use crate::engine::{
        MockExecutionContext, ProcessingGraphOperatorPath, QueryProcessor, RasterBandDescriptor,
        RasterBandDescriptors, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
        SpatialGridDescriptor, TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use async_trait::async_trait;
    use futures::TryStreamExt;
    use geoengine_datatypes::primitives::{CacheHint, Coordinate2D, Measurement, TimeInstance};
    use geoengine_datatypes::raster::TilesEqualIgnoringCacheHint;
    use geoengine_datatypes::raster::{
        GeoTransform, Grid2D, GridBounds, GridShape2D, RasterDataType, TileIdx, TileSize,
        TilingSpecification,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use std::collections::HashSet;
    use std::num::NonZeroUsize;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const TIMES: usize = 4;
    const ROWS: usize = 5;
    const COLS: usize = 6;
    const BANDS: u32 = 2;
    const TILE: usize = 2;
    /// tiles of one time step of a full query with both bands: a window budget of one step
    const STEP: usize = ROWS * COLS * BANDS as usize;

    /// A cell of the query: time step, tile row, tile column, band.
    type Cell = (usize, usize, usize, u32);

    /// Records the queries that reach the child and how many of its streams are open.
    #[derive(Default)]
    struct QueryLog {
        queries: Mutex<Vec<RasterQueryRectangle>>,
        open: AtomicUsize,
        peak_open: AtomicUsize,
        /// tiles the child is computing at the same time, with `CountingSource::delay`
        computing: AtomicUsize,
        peak_computing: AtomicUsize,
        /// queries that set up their stream at the same time, which takes one `delay` too
        setting_up: AtomicUsize,
        peak_setting_up: AtomicUsize,
    }

    struct OpenGuard(Arc<QueryLog>);

    impl Drop for OpenGuard {
        fn drop(&mut self) {
            self.0.open.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct CountingSource {
        inner: BoxRasterQueryProcessor<u8>,
        log: Arc<QueryLog>,
        /// time each tile takes, so that tiles of parallel streams overlap
        delay: std::time::Duration,
        reads_ahead: bool,
        computes_bands_together: bool,
    }

    #[async_trait]
    impl QueryProcessor for CountingSource {
        type Output = RasterTile2D<u8>;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            self.log.queries.lock().unwrap().push(query.clone());
            let open = self.log.open.fetch_add(1, Ordering::SeqCst) + 1;
            self.log.peak_open.fetch_max(open, Ordering::SeqCst);
            let guard = OpenGuard(self.log.clone());

            if !self.delay.is_zero() {
                let setting_up = self.log.setting_up.fetch_add(1, Ordering::SeqCst) + 1;
                self.log
                    .peak_setting_up
                    .fetch_max(setting_up, Ordering::SeqCst);
                tokio::time::sleep(self.delay).await;
                self.log.setting_up.fetch_sub(1, Ordering::SeqCst);
            }
            let stream = self.inner.query(query, ctx).await?;
            let (log, delay) = (self.log.clone(), self.delay);
            Ok(stream
                .then(move |tile| {
                    let _open_while_the_stream_lives = &guard;
                    let log = log.clone();
                    async move {
                        if !delay.is_zero() {
                            let computing = log.computing.fetch_add(1, Ordering::SeqCst) + 1;
                            log.peak_computing.fetch_max(computing, Ordering::SeqCst);
                            tokio::time::sleep(delay).await;
                            log.computing.fetch_sub(1, Ordering::SeqCst);
                        }
                        tile
                    }
                })
                .boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            self.inner.result_descriptor()
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for CountingSource {
        type RasterType = u8;

        fn reads_ahead(&self) -> bool {
            self.reads_ahead
        }

        fn computes_bands_together(&self) -> bool {
            self.computes_bands_together
        }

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

    fn time_step(t: usize) -> TimeInterval {
        let start = i64::try_from(t).unwrap() * 10;
        TimeInterval::new_unchecked(
            TimeInstance::from_millis_unchecked(start),
            TimeInstance::from_millis_unchecked(start + 10),
        )
    }

    fn geo_transform() -> GeoTransform {
        GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.)
    }

    fn tiling() -> TilingSpecification {
        TilingSpecification::new(TileSize::new_unchecked(TILE, TILE))
    }

    /// Every tile of the fixture has its own value, so a tile in the wrong place shows.
    fn fixture_tile((t, r, c, b): Cell) -> RasterTile2D<u8> {
        let value =
            u8::try_from((((t * ROWS + r) * COLS + c) * BANDS as usize + b as usize) % 250 + 1)
                .unwrap();
        RasterTile2D::new_with_tile_info(
            time_step(t),
            TileInformation {
                global_geo_transform: geo_transform(),
                tile_position: TileIdx::new_y_x(r as isize, c as isize),
                tile_size: TileSize::new_unchecked(TILE, TILE),
            },
            b,
            Grid2D::new_filled(GridShape2D::new_2d(TILE, TILE), value).into(),
            CacheHint::max_duration(),
        )
    }

    fn all_cells() -> impl Iterator<Item = Cell> {
        cells_with_bands(BANDS)
    }

    fn cells_with_bands(bands: u32) -> impl Iterator<Item = Cell> {
        (0..TIMES).flat_map(move |t| {
            (0..ROWS).flat_map(move |r| {
                (0..COLS).flat_map(move |c| (0..bands).map(move |b| (t, r, c, b)))
            })
        })
    }

    struct Fixture {
        exe_ctx: MockExecutionContext,
        source: BoxRasterQueryProcessor<u8>,
    }

    async fn fixture() -> Fixture {
        fixture_with_bands(BANDS).await
    }

    async fn fixture_with_bands(bands: u32) -> Fixture {
        let bounds = GridBoundingBox2D::new(
            [0, 0],
            [(ROWS * TILE) as isize - 1, (COLS * TILE) as isize - 1],
        )
        .unwrap();
        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(
                time_step(0).start(),
                time_step(TIMES - 1).end(),
            ))),
            spatial_grid: SpatialGridDescriptor::source_from_parts(geo_transform(), bounds),
            bands: RasterBandDescriptors::new(
                (0..bands)
                    .map(|b| RasterBandDescriptor::new(format!("band {b}"), Measurement::Unitless))
                    .collect(),
            )
            .unwrap(),
        };
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(tiling());
        let source = MockRasterSource {
            params: MockRasterSourceParams {
                data: cells_with_bands(bands).map(fixture_tile).collect(),
                result_descriptor,
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .get_u8()
        .unwrap();
        Fixture { exe_ctx, source }
    }

    fn operator_name() -> CanonicOperatorName {
        CanonicOperatorName::new(&"merge-test").unwrap()
    }

    fn full_query(bands: &[u32]) -> RasterQueryRectangle {
        RasterQueryRectangle::new(
            GridBoundingBox2D::new(
                [0, 0],
                [(ROWS * TILE) as isize - 1, (COLS * TILE) as isize - 1],
            )
            .unwrap(),
            TimeInterval::new_unchecked(time_step(0).start(), time_step(TIMES - 1).end()),
            BandSelection::new(bands.to_vec()).unwrap(),
        )
    }

    struct Run {
        tiles: Vec<RasterTile2D<u8>>,
        queries: Vec<RasterQueryRectangle>,
        peak_open: usize,
        peak_computing: usize,
        peak_setting_up: usize,
        cache: Arc<NewRasterCacheEnum>,
    }

    /// A cache over the fixture whose child counts its queries, with one child query computing
    /// at a time and the adapters' budget at 1, so that the stripe tests fail if the cache takes
    /// its permits from it.
    async fn setup(
        planning: ChildQueryPlanning,
        delay: std::time::Duration,
        reads_ahead: bool,
    ) -> (
        BoxRasterQueryProcessor<u8>,
        crate::engine::MockQueryContext,
        Arc<QueryLog>,
    ) {
        let Fixture { exe_ctx, source } = fixture().await;
        let log = Arc::new(QueryLog::default());
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(CountingSource {
                inner: source,
                log: log.clone(),
                delay,
                reads_ahead,
                computes_bands_together: false,
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning),
        ));
        ctx.raster_cache_parallelism = crate::engine::QueryParallelism::new(NonZeroUsize::MIN);
        ctx.parallelism = crate::engine::QueryParallelism::new(NonZeroUsize::MIN);
        (processor, ctx, log)
    }

    /// Queries the cache over the fixture, with the cells for which `cached` holds in the cache.
    async fn run(
        cached: &dyn Fn(Cell) -> bool,
        bands: &[u32],
        planning: ChildQueryPlanning,
        parallelism: usize,
        delay: std::time::Duration,
    ) -> Run {
        let (processor, mut ctx, log) = setup(planning, delay, false).await;
        let cache = ctx.new_raster_cache.clone().expect("set up");
        for cell in all_cells().filter(|&cell| cached(cell)) {
            let tile = fixture_tile(cell);
            let key = tile_key(
                &operator_name(),
                cell.3,
                tile.time,
                &tile.tile_information(),
            );
            cache
                .insert(key, TypedRasterTile2D::U8(tile))
                .await
                .unwrap();
        }
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(parallelism).unwrap());

        let tiles = processor
            .query(full_query(bands), &ctx)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(
            log.open.load(Ordering::SeqCst),
            0,
            "no child stream outlives the query"
        );
        Run {
            tiles,
            queries: log.queries.lock().unwrap().clone(),
            peak_open: log.peak_open.load(Ordering::SeqCst),
            peak_computing: log.peak_computing.load(Ordering::SeqCst),
            peak_setting_up: log.peak_setting_up.load(Ordering::SeqCst),
            cache,
        }
    }

    fn planning(max_open: usize, window_tiles: usize) -> ChildQueryPlanning {
        ChildQueryPlanning {
            max_open_child_queries: NonZeroUsize::new(max_open).unwrap(),
            plan_window_tiles: NonZeroUsize::new(window_tiles).unwrap(),
            // small, so the tests also cover a full read-ahead
            tile_read_ahead: NonZeroUsize::new(3).unwrap(),
            // unused: the tests set the query context's budget
            parallel_child_queries: NonZeroUsize::new(1).unwrap(),
        }
    }

    /// The cells a child query asks for, by the fixture's tiling and time steps.
    fn cells_of(query: &RasterQueryRectangle) -> Vec<Cell> {
        let bounds = query.spatial_bounds();
        let [r0, c0] = *bounds.min_index().inner();
        let [r1, c1] = *bounds.max_index().inner();
        let tile = TILE as isize;
        let mut cells = Vec::new();
        for t in (0..TIMES).filter(|&t| time_step(t).intersects(&query.time_interval())) {
            for r in r0 / tile..=r1 / tile {
                for c in c0 / tile..=c1 / tile {
                    for &b in query.attributes().as_slice() {
                        cells.push((t, r as usize, c as usize, b));
                    }
                }
            }
        }
        cells
    }

    /// Checks that the cached stream equals the uncached one, that the child computed every
    /// missing cell exactly once, that every queried cell is cached afterwards, and the bound.
    async fn check(
        cached: &dyn Fn(Cell) -> bool,
        bands: &[u32],
        planning: ChildQueryPlanning,
    ) -> Run {
        check_parallel(cached, bands, planning, 1).await
    }

    /// [`check`] with `parallelism` permits for the query, and so column stripes.
    async fn check_parallel(
        cached: &dyn Fn(Cell) -> bool,
        bands: &[u32],
        planning: ChildQueryPlanning,
        parallelism: usize,
    ) -> Run {
        let result = run(
            cached,
            bands,
            planning,
            parallelism,
            std::time::Duration::ZERO,
        )
        .await;

        assert_fixture_tiles(&result.tiles, &full_query(bands));

        let mut requested = HashSet::new();
        for query in &result.queries {
            for cell in cells_of(query) {
                assert!(requested.insert(cell), "cell {cell:?} requested twice");
            }
        }
        let missing: HashSet<Cell> = all_cells()
            .filter(|cell| bands.contains(&cell.3) && !cached(*cell))
            .collect();
        assert_eq!(
            requested, missing,
            "the child computes exactly the missing cells"
        );

        assert!(result.peak_open <= planning.max_open_child_queries.get());

        for cell in all_cells().filter(|cell| bands.contains(&cell.3)) {
            let tile = fixture_tile(cell);
            let key = tile_key(
                &operator_name(),
                cell.3,
                tile.time,
                &tile.tile_information(),
            );
            assert!(
                result.cache.get(&key).await.unwrap().is_some(),
                "cell {cell:?} is cached"
            );
        }

        result
    }

    #[tokio::test]
    async fn it_sends_one_query_per_time_step_when_cold() {
        let result = check(&|_| false, &[0, 1], planning(16, STEP)).await;
        assert_eq!(result.queries.len(), TIMES);
        assert_eq!(
            result.queries[0],
            RasterQueryRectangle::new(
                full_query(&[0, 1]).spatial_bounds(),
                time_step(0),
                BandSelection::new(vec![0, 1]).unwrap(),
            )
        );
    }

    #[tokio::test]
    async fn it_spans_the_time_steps_of_a_window() {
        let cold = check(&|_| false, &[0, 1], planning(16, TIMES * STEP)).await;
        assert_eq!(cold.queries.len(), 1);
        assert_eq!(cold.queries[0], full_query(&[0, 1]));

        // windows of 3 steps: steps 0-2, then step 3
        assert_eq!(
            check(&|_| false, &[0, 1], planning(16, 3 * STEP))
                .await
                .queries
                .len(),
            2
        );

        // a cached step splits the series
        let gap = check(&|(t, _, _, _)| t == 1, &[0, 1], planning(16, TIMES * STEP)).await;
        assert_eq!(gap.queries.len(), 2);
    }

    #[tokio::test]
    async fn it_takes_whole_time_steps_up_to_the_tile_budget() {
        let queries = |bands: &'static [u32], window| async move {
            check(&|_| false, bands, planning(16, window))
                .await
                .queries
                .len()
        };
        let one_band_step = ROWS * COLS;
        assert_eq!(queries(&[0], TIMES * one_band_step).await, 1, "all steps");
        assert_eq!(queries(&[0], TIMES * one_band_step - 1).await, 2, "3 + 1");
        assert_eq!(
            queries(&[0], 1).await,
            TIMES * ROWS,
            "at least one row of a step"
        );
        // two bands make a step twice as large
        assert_eq!(queries(&[0, 1], TIMES * one_band_step).await, 2, "2 + 2");
    }

    #[tokio::test]
    async fn it_looks_up_a_step_larger_than_the_window_in_bands_of_rows() {
        // two rows of both bands: the 5 rows of a step are windows of 2, 2 and 1 rows
        let window = 2 * COLS * BANDS as usize;
        let (processor, ctx, log) =
            setup(planning(16, window), std::time::Duration::ZERO, false).await;
        let cache = ctx.new_raster_cache.clone().unwrap();
        let query = full_query(&[0, 1]);

        let mut stream = processor.query(query.clone(), &ctx).await.unwrap();
        let mut tiles = vec![stream.next().await.unwrap().unwrap()];
        let stats = cache.stats();
        assert_eq!(
            stats.hits + stats.misses,
            window as u64,
            "the first tile comes before the later rows are looked up"
        );

        tiles.extend(stream.try_collect::<Vec<_>>().await.unwrap());
        assert_fixture_tiles(&tiles, &query);
        assert_eq!(
            log.queries.lock().unwrap().len(),
            3 * TIMES,
            "one box per window"
        );
    }

    #[tokio::test]
    async fn it_splits_a_cold_row_into_one_stripe_per_permit() {
        // 4 permits: the box the merge needs and 3 more, over 6 columns: stripes of 2
        let result = check_parallel(&|_| false, &[0, 1], planning(16, STEP), 4).await;
        assert_eq!(result.queries.len(), 3 * TIMES);
        assert!(result.queries.iter().all(|q| {
            let bounds = q.spatial_bounds();
            bounds.max_index().inner()[1] - bounds.min_index().inner()[1] + 1 == 2 * TILE as isize
        }));

        // no slots for interleaved stripes: one box per step as without permits
        let narrow = check_parallel(&|_| false, &[0, 1], planning(1, STEP), 4).await;
        assert_eq!(narrow.queries.len(), TIMES);
    }

    #[tokio::test]
    async fn it_does_not_stripe_over_a_child_that_reads_ahead() {
        let (processor, mut ctx, log) =
            setup(planning(16, STEP), std::time::Duration::ZERO, true).await;
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(4).unwrap());

        let tiles = collect(&processor, full_query(&[0, 1]), &ctx).await;

        assert_fixture_tiles(&tiles, &full_query(&[0, 1]));
        assert_eq!(log.queries.lock().unwrap().len(), TIMES, "one box per step");
    }

    #[tokio::test]
    async fn it_does_not_stripe_over_a_type_conversion_of_a_child_that_reads_ahead() {
        let Fixture { exe_ctx, source } = fixture().await;
        let log = Arc::new(QueryLog::default());
        let conversion = crate::processing::RasterTypeConversionQueryProcessor::<_, u8, u8>::new(
            CountingSource {
                inner: source,
                log: log.clone(),
                delay: std::time::Duration::ZERO,
                reads_ahead: true,
                computes_bands_together: false,
            },
        );
        let processor =
            RasterCacheQueryProcessor::<u8>::boxed_new(Box::new(conversion), operator_name());
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning(16, STEP)),
        ));
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(4).unwrap());

        let tiles = collect(&processor, full_query(&[0, 1]), &ctx).await;

        assert_fixture_tiles(&tiles, &full_query(&[0, 1]));
        assert_eq!(log.queries.lock().unwrap().len(), TIMES, "one box per step");
    }

    #[tokio::test]
    async fn it_computes_stripes_in_parallel_within_the_permits() {
        let delay = std::time::Duration::from_millis(2);
        let sequential = run(&|_| false, &[0], planning(16, ROWS * COLS), 1, delay).await;
        assert_eq!(
            sequential.peak_computing, 1,
            "one permit: one tile at a time"
        );

        let parallel = run(&|_| false, &[0], planning(16, ROWS * COLS), 3, delay).await;
        assert!(
            parallel.peak_computing > 1,
            "stripes compute at the same time"
        );
        assert!(
            parallel.peak_computing <= 3,
            "{} tiles at once",
            parallel.peak_computing
        );
        assert!(
            parallel.peak_setting_up > 1,
            "stripes set up at the same time"
        );
    }

    /// The cache over the fixture with `permits` and a delay per tile, so that pieces overlap,
    /// and a window of `window_tiles`: one step of the query, so that its boxes span no steps.
    async fn setup_pieces(
        permits: usize,
        window_tiles: usize,
    ) -> (
        BoxRasterQueryProcessor<u8>,
        crate::engine::MockQueryContext,
        Arc<QueryLog>,
    ) {
        let delay = std::time::Duration::from_millis(2);
        let (processor, mut ctx, log) = setup(planning(16, window_tiles), delay, false).await;
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(permits).unwrap());
        (processor, ctx, log)
    }

    #[tokio::test]
    async fn it_computes_a_column_in_pieces_of_rows_within_the_permits() {
        let (processor, ctx, log) = setup_pieces(3, ROWS * 2).await;
        let query = columns_query(0..1, &[0, 1]);

        let tiles = collect(&processor, query.clone(), &ctx).await;

        assert_fixture_tiles(&tiles, &query);
        assert_eq!(
            log.queries.lock().unwrap().len(),
            TIMES * ROWS,
            "a piece per row"
        );
        let peak = log.peak_computing.load(Ordering::SeqCst);
        assert!(peak > 1 && peak <= 3, "{peak} tiles at once");
    }

    #[tokio::test]
    async fn it_computes_the_bands_of_one_tile_in_pieces() {
        let (processor, ctx, log) = setup_pieces(2, 2).await;
        let query = RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [TILE as isize - 1, TILE as isize - 1]).unwrap(),
            full_query(&[0, 1]).time_interval(),
            BandSelection::new(vec![0, 1]).unwrap(),
        );

        let tiles = collect(&processor, query.clone(), &ctx).await;

        let uncached = collect(&fixture().await.source, query, &ctx).await;
        assert!(tiles.tiles_equal_ignoring_cache_hint(&uncached));
        assert_eq!(
            log.queries.lock().unwrap().len(),
            TIMES * 2,
            "a piece per band"
        );
        assert_eq!(log.peak_computing.load(Ordering::SeqCst), 2);
    }

    /// The cache over a fixture with `bands`, with `permits` and windows of one tile of a step,
    /// so that its boxes are one tile of `bands` and computed in chunks of bands.
    async fn setup_band_chunks(
        bands: u32,
        permits: usize,
        computes_bands_together: bool,
    ) -> (
        BoxRasterQueryProcessor<u8>,
        crate::engine::MockQueryContext,
        Arc<QueryLog>,
        RasterQueryRectangle,
    ) {
        let Fixture { exe_ctx, source } = fixture_with_bands(bands).await;
        let log = Arc::new(QueryLog::default());
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(CountingSource {
                inner: source,
                log: log.clone(),
                delay: std::time::Duration::ZERO,
                reads_ahead: false,
                computes_bands_together,
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default()
                .with_child_query_planning(planning(16, bands as usize)),
        ));
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(permits).unwrap());
        let query = RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [TILE as isize - 1, TILE as isize - 1]).unwrap(),
            full_query(&[0]).time_interval(),
            BandSelection::new((0..bands).collect()).unwrap(),
        );
        (processor, ctx, log, query)
    }

    #[tokio::test]
    async fn it_computes_uneven_chunks_of_bands() {
        // one permit beside the current piece: chunks of bands 0 and 1, and of band 2
        let (processor, ctx, log, query) = setup_band_chunks(3, 2, false).await;

        let tiles = collect(&processor, query.clone(), &ctx).await;

        let uncached = collect(&fixture_with_bands(3).await.source, query, &ctx).await;
        assert!(tiles.tiles_equal_ignoring_cache_hint(&uncached));
        let chunks: Vec<Vec<u32>> = log
            .queries
            .lock()
            .unwrap()
            .iter()
            .map(|q| q.attributes().as_vec())
            .collect();
        assert_eq!(chunks, [&[0, 1][..], &[2]].repeat(TIMES));
        let stats = ctx.new_raster_cache.as_ref().unwrap().stats();
        assert_eq!(
            stats.box_queries,
            chunks.len() as u64,
            "a child query per chunk"
        );
    }

    #[tokio::test]
    async fn it_gives_back_the_permits_that_chunks_of_bands_do_not_use() {
        // two permits beside the current piece: two chunks of two bands, which need one
        let (processor, ctx, _, query) = setup_band_chunks(4, 3, false).await;

        let mut stream = processor.query(query, &ctx).await.unwrap();
        stream.next().await.unwrap().unwrap();

        let available = std::iter::from_fn(|| ctx.raster_cache_parallelism().try_acquire())
            .collect::<Vec<_>>()
            .len();
        assert_eq!(available, 1);
    }

    #[tokio::test]
    async fn it_does_not_chunk_the_bands_of_a_child_that_computes_them_together() {
        let (processor, ctx, log, query) = setup_band_chunks(3, 3, true).await;

        let tiles = collect(&processor, query.clone(), &ctx).await;

        let uncached = collect(&fixture_with_bands(3).await.source, query.clone(), &ctx).await;
        assert!(tiles.tiles_equal_ignoring_cache_hint(&uncached));
        let queries = log.queries.lock().unwrap();
        assert_eq!(queries.len(), TIMES, "one query per step");
        assert!(queries.iter().all(|q| q.attributes() == query.attributes()));
    }

    #[tokio::test]
    async fn it_gives_the_permits_of_pieces_back_when_dropped() {
        let (processor, ctx, _) = setup_pieces(3, ROWS * 2).await;
        let available = || {
            std::iter::from_fn(|| ctx.raster_cache_parallelism().try_acquire())
                .collect::<Vec<_>>()
                .len()
        };

        let mut stream = processor
            .query(columns_query(0..1, &[0, 1]), &ctx)
            .await
            .unwrap();
        stream.next().await.unwrap().unwrap();
        assert_eq!(available(), 0, "the pieces beside the current one hold all");
        drop(stream);

        assert_eq!(
            available(),
            2,
            "all permits, as the current piece needs none"
        );
    }

    /// A child whose tiles of column 0 below row 0 need more than one poll, and whose tiles of
    /// column 1 wait until one of those is computed.
    struct GatedSource {
        inner: BoxRasterQueryProcessor<u8>,
        column_0_computed: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl QueryProcessor for GatedSource {
        type Output = RasterTile2D<u8>;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            let gate = self.column_0_computed.clone();
            Ok(self
                .inner
                .query(query, ctx)
                .await?
                .then(move |tile| {
                    let gate = gate.clone();
                    async move {
                        let [row, col] = *tile
                            .as_ref()
                            .expect("fixture")
                            .tile_position
                            .grid_idx()
                            .inner();
                        if col == 0 && row > 0 {
                            tokio::task::yield_now().await;
                            gate.store(true, Ordering::SeqCst);
                        } else if col == 1 {
                            while !gate.load(Ordering::SeqCst) {
                                tokio::task::yield_now().await;
                            }
                        }
                        tile
                    }
                })
                .boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            self.inner.result_descriptor()
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for GatedSource {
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

    #[tokio::test]
    async fn it_computes_the_pieces_of_a_box_while_the_merge_waits_on_a_stripe() {
        let Fixture { exe_ctx, source } = fixture().await;
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(GatedSource {
                inner: source,
                column_0_computed: Arc::default(),
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning(16, ROWS * 2)),
        ));
        // one permit for the stripe of column 1, two for pieces of column 0
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(3).unwrap());
        let query = columns_query(0..2, &[0]);

        let tiles = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            collect(&processor, query.clone(), &ctx),
        )
        .await
        .expect("the pieces of column 0 go on while the merge waits on column 1");

        assert_fixture_tiles(&tiles, &query);
    }

    #[tokio::test]
    async fn it_ends_at_an_error_in_a_later_piece() {
        let Fixture { exe_ctx, source } = fixture().await;
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(AlteringSource(source, |tiles| {
                tiles
                    .into_iter()
                    .map(|tile| {
                        tile.and_then(|tile| {
                            if tile.tile_position.grid_idx().inner()[0] == 3 {
                                Err(crate::error::Error::NotYetImplemented)
                            } else {
                                Ok(tile)
                            }
                        })
                    })
                    .collect()
            })),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning(16, ROWS * 2)),
        ));
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(4).unwrap());

        let results: Vec<Result<RasterTile2D<u8>>> = processor
            .query(columns_query(0..1, &[0, 1]), &ctx)
            .await
            .unwrap()
            .collect()
            .await;

        // rows 0 to 2 of the first step with both bands, then the error of row 3
        assert_eq!(results.len(), 7);
        assert!(results[..6].iter().all(Result::is_ok));
        assert!(matches!(
            results[6],
            Err(crate::error::Error::NotYetImplemented)
        ));
    }

    #[tokio::test]
    async fn it_queries_only_the_missing_band() {
        let result = check(&|(_, _, _, b)| b == 1, &[0, 1], planning(16, STEP)).await;
        assert_eq!(result.queries.len(), TIMES);
        assert!(
            result
                .queries
                .iter()
                .all(|q| q.attributes().as_slice() == [0])
        );
    }

    #[tokio::test]
    async fn it_merges_random_cache_states() {
        let mut rng = StdRng::seed_from_u64(11);
        for round in 0..24 {
            let share = [0.1, 0.5, 0.9][round % 3];
            let cached: HashSet<Cell> = all_cells().filter(|_| rng.random_bool(share)).collect();
            let bands: &[u32] = [&[0, 1][..], &[0], &[1]][round % 3];
            for max_open in [1, 2, 4] {
                // less than a step, steps of both bands, 3 steps of one band, 3 of both
                for window in [1, 100, 3 * STEP] {
                    for parallelism in [1, 4] {
                        check_parallel(
                            &|cell| cached.contains(&cell),
                            bands,
                            planning(max_open, window),
                            parallelism,
                        )
                        .await;
                    }
                }
            }
        }
    }

    /// A child that changes the tiles of its source, e.g. their order.
    struct AlteringSource(BoxRasterQueryProcessor<u8>, fn(Tiles) -> Tiles);

    type Tiles = Vec<Result<RasterTile2D<u8>>>;

    #[async_trait]
    impl QueryProcessor for AlteringSource {
        type Output = RasterTile2D<u8>;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Self::Output>>> {
            let tiles: Vec<_> = self.0.query(query, ctx).await?.collect().await;
            Ok(futures::stream::iter((self.1)(tiles)).boxed())
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            self.0.result_descriptor()
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for AlteringSource {
        type RasterType = u8;

        async fn _time_query<'a>(
            &'a self,
            query: TimeInterval,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            self.0.time_query(query, ctx).await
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
    async fn it_fails_on_a_tile_out_of_order_and_caches_nothing_wrong() {
        let Fixture { exe_ctx, source } = fixture().await;
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(AlteringSource(source, |mut tiles| {
                tiles.reverse();
                tiles
            })),
            operator_name(),
        );
        let cache = Arc::new(NewRasterCacheEnum::test_default());
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(cache.clone());

        let results: Vec<Result<RasterTile2D<u8>>> = processor
            .query(full_query(&[0, 1]), &ctx)
            .await
            .unwrap()
            .collect()
            .await;

        assert_eq!(results.len(), 1, "the stream ends at the error");
        assert!(
            matches!(
                results[0],
                Err(crate::error::Error::Cache {
                    source: CacheError::UnexpectedTileFromSource { .. }
                })
            ),
            "{:?}",
            results[0]
        );
        assert_eq!(cache.stats().stored, 0);
    }

    #[tokio::test]
    async fn it_passes_on_but_does_not_cache_tiles_of_another_time() {
        let Fixture { exe_ctx, source } = fixture().await;
        // like an absolute time shift: the tiles' times are not the steps of the time query
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(AlteringSource(source, |tiles| {
                tiles
                    .into_iter()
                    .map(|tile| {
                        tile.map(|mut tile| {
                            tile.time =
                                TimeInterval::new_unchecked(tile.time.start(), tile.time.end() + 1);
                            tile
                        })
                    })
                    .collect()
            })),
            operator_name(),
        );
        let cache = Arc::new(NewRasterCacheEnum::test_default());
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(cache.clone());

        let tiles: Vec<RasterTile2D<u8>> = processor
            .query(full_query(&[0, 1]), &ctx)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(tiles.len(), TIMES * ROWS * COLS * 2);
        assert_eq!(tiles[0].time.end(), time_step(0).end() + 1);
        assert_eq!(cache.stats().stored, 0);
    }

    /// The query over tile columns `cols`, all rows, steps and `bands`.
    fn columns_query(cols: std::ops::Range<usize>, bands: &[u32]) -> RasterQueryRectangle {
        RasterQueryRectangle::new(
            GridBoundingBox2D::new(
                [0, (cols.start * TILE) as isize],
                [(ROWS * TILE) as isize - 1, (cols.end * TILE) as isize - 1],
            )
            .unwrap(),
            full_query(bands).time_interval(),
            BandSelection::new(bands.to_vec()).unwrap(),
        )
    }

    /// Checks that `tiles` are the fixture's tiles of `query`, in stream order.
    fn assert_fixture_tiles(tiles: &[RasterTile2D<u8>], query: &RasterQueryRectangle) {
        let bounds = query.spatial_bounds();
        let (c0, c1) = (
            bounds.min_index().inner()[1] as usize / TILE,
            bounds.max_index().inner()[1] as usize / TILE,
        );
        let expected: Vec<Cell> = (0..TIMES)
            .flat_map(|t| (0..ROWS).flat_map(move |r| (c0..=c1).map(move |c| (t, r, c))))
            .flat_map(|(t, r, c)| {
                query
                    .attributes()
                    .as_vec()
                    .into_iter()
                    .map(move |b| (t, r, c, b))
            })
            .collect();
        assert_eq!(tiles.len(), expected.len());
        for (got, &cell) in tiles.iter().zip(&expected) {
            let mut want = fixture_tile(cell);
            want.cache_hint = got.cache_hint;
            assert_eq!(got, &want, "cell {cell:?}");
        }
    }

    async fn collect(
        processor: &BoxRasterQueryProcessor<u8>,
        query: RasterQueryRectangle,
        ctx: &crate::engine::MockQueryContext,
    ) -> Vec<RasterTile2D<u8>> {
        processor
            .query(query, ctx)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    /// Concurrent queries share the tiles that are in the cache, not running computations: each
    /// computes what it misses when it looks, because another query computes its tiles only as
    /// fast as its own consumer pulls.
    #[tokio::test]
    async fn it_answers_concurrent_queries_for_the_same_tiles() {
        let delay = std::time::Duration::from_millis(1);
        for window in [STEP, TIMES * STEP] {
            let (processor, ctx, _) = setup(planning(16, window), delay, false).await;
            // also one of a single band, whose stream skips every other tile of the others
            let (both, one) = (full_query(&[0, 1]), full_query(&[1]));

            // and one that overlaps them in part
            let part = columns_query(2..6, &[0, 1]);

            let (a, b, c, d) = tokio::join!(
                collect(&processor, both.clone(), &ctx),
                collect(&processor, both.clone(), &ctx),
                collect(&processor, one.clone(), &ctx),
                collect(&processor, part.clone(), &ctx)
            );

            assert_fixture_tiles(&a, &both);
            assert_fixture_tiles(&b, &both);
            assert_fixture_tiles(&c, &one);
            assert_fixture_tiles(&d, &part);
        }
    }

    /// A query whose consumer stopped reading holds nothing that another query needs.
    #[tokio::test]
    async fn it_does_not_wait_for_a_query_that_does_not_go_on() {
        let (processor, ctx, _) =
            setup(planning(16, TIMES * STEP), std::time::Duration::ZERO, false).await;
        let query = full_query(&[0, 1]);

        let mut stalled = processor.query(query.clone(), &ctx).await.unwrap();
        stalled.next().await.unwrap().unwrap();

        let tiles = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            collect(&processor, query.clone(), &ctx),
        )
        .await
        .expect("the second query computes the tiles itself");
        assert_fixture_tiles(&tiles, &query);
        drop(stalled);
    }

    #[tokio::test]
    async fn it_releases_child_streams_when_dropped_midway() {
        let (processor, mut ctx, log) = setup(
            ChildQueryPlanning::default(),
            std::time::Duration::ZERO,
            false,
        )
        .await;
        ctx.raster_cache_parallelism =
            crate::engine::QueryParallelism::new(NonZeroUsize::new(4).unwrap());

        let mut stream = processor.query(full_query(&[0, 1]), &ctx).await.unwrap();
        stream.next().await.unwrap().unwrap();
        // the box the merge needs and, with the context's permits, the stripes beside it
        assert!(log.open.load(Ordering::SeqCst) > 0);
        drop(stream);
        assert_eq!(log.open.load(Ordering::SeqCst), 0);

        // the next query serves the cached tile and computes the rest
        let tiles: Vec<_> = processor
            .query(full_query(&[0, 1]), &ctx)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tiles.len(), TIMES * ROWS * COLS * 2);
    }
}
