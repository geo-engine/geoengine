//! Answers a query of the raster cache: cached tiles from the cache, missing ones from box queries
//! to the child operator (planned by [`super::plan`]), merged into one stream in Geo Engine's tile
//! order (time, tile row, tile column, band).

use super::TypedRasterTile2D;
use super::claims::ClaimGuard;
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
use futures::StreamExt;
use futures::stream::BoxStream;
use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle, TimeInterval};
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel, RasterTile2D, TileInformation};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tokio::sync::watch;
use tokio::task::JoinHandle;

type CachedEntry = Arc<SizeTrackedEntry<TypedCompressedRasterTile2D>>;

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
        window: None,
        done: false,
    };
    futures::stream::unfold(merge, |mut merge| async move {
        let tile = merge.next_tile().await?;
        Some((tile, merge))
    })
    .boxed()
}

struct Merge<'a, T: Pixel> {
    query: CacheQuery<'a, T>,
    time_steps: BoxStream<'a, Result<TimeInterval>>,
    window: Option<Window<'a, T>>,
    /// set after the last tile or the first error: the stream ends there
    done: bool,
}

/// The time steps that the cache looks up and plans together.
struct Window<'a, T: Pixel> {
    times: Vec<TimeInterval>,
    plan: PlanGrid,
    /// per cell (tile in stream order × band position): the cached entry, taken when it is
    /// emitted. Holding it pins the entry, so it cannot be evicted before its turn.
    hits: Vec<Option<CachedEntry>>,
    /// per cell: the claim of another query that is computing the tile, see [`super::claims`]
    claimed: Vec<Option<watch::Receiver<()>>>,
    /// per cell: this query's claim on a tile it computes, until its box takes it
    own_claims: Vec<Option<ClaimGuard>>,
    /// decompressions of the next cached tiles, in cell order, started ahead of the merge
    loads: VecDeque<(usize, JoinHandle<Result<TypedRasterTile2D>>)>,
    /// the first cell whose cached tile has no load started yet
    next_load: usize,
    /// inserts of new tiles into the cache, which run beside the merge
    inserts: VecDeque<JoinHandle<()>>,
    /// whether the window warned about a tile whose time is not its step's
    warned_time_mismatch: bool,
    /// whether a wait for another query's claim ran out: the window waits no more, so a stalled
    /// claimant costs one `max_claim_wait`, not one per tile it claimed
    claim_wait_expired: bool,
    /// per planned box, by id: its child stream while it is open
    boxes: Vec<Option<OpenBox<'a, T>>>,
    open: usize,
    next_cell: usize,
    /// `next_cell` for the claims of this window, see [`super::claims`]
    progress: Arc<AtomicUsize>,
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
    /// A stripe beside the box the merge needs reads ahead with one of the query's permits, so
    /// stripes run in parallel within [`crate::engine::QueryParallelism`]. Other boxes are only
    /// polled when the merge needs their tile: measured, reading ahead in a single stream did
    /// not pay, as the child (e.g. a GDAL source) reads ahead itself.
    permit: Option<ParallelismPermit>,
    /// the claims on its tiles that it has not delivered yet, in delivery order
    claims: VecDeque<Option<ClaimGuard>>,
}

impl<'a, T> Merge<'a, T>
where
    T: Pixel + SupportedRasterDataType,
{
    async fn next_tile(&mut self) -> Option<Result<RasterTile2D<T>>> {
        if self.done {
            return None;
        }
        let result = self.try_next_tile().await;
        // a consumer stops at the first error, and after one the plan's state is not reliable
        self.done = !matches!(result, Ok(Some(_)));
        result.transpose()
    }

    async fn try_next_tile(&mut self) -> Result<Option<RasterTile2D<T>>> {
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

    /// Reads the next time steps and looks up all of their tiles. `None` after the last step.
    async fn next_window(&mut self) -> Result<Option<Window<'a, T>>> {
        let query = &self.query;

        // whole time steps that fit the tile budget, at least one
        let step_tiles = query.tiles.len() * query.bands.len();
        let window_steps = (query.planning.plan_window_tiles.get() / step_tiles.max(1)).max(1);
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

        let cells = times.len() * query.tiles.len() * query.bands.len();
        let mut hits = Vec::with_capacity(cells);
        let mut claimed = Vec::with_capacity(cells);
        let mut own_claims = Vec::with_capacity(cells);
        let mut missing_bands = Vec::with_capacity(times.len() * query.tiles.len());
        let use_claims = !query.planning.max_claim_wait.is_zero();
        let progress = Arc::new(AtomicUsize::new(0));
        let claims = query.cache.claims();
        for &time in &times {
            for tile in &query.tiles {
                let mut missing = Vec::new();
                for (position, &band) in query.bands.iter().enumerate() {
                    let key = tile_key(query, band, time, tile);
                    let entry = query.cache.get(&key).await?;
                    let cell = hits.len();
                    // Claim a missing tile at once, so that concurrent queries that look it up
                    // at the same time agree on who computes it. A tile another query claimed
                    // gets no box: the merge waits for it.
                    let (own, other) = match entry {
                        Some(_) => (None, None),
                        None if !use_claims => (None, None),
                        None => match claims.claim(key.clone(), &query.bands, &progress, cell) {
                            Some(own) => (Some(own), None),
                            None => (
                                None,
                                claims.waiter(
                                    &key,
                                    &query.bands,
                                    cell,
                                    query.planning.max_claim_lead,
                                ),
                            ),
                        },
                    };
                    if entry.is_none() && other.is_none() {
                        missing.push(position);
                    }
                    hits.push(entry);
                    claimed.push(other);
                    own_claims.push(own);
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
            [times.len(), query.rows, query.cols],
            joins_previous,
            missing_bands,
        );

        Ok(Some(Window {
            times,
            plan,
            hits,
            claimed,
            own_claims,
            loads: VecDeque::new(),
            next_load: 0,
            inserts: VecDeque::new(),
            warned_time_mismatch: false,
            claim_wait_expired: false,
            boxes: Vec::new(),
            open: 0,
            next_cell: 0,
            progress,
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
        let result = if let Some(released) = self.claimed[cell].take() {
            self.claimed_tile(query, released, tile, band_position)
                .await?
        } else if self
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
                None => self
                    .open_box(query, tile)
                    .await?
                    .expect("the merge can always open a box where it needs one, see `plan`"),
            };
            self.next_from_box(query, id, tile, band_position).await?
        };

        self.next_cell += 1;
        self.progress.store(self.next_cell, Ordering::Relaxed);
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
    /// they run in parallel with a buffer of one row each. `None` if no box fits in the open
    /// slots, which only happens ahead of the merge, see [`Self::claimed_tile`].
    async fn open_box(&mut self, query: &CacheQuery<'a, T>, tile: usize) -> Result<Option<usize>> {
        let max_open = query.planning.max_open_child_queries.get();
        let run = self.plan.row_run(tile);

        let mut permits = Vec::new();
        // Every stripe but the last is interleaved and must leave a slot free, see `plan`. A child
        // that reads ahead is parallel already: stripes would only add child queries (measured
        // with GDAL sources: a 6 step series took 40 instead of 30 ms with 8 stripes).
        while !query.source.reads_ahead()
            && permits.len() + 1 < run
            && self.open + permits.len() + 2 < max_open
        {
            match query.ctx.parallelism().try_acquire() {
                Some(permit) => permits.push(permit),
                None => break,
            }
        }
        let width_limit = run.div_ceil(permits.len() + 1);

        let Some(first) = self.start_box(query, tile, width_limit, None).await? else {
            return Ok(None);
        };

        // the stripes to the right of it, in the same row run
        for permit in permits {
            let Some(next) = self.plan.next_needing_box(tile) else {
                break;
            };
            if next >= tile + run
                || self
                    .start_box(query, next, width_limit, Some(permit))
                    .await?
                    .is_none()
            {
                break;
            }
        }

        Ok(Some(first))
    }

    /// Plans the box at `tile` if it fits in the open slots and starts its child query.
    async fn start_box(
        &mut self,
        query: &CacheQuery<'a, T>,
        tile: usize,
        width_limit: usize,
        permit: Option<ParallelismPermit>,
    ) -> Result<Option<usize>> {
        let Some(planned) = self.plan.plan_box(
            tile,
            self.open,
            query.planning.max_open_child_queries.get(),
            width_limit,
        ) else {
            return Ok(None);
        };

        let stream = query
            .source
            .query(self.box_query(query, &planned), query.ctx)
            .await?;
        let counters = query.cache.claims().counters();
        counters.box_queries.fetch_add(1, Ordering::Relaxed);

        debug_assert_eq!(planned.id, self.boxes.len(), "box ids count up from 0");
        let cells = planned.tile_count() * planned.bands.len();
        let mut claims = VecDeque::with_capacity(cells);
        for time in planned.times.clone() {
            for row in planned.rows.clone() {
                for col in planned.cols.clone() {
                    let tile = self.plan.index(time, row, col);
                    for &position in &planned.bands {
                        claims
                            .push_back(self.own_claims[tile * query.bands.len() + position].take());
                    }
                }
            }
        }
        self.boxes.push(Some(OpenBox {
            stream,
            buffer: VecDeque::new(),
            unread: cells,
            remaining: cells,
            read_ahead_limit: planned.cols.len() * planned.bands.len(),
            permit,
            claims,
        }));
        self.open += 1;
        Ok(Some(planned.id))
    }

    /// Polls the boxes that read ahead, and box `id` in any case, until each is pending or has
    /// its buffer full. All streams register the merge's waker, so a tile that is ready in any
    /// of them wakes it.
    fn fill_buffers(&mut self, cx: &mut Context<'_>, id: Option<usize>) {
        for (index, open_box) in self.boxes.iter_mut().enumerate() {
            let Some(open_box) = open_box else {
                continue;
            };
            if Some(index) != id && open_box.permit.is_none() {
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
    }

    /// Fills the buffers, see [`Self::fill_buffers`], and hands out the next tile of box `id`.
    fn poll_box(
        &mut self,
        cx: &mut Context<'_>,
        id: usize,
    ) -> Poll<Option<Result<RasterTile2D<T>>>> {
        self.fill_buffers(cx, Some(id));

        let open_box = self.boxes[id]
            .as_mut()
            .expect("a box is open until it delivered its last tile");
        match open_box.buffer.pop_front() {
            Some(item) => Poll::Ready(Some(item)),
            None if open_box.unread == 0 => Poll::Ready(None),
            None => Poll::Pending,
        }
    }

    fn box_query(&self, query: &CacheQuery<'a, T>, planned: &PlannedBox) -> RasterQueryRectangle {
        let upper_left = &query.tiles[planned.rows.start * query.cols + planned.cols.start];
        let lower_right = &query.tiles[(planned.rows.end - 1) * query.cols + planned.cols.end - 1];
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

        let open_box = self.boxes[id]
            .as_mut()
            .expect("a box is open until it delivered its last tile");
        open_box.remaining -= 1;
        let claim = open_box.claims.pop_front().flatten();
        if open_box.remaining == 0 {
            // finished: drop the stream and its permit, so its slot is free for the next box
            self.boxes[id] = None;
            self.open -= 1;
        }

        self.accept(query, delivered, tile, band_position, claim)
            .await
    }

    /// Waits until another query has computed the claimed tile and reads it from the cache, or
    /// computes it alone if it is not cached after all (not cacheable, the other query was
    /// dropped) or the wait takes longer than `max_claim_wait`.
    ///
    /// While it waits, the box of the next tile that this query misses already fills its buffer.
    /// Otherwise overlapping queries run one after the other: each waits for a tile of the one
    /// before it and computes its own tiles only afterwards (measured with five requests that
    /// share a tile with their neighbour: 190 ms instead of 62 ms).
    async fn claimed_tile(
        &mut self,
        query: &CacheQuery<'a, T>,
        mut released: watch::Receiver<()>,
        tile: usize,
        band_position: usize,
    ) -> Result<RasterTile2D<T>> {
        // Two queries can wait for each other across nested caches (see the plan doc); the
        // bound ends that with a duplicate tile.
        let counters = query.cache.claims().counters();
        if !self.claim_wait_expired {
            let start = std::time::Instant::now();
            let ahead = self.box_ahead(query, tile).await?;
            let wait = tokio::time::timeout(query.planning.max_claim_wait, released.changed());
            tokio::pin!(wait);
            let expired = std::future::poll_fn(|cx| {
                self.fill_buffers(cx, ahead);
                wait.as_mut().poll(cx).map(|released| released.is_err())
            })
            .await;
            if expired {
                self.claim_wait_expired = true;
            }
            counters.claim_waits.fetch_add(1, Ordering::Relaxed);
            counters
                .claim_wait_micros
                .fetch_add(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        }

        let time = self.times[tile / query.tiles.len()];
        let tile_info = &query.tiles[tile % query.tiles.len()];
        let band = query.bands[band_position];
        if let Some(entry) = query
            .cache
            .get(&tile_key(query, band, time, tile_info))
            .await?
        {
            return T::map_enum_to_tile(StorageFormat::load(entry).await?);
        }

        // a single-tile query outside the bound of open streams; it ends with this tile
        counters.claim_fallbacks.fetch_add(1, Ordering::Relaxed);
        let delivered = query
            .source
            .query(
                RasterQueryRectangle::new(
                    tile_info.global_pixel_bounds(),
                    time,
                    BandSelection::new_single(band),
                ),
                query.ctx,
            )
            .await?
            .next()
            .await
            .ok_or(CacheError::SourceProducedNoTile)??;
        self.accept(query, delivered, tile, band_position, None)
            .await
    }

    /// The box that delivers the next tile from `tile` on that this query misses (of `tile`
    /// itself it can miss another band), opened if it has none yet and one fits. Only this one box works ahead of the merge, so a waiting query
    /// polls one child stream without a permit, as a computing one does.
    async fn box_ahead(&mut self, query: &CacheQuery<'a, T>, tile: usize) -> Result<Option<usize>> {
        // a box is open until it delivered its last tile, so every box of a later tile is open
        let open_ahead = (tile..self.hits.len() / query.bands.len())
            .find_map(|next| Some((next, self.plan.owner(next)?)));
        match (self.plan.next_needing_box(tile), open_ahead) {
            (Some(next), Some((owned, id))) if owned < next => Ok(Some(id)),
            (Some(next), _) => self.open_box(query, next).await,
            (None, open_ahead) => Ok(open_ahead.map(|(_, id)| id)),
        }
    }

    /// Checks that `delivered` is the tile the stream needs at `tile` and `band_position`,
    /// starts caching it, and releases the claim on it once it is cached.
    async fn accept(
        &mut self,
        query: &CacheQuery<'a, T>,
        delivered: RasterTile2D<T>,
        tile: usize,
        band_position: usize,
        claim: Option<ClaimGuard>,
    ) -> Result<RasterTile2D<T>> {
        let time = self.times[tile / query.tiles.len()];
        let tile_info = &query.tiles[tile % query.tiles.len()];
        let band = query.bands[band_position];
        // The merge relies on the child's stream order: a tile at another position or band
        // means the order is broken, and it would be cached under another tile's key.
        if delivered.tile_position != tile_info.global_tile_position || delivered.band != band {
            return Err(CacheError::UnexpectedTileFromSource {
                expected: format!("{time} {:?} band {band}", tile_info.global_tile_position),
                found: format!(
                    "{} {:?} band {}",
                    delivered.time, delivered.tile_position, delivered.band
                ),
            }
            .into());
        }

        // Some operators answer a step with another time, e.g. an absolute time shift, whose
        // output depends on the query's interval. Their tile is not this step's tile, so it is
        // passed on as the old cache did, but not cached under the step.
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
        let key = tile_key(query, band, time, tile_info);
        let tile = T::map_tile_to_enum(delivered.clone());
        self.inserts.push_back(tokio::spawn(async move {
            if let Err(err) = cache.insert(key, tile).await {
                tracing::warn!("Failed to populate raster cache: {err}");
            }
            // waiters read the tile from the cache once it is released
            drop(claim);
        }));

        Ok(delivered)
    }
}

fn tile_key<T: Pixel>(
    query: &CacheQuery<'_, T>,
    band: u32,
    time: TimeInterval,
    tile: &TileInformation,
) -> CacheKey {
    CacheKey::Tile((
        query.operator.clone(),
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
    use geoengine_datatypes::raster::{
        GeoTransform, Grid2D, GridBounds, GridIdx2D, GridShape2D, RasterDataType,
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
        TilingSpecification::new(GridShape2D::new_2d(TILE, TILE))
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
                global_tile_position: GridIdx2D::new([r as isize, c as isize]),
                tile_size_in_pixels: GridShape2D::new_2d(TILE, TILE),
            },
            b,
            Grid2D::new_filled(GridShape2D::new_2d(TILE, TILE), value).into(),
            CacheHint::max_duration(),
        )
    }

    fn all_cells() -> impl Iterator<Item = Cell> {
        (0..TIMES).flat_map(|t| {
            (0..ROWS).flat_map(move |r| {
                (0..COLS).flat_map(move |c| (0..BANDS).map(move |b| (t, r, c, b)))
            })
        })
    }

    struct Fixture {
        exe_ctx: MockExecutionContext,
        source: BoxRasterQueryProcessor<u8>,
    }

    async fn fixture() -> Fixture {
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
                (0..BANDS)
                    .map(|b| RasterBandDescriptor::new(format!("band {b}"), Measurement::Unitless))
                    .collect(),
            )
            .unwrap(),
        };
        let exe_ctx = MockExecutionContext::new_with_tiling_spec(tiling());
        let source = MockRasterSource {
            params: MockRasterSourceParams {
                data: all_cells().map(fixture_tile).collect(),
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
        cache: Arc<NewRasterCacheEnum>,
    }

    /// Queries the cache over the fixture, with the cells for which `cached` holds in the cache.
    async fn run(
        cached: &dyn Fn(Cell) -> bool,
        bands: &[u32],
        planning: ChildQueryPlanning,
        parallelism: usize,
        delay: std::time::Duration,
    ) -> Run {
        let Fixture { exe_ctx, source } = fixture().await;
        let log = Arc::new(QueryLog::default());
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(CountingSource {
                inner: source,
                log: log.clone(),
                delay,
                reads_ahead: false,
            }),
            operator_name(),
        );

        let cache =
            Arc::new(NewRasterCacheEnum::test_default().with_child_query_planning(planning));
        for cell in all_cells().filter(|&cell| cached(cell)) {
            let tile = fixture_tile(cell);
            let key = CacheKey::Tile((
                operator_name(),
                cell.3,
                tile.time,
                tile.tile_information().global_upper_left_pixel_idx(),
            ));
            cache
                .insert(key, TypedRasterTile2D::U8(tile))
                .await
                .unwrap();
        }
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(cache.clone());
        ctx.parallelism = crate::engine::QueryParallelism::new(parallelism);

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
            cache,
        }
    }

    fn planning(max_open: usize, window_tiles: usize) -> ChildQueryPlanning {
        ChildQueryPlanning {
            max_open_child_queries: NonZeroUsize::new(max_open).unwrap(),
            plan_window_tiles: NonZeroUsize::new(window_tiles).unwrap(),
            // small, so the tests also cover a full read-ahead
            tile_read_ahead: NonZeroUsize::new(3).unwrap(),
            max_claim_wait: std::time::Duration::from_secs(10),
            max_claim_lead: ChildQueryPlanning::default().max_claim_lead,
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

        let expected: Vec<RasterTile2D<u8>> = (0..TIMES)
            .flat_map(|t| (0..ROWS).flat_map(move |r| (0..COLS).map(move |c| (t, r, c))))
            .flat_map(|(t, r, c)| bands.iter().map(move |&b| fixture_tile((t, r, c, b))))
            .collect();
        assert_eq!(result.tiles.len(), expected.len());
        for (index, (got, want)) in result.tiles.iter().zip(&expected).enumerate() {
            // the fixture stamps a new creation time on every tile it builds
            let mut got = got.clone();
            got.cache_hint = want.cache_hint;
            assert_eq!(&got, want, "tile {index} of the stream");
        }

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
            let key = CacheKey::Tile((
                operator_name(),
                cell.3,
                tile.time,
                tile.tile_information().global_upper_left_pixel_idx(),
            ));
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
        assert_eq!(queries(&[0], 1).await, TIMES, "at least one step");
        // two bands make a step twice as large
        assert_eq!(queries(&[0, 1], TIMES * one_band_step).await, 2, "2 + 2");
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
        let Fixture { exe_ctx, source } = fixture().await;
        let log = Arc::new(QueryLog::default());
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(CountingSource {
                inner: source,
                log: log.clone(),
                delay: std::time::Duration::ZERO,
                reads_ahead: true,
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning(16, STEP)),
        ));
        ctx.parallelism = crate::engine::QueryParallelism::new(4);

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
    }

    #[tokio::test]
    async fn it_sends_no_query_when_warm() {
        let result = check(&|_| true, &[0, 1], planning(16, STEP)).await;
        assert_eq!(result.queries, []);
    }

    #[tokio::test]
    async fn it_sends_one_query_per_time_step_after_a_pan() {
        let right = check(&|(_, _, c, _)| c < COLS / 2, &[0, 1], planning(16, STEP)).await;
        assert_eq!(right.queries.len(), TIMES);
        let down = check(&|(_, r, _, _)| r < 2, &[0, 1], planning(1, STEP)).await;
        assert_eq!(down.queries.len(), TIMES);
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
    async fn it_keeps_the_band_order_of_the_query() {
        check(&|_| false, &[1, 0], planning(16, STEP)).await;
        check(
            &|(_, r, c, b)| b == 0 && (r + c) % 2 == 0,
            &[1, 0],
            planning(4, STEP),
        )
        .await;
    }

    #[tokio::test]
    async fn it_merges_random_cache_states() {
        let mut rng = StdRng::seed_from_u64(11);
        for round in 0..24 {
            let share = [0.1, 0.5, 0.9][round % 3];
            let cached: HashSet<Cell> = all_cells().filter(|_| rng.random_bool(share)).collect();
            let bands: &[u32] = [&[0, 1][..], &[1, 0], &[1]][round % 3];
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

    /// A cache over the fixture whose child counts its queries, for concurrent queries.
    async fn shared(
        planning: ChildQueryPlanning,
        delay: std::time::Duration,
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
                reads_ahead: false,
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(
            NewRasterCacheEnum::test_default().with_child_query_planning(planning),
        ));
        ctx.parallelism = crate::engine::QueryParallelism::new(1);
        (processor, ctx, log)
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

    /// Asserts that no cell reached the child twice.
    fn assert_requested_once(log: &QueryLog) {
        let mut requested = HashSet::new();
        for query in log.queries.lock().unwrap().iter() {
            for cell in cells_of(query) {
                assert!(requested.insert(cell), "cell {cell:?} requested twice");
            }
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

    #[tokio::test]
    async fn it_computes_the_tiles_of_identical_concurrent_queries_once() {
        let delay = std::time::Duration::from_millis(1);
        // a window over all steps claims all tiles at lookup, long before it computes the last
        for window in [STEP, TIMES * STEP] {
            let (processor, ctx, log) = shared(planning(16, window), delay).await;
            let query = full_query(&[0, 1]);

            let (a, b) = tokio::join!(
                collect(&processor, query.clone(), &ctx),
                collect(&processor, query.clone(), &ctx)
            );

            assert_fixture_tiles(&a, &query);
            assert_fixture_tiles(&b, &query);
            assert_requested_once(&log);
        }
    }

    #[tokio::test]
    async fn it_computes_the_overlap_of_concurrent_queries_once() {
        let delay = std::time::Duration::from_millis(1);
        let (processor, ctx, log) = shared(planning(16, STEP), delay).await;
        let (left, right) = (columns_query(0..4, &[0, 1]), columns_query(2..6, &[0, 1]));

        let (a, b) = tokio::join!(
            collect(&processor, left.clone(), &ctx),
            collect(&processor, right.clone(), &ctx)
        );

        assert_fixture_tiles(&a, &left);
        assert_fixture_tiles(&b, &right);
        assert_requested_once(&log);
    }

    /// A chain of overlapping requests, as the 256 px requests of a map view that share 512 px
    /// tiles: request `i` needs the tiles `i` and `i + 1` of one row. Each computes its own tile
    /// while it waits for the one it shares, so they do not run one after the other (which took
    /// more than six tile times before, measured 190 ms with 30 ms per tile).
    #[tokio::test(flavor = "multi_thread")]
    async fn it_computes_its_own_tiles_while_it_waits_for_a_claimed_one() {
        let delay = std::time::Duration::from_millis(50);
        let request = |col: usize| {
            RasterQueryRectangle::new(
                GridBoundingBox2D::new(
                    [0, (col * TILE) as isize],
                    [TILE as isize - 1, ((col + 2) * TILE) as isize - 1],
                )
                .unwrap(),
                time_step(0),
                BandSelection::first(),
            )
        };
        let (processor, ctx, log) = shared(planning(16, STEP), delay).await;

        let start = std::time::Instant::now();
        futures::future::join_all((0..COLS - 1).map(|col| {
            let (processor, ctx) = (&processor, &ctx);
            async move {
                let tiles = collect(processor, request(col), ctx).await;
                assert_eq!(tiles.len(), 2);
                for (got, col) in tiles.iter().zip([col, col + 1]) {
                    let mut want = fixture_tile((0, 0, col, 0));
                    want.cache_hint = got.cache_hint;
                    assert_eq!(got, &want);
                }
            }
        }))
        .await;
        let elapsed = start.elapsed();

        assert_requested_once(&log);
        // no request computes more than two tiles, and all compute at the same time
        assert!(elapsed < 4 * delay, "took {elapsed:?}");
    }

    #[tokio::test]
    async fn it_does_not_wait_across_band_orders() {
        let delay = std::time::Duration::from_millis(1);
        let (processor, ctx, _) = shared(planning(16, STEP), delay).await;
        let (forward, backward) = (full_query(&[0, 1]), full_query(&[1, 0]));

        let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                collect(&processor, forward.clone(), &ctx),
                collect(&processor, backward.clone(), &ctx)
            )
        })
        .await
        .expect("no query waits for the other in a cycle");

        assert_fixture_tiles(&a, &forward);
        assert_fixture_tiles(&b, &backward);
    }

    #[tokio::test]
    async fn it_computes_a_tile_itself_when_its_claimant_is_dropped() {
        let (processor, ctx, _) = shared(planning(16, STEP), std::time::Duration::ZERO).await;
        let query = full_query(&[0, 1]);

        // the claimant takes one tile and holds the claims on the rest of its box
        let mut claimant = processor.query(query.clone(), &ctx).await.unwrap();
        claimant.next().await.unwrap().unwrap();

        let waiter = async { collect(&processor, query.clone(), &ctx).await };
        let dropper = async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            drop(claimant);
        };
        let (tiles, ()) = tokio::join!(waiter, dropper);

        assert_fixture_tiles(&tiles, &query);
    }

    #[tokio::test]
    async fn it_stops_waiting_for_a_claimant_that_does_not_go_on() {
        // a window over all steps: the stalled query claims every tile
        for window in [STEP, TIMES * STEP] {
            let mut planning = planning(16, window);
            planning.max_claim_wait = std::time::Duration::from_millis(20);
            let (processor, ctx, _) = shared(planning, std::time::Duration::ZERO).await;
            let query = full_query(&[0, 1]);

            // its consumer stops reading, so it never delivers the rest of its box
            let mut stalled = processor.query(query.clone(), &ctx).await.unwrap();
            stalled.next().await.unwrap().unwrap();

            // waiting the bound for each of its 240 tiles would take 4.8 s
            let tiles = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                collect(&processor, query.clone(), &ctx),
            )
            .await
            .expect("the waiter waits the bound once, then computes the tiles itself");
            assert_fixture_tiles(&tiles, &query);
            drop(stalled);
        }
    }

    #[tokio::test]
    async fn it_does_not_wait_for_a_tile_late_in_another_querys_stream() {
        // a long wait, so a query that waits does not finish within the test's bound
        let mut planning = planning(16, STEP);
        planning.max_claim_wait = std::time::Duration::from_secs(10);
        let (processor, ctx, _) = shared(planning, std::time::Duration::ZERO).await;

        // an export that took one tile and claimed the rest of the first step
        let mut export = processor.query(full_query(&[0, 1]), &ctx).await.unwrap();
        export.next().await.unwrap().unwrap();

        // a view of the last tile of that step, which the export emits after 58 more tiles
        let view = RasterQueryRectangle::new(
            GridBoundingBox2D::new(
                [((ROWS - 1) * TILE) as isize, ((COLS - 1) * TILE) as isize],
                [(ROWS * TILE) as isize - 1, (COLS * TILE) as isize - 1],
            )
            .unwrap(),
            time_step(0),
            BandSelection::new(vec![0, 1]).unwrap(),
        );
        let tiles = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            collect(&processor, view, &ctx),
        )
        .await
        .expect("the view computes the tile itself");

        assert_eq!(tiles.len(), 2);
        for (got, band) in tiles.iter().zip([0, 1]) {
            let mut want = fixture_tile((0, ROWS - 1, COLS - 1, band));
            want.cache_hint = got.cache_hint;
            assert_eq!(got, &want);
        }
        let stats = ctx.new_raster_cache.as_ref().unwrap().merge_stats();
        assert_eq!(stats.claim_waits, 0);
        drop(export);
    }

    #[tokio::test]
    async fn it_releases_child_streams_when_dropped_midway() {
        let Fixture { exe_ctx, source } = fixture().await;
        let log = Arc::new(QueryLog::default());
        let processor = RasterCacheQueryProcessor::<u8>::boxed_new(
            Box::new(CountingSource {
                inner: source,
                log: log.clone(),
                delay: std::time::Duration::ZERO,
                reads_ahead: false,
            }),
            operator_name(),
        );
        let mut ctx = exe_ctx.mock_query_context(crate::engine::ChunkByteSize::test_default());
        ctx.new_raster_cache = Some(Arc::new(NewRasterCacheEnum::test_default()));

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
