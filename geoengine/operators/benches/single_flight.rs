//! Single flight of the raster cache: concurrent misses of the same tile compute it once, and the
//! other misses wait for that computation (`NewRasterCacheEnum::with_single_flight`).
//!
//! Every case runs with single flight off (`<case>/sf_off`) and on (`<case>/sf_on`, with the default
//! `SingleFlightErrors::Share`), on a fresh cache. `failing_source` also runs with the retrying
//! errors (`failing_source/sf_on_retry`, `SingleFlightErrors::Retry`). Cold cases clear the cache
//! before every iteration, outside the timing; the warm case primes it once and then queries the
//! cached tiles.
//!
//! The source is a mock raster of 4 × 4 tiles of 512 px. Computing a tile takes `TILE_COST` on one
//! of `SOURCE_WORKERS` workers, which models a source with limited capacity, like the GDAL worker
//! processes of the server. Without such a limit, concurrent computations would all run at once
//! and single flight would save only source calls, not time. The bench counts the source calls
//! per tile, and a computation that fails returns an error after its cost. The source's canonical
//! name is short, as the name of a GDAL source is: the cache keys hold it.
//!
//! Cases:
//! - `concurrent_same_tiles`: `CONCURRENT_QUERIES` queries of the same 2 × 2 tiles at once. Single
//!   flight should compute each tile once.
//! - `sequential_unique`: one query of all 16 tiles, no repetition: the bookkeeping of a miss.
//!   `sequential_unique_zero_cost` has a source that takes no time, so that the bookkeeping is
//!   what remains.
//! - `warm_hits`: one query of all 16 tiles, all cached: the cost of the hit path.
//! - `failing_source`: `CONCURRENT_QUERIES` queries of one tile that the source fails. Without
//!   single flight, the failures run in parallel. With `Share`, the waiters get the error of the
//!   one computation, so the source is queried once. With `Retry`, each waiter computes the tile
//!   after the failure of the previous one, so the time grows with the number of queries.
//! - `cancelled_leader`: `CONCURRENT_QUERIES` queries of one tile, the first one aborted halfway
//!   through the source computation. The remaining queries get their tile: without single flight
//!   they compute it themselves, with it one of them computes it again after the abort.
//!
//! Before the timing of each variant, the cache statistics (hits, misses, tiles joined) and the
//! source calls of one run are printed to stderr, so that the times can be read against the
//! mechanism.
//!
//! `cargo bench -p geoengine-operators --bench single_flight`
#![allow(clippy::unwrap_used, reason = "okay in benchmarks")]
#![allow(
    clippy::print_stderr,
    reason = "the statistics of each case are printed to stderr, as in the other benches"
)]

mod common;

use async_trait::async_trait;
use common::{Env, cache_stats_since};
use criterion::{Criterion, criterion_group, criterion_main};
use futures::{StreamExt, stream::BoxStream};
use geoengine_datatypes::{
    primitives::{
        BandSelection, CacheHint, Coordinate2D, RasterQueryRectangle, SpatialResolution,
        TimeInterval,
    },
    raster::{
        BoundedGrid, GeoTransform, Grid2D, GridBoundingBox2D, GridIdx2D, GridShape2D, MaskedGrid2D,
        RasterDataType, RasterTile2D, TileInformation,
    },
    spatial_reference::SpatialReference,
};
use geoengine_operators::{
    cache::{
        error::CacheError,
        new_raster_cache::{NewRasterCacheEnum, RasterCacheOperator, SingleFlightErrors},
    },
    engine::{
        BoxRasterQueryProcessor, CanonicOperatorName, Footprint, FootprintDetail,
        InitializedRasterOperator, MockQueryContext, ProcessingGraphOperatorPath, QueryContext,
        QueryProcessor, RasterBandDescriptors, RasterOperator, RasterQueryProcessor,
        RasterResultDescriptor, SpatialGridDescriptor, TimeDescriptor, TypedRasterOperator,
        TypedRasterQueryProcessor,
    },
    mock::{MockRasterSource, MockRasterSourceParams},
    optimization::OptimizationError,
    util::Result,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// The time the source takes to compute one tile, on one of its workers.
const TILE_COST: Duration = Duration::from_millis(4);
/// The tiles the source computes at once. The server runs as many GDAL worker processes at once
/// (`[gdal_process_pool] max_active_processes`, 16 by default).
const SOURCE_WORKERS: usize = 16;
/// The queries of the concurrent cases.
const CONCURRENT_QUERIES: usize = 8;
const CACHE_BYTES: usize = 1 << 30;
/// The raster has `TILES_PER_SIDE` × `TILES_PER_SIDE` tiles of `TILE_PX` × `TILE_PX` pixels.
const TILES_PER_SIDE: usize = 4;
const TILE_PX: usize = 512;

/// The tile of the failing source and of the cancelled leader, by its upper-left pixel.
const FIRST_TILE: (isize, isize) = (0, 0);

fn geo_transform() -> GeoTransform {
    GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.)
}

/// The pixel bounds of the upper-left `tiles_per_side` × `tiles_per_side` tiles.
fn bounds(tiles_per_side: usize) -> GridBoundingBox2D {
    let last = isize::try_from(tiles_per_side * TILE_PX).unwrap() - 1;
    GridBoundingBox2D::new_min_max(0, last, 0, last).unwrap()
}

/// The tiles of the raster, each filled with its index, so that the tiles differ.
fn raster_tiles() -> Vec<RasterTile2D<u8>> {
    let shape = GridShape2D::new_2d(TILE_PX, TILE_PX);
    let mut tiles = Vec::new();
    for y in 0..TILES_PER_SIDE {
        for x in 0..TILES_PER_SIDE {
            let position =
                GridIdx2D::new([isize::try_from(y).unwrap(), isize::try_from(x).unwrap()]);
            let information = TileInformation {
                tile_size_in_pixels: shape,
                global_tile_position: position,
                global_geo_transform: geo_transform(),
            };
            let value = u8::try_from(y * TILES_PER_SIDE + x).unwrap();
            let grid: MaskedGrid2D<u8> = Grid2D::new_filled(shape, value).into();
            tiles.push(RasterTile2D::new_with_tile_info(
                TimeInterval::default(),
                information,
                0,
                grid.into(),
                CacheHint::max_duration(),
            ));
        }
    }
    tiles
}

fn raster_descriptor() -> RasterResultDescriptor {
    let pixels = GridShape2D::new_2d(TILES_PER_SIDE * TILE_PX, TILES_PER_SIDE * TILE_PX);
    RasterResultDescriptor {
        data_type: RasterDataType::U8,
        spatial_reference: SpatialReference::epsg_4326().into(),
        time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
        spatial_grid: SpatialGridDescriptor::source_from_parts(
            geo_transform(),
            pixels.bounding_box(),
        ),
        bands: RasterBandDescriptors::new_single_band(),
    }
}

fn mock_raster() -> TypedRasterOperator {
    MockRasterSource {
        params: MockRasterSourceParams {
            data: raster_tiles(),
            result_descriptor: raster_descriptor(),
        },
    }
    .typed()
}

/// What the source does: how long a computation takes, which tile fails, and what it counts.
struct SourceState {
    cost: Duration,
    /// the upper-left pixel of the tile whose computation fails
    failing: Option<(isize, isize)>,
    workers: tokio::sync::Semaphore,
    calls: AtomicU64,
    calls_per_tile: Mutex<HashMap<(isize, isize), u64>>,
}

impl SourceState {
    fn new(cost: Duration, failing: Option<(isize, isize)>) -> Self {
        Self {
            cost,
            failing,
            workers: tokio::sync::Semaphore::new(SOURCE_WORKERS),
            calls: AtomicU64::new(0),
            calls_per_tile: Mutex::new(HashMap::new()),
        }
    }

    fn reset(&self) {
        self.calls.store(0, Ordering::SeqCst);
        self.calls_per_tile.lock().unwrap().clear();
    }

    fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    /// Computes the tile of `bounds`: takes `cost` on a worker, then fails if the tile is the
    /// failing one.
    async fn compute(&self, bounds: GridBoundingBox2D) -> Result<()> {
        let tile = (bounds.y_min(), bounds.x_min());
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.calls_per_tile.lock().unwrap().entry(tile).or_default() += 1;
        if !self.cost.is_zero() {
            let _worker = self
                .workers
                .acquire()
                .await
                .expect("the semaphore is never closed");
            tokio::time::sleep(self.cost).await;
        }
        if self.failing == Some(tile) {
            return Err(CacheError::SourceProducedNoTile.into());
        }
        Ok(())
    }

    /// The number of tiles computed, and the most computations of one tile.
    fn per_tile(&self) -> (usize, u64) {
        let per_tile = self.calls_per_tile.lock().unwrap();
        (
            per_tile.len(),
            per_tile.values().copied().max().unwrap_or(0),
        )
    }
}

/// The source operator of the bench: the mock raster, whose computations go through
/// [`SourceState`].
struct CostedSource {
    inner: Box<dyn InitializedRasterOperator>,
    state: Arc<SourceState>,
}

impl InitializedRasterOperator for CostedSource {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.inner.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let inner = self
            .inner
            .query_processor()?
            .get_u8()
            .ok_or(CacheError::InvalidTypeForRetrieval)?;
        Ok(TypedRasterQueryProcessor::U8(Box::new(CostedProcessor {
            inner,
            state: self.state.clone(),
        })))
    }

    /// A short name: the name of the mock raster serializes its tiles, and the cache keys hold the
    /// name, so that every lookup would hash and copy megabytes. The name of a GDAL source is the
    /// operator definition, which is small.
    fn canonic_name(&self) -> CanonicOperatorName {
        CanonicOperatorName::new_unchecked(&"single_flight_source")
    }

    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.inner.path()
    }

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> std::result::Result<TypedRasterOperator, OptimizationError> {
        self.inner.optimize(resolution)
    }
}

struct CostedProcessor {
    inner: BoxRasterQueryProcessor<u8>,
    state: Arc<SourceState>,
}

#[async_trait]
impl QueryProcessor for CostedProcessor {
    type Output = RasterTile2D<u8>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.state.compute(query.spatial_bounds()).await?;
        self.inner.query(query, ctx).await
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.inner.result_descriptor()
    }
}

#[async_trait]
impl RasterQueryProcessor for CostedProcessor {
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
        detail: FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        self.inner.footprint_query(query, detail, ctx).await
    }
}

/// One variant of a case: a cache with or without single flight and with its errors, the cached
/// raster it queries and the source behind it.
struct Variant {
    label: &'static str,
    cache: Arc<NewRasterCacheEnum>,
    ctx: Arc<MockQueryContext>,
    processor: Arc<BoxRasterQueryProcessor<u8>>,
    source: Arc<SourceState>,
}

/// A case: its queries, run at once over some bounds, and what the source does.
#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    /// the bounds of each query
    bounds: GridBoundingBox2D,
    concurrent: usize,
    cost: Duration,
    /// the tile whose computation fails
    failing: Option<(isize, isize)>,
    /// whether the first query is aborted partway through the computation of its tile
    cancel_leader: bool,
    /// whether the cache is primed and not cleared between iterations
    warm: bool,
    /// whether the case also runs with `SingleFlightErrors::Retry`
    retry_variant: bool,
}

impl Case {
    fn cold(name: &'static str, bounds: GridBoundingBox2D, concurrent: usize) -> Self {
        Self {
            name,
            bounds,
            concurrent,
            cost: TILE_COST,
            failing: None,
            cancel_leader: false,
            warm: false,
            retry_variant: false,
        }
    }
}

fn cases() -> Vec<Case> {
    let whole = bounds(TILES_PER_SIDE);
    let one_tile = bounds(1);
    vec![
        Case::cold("concurrent_same_tiles", bounds(2), CONCURRENT_QUERIES),
        Case::cold("sequential_unique", whole, 1),
        Case {
            cost: Duration::ZERO,
            ..Case::cold("sequential_unique_zero_cost", whole, 1)
        },
        Case {
            warm: true,
            ..Case::cold("warm_hits", whole, 1)
        },
        Case {
            failing: Some(FIRST_TILE),
            retry_variant: true,
            ..Case::cold("failing_source", one_tile, CONCURRENT_QUERIES)
        },
        Case {
            cancel_leader: true,
            ..Case::cold("cancelled_leader", one_tile, CONCURRENT_QUERIES)
        },
    ]
}

impl Variant {
    fn new(
        env: &Env,
        label: &'static str,
        single_flight: bool,
        errors: SingleFlightErrors,
        case: &Case,
    ) -> Self {
        let source = Arc::new(SourceState::new(case.cost, case.failing));
        let initialized = env
            .runtime
            .block_on(
                mock_raster()
                    .initialize(ProcessingGraphOperatorPath::initialize_root(), &env.exe_ctx),
            )
            .unwrap();
        let costed = CostedSource {
            inner: initialized,
            state: source.clone(),
        };
        let processor = RasterCacheOperator::wrap_operator(costed)
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();

        let cache = Arc::new(
            NewRasterCacheEnum::new_lru(CACHE_BYTES)
                .with_single_flight(single_flight)
                .with_single_flight_errors(errors),
        );
        let mut ctx = env.new_query_ctx();
        ctx.new_raster_cache = Some(cache.clone());
        Self {
            label,
            cache,
            ctx: Arc::new(ctx),
            processor: Arc::new(processor),
            source,
        }
    }

    /// Clears the cache for a cold case, outside the timing.
    fn reset_cache(&self, case: &Case) {
        if !case.warm {
            self.cache.clear();
        }
        self.source.reset();
    }
}

/// What the queries of one iteration got.
#[derive(Debug, Default, Clone, Copy)]
struct Outcome {
    tiles: usize,
    failed: usize,
}

/// Runs one query of `bounds` on the processor, and returns the number of tiles it returned.
async fn query_tiles(
    processor: &BoxRasterQueryProcessor<u8>,
    bounds: GridBoundingBox2D,
    ctx: &dyn QueryContext,
) -> Result<usize> {
    let query = RasterQueryRectangle::new(
        bounds,
        TimeInterval::default(),
        BandSelection::new_single(0),
    );
    let tiles: Vec<_> = processor.raster_query(query, ctx).await?.collect().await;
    tiles
        .into_iter()
        .collect::<Result<Vec<_>>>()
        .map(|tiles| tiles.len())
}

fn spawn_query(
    variant: &Variant,
    bounds: GridBoundingBox2D,
) -> tokio::task::JoinHandle<Result<usize>> {
    let processor = variant.processor.clone();
    let ctx = variant.ctx.clone();
    tokio::spawn(async move { query_tiles(&processor, bounds, ctx.as_ref()).await })
}

/// Waits for the queries and counts their tiles and failures: the errors are the outcome, not a
/// panic.
async fn collect(queries: Vec<tokio::task::JoinHandle<Result<usize>>>) -> Outcome {
    let mut outcome = Outcome::default();
    for query in queries {
        match query.await.expect("the query task does not panic") {
            Ok(tiles) => outcome.tiles += tiles,
            Err(_) => outcome.failed += 1,
        }
    }
    outcome
}

/// Runs the queries of the case at once and returns when all have returned.
async fn run(variant: &Variant, case: &Case) -> Outcome {
    if case.cancel_leader {
        // the waiters join the leader only once its computation of the tile has started
        let leader = spawn_query(variant, case.bounds);
        while variant.source.calls() == 0 {
            tokio::task::yield_now().await;
        }
        let waiters: Vec<_> = (1..case.concurrent)
            .map(|_| spawn_query(variant, case.bounds))
            .collect();
        tokio::time::sleep(case.cost / 2).await;
        leader.abort();
        // cancelled: the error of the aborted task is expected
        let _ = leader.await;
        return collect(waiters).await;
    }
    let queries: Vec<_> = (0..case.concurrent)
        .map(|_| spawn_query(variant, case.bounds))
        .collect();
    collect(queries).await
}

/// Runs the case once for the report: the cache statistics and the source calls of this run.
/// Asserts the outcome of a case that is expected to succeed, so that a broken case does not
/// look fast.
fn report(env: &Env, variant: &Variant, case: &Case) {
    variant.reset_cache(case);
    if case.warm {
        env.runtime.block_on(run(variant, case));
        variant.source.reset();
    }
    let before = variant.cache.stats();
    let outcome = env.runtime.block_on(run(variant, case));
    let after = variant.cache.stats();
    let delta = cache_stats_since(after, before);
    let (tiles_computed, max_per_tile) = variant.source.per_tile();

    if case.failing.is_some() {
        assert_eq!(
            outcome.failed, case.concurrent,
            "every query of a failing source fails"
        );
    } else {
        assert_eq!(outcome.failed, 0, "the queries of a case do not fail");
        assert_ne!(
            outcome.tiles, 0,
            "a query without tiles means a broken case"
        );
    }
    eprintln!(
        "single_flight/{}/{}: cache hits {}, misses {}, tiles_joined {}, stored {}; source calls {} for {} tiles (at most {} per tile); queries failed {} of {}, tiles returned {}",
        case.name,
        variant.label,
        delta.hits,
        delta.misses,
        delta.tiles_joined,
        delta.stored,
        variant.source.calls(),
        tiles_computed,
        max_per_tile,
        outcome.failed,
        case.concurrent,
        outcome.tiles,
    );
}

/// Runs the case `iters` times and returns the time of the queries only, for `iter_custom`.
fn timed(env: &Env, variant: &Variant, case: &Case, iters: u64) -> Duration {
    if case.warm {
        env.runtime.block_on(run(variant, case));
    }
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        variant.reset_cache(case);
        let start = Instant::now();
        env.runtime.block_on(run(variant, case));
        total += start.elapsed();
    }
    total
}

fn single_flight(c: &mut Criterion) {
    let env = Env::new();
    let mut group = common::group(c, "single_flight");
    for case in cases() {
        let mut variants = vec![
            ("sf_off", false, SingleFlightErrors::Share),
            ("sf_on", true, SingleFlightErrors::Share),
        ];
        if case.retry_variant {
            variants.push(("sf_on_retry", true, SingleFlightErrors::Retry));
        }
        for (label, single_flight, errors) in variants {
            let variant = Variant::new(&env, label, single_flight, errors, &case);
            report(&env, &variant, &case);
            group.bench_function(format!("{}/{label}", case.name), |b| {
                b.iter_custom(|iters| timed(&env, &variant, &case, iters));
            });
        }
    }
    group.finish();
}

criterion_group!(name = benches; config = common::criterion(); targets = single_flight);
criterion_main!(benches);
