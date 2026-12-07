//! Queries through the raster cache operator: cold, with the cache cleared before every run,
//! warm, with every tile cached, concurrent cold queries for the same tiles, series over time
//! steps, and a cached stack of rasters with different time steps.
//!
//! The source is local, so the GDAL workers keep the file open: cold runs measure the cache
//! operator and its source queries, not remote reads.
//!
//! `cargo bench -p geoengine-operators --bench raster_cache`
#![allow(
    clippy::unwrap_used,
    clippy::print_stdout,
    reason = "okay in benchmarks"
)]

mod common;

use common::{Area, Env, expression, stack};
use criterion::{Criterion, criterion_group, criterion_main};
use geoengine_datatypes::primitives::{Coordinate2D, SpatialPartition2D};
use geoengine_operators::{
    cache::new_raster_cache::{ChildQueryPlanning, NewRasterCacheEnum, RasterCacheOperator},
    engine::InitializedRasterOperator,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const CACHE_BYTES: usize = 1 << 30;

/// Runs `concurrent` queries of the case at once, each as its own task, after clearing the cache, `iters` times, and
/// returns the time of the queries only: for `iter_custom`, so that clearing is not measured.
fn cold(
    env: &Env,
    cache: &NewRasterCacheEnum,
    case: &common::Case,
    concurrent: usize,
    iters: u64,
) -> Duration {
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        cache.clear();
        let start = Instant::now();
        env.runtime.block_on(env.run_concurrent(case, concurrent));
        total += start.elapsed();
    }
    total
}

fn raster_cache(c: &mut Criterion) {
    let mut env = Env::new();
    let planning = ChildQueryPlanning {
        plan_window_tiles: common::setting(
            &common::settings(),
            "cache.plan_window_tiles",
            ChildQueryPlanning::default().plan_window_tiles,
        ),
        ..ChildQueryPlanning::default()
    };
    let cache =
        Arc::new(NewRasterCacheEnum::new_lru(CACHE_BYTES).with_child_query_planning(planning));
    // before any case shares the query context
    Arc::get_mut(&mut env.query_ctx).unwrap().new_raster_cache = Some(cache.clone());

    let cached = |initialized: Box<dyn InitializedRasterOperator>| {
        RasterCacheOperator::wrap_operator(initialized).boxed()
    };
    let extent = env.wrapped_case(env.raster(), Area::Extent, env.one_step(), cached);
    let series = env.wrapped_case(env.raster(), Area::Extent, env.six_steps(), cached);
    // a time slider on one tile: the case that falls back to one child query per tile when the
    // planning window holds one time step; a 0.001° square, so the query selects one tile
    let one_tile_series = env.wrapped_case(
        env.raster(),
        Area::Part(SpatialPartition2D::new_unchecked(
            Coordinate2D::new(10., 50.),
            Coordinate2D::new(10.001, 49.999),
        )),
        env.six_steps(),
        cached,
    );
    // CPU work per tile under the cache: shows how much of it runs in parallel
    let computed = env.wrapped_case(
        expression(env.raster(), "(A - 100) / (A + 100)", false),
        Area::Extent,
        env.one_step(),
        cached,
    );
    // like `computed`, but the CPU work outweighs the reads
    let heavy = env.wrapped_case(
        expression(
            env.raster(),
            "sin(A) * cos(A) + sqrt(A + 1) * ln(A + 2) + tan(A / 300) * log10(A + 3)",
            false,
        ),
        Area::Extent,
        env.one_step(),
        cached,
    );
    let computed_series = env.wrapped_case(
        expression(env.raster(), "(A - 100) / (A + 100)", false),
        Area::Extent,
        env.six_steps(),
        cached,
    );
    let stacked = env.wrapped_case(
        stack(vec![env.raster(), env.six_step_mean(env.raster())]),
        Area::Extent,
        env.one_step(),
        cached,
    );

    let mut group = common::group(c, "raster_cache");
    extent.print("extent_cold");
    group.bench_function("extent_cold", |b| {
        b.iter_custom(|iters| cold(&env, &cache, &extent, 1, iters));
    });
    env.bench(&mut group, "extent_warm", &extent);
    computed.print("expression_cold");
    group.bench_function("expression_cold", |b| {
        b.iter_custom(|iters| cold(&env, &cache, &computed, 1, iters));
    });
    heavy.print("heavy_expression_cold");
    group.bench_function("heavy_expression_cold", |b| {
        b.iter_custom(|iters| cold(&env, &cache, &heavy, 1, iters));
    });
    one_tile_series.print("one_tile_series_cold");
    group.bench_function("one_tile_series_cold", |b| {
        b.iter_custom(|iters| cold(&env, &cache, &one_tile_series, 1, iters));
    });
    // the queries must share the source reads, not each read every tile
    group.bench_function("extent_cold_concurrent8", |b| {
        b.iter_custom(|iters| cold(&env, &cache, &extent, 8, iters));
    });
    // Local only (`just backend bench`), skipped in CI (`GEOENGINE_BENCH_CI`): 70 ms and more per
    // iteration, beyond the ~60 ms budget of a CI case. `extent_cold` covers cold runs in CI.
    if !common::ci() {
        series.print("series_6_months_cold");
        group.bench_function("series_6_months_cold", |b| {
            b.iter_custom(|iters| cold(&env, &cache, &series, 1, iters));
        });
        computed_series.print("expression_series_cold");
        let before = cache.stats();
        let mut iterations = 0;
        group.bench_function("expression_series_cold", |b| {
            b.iter_custom(|iters| {
                iterations += iters;
                cold(&env, &cache, &computed_series, 1, iters)
            });
        });
        let after = cache.stats();
        println!(
            "expression_series_cold: {:.1} child queries per iteration",
            (after.box_queries - before.box_queries) as f64 / iterations.max(1) as f64
        );
        stacked.print("stack_month_and_half_year_cold");
        group.bench_function("stack_month_and_half_year_cold", |b| {
            b.iter_custom(|iters| cold(&env, &cache, &stacked, 1, iters));
        });
    }
    group.finish();
}

criterion_group!(name = benches; config = common::criterion(); targets = raster_cache);
criterion_main!(benches);
