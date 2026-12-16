//! Reads of a data source that rate limits them, next to reads of one that does not.
//!
//! Two local range servers serve the same generated COGs to the GDAL workers via `/vsicurl/`,
//! each waiting `GEOENGINE_BENCH_LATENCY_MS` (default 20) before an answer. One of them answers
//! at most `GEOENGINE_BENCH_RATE_LIMIT` requests per second (default 20, bursts of twice that)
//! and the others with HTTP 429, like an object store under load.
//!
//! A round reads, like map clients, every 512 px tile of `limited_files` files from the limited
//! server, each tile a query in its own task, as for requests to the server. Each file is its own
//! dataset, like the items of a STAC collection, so that together they can hold all active
//! workers of the pool. `UNLIMITED_DELAY` later, it reads all tiles of a file from the other
//! server. It prints per round:
//! - `limited`: the time until the limited reads are done, the requests that the limited server
//!   served and those it answered with 429;
//! - `unlimited`: the time from the start of the unlimited reads to their first and last tile.
//!
//! The datasets retry their files 99 times, as STAC datasets do. The pool, the runtime and the
//! GDAL options of the workers come from the server settings, as in the other benches (`common`),
//! e.g. `GEOENGINE__GDAL_PROCESS_POOL__MAX_ACTIVE_PROCESSES=8`.
//!
//! - `GEOENGINE_BENCH_ROUNDS`: the number of rounds, default 3. Before each round, the GDAL
//!   workers are cleared and the bucket of the limited server fills up again.
//!
//! - `GEOENGINE_BENCH_MODE`: `gdal` (default) reads with the GDAL workers; `native` reads with the
//!   native raster reader and the raster cache, as block reads do, both empty before each round.
//!
//! - `GEOENGINE_BENCH_LIMITED_FILES`: `limited_files`, default 4. The native reader reads a file
//!   with about 2 requests, so the default stays below the limit's burst; 64 files reach it.
//!
//! The bench uses no criterion measurement: a round depends on the state of the rate limit, so
//! the rounds are reported one by one, with their median.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "okay in benchmarks"
)]

mod common;

use common::Env;
use futures::{StreamExt, future::join_all};
use gdal::{DriverManager, raster::Buffer, raster::RasterCreationOptions, spatial_ref::SpatialRef};
use geoengine_datatypes::{
    dataset::{DatasetId, NamedData},
    primitives::{BandSelection, RasterQueryRectangle, TimeInterval},
    raster::{GridBoundingBox2D, GridBoundingBoxExt, GridBounds},
    util::Identifier,
};
use geoengine_operators::cache::new_raster_cache::{BlockReadMode, NewRasterCacheEnum};
use geoengine_operators::source::native_read::NativeRasterReader;
use geoengine_operators::{
    engine::{
        InitializedRasterOperator, ProcessingGraphOperatorPath, QueryProcessor, RasterOperator,
        TypedRasterQueryProcessor,
    },
    source::{
        GdalMetaDataStatic, GdalSource, GdalSourceParameters, gdal_worker_process::GdalRetryOptions,
    },
    util::gdal::{gdal_open_dataset, gdal_parameters_from_dataset, raster_descriptor_from_dataset},
};
use geoengine_raster_reader::test_server::{RangeServer, RateLimit};
use std::{
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const FILE_SIZE: usize = 2_048;
const TILE_SIZE: isize = 512;
const UNLIMITED_DELAY: Duration = Duration::from_millis(500);

fn env_number<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Writes a `u16` COG with 512 px blocks to `path`, unless it exists.
fn generate_cog(path: &Path) {
    if path.exists() {
        return;
    }
    let tmp = path.with_extension("tmp.tif");
    let mut dataset = DriverManager::get_driver_by_name("GTiff")
        .unwrap()
        .create_with_band_type::<u16, _>(&tmp, FILE_SIZE, FILE_SIZE, 1)
        .unwrap();
    dataset
        .set_spatial_ref(&SpatialRef::from_epsg(32632).unwrap())
        .unwrap();
    dataset
        .set_geo_transform(&[399_960., 10., 0., 5_600_040., 0., -10.])
        .unwrap();
    let mut band = dataset.rasterband(1).unwrap();
    band.set_no_data_value(Some(0.)).unwrap();
    let data = (0..FILE_SIZE * FILE_SIZE)
        .map(|i| 1 + ((i % FILE_SIZE / 7 + i / FILE_SIZE / 5) % 10_000) as u16)
        .collect();
    band.write(
        (0, 0),
        (FILE_SIZE, FILE_SIZE),
        &mut Buffer::new((FILE_SIZE, FILE_SIZE), data),
    )
    .unwrap();

    let mut options = RasterCreationOptions::new();
    for (name, value) in [("COMPRESS", "DEFLATE"), ("BLOCKSIZE", "512")] {
        options.add_name_value(name, value).unwrap();
    }
    dataset
        .create_copy(
            &DriverManager::get_driver_by_name("COG").unwrap(),
            path,
            &options,
        )
        .unwrap();
    drop(dataset);
    std::fs::remove_file(tmp).unwrap();
}

/// Registers `file` of `directory`, served by `server`, as a `GdalSource` dataset whose files
/// are retried 99 times.
fn add_dataset(env: &mut Env, server: &RangeServer, directory: &Path, file: &str) -> NamedData {
    let path = directory.join(file);
    let dataset = gdal_open_dataset(&path).unwrap();
    let mut params = gdal_parameters_from_dataset(&dataset, 1, &path, None, None).unwrap();
    params.file_path = server.vsicurl_path(file).into();
    // the native reader takes the dataset's options only
    params.gdal_config_options = Some(common::read_alone());
    params.retry = Some(GdalRetryOptions { max_retries: 99 });
    let result_descriptor = raster_descriptor_from_dataset(&dataset, 1).unwrap();
    env.add_data(
        &format!("file_{}", DatasetId::new()),
        Box::new(GdalMetaDataStatic {
            time: Some(TimeInterval::default()),
            params,
            result_descriptor,
            cache_ttl: None,
        }),
    )
}

/// The time until each tile of the queries ended, from `start`, with one task per query.
async fn read_all(
    env: &Env,
    datasets: &[NamedData],
    start: Instant,
    native: Option<&(Arc<NewRasterCacheEnum>, Arc<NativeRasterReader>)>,
) -> Vec<Duration> {
    let mut tasks = Vec::new();
    for data in datasets {
        let processor = GdalSource {
            params: GdalSourceParameters::new(data.clone()),
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &env.exe_ctx)
        .await
        .unwrap();
        let scene = processor
            .result_descriptor()
            .tiling_grid_definition(env.exe_ctx.inner.tiling_specification)
            .tiling_grid_bounds();
        let TypedRasterQueryProcessor::U16(processor) = processor.query_processor().unwrap() else {
            panic!("the bench data is u16");
        };
        let processor = Arc::new(processor);
        let tiles = FILE_SIZE as isize / TILE_SIZE;
        for (row, column) in (0..tiles).flat_map(|row| (0..tiles).map(move |column| (row, column)))
        {
            let window = GridBoundingBox2D::new(
                [row * TILE_SIZE, column * TILE_SIZE],
                [(row + 1) * TILE_SIZE - 1, (column + 1) * TILE_SIZE - 1],
            )
            .unwrap()
            .shift_by_offset(scene.min_index());
            let processor = processor.clone();
            let mut query_ctx = env.new_query_ctx();
            if let Some((cache, reader)) = native {
                query_ctx.raster_io.raster_cache = Some(cache.clone());
                query_ctx.raster_io.native = Some(reader.clone());
            }
            tasks.push(tokio::spawn(async move {
                let query = RasterQueryRectangle::new(
                    window,
                    TimeInterval::default(),
                    BandSelection::first(),
                );
                let mut stream = processor.query(query, &query_ctx).await.unwrap();
                while let Some(tile) = stream.next().await {
                    std::hint::black_box(tile.unwrap());
                }
                start.elapsed()
            }));
        }
    }
    join_all(tasks)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect()
}

struct Round {
    limited: Duration,
    limited_served: u64,
    limited_answered_with_429: u64,
    unlimited_first: Duration,
    unlimited_last: Duration,
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn main() {
    let mut env = Env::new();
    let latency = Duration::from_millis(env_number("GEOENGINE_BENCH_LATENCY_MS", 20));
    let requests_per_second: NonZeroU32 =
        env_number("GEOENGINE_BENCH_RATE_LIMIT", NonZeroU32::new(20).unwrap());
    let limit = RateLimit {
        requests: requests_per_second,
        per: Duration::from_secs(1),
        burst: requests_per_second.saturating_mul(NonZeroU32::new(2).unwrap()),
    };
    let rounds = env_number("GEOENGINE_BENCH_ROUNDS", 3_usize);
    let mode = std::env::var("GEOENGINE_BENCH_MODE").unwrap_or_else(|_| "gdal".to_string());
    assert!(["gdal", "native"].contains(&mode.as_str()), "mode {mode}");
    let native_reader = (mode == "native").then(common::native_reader);
    let limited_files = env_number("GEOENGINE_BENCH_LIMITED_FILES", 4_usize);

    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("rate_limits");
    std::fs::create_dir_all(&directory).unwrap();
    let cog = directory.join("cog.tif");
    generate_cog(&cog);
    let files: Vec<String> = (0..=limited_files)
        .map(|i| format!("file_{i}.tif"))
        .collect();
    for file in &files {
        let copy = directory.join(file);
        if !copy.exists() {
            std::fs::copy(&cog, copy).unwrap();
        }
    }

    let limited_server = RangeServer::start_rate_limited(directory.clone(), latency, limit);
    let unlimited_server = RangeServer::start(directory.clone(), latency);
    let limited: Vec<NamedData> = files[..limited_files]
        .iter()
        .map(|file| add_dataset(&mut env, &limited_server, &directory, file))
        .collect();
    let unlimited = [add_dataset(
        &mut env,
        &unlimited_server,
        &directory,
        &files[limited_files],
    )];
    println!(
        "mode {mode}, rate limit {requests_per_second} requests/s (bursts of {}), latency {latency:?}, {limited_files} limited files of {} tiles",
        limit.burst,
        (FILE_SIZE as isize / TILE_SIZE).pow(2),
    );

    let mut results = Vec::new();
    for round in 1..=rounds {
        env.clear_gdal_caches();
        // the bucket of the limited server fills up again
        std::thread::sleep(limit.refill_time());
        limited_server.reset();
        unlimited_server.reset();
        // an empty raster cache and an empty reader per round
        let native = native_reader.as_ref().map(|reader| {
            reader.clear();
            (
                Arc::new(
                    NewRasterCacheEnum::new_lru(1024 * 1024 * 1024)
                        .with_block_read_mode(BlockReadMode::Auto),
                ),
                reader.clone(),
            )
        });
        let native = native.as_ref();

        let start = Instant::now();
        let (limited_times, unlimited_times) = env.runtime.block_on(async {
            let limited_reads = read_all(&env, &limited, start, native);
            let unlimited_reads = async {
                tokio::time::sleep(UNLIMITED_DELAY).await;
                read_all(&env, &unlimited, Instant::now(), native).await
            };
            futures::join!(limited_reads, unlimited_reads)
        });
        let result = Round {
            limited: limited_times.into_iter().max().unwrap(),
            limited_served: limited_server.totals().0,
            limited_answered_with_429: limited_server.requests_answered_with_429(),
            unlimited_first: unlimited_times.iter().copied().min().unwrap(),
            unlimited_last: unlimited_times.into_iter().max().unwrap(),
        };
        println!(
            "round {round}: limited {:.1} s, {} requests served, {} answered with 429; unlimited first tile {:.2} s, last tile {:.2} s",
            result.limited.as_secs_f64(),
            result.limited_served,
            result.limited_answered_with_429,
            result.unlimited_first.as_secs_f64(),
            result.unlimited_last.as_secs_f64(),
        );
        results.push(result);
    }

    let column = |f: fn(&Round) -> f64| median(results.iter().map(f).collect());
    println!(
        "median: limited {:.1} s, {:.0} requests served, {:.0} answered with 429; unlimited first tile {:.2} s, last tile {:.2} s",
        column(|r| r.limited.as_secs_f64()),
        column(|r| r.limited_served as f64),
        column(|r| r.limited_answered_with_429 as f64),
        column(|r| r.unlimited_first.as_secs_f64()),
        column(|r| r.unlimited_last.as_secs_f64()),
    );
}
