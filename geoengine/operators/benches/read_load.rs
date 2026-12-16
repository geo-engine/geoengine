//! Many users at once on remote files: each opens views of a file of its own.
//!
//! A local range server serves a real file (`GEOENGINE_BENCH_DATA`, a directory with `B04.tif` and
//! `B04.jp2` of a Sentinel-2 scene) under one name per user, waiting `GEOENGINE_BENCH_LATENCY_MS`
//! (default 20) before an answer. The files are links to one file, so they cost no disk, but every
//! user downloads and caches its own. A user opens `VIEWS` views of 4 by 3 tiles of 512 pixels at
//! full resolution, one after the other at places of its own, the tiles of a view at once, as a
//! map client does. All users start together, or one after the other with a stagger.
//!
//! It prints per mode and number of users: the time until all are done, the mean, the median and
//! the 95th percentile of the tiles' times, the requests and megabytes the server sent, the busy cores of
//! the bench and its workers, and the largest resident memory of the bench process and of all its
//! workers together during the run (each reset before it), with the bench's memory at its start.
//!
//! - `GEOENGINE_BENCH_USERS`: the numbers of users, default `1,8,32`.
//! - `GEOENGINE_BENCH_FILE`: `tif` (default) or `jp2`.
//! - `GEOENGINE_BENCH_BANDS`: the bands each tile reads at once, default 1. Above 1 the file is
//!   `RGB.<file>` of the data directory, a file of three bands, e.g. B04, B03 and B02 in one.
//! - `GEOENGINE_BENCH_MODES`: `block` (GDAL workers with block reads) and `native`; default both.
//! - `GEOENGINE_BENCH_STAGGER_MS`: user n starts n times this later, default 0: all at once.
//! - `GEOENGINE_BENCH_NATIVE_CACHE_MB`, `GEOENGINE_BENCH_JP2_THREADS`,
//!   `GEOENGINE_BENCH_DECODE_THREADS`, `GEOENGINE_BENCH_CONNECTIONS`: the native reader's byte
//!   cache, threads per JPEG 2000 decode, decode threads in all, and connections per host
//!   (`common::native_reader`). `GEOENGINE_BENCH_JP2_FETCH_KB` what a miss of a JPEG 2000 read
//!   fetches, default 4096. `GEOENGINE_BENCH_JP2_DECODED_MB` and
//!   `GEOENGINE_BENCH_COG_DECODED_MB` the decoded tiles and blocks of files of several bands that
//!   are kept, default 64; 0 keeps none.
//!
//! Before each run the GDAL workers, the native reader and the raster cache are empty. The bench
//! uses no criterion measurement: a run takes seconds and is reported as it is.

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
use geoengine_datatypes::{
    dataset::{DatasetId, NamedData},
    primitives::{BandSelection, CacheTtlSeconds, RasterQueryRectangle, TimeInterval},
    raster::{GridBoundingBox2D, GridBoundingBoxExt, GridBounds, GridSize},
    util::Identifier,
};
use geoengine_operators::cache::new_raster_cache::{BlockReadMode, NewRasterCacheEnum};
use geoengine_operators::source::native_read::{NativeRasterReader, USE_TILE_AS_BLOCK};
use geoengine_operators::{
    engine::{
        InitializedRasterOperator, ProcessingGraphOperatorPath, QueryProcessor, RasterOperator,
        TypedRasterQueryProcessor,
    },
    source::{GdalMetaDataStatic, GdalSource, GdalSourceParameters},
    util::gdal::{gdal_open_dataset, gdal_parameters_from_dataset, raster_descriptor_from_dataset},
};
use geoengine_raster_reader::test_server::RangeServer;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const TILE_SIZE: isize = 512;
const VIEW: (isize, isize) = (4, 3);
const VIEWS: usize = 3;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Registers `band` of `file` of `directory`, served by `server`, as a `GdalSource` dataset.
fn add_dataset(
    env: &mut Env,
    server: &RangeServer,
    directory: &Path,
    file: &str,
    band: usize,
) -> NamedData {
    let path = directory.join(file);
    let dataset = gdal_open_dataset(&path).unwrap();
    // the option block reads need of a JPEG 2000 file, and the native reader reads it with
    let open_options = path
        .extension()
        .is_some_and(|extension| extension == "jp2")
        .then(|| vec![USE_TILE_AS_BLOCK.to_string()]);
    let mut params =
        gdal_parameters_from_dataset(&dataset, band, &path, None, open_options).unwrap();
    params.file_path = server.vsicurl_path(file).into();
    // the native reader takes the dataset's options only
    params.gdal_config_options = Some(common::read_alone());
    let result_descriptor = raster_descriptor_from_dataset(&dataset, band).unwrap();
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

/// The upper left tiles of the views of `user`: places of its own, the same in every run.
fn view_origins(user: usize, tiles_per_side: isize) -> Vec<(isize, isize)> {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64.wrapping_mul(user as u64 + 1);
    let mut next = |below: isize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((state >> 33) % below as u64) as isize
    };
    (0..VIEWS)
        .map(|_| {
            (
                next(tiles_per_side - VIEW.1 + 1),
                next(tiles_per_side - VIEW.0 + 1),
            )
        })
        .collect()
}

/// The times of the tiles of all users, who each read the views of the bands of their file.
async fn read_all(
    env: &Env,
    datasets: &[Vec<NamedData>],
    cache: &Arc<NewRasterCacheEnum>,
    native: Option<&Arc<NativeRasterReader>>,
    stagger: Duration,
) -> Vec<Duration> {
    let mut users = Vec::new();
    for (user, bands) in datasets.iter().enumerate() {
        let mut initialized = Vec::new();
        for data in bands {
            initialized.push(
                GdalSource {
                    params: GdalSourceParameters::new(data.clone()),
                }
                .typed()
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &env.exe_ctx)
                .await
                .unwrap(),
            );
        }
        // the bands of a file share its grid
        let grid = initialized[0]
            .result_descriptor()
            .tiling_grid_definition(env.exe_ctx.inner.tiling_specification)
            .tiling_grid_bounds();
        let processors: Arc<Vec<_>> = Arc::new(
            initialized
                .iter()
                .map(|processor| {
                    let TypedRasterQueryProcessor::U16(processor) =
                        processor.query_processor().unwrap()
                    else {
                        panic!("the bench data is u16");
                    };
                    Arc::new(processor)
                })
                .collect(),
        );
        let tiles_per_side = (grid.axis_size_x() as isize) / TILE_SIZE;
        let views: Vec<Vec<_>> = view_origins(user, tiles_per_side)
            .into_iter()
            .map(|(row0, column0)| {
                let mut tiles = Vec::new();
                for row in row0..row0 + VIEW.1 {
                    for column in column0..column0 + VIEW.0 {
                        let window = GridBoundingBox2D::new(
                            [row * TILE_SIZE, column * TILE_SIZE],
                            [(row + 1) * TILE_SIZE - 1, (column + 1) * TILE_SIZE - 1],
                        )
                        .unwrap()
                        .shift_by_offset(grid.min_index());
                        let mut query_ctx = env.new_query_ctx();
                        query_ctx.raster_io.raster_cache = Some(cache.clone());
                        query_ctx.raster_io.native = native.cloned();
                        tiles.push((window, query_ctx));
                    }
                }
                tiles
            })
            .collect();
        let start = stagger * u32::try_from(user).unwrap();
        users.push(tokio::spawn(async move {
            tokio::time::sleep(start).await;
            let mut times = Vec::new();
            for view in views {
                let tiles = view.into_iter().map(|(window, query_ctx)| {
                    let processors = processors.clone();
                    tokio::spawn(async move {
                        let start = Instant::now();
                        // the bands of a tile at once, as the sources of an RGB layer read them
                        join_all(processors.iter().map(|processor| async {
                            let query = RasterQueryRectangle::new(
                                window,
                                TimeInterval::default(),
                                BandSelection::first(),
                            );
                            let mut stream = processor.query(query, &query_ctx).await.unwrap();
                            while let Some(tile) = stream.next().await {
                                std::hint::black_box(tile.unwrap());
                            }
                        }))
                        .await;
                        start.elapsed()
                    })
                });
                times.extend(join_all(tiles).await.into_iter().map(Result::unwrap));
            }
            times
        }));
    }
    join_all(users)
        .await
        .into_iter()
        .flat_map(Result::unwrap)
        .collect()
}

/// The process ids of the live children of this process: the GDAL workers.
fn children() -> Vec<String> {
    let me = std::process::id().to_string();
    std::fs::read_dir("/proc")
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|pid| pid.bytes().all(|b| b.is_ascii_digit()))
        .filter(|pid| {
            std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                stat.rsplit(')').next().unwrap().split_whitespace().nth(1) == Some(me.as_str())
            })
        })
        .collect()
}

/// The CPU seconds of this process and of the children it waited for, and of its live children
/// (the GDAL workers), from `/proc`.
fn cpu_seconds() -> f64 {
    let ticks = |pid: &str| -> f64 {
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return 0.;
        };
        // the fields after the command, which may hold spaces: utime and stime are the 12th and 13th
        let fields: Vec<&str> = stat
            .rsplit(')')
            .next()
            .unwrap()
            .split_whitespace()
            .collect();
        fields[11].parse::<f64>().unwrap() + fields[12].parse::<f64>().unwrap()
    };
    let children = children().iter().map(|pid| ticks(pid)).sum::<f64>();
    // USER_HZ is 100 on Linux
    (ticks("self") + children) / 100.
}

/// A line of `/proc/<pid>/status` in MB, e.g. `VmRSS` (resident memory now) or `VmHWM` (the
/// largest since the start or the last [`reset_peak_memory`]); 0 for a process that is gone.
fn memory_mb(pid: &str, field: &str) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .and_then(|value| {
            value
                .trim()
                .trim_end_matches("kB")
                .trim()
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(0)
        / 1024
}

/// Sets the largest resident memory of this process and of its workers to what they hold now.
fn reset_peak_memory() {
    for pid in std::iter::once("self".to_string()).chain(children()) {
        // 5 resets the peak (Linux 4.0); a worker that ended meanwhile is skipped
        let _ = std::fs::write(format!("/proc/{pid}/clear_refs"), "5");
    }
}

fn main() {
    let mut env = Env::new();
    let latency = Duration::from_millis(env_or("GEOENGINE_BENCH_LATENCY_MS", 20));
    let data = PathBuf::from(std::env::var_os("GEOENGINE_BENCH_DATA").expect("a data directory"));
    let extension = env_or("GEOENGINE_BENCH_FILE", "tif".to_string());
    let users: Vec<usize> = env_or("GEOENGINE_BENCH_USERS", "1,8,32".to_string())
        .split(',')
        .map(|n| n.parse().unwrap())
        .collect();
    let modes = env_or("GEOENGINE_BENCH_MODES", "block,native".to_string());
    let stagger = Duration::from_millis(env_or("GEOENGINE_BENCH_STAGGER_MS", 0));
    let bands: usize = env_or("GEOENGINE_BENCH_BANDS", 1);
    let name = if bands > 1 { "RGB" } else { "B04" };

    // one name per user for the one file
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("read_load");
    std::fs::create_dir_all(&directory).unwrap();
    let most = users.iter().copied().max().unwrap();
    let files: Vec<String> = (0..most).map(|i| format!("user_{i}.{extension}")).collect();
    for file in &files {
        let link = directory.join(file);
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(data.join(format!("{name}.{extension}")), link).unwrap();
    }
    let server = RangeServer::start(directory.clone(), latency);
    let datasets: Vec<Vec<NamedData>> = files
        .iter()
        .map(|file| {
            (1..=bands)
                .map(|band| add_dataset(&mut env, &server, &directory, file, band))
                .collect()
        })
        .collect();
    let native_reader = common::native_reader();
    let pool = env.exe_ctx.inner.gdal_process_pool.clone();

    println!(
        "{extension}, {bands} band(s), latency {latency:?}, {VIEWS} views of {} tiles per user",
        VIEW.0 * VIEW.1
    );
    for mode in modes.split(',') {
        for &count in &users {
            env.clear_gdal_caches();
            native_reader.clear();
            server.reset();
            let cache = Arc::new(
                NewRasterCacheEnum::new_lru(4 << 30)
                    .with_min_block_ttl(CacheTtlSeconds::new(3600))
                    .with_block_read_mode(BlockReadMode::On),
            );
            let native = (mode == "native").then_some(&native_reader);
            let worker_reads = pool.request_stats().reads;
            reset_peak_memory();
            let start_memory = memory_mb("self", "VmRSS");
            let (start, cpu) = (Instant::now(), cpu_seconds());
            let mut times =
                env.runtime
                    .block_on(read_all(&env, &datasets[..count], &cache, native, stagger));
            let elapsed = start.elapsed().as_secs_f64();
            let busy_cores = (cpu_seconds() - cpu) / elapsed;
            times.sort();
            let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize].as_secs_f64();
            let (requests, bytes) = server.totals();
            println!(
                "{mode} {count} users: {elapsed:.1} s, tile mean {:.2} s, median {:.2} s, p95 {:.2} s, {:.1} tiles/s, {requests} requests, {} MB, {busy_cores:.1} busy cores, {} worker reads, peak memory: bench {} MB (from {start_memory} MB), workers {} MB",
                times.iter().sum::<Duration>().as_secs_f64() / times.len() as f64,
                at(0.5),
                at(0.95),
                times.len() as f64 / elapsed,
                bytes >> 20,
                pool.request_stats().reads - worker_reads,
                memory_mb("self", "VmHWM"),
                children()
                    .iter()
                    .map(|pid| memory_mb(pid, "VmHWM"))
                    .sum::<u64>(),
            );
        }
    }
}
