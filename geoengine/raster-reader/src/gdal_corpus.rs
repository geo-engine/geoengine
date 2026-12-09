//! The reader on the test files of GDAL's own tests (`autotest/gcore/data` and
//! `autotest/gdrivers/data` of a GDAL checkout, ideally of the installed version).
//!
//! The rule for every TIFF and JPEG 2000 file there: either the reader gives what GDAL gives
//! (levels, block sizes, bands, every pixel and mask of every level, and the georeference and
//! nodata where it reports them), or it refuses the file with an error that leaves it to GDAL.
//! Never other pixels, never a panic, never a hang. Both read the files twice, without sidecar
//! files: over HTTP from the same range server, as the workers read remote files, and from the
//! disk.
//!
//! Ignored, as the files are not in this repository. `just backend test-raster-reader-gdal-corpus`
//! fetches them and runs it; with a checkout at hand:
//! `GEOENGINE_GDAL_AUTOTEST=<gdal>/autotest cargo test -p geoengine-raster-reader --lib -- --ignored --nocapture gdal_corpus`

use crate::bytes::{ByteSourceConfig, Fetch};
use crate::bytes::{Location, StoreOptions};
use crate::raster::HeaderLimits;
use crate::test_data::{location, values};
use crate::test_server::RangeServer;
use crate::{Cog, Error, Jp2, OpenJpeg, RasterFile, RasterStore, RasterStoreConfig};
use gdal::{Dataset, DatasetOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// What became of a file.
#[derive(Debug)]
enum Outcome {
    /// read, and equal to GDAL
    Same,
    /// refused with an error that leaves it to GDAL
    Refused(String),
    /// read, but not as GDAL reads it, or failed with an error that does not leave it to GDAL
    Differs(String),
    Panicked(String),
    Hung,
    /// GDAL does not open or read it either, with GDAL's error
    NotForGdal(String),
}

#[derive(Clone, Copy, PartialEq)]
enum Format {
    Cog,
    Jp2,
}

impl Format {
    /// By the first bytes, as GDAL's tests name some TIFFs `.jp2` (the fake Sentinel-2 folders).
    fn of(path: &Path) -> Option<Self> {
        let mut start = [0; 12];
        std::io::Read::read_exact(&mut std::fs::File::open(path).ok()?, &mut start).ok()?;
        match start {
            [b'I', b'I', 42 | 43, 0, ..] | [b'M', b'M', 0, 42 | 43, ..] => Some(Format::Cog),
            [0, 0, 0, 12, b'j', b'P', b' ', b' ', ..] | [0xff, 0x4f, 0xff, 0x51, ..] => {
                Some(Format::Jp2)
            }
            _ => None,
        }
    }
}

/// The TIFF and JPEG 2000 files of `dir` and its subdirectories, whatever their names.
fn files(dir: &Path) -> Vec<(PathBuf, Format)> {
    let mut found = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if let Some(format) = Format::of(&path) {
                found.push((path, format));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

/// Chunks of 16 KiB, so that headers and blocks take several chunks; reads up to 256 MiB.
fn store() -> RasterStore {
    RasterStore::new(RasterStoreConfig {
        bytes: ByteSourceConfig {
            chunk_size: 16 * 1024,
            ..ByteSourceConfig::default()
        },
        cog: Fetch {
            open_bytes: 16 * 1024,
            miss_bytes: 64 * 1024,
        },
        jp2: Fetch {
            open_bytes: 16 * 1024,
            miss_bytes: 64 * 1024,
        },
        limits: HeaderLimits {
            max_decoded_bytes_per_read: 256 * 1024 * 1024,
            ..HeaderLimits::default()
        },
        ..RasterStoreConfig::default()
    })
    .with_jp2_decoder(Arc::new(OpenJpeg::default()))
}

/// The file at `vsicurl_path` as GDAL opens it, with the driver and options of block reads.
fn gdal_open(vsicurl_path: &str, format: Format) -> Result<Dataset, gdal::errors::GdalError> {
    let (drivers, open_options): (&[&str], Option<&[&str]>) = match format {
        Format::Cog => (&["GTiff"], None),
        Format::Jp2 => (&["JP2OpenJPEG"], Some(&["USE_TILE_AS_BLOCK=YES"])),
    };
    Dataset::open_ex(
        vsicurl_path,
        DatasetOptions {
            allowed_drivers: Some(drivers),
            open_options,
            ..DatasetOptions::default()
        },
    )
}

/// Whether the native reader leaves a file that fails with `error` to GDAL.
fn leaves_to_gdal(error: &Error) -> bool {
    matches!(
        error,
        Error::Unsupported { .. }
            | Error::LimitExceeded { .. }
            | Error::Invalid { .. }
            | Error::Tiff { .. }
    )
}

/// GDAL's pixels and, if it has a mask for all bands, mask of `band` (from 1) of `level`.
fn gdal_level(
    dataset: &Dataset,
    band: usize,
    level: usize,
) -> Option<(Vec<f64>, Option<Vec<bool>>)> {
    let full = dataset.rasterband(band).ok()?;
    let band = if level == 0 {
        full
    } else {
        full.overview(level - 1).ok()?
    };
    let size = band.size();
    let pixels = band
        .read_as::<f64>((0, 0), size, size, None)
        .ok()?
        .data()
        .to_vec();
    let mask = if band.mask_flags().is_ok_and(|flags| flags.is_per_dataset()) {
        let mask = band.open_mask_band().ok()?;
        let mask = mask.read_as::<u8>((0, 0), size, size, None).ok()?;
        Some(mask.data().iter().map(|&v| v != 0).collect())
    } else {
        None
    };
    Some((pixels, mask))
}

/// GDAL's sizes and block sizes of the levels of band 1.
fn gdal_levels(dataset: &Dataset) -> Option<Vec<(u64, u64, u64, u64)>> {
    let first = dataset.rasterband(1).ok()?;
    let level = |band: &gdal::raster::RasterBand| {
        let ((w, h), (bw, bh)) = (band.size(), band.block_size());
        (w as u64, h as u64, bw as u64, bh as u64)
    };
    let mut levels = vec![level(&first)];
    for index in 0..first.overview_count().ok()? {
        levels.push(level(&first.overview(usize::try_from(index).ok()?).ok()?));
    }
    Some(levels)
}

/// Reads the file at `location` as `F` and compares it with GDAL's reading of `gdal_path`.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
async fn compare<F: RasterFile>(
    store: &RasterStore,
    gdal_path: &str,
    location: &Location,
    format: Format,
) -> Outcome {
    let gdal = match gdal_open(gdal_path, format) {
        Ok(gdal) => gdal,
        Err(error) => return Outcome::NotForGdal(format!("open: {error}")),
    };
    let ours = match F::open(store, location).await {
        Ok(file) => file,
        Err(error) if leaves_to_gdal(&error) => return Outcome::Refused(error.to_string()),
        Err(error) => return Outcome::Differs(format!("open failed: {error}")),
    };
    let header = ours.header();
    let Some(levels) = gdal_levels(&gdal) else {
        return Outcome::NotForGdal("no levels".to_string());
    };
    let our_levels: Vec<_> = header
        .levels
        .iter()
        .map(|l| (l.width, l.height, l.block_width, l.block_height))
        .collect();
    if our_levels != levels {
        return Outcome::Differs(format!("levels {our_levels:?}, GDAL {levels:?}"));
    }
    if usize::from(header.bands) != gdal.raster_count() {
        return Outcome::Differs(format!(
            "{} bands, GDAL {}",
            header.bands,
            gdal.raster_count()
        ));
    }
    // a georeference it reports must be GDAL's; JPEG 2000 reports one only for GMLJP2 in UTM
    let gdal_epsg = gdal
        .spatial_ref()
        .ok()
        .and_then(|srs| srs.auth_code().ok())
        .and_then(|code| u32::try_from(code).ok());
    let georeference_differs = match format {
        Format::Cog => {
            header.geo_transform != gdal.geo_transform().ok() || header.epsg != gdal_epsg
        }
        Format::Jp2 => {
            header
                .geo_transform
                .is_some_and(|t| Some(t) != gdal.geo_transform().ok())
                || header.epsg.is_some_and(|e| Some(e) != gdal_epsg)
        }
    };
    if georeference_differs {
        return Outcome::Differs(format!(
            "georeference {:?} {:?}, GDAL {:?} {gdal_epsg:?}",
            header.geo_transform,
            header.epsg,
            gdal.geo_transform().ok()
        ));
    }
    compare_bands(store, &*ours, gdal, format).await
}

/// Every band and level of `ours` against GDAL, with the nodata of COGs.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
async fn compare_bands<F: RasterFile>(
    store: &RasterStore,
    ours: &F,
    gdal: Dataset,
    format: Format,
) -> Outcome {
    let header = ours.header();
    for band in 0..header.bands {
        if format == Format::Cog {
            let nodata = gdal
                .rasterband(usize::from(band) + 1)
                .ok()
                .and_then(|b| b.no_data_value());
            if header.nodata.map(f64::to_bits) != nodata.map(f64::to_bits) {
                return Outcome::Differs(format!(
                    "band {band}: nodata {:?}, GDAL {nodata:?}",
                    header.nodata
                ));
            }
        }
        for (index, level) in header.levels.iter().enumerate() {
            let (columns, rows) = level.blocks();
            let block = match ours
                .read_blocks(store, band, index, 0..columns, 0..rows)
                .await
            {
                Ok((block, _)) => block,
                Err(error) if leaves_to_gdal(&error) => {
                    return Outcome::Refused(format!("band {band} level {index}: {error}"));
                }
                Err(error) => {
                    return Outcome::Differs(format!("band {band} level {index}: {error}"));
                }
            };
            let Some((pixels, mask)) = gdal_level(&gdal, usize::from(band) + 1, index) else {
                return Outcome::NotForGdal(format!("band {band} level {index} unreadable"));
            };
            let ours_values = values(&block.pixels);
            let differ = ours_values
                .iter()
                .zip(&pixels)
                .filter(|(a, b)| a != b && !(a.is_nan() && b.is_nan()))
                .count();
            if ours_values.len() != pixels.len() || differ > 0 {
                return Outcome::Differs(format!(
                    "band {band} level {index}: {differ} of {} pixels differ, sizes {} and {}",
                    pixels.len(),
                    ours_values.len(),
                    pixels.len()
                ));
            }
            if block.mask != mask {
                return Outcome::Differs(format!(
                    "band {band} level {index}: mask {}, GDAL {}",
                    block.mask.is_some(),
                    mask.is_some()
                ));
            }
            // the last block alone: it is cut at the level's edge, and readers take another path
            // for a part of a level than for all of it
            let (left, top) = (
                ((columns - 1) * level.block_width) as usize,
                ((rows - 1) * level.block_height) as usize,
            );
            let window = |all: &[f64]| -> Vec<u64> {
                all.chunks(block.width)
                    .skip(top)
                    .flat_map(|row| row[left..].iter().map(|v| v.to_bits()))
                    .collect()
            };
            match ours
                .read_blocks(store, band, index, columns - 1..columns, rows - 1..rows)
                .await
            {
                Ok((last, _)) => {
                    let pixels: Vec<u64> =
                        values(&last.pixels).iter().map(|v| v.to_bits()).collect();
                    let masks_equal = match (&last.mask, &mask) {
                        (Some(last), Some(all)) => {
                            let all: Vec<bool> = all
                                .chunks(block.width)
                                .skip(top)
                                .flat_map(|row| row[left..].iter().copied())
                                .collect();
                            *last == all
                        }
                        (None, None) => true,
                        _ => false,
                    };
                    if pixels != window(&ours_values) || !masks_equal {
                        return Outcome::Differs(format!(
                            "band {band} level {index}: the last block alone differs"
                        ));
                    }
                }
                Err(error) => {
                    return Outcome::Differs(format!(
                        "band {band} level {index}: the last block alone: {error}"
                    ));
                }
            }
        }
    }
    Outcome::Same
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a GDAL checkout, see the module doc"]
#[allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "the test reports what it found"
)]
async fn gdal_corpus() {
    let Some(autotest) = std::env::var_os("GEOENGINE_GDAL_AUTOTEST") else {
        eprintln!("GEOENGINE_GDAL_AUTOTEST is not set");
        return;
    };
    let autotest = PathBuf::from(autotest).canonicalize().unwrap();
    let server = Arc::new(RangeServer::start(autotest.clone(), Duration::ZERO));
    let mut wrong = 0;
    // as the workers read remote files: no listing of the directory, so no sidecar files. The
    // reader reads a file alone; the source leaves local files with sidecar files to GDAL.
    gdal::config::set_config_option("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR").unwrap();
    for remote in [true, false] {
        println!("{}", if remote { "over HTTP" } else { "from the disk" });
        wrong += run(&autotest, &server, remote).await;
    }
    assert_eq!(
        wrong, 0,
        "files read otherwise than GDAL reads them, or that panicked or hung"
    );
}

/// Compares every file below `autotest`, read over HTTP from `server` or from the disk, prints
/// what became of them and returns how many are wrong.
#[allow(clippy::print_stdout, reason = "the test reports what it found")]
async fn run(autotest: &Path, server: &Arc<RangeServer>, remote: bool) -> usize {
    let store = Arc::new(store());
    let mut outcomes = Vec::new();
    for dir in ["gcore/data", "gdrivers/data"] {
        for (path, format) in files(&autotest.join(dir)) {
            let name = path
                .strip_prefix(autotest)
                .unwrap()
                .to_str()
                .unwrap()
                .to_string();
            let (gdal_path, place) = if remote {
                (server.vsicurl_path(&name), location(server, &name))
            } else {
                let path = path.to_str().unwrap().to_string();
                let place = Location::parse(&path, StoreOptions::default()).unwrap();
                (path, place)
            };
            let store = store.clone();
            let task = tokio::spawn(async move {
                match format {
                    Format::Cog => compare::<Cog>(&store, &gdal_path, &place, format).await,
                    Format::Jp2 => compare::<Jp2>(&store, &gdal_path, &place, format).await,
                }
            });
            let outcome = match tokio::time::timeout(Duration::from_secs(120), task).await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => Outcome::Panicked(error.to_string()),
                Err(_) => Outcome::Hung,
            };
            outcomes.push((name, format, outcome));
        }
    }

    let count = |format: Format, pick: fn(&Outcome) -> bool| {
        outcomes
            .iter()
            .filter(|(_, f, o)| *f == format && pick(o))
            .count()
    };
    for (label, format) in [("TIFF", Format::Cog), ("JPEG 2000", Format::Jp2)] {
        println!(
            "{label}: {} same as GDAL, {} refused, {} differ, {} panicked, {} hung, {} not opened by GDAL",
            count(format, |o| matches!(o, Outcome::Same)),
            count(format, |o| matches!(o, Outcome::Refused(_))),
            count(format, |o| matches!(o, Outcome::Differs(_))),
            count(format, |o| matches!(o, Outcome::Panicked(_))),
            count(format, |o| matches!(o, Outcome::Hung)),
            count(format, |o| matches!(o, Outcome::NotForGdal(_))),
        );
    }
    let mut wrong = 0;
    for (name, _, outcome) in &outcomes {
        match outcome {
            Outcome::Same => {}
            Outcome::NotForGdal(why) => println!("no GDAL  {name}: {why}"),
            Outcome::Refused(reason) => println!("refused  {name}: {reason}"),
            Outcome::Differs(what) => {
                wrong += 1;
                println!("DIFFERS  {name}: {what}");
            }
            Outcome::Panicked(what) => {
                wrong += 1;
                println!("PANICKED {name}: {what}");
            }
            Outcome::Hung => {
                wrong += 1;
                println!("HUNG     {name}");
            }
        }
    }
    wrong
}
