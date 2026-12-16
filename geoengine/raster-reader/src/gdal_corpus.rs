//! The reader on test files of GDAL's own tests, which lie in `test_data/gdal_autotest/files` of
//! this crate (see the README there for where they come from and which were left out).
//!
//! The rule for every file: either the reader gives what GDAL gives
//! (levels, block sizes, bands, the pixels and masks of every level, and the georeference and
//! nodata where it reports them), or it refuses the file with an error that leaves it to GDAL.
//! Never other pixels, never a panic, never a hang. Both read the files twice, without sidecar
//! files: over HTTP from the same range server, as the workers read remote files, and from the
//! disk.
//!
//! `test_data/gdal_autotest/expected.tsv` says for every file what becomes of it: `same` (read as
//! GDAL reads it), `refused` with the reason, or `no-gdal` (GDAL does not read it either). The
//! test fails if a file fares otherwise, also if it fares better: then the list is out of date.
//! After a change that is meant to move files, write the list anew and review its diff:
//! `GDAL_CORPUS_BLESS=1 cargo test -p geoengine-raster-reader --lib gdal_corpus`
//!
//! The test runs once per JPEG 2000 decoder: `expected.tsv` is the list with `OpenJPEG`,
//! `expected_j2k_native.tsv` with `j2k-native`, which refuses files of the 9/7 wavelet.
//!
//! Which files GDAL itself reads depends on its version and build, so a file that is `no-gdal`
//! in the list or in the run is not compared.

use crate::bytes::{ByteSourceConfig, Fetch};
use crate::bytes::{Location, StoreOptions};
use crate::jpeg2000::gml::GEOJP2;
use crate::raster::{Block, HeaderLimits, Level};
use crate::test_data::{location, values};
use crate::test_server::RangeServer;
use crate::{
    Cog, Error, J2kNative, Jp2, OpenJpeg, RasterFile, RasterStore, RasterStoreConfig, TileDecoder,
};
use futures::StreamExt;
use gdal::{Dataset, DatasetOptions};
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// What became of a file.
#[derive(Debug)]
#[expect(dead_code, reason = "a failure shows what differs and GDAL's error")]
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
pub(crate) enum Format {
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
pub(crate) fn files(dir: &Path) -> Vec<(PathBuf, Format)> {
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

/// Chunks of 16 KiB, so that headers and blocks take several chunks; reads up to 16 MiB, so
/// that the test stays quick: files with larger blocks count as refused.
fn store(decoder: Arc<dyn TileDecoder>) -> RasterStore {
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
            max_decoded_bytes_per_read: 16 * 1024 * 1024,
            ..HeaderLimits::default()
        },
        ..RasterStoreConfig::default()
    })
    .with_jp2_decoder(decoder)
}

/// The file at `path` as GDAL opens it, with the driver and options of block reads, and alone:
/// without the files next to it, as the workers read remote files.
fn gdal_open(path: &str, format: Format) -> Result<Dataset, gdal::errors::GdalError> {
    let (drivers, open_options): (&[&str], Option<&[&str]>) = match format {
        Format::Cog => (&["GTiff"], None),
        Format::Jp2 => (&["JP2OpenJPEG"], Some(&["USE_TILE_AS_BLOCK=YES"])),
    };
    Dataset::open_ex(
        path,
        DatasetOptions {
            allowed_drivers: Some(drivers),
            open_options,
            // an empty list: GDAL then looks for no others
            sibling_files: Some(&[]),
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

/// GDAL's pixels and, if it has a mask for all bands, mask of `band` (from 1) of `level`, in the
/// window of pixels at `origin` of `size`.
fn gdal_window(
    dataset: &Dataset,
    band: usize,
    level: usize,
    origin: (isize, isize),
    size: (usize, usize),
) -> Option<(Vec<f64>, Option<Vec<bool>>)> {
    let full = dataset.rasterband(band).ok()?;
    let band = if level == 0 {
        full
    } else {
        full.overview(level - 1).ok()?
    };
    let pixels = band
        .read_as::<f64>(origin, size, size, None)
        .ok()?
        .data()
        .to_vec();
    let mask = if band.mask_flags().is_ok_and(|flags| flags.is_per_dataset()) {
        let mask = band.open_mask_band().ok()?;
        let mask = mask.read_as::<u8>(origin, size, size, None).ok()?;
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
    // GDAL's georeference, also where it has none
    let gdal_epsg = gdal
        .spatial_ref()
        .ok()
        .and_then(|srs| srs.auth_code().ok())
        .and_then(|code| u32::try_from(code).ok());
    if header.geo_transform != gdal.geo_transform().ok() || header.epsg != gdal_epsg {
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
            let block = |column: u64, row: u64| (column..column + 1, row..row + 1);
            let last = block(columns - 1, rows - 1);
            let windows = if level.width * level.height <= WHOLE_LEVEL_PIXELS {
                // the last block also alone: it is cut at the level's edge, and readers take
                // another path for a part of a level than for all of it
                vec![(0..columns, 0..rows), last]
            } else {
                vec![block(0, 0), block(columns / 2, rows / 2), last]
            };
            for (n, (columns, rows)) in windows.into_iter().enumerate() {
                let place = format!("band {band} level {index} blocks {columns:?} x {rows:?}");
                let read = ours
                    .read_blocks(store, band, index, columns.clone(), rows.clone())
                    .await;
                let compared = match read {
                    Ok((read, _)) => {
                        compare_window(&read, &gdal, level, band, index, &columns, &rows)
                    }
                    Err(error) if leaves_to_gdal(&error) => {
                        Err(Outcome::Refused(error.to_string()))
                    }
                    Err(error) => Err(Outcome::Differs(error.to_string())),
                };
                match compared {
                    Ok(()) => {}
                    // what is read at one place of a level must be read at the others
                    Err(Outcome::Refused(reason)) if n > 0 => {
                        return Outcome::Differs(format!("{place}: {reason}"));
                    }
                    Err(Outcome::Refused(reason)) => {
                        return Outcome::Refused(format!("band {band} level {index}: {reason}"));
                    }
                    Err(Outcome::Differs(what)) => {
                        return Outcome::Differs(format!("{place}: {what}"));
                    }
                    Err(outcome) => return outcome,
                }
            }
        }
    }
    Outcome::Same
}

/// What was `read` of the blocks `columns` x `rows` of a level against the same pixels of GDAL.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
fn compare_window(
    read: &Block,
    gdal: &Dataset,
    level: &Level,
    band: u16,
    index: usize,
    columns: &Range<u64>,
    rows: &Range<u64>,
) -> Result<(), Outcome> {
    let (left, top) = (
        columns.start * level.block_width,
        rows.start * level.block_height,
    );
    let size = (
        ((columns.end * level.block_width).min(level.width) - left) as usize,
        ((rows.end * level.block_height).min(level.height) - top) as usize,
    );
    let origin = (left as isize, top as isize);
    let Some((pixels, mask)) = gdal_window(gdal, usize::from(band) + 1, index, origin, size) else {
        return Err(Outcome::NotForGdal(format!(
            "band {band} level {index} unreadable"
        )));
    };
    let ours_values = values(&read.pixels);
    let differ = ours_values
        .iter()
        .zip(&pixels)
        .filter(|(a, b)| a != b && !(a.is_nan() && b.is_nan()))
        .count();
    if ours_values.len() != pixels.len() || differ > 0 {
        return Err(Outcome::Differs(format!(
            "{differ} of {} pixels differ, sizes {} and {}",
            pixels.len(),
            ours_values.len(),
            pixels.len()
        )));
    }
    if read.mask != mask {
        return Err(Outcome::Differs(format!(
            "mask {}, GDAL {}",
            read.mask.is_some(),
            mask.is_some()
        )));
    }
    Ok(())
}

/// Levels of more pixels are not compared whole but by their first, middle and last block, so
/// that the test stays quick.
const WHOLE_LEVEL_PIXELS: u64 = 4 * 1024 * 1024;

impl Outcome {
    /// The outcome as the list of expectations states it, and the reason of a refusal; `None` for
    /// what must never happen.
    fn expectation(&self) -> Option<(&'static str, &str)> {
        match self {
            Outcome::Same => Some(("same", "")),
            Outcome::Refused(reason) => Some(("refused", reason)),
            Outcome::NotForGdal(_) => Some((NO_GDAL, "")),
            Outcome::Differs(_) | Outcome::Panicked(_) | Outcome::Hung => None,
        }
    }
}

const NO_GDAL: &str = "no-gdal";

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn it_reads_the_files_of_gdals_tests_as_gdal_does_or_refuses_them() {
    corpus(Arc::new(OpenJpeg::default()), "expected.tsv").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn it_reads_the_files_of_gdals_tests_as_gdal_does_or_refuses_them_with_j2k_native() {
    corpus(Arc::new(J2kNative), "expected_j2k_native.tsv").await;
}

#[allow(clippy::print_stdout, reason = "the test reports what it found")]
async fn corpus(decoder: Arc<dyn TileDecoder>, list: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data/gdal_autotest");
    let (files_dir, list) = (dir.join("files"), dir.join(list));
    let server = Arc::new(RangeServer::start(files_dir.clone(), Duration::ZERO));
    let copies_dir = tempfile::tempdir().unwrap();
    write_without_geojp2(&files_dir, copies_dir.path());
    let copies = Copies {
        dir: copies_dir.path().to_path_buf(),
        server: Arc::new(RangeServer::start(copies_dir.path().into(), Duration::ZERO)),
    };
    let bless = std::env::var_os("GDAL_CORPUS_BLESS").is_some();
    // path -> (outcome, reason)
    let expected: BTreeMap<String, (String, String)> = std::fs::read_to_string(&list)
        .unwrap_or_default()
        .lines()
        .map(|line| {
            let mut fields = line.split('\t').map(str::to_string);
            let mut field = || fields.next().unwrap_or_default();
            (field(), (field(), field()))
        })
        .collect();

    let mut problems = Vec::new();
    for remote in [true, false] {
        let how = if remote { "over HTTP" } else { "from the disk" };
        let outcomes = run(&files_dir, &server, &copies, remote, decoder.clone()).await;
        let count = |kind: &str| {
            let is_kind = |o: &Outcome| o.expectation().is_some_and(|(k, _)| k == kind);
            outcomes.iter().filter(|(_, o)| is_kind(o)).count()
        };
        let (same, refused, no_gdal) = (count("same"), count("refused"), count(NO_GDAL));
        println!("{how}: {same} same as GDAL, {refused} refused, {no_gdal} not read by GDAL");

        for (name, outcome) in &outcomes {
            let Some((kind, reason)) = outcome.expectation() else {
                problems.push(format!("{how}, {name}: {outcome:?}"));
                continue;
            };
            let listed = expected.get(name).map(|(k, r)| (k.as_str(), stable(r)));
            let compared = listed.is_none_or(|(k, _)| k != NO_GDAL) && kind != NO_GDAL;
            let same = listed == Some((kind, stable(reason)));
            if !bless && (listed.is_none() || (compared && !same)) {
                problems.push(format!(
                    "{how}, {name}: {kind} {reason}, but the list says {listed:?}"
                ));
            }
        }
        if !bless {
            let read = |name: &&String| outcomes.iter().any(|(read, _)| read == *name);
            let gone = expected.keys().filter(|name| !read(name));
            problems.extend(gone.map(|name| format!("{how}, {name}: listed, but not a file")));
        }
        if bless && remote && problems.is_empty() {
            let lines: Vec<String> = outcomes
                .iter()
                .filter_map(|(name, outcome)| Some((name, outcome.expectation()?)))
                .map(|(name, (kind, reason))| format!("{name}\t{kind}\t{reason}\n"))
                .collect();
            std::fs::write(&list, lines.concat()).unwrap();
        }
    }
    assert!(
        problems.is_empty(),
        "files that fare otherwise than {} says, are read otherwise than GDAL reads them, \
         panicked or hung:\n{}",
        list.display(),
        problems.join("\n")
    );
}

/// The part of a refusal's reason that is the same in every run. A file of several broken blocks
/// is refused for the one that fails first, and they are decoded at the same time: the lengths in
/// that message vary.
fn stable(reason: &str) -> &str {
    reason.split("Got data length").next().unwrap_or("")
}

/// The JPEG 2000 files with a `GeoJP2` box, as copies in which the box is a `free` box, and the
/// range server of their directory.
struct Copies {
    dir: PathBuf,
    server: Arc<RangeServer>,
}

/// Writes a copy of every JPEG 2000 file below `files_dir` that has a `GeoJP2` box before its
/// codestream to the same path below `copies`, with the box's type `free`: GDAL and the reader
/// skip it, so both see the file's other georeference or none.
pub(crate) fn write_without_geojp2(files_dir: &Path, copies: &Path) {
    for (path, format) in files(files_dir) {
        if format != Format::Jp2 {
            continue;
        }
        let mut file = std::fs::read(&path).unwrap();
        let mut at = 0;
        let mut changed = false;
        while let Some(header) = file.get(at..at + 8) {
            let length = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
            let kind = [header[4], header[5], header[6], header[7]];
            // a box to the end of the file, or of 64-bit length, is never one before the codestream
            if &kind == b"jp2c" || length < 8 {
                break;
            }
            if &kind == b"uuid" && file.get(at + 8..at + 24) == Some(&GEOJP2[..]) {
                file[at + 4..at + 8].copy_from_slice(b"free");
                changed = true;
            }
            at += length as usize;
        }
        if changed {
            let copy = copies.join(path.strip_prefix(files_dir).unwrap());
            std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
            std::fs::write(copy, file).unwrap();
        }
    }
}

/// What becomes of every file below `files_dir`, read over HTTP from `server` or from the disk,
/// by the file's path below it. Reasons name no place, so that they are the same for both.
///
/// A JPEG 2000 file refused for its `GeoJP2` box is compared without it too, so that its pixels
/// are checked: its reason states the outcome of the copy.
async fn run(
    files_dir: &Path,
    server: &Arc<RangeServer>,
    copies: &Copies,
    remote: bool,
    decoder: Arc<dyn TileDecoder>,
) -> Vec<(String, Outcome)> {
    let store = Arc::new(store(decoder));
    let compared = files(files_dir).into_iter().map(|(path, format)| {
        let name = path.strip_prefix(files_dir).unwrap().to_str().unwrap();
        let name = name.to_string();
        let original = place(server, &path, &name, remote);
        let copy = place(&copies.server, &copies.dir.join(&name), &name, remote);
        let store = store.clone();
        async move {
            let outcome = outcome(&store, original, format).await;
            let outcome = match outcome {
                Outcome::Refused(reason) if reason.contains("a GeoJP2 box") => {
                    match self::outcome(&store, copy, format).await {
                        copy @ (Outcome::Differs(_) | Outcome::Panicked(_) | Outcome::Hung) => copy,
                        copy => {
                            let (kind, why) = copy.expectation().unwrap_or_default();
                            let copy = format!("{kind} {why}");
                            Outcome::Refused(format!("{reason}; without it: {}", copy.trim_end()))
                        }
                    }
                }
                outcome => outcome,
            };
            (name, outcome)
        }
    });
    futures::stream::iter(compared).buffered(16).collect().await
}

/// GDAL's path and the reader's location of the file `name` at `path`, over HTTP from `server`
/// or from the disk.
fn place(server: &RangeServer, path: &Path, name: &str, remote: bool) -> (String, Location) {
    if remote {
        (server.vsicurl_path(name), location(server, name))
    } else {
        let path = path.to_str().unwrap().to_string();
        let place = Location::parse(&path, StoreOptions::default()).unwrap();
        (path, place)
    }
}

/// What becomes of the file at `place`, with a refusal's reason naming no place.
async fn outcome(store: &Arc<RasterStore>, place: (String, Location), format: Format) -> Outcome {
    let (gdal_path, place) = place;
    let (store, shown) = (store.clone(), place.to_string());
    let task = tokio::spawn(async move {
        match format {
            Format::Cog => compare::<Cog>(&store, &gdal_path, &place, format).await,
            Format::Jp2 => compare::<Jp2>(&store, &gdal_path, &place, format).await,
        }
    });
    match tokio::time::timeout(Duration::from_secs(120), task).await {
        Ok(Ok(Outcome::Refused(reason))) => Outcome::Refused(reason.replace(&shown, "the file")),
        Ok(Ok(outcome)) => outcome,
        Ok(Err(error)) => Outcome::Panicked(error.to_string()),
        Err(_) => Outcome::Hung,
    }
}
