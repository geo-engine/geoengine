//! Files and servers for the crate's tests; they need its dev-dependencies.

use crate::Location;
use crate::bytes::StoreOptions;
use crate::raster::{Block, Pixels};
use crate::test_server::RangeServer;
use gdal::raster::{Buffer, GdalType, RasterCreationOptions};
use gdal::{Dataset, DriverManager};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) fn location(server: &RangeServer, file: &str) -> Location {
    Location::parse(
        &server.url(file),
        StoreOptions {
            allow_http: true,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

/// Serves copies of `files` from a new directory.
pub(crate) fn serve(files: &[&Path]) -> (tempfile::TempDir, RangeServer) {
    let dir = tempfile::tempdir().unwrap();
    for file in files {
        std::fs::copy(file, dir.path().join(file.file_name().unwrap())).unwrap();
    }
    let server = RangeServer::start(dir.path().into(), Duration::ZERO);
    (dir, server)
}

/// The samples as doubles, the one type GDAL's pixels are compared in.
pub(crate) fn values(pixels: &Pixels) -> Vec<f64> {
    match pixels {
        Pixels::U8(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::U16(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::U32(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::U64(v) => v.iter().map(|&x| x as f64).collect(),
        Pixels::I8(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::I16(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::I32(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::I64(v) => v.iter().map(|&x| x as f64).collect(),
        Pixels::F32(v) => v.iter().map(|&x| f64::from(x)).collect(),
        Pixels::F64(v) => v.clone(),
    }
}

/// GDAL's sizes and block sizes of the levels of band 1 of `dataset`.
pub(crate) fn gdal_levels(dataset: &Dataset) -> Option<Vec<(u64, u64, u64, u64)>> {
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

/// GDAL's pixels and, if it has a mask for all bands, mask of `band` (from 0) of `level` of
/// `dataset`, in the window at `(x, y)` of `size`; `None` where GDAL cannot read them.
pub(crate) fn gdal_window(
    dataset: &Dataset,
    band: u16,
    level: usize,
    (x, y): (u64, u64),
    size: (usize, usize),
) -> Option<(Vec<f64>, Option<Vec<bool>>)> {
    let full = dataset.rasterband(usize::from(band) + 1).ok()?;
    let band = if level == 0 {
        full
    } else {
        full.overview(level - 1).ok()?
    };
    let origin = (isize::try_from(x).ok()?, isize::try_from(y).ok()?);
    let pixels = band.read_as::<f64>(origin, size, size, None).ok()?;
    let mask = if band.mask_flags().is_ok_and(|flags| flags.is_per_dataset()) {
        let mask = band.open_mask_band().ok()?;
        let mask = mask.read_as::<u8>(origin, size, size, None).ok()?;
        Some(mask.data().iter().map(|&v| v != 0).collect())
    } else {
        None
    };
    Some((pixels.data().to_vec(), mask))
}

/// How `read` differs from GDAL's `pixels` and `mask` of the same window, which
/// [`gdal_window`] read; `None` if not at all. The stored values must be equal, floats too, and
/// NaN where GDAL has NaN.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
pub(crate) fn difference(
    read: &Block,
    (pixels, mask): &(Vec<f64>, Option<Vec<bool>>),
) -> Option<String> {
    let ours = values(&read.pixels);
    let differ = ours
        .iter()
        .zip(pixels)
        .filter(|(a, b)| a != b && !(a.is_nan() && b.is_nan()))
        .count();
    if ours.len() != pixels.len() || differ > 0 {
        return Some(format!(
            "{differ} of {} pixels differ, sizes {} and {}",
            pixels.len(),
            ours.len(),
            pixels.len()
        ));
    }
    (read.mask != *mask)
        .then(|| format!("mask {:?}, GDAL {:?}", read.mask.is_some(), mask.is_some()))
}

/// Writes a lossless JPEG 2000 file `name` of `width` by `height` with `bands` bands of
/// `value(x, y)` through GDAL, with further creation `options`, e.g. the tile size.
pub(crate) fn write_jpeg2000<T: GdalType + Copy>(
    dir: &Path,
    name: &str,
    (width, height): (usize, usize),
    bands: usize,
    value: impl Fn(usize, usize) -> T,
    options: &[&str],
) -> PathBuf {
    let memory = DriverManager::get_driver_by_name("MEM").unwrap();
    let dataset = memory
        .create_with_band_type::<T, _>("", width, height, bands)
        .unwrap();
    for band in 1..=bands {
        // band b takes the values of x + (b - 1) * width, so that bands differ
        let data: Vec<T> = (0..height)
            .flat_map(|y| (0..width).map(move |x| (x + (band - 1) * width, y)))
            .map(|(x, y)| value(x, y))
            .collect();
        dataset
            .rasterband(band)
            .unwrap()
            .write(
                (0, 0),
                (width, height),
                &mut Buffer::new((width, height), data),
            )
            .unwrap();
    }
    let path = dir.join(name);
    // GDAL takes the first value of an option, so those of the caller come first
    let options = RasterCreationOptions::from_iter(
        options
            .iter()
            .chain(&["REVERSIBLE=YES", "QUALITY=100"])
            .map(|o| (*o).to_string()),
    );
    dataset
        .create_copy(
            &DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap(),
            &path,
            &options,
        )
        .unwrap();
    path
}

/// The rayon pool of the tests' decodes, of several threads as a server's.
pub(crate) fn pool() -> &'static std::sync::Arc<rayon::ThreadPool> {
    static POOL: std::sync::LazyLock<std::sync::Arc<rayon::ThreadPool>> =
        std::sync::LazyLock::new(|| {
            std::sync::Arc::new(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(4)
                    .build()
                    .unwrap(),
            )
        });
    &POOL
}

/// What a subscriber of a test writes: the debug spans opened on the thread that records.
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// Records the spans opened on the current thread while the guards live.
    pub(crate) fn record(&self) -> (tracing::subscriber::DefaultGuard, tracing::Dispatch) {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        // With one dispatcher alive, tracing asks only the current thread's when a callsite is
        // first hit, and threads of other tests would disable the decode span for all; a second
        // one makes it ask all.
        let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        (guard, second)
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// The decodes so far, by their spans.
    pub(crate) fn decodes(&self) -> usize {
        self.text().matches("raster_reader_decode{").count()
    }
}
