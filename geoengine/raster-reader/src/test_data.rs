//! Files and servers for the crate's tests; they need its dev-dependencies.

use crate::Location;
use crate::bytes::StoreOptions;
use crate::raster::Pixels;
use crate::test_server::RangeServer;
use gdal::DriverManager;
use gdal::raster::{Buffer, GdalType, RasterCreationOptions};
use std::path::{Path, PathBuf};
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
