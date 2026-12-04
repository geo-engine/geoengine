//! Helpers for the tests and benches of this crate and of the crates that use it.

mod range_server;

pub use range_server::{PathCounters, RangeServer};

#[cfg(test)]
pub(crate) use in_crate::{location, serve, values, write_jpeg2000};

/// Helpers that need the crate's dev-dependencies.
#[cfg(test)]
mod in_crate {
    use super::RangeServer;
    use crate::Location;
    use crate::location::StoreOptions;
    use crate::pixels::Pixels;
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
            let data: Vec<T> = (0..height)
                .flat_map(|y| (0..width).map(move |x| (x, y)))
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
        let options = RasterCreationOptions::from_iter(
            ["REVERSIBLE=YES", "QUALITY=100"]
                .iter()
                .chain(options)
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
}
