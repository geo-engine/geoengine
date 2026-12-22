//! The TIFF reader against GDAL: every level of every test file must give GDAL's pixels and masks.
//! Variants are written with GDAL at test time, so no binary fixtures are needed.

use crate::bytes::{ByteSourceConfig, Fetch, Location, ReadStats, StoreOptions};
use crate::raster::Block;
use crate::raster::HeaderLimits;
use crate::test_data::{difference, gdal_window, location, pool, serve, values};
use crate::test_server::RangeServer;
use crate::{BlockGrid, BlockRead, Error, RasterFile, RasterStore, RasterStoreConfig, Tiff};
use gdal::raster::{Buffer, ColorEntry, ColorTable, GdalType, RasterCreationOptions};
use gdal::spatial_ref::SpatialRef;
use gdal::{Dataset, DatasetOptions, DriverManager, GdalOpenFlags, Metadata};
use std::path::{Path, PathBuf};

const KIB: u64 = 1024;

fn store() -> RasterStore {
    store_with(HeaderLimits::default())
}

/// Chunks and fetches of 16 KiB, so that opening a file does not fetch all of it.
fn store_with(limits: HeaderLimits) -> RasterStore {
    RasterStore::new(RasterStoreConfig {
        bytes: ByteSourceConfig {
            chunk_size: std::num::NonZeroU64::new(16 * KIB).unwrap(),
            ..ByteSourceConfig::default()
        },
        tiff: Fetch {
            open_bytes: std::num::NonZeroU64::new(16 * KIB).unwrap(),
            miss_bytes: 16 * KIB,
        },
        limits,
        ..RasterStoreConfig::default()
    })
}

/// A file of the backend's test data. The crate depends on no Geo Engine crate, so it cannot
/// use `geoengine_datatypes::test_data!`.
fn test_data(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test_data")
        .join(path)
}

/// All blocks of `band` (from 0) of `level`.
async fn read_level(store: &RasterStore, tiff: &Tiff, band: u16, level: usize) -> Block {
    let BlockGrid { columns, rows } = tiff.header().levels[level].blocks();
    tiff.read_blocks(store, pool(), band, level, 0..columns, 0..rows)
        .await
        .unwrap()
        .block
}

/// Every level of `path`, read from the range server, equals GDAL's reading of the file. Equal
/// means equal: the reader must give the stored values, so floats are compared exactly.
async fn assert_equal_to_gdal(path: &Path) {
    let (dir, server) = serve(&[path]);
    assert_served_equal_to_gdal(&server, dir.path(), path).await;
}

/// As [`assert_equal_to_gdal`], for a file `server` serves from `dir`.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
async fn assert_served_equal_to_gdal(server: &RangeServer, dir: &Path, path: &Path) {
    let name = path.file_name().unwrap().to_str().unwrap();
    let store = store();
    let tiff = Tiff::open(&store, &location(server, name)).await.unwrap();
    assert_tiff_equal_to_gdal(&store, &tiff, &dir.join(name)).await;
}

/// As [`assert_equal_to_gdal`], for an opened file and the path GDAL reads it from.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
async fn assert_tiff_equal_to_gdal(store: &RasterStore, tiff: &Tiff, local: &Path) {
    let name = local.file_name().unwrap().to_str().unwrap();
    let gdal = Dataset::open(local).unwrap();
    let overviews = gdal.rasterband(1).unwrap().overview_count().unwrap();
    assert_eq!(
        tiff.header().levels.len(),
        usize::try_from(overviews).unwrap() + 1,
        "{name}: as many levels as GDAL"
    );

    assert_eq!(
        usize::from(tiff.header().bands.get()),
        gdal.raster_count(),
        "{name}: as many bands as GDAL"
    );
    for band in 0..tiff.header().bands.get() {
        assert_band_equal_to_gdal(store, tiff, &gdal, local, band).await;
    }

    assert_eq!(
        tiff.header().geo_transform,
        gdal.geo_transform().ok(),
        "{name}: transform"
    );
    let epsg = gdal
        .spatial_ref()
        .ok()
        .and_then(|srs| srs.auth_code().ok())
        .map(|code| u32::try_from(code).unwrap());
    assert_eq!(tiff.header().epsg, epsg, "{name}: EPSG code");
}

/// Every level of `band` (from 0) and its properties equal GDAL's reading of the file at `local`.
#[allow(clippy::float_cmp, reason = "the stored values, exactly")]
async fn assert_band_equal_to_gdal(
    store: &RasterStore,
    tiff: &Tiff,
    gdal: &Dataset,
    local: &Path,
    band: u16,
) {
    let name = format!(
        "{} band {band}",
        local.file_name().unwrap().to_str().unwrap()
    );
    for level in 0..tiff.header().levels.len() {
        let block = read_level(store, tiff, band, level).await;
        let size = (block.width, block.height);
        let want = gdal_window(gdal, band, level, (0, 0), size).unwrap();
        assert_eq!(difference(&block, &want), None, "{name} level {level}");
        let ours = values(&block.pixels);

        // one block alone, which is the decoded block itself where it is a whole one
        let BlockRead { block: single, .. } = tiff
            .read_blocks(store, pool(), band, level, 0..1, 0..1)
            .await
            .unwrap();
        let single_values = values(&single.pixels);
        let same = (0..single.height).all(|row| {
            let ours = &ours[row * block.width..row * block.width + single.width];
            let alone = &single_values[row * single.width..(row + 1) * single.width];
            ours.iter()
                .zip(alone)
                .all(|(a, b)| a == b || (a.is_nan() && b.is_nan()))
        });
        assert!(same, "{name} level {level}: the first block alone");
    }

    let role = |role: &str| tiff.header().band_role(band, role).map(str::to_string);
    let band = gdal.rasterband(usize::from(band) + 1).unwrap();
    assert_eq!(
        role("scale").and_then(|v| v.parse::<f64>().ok()),
        band.scale(),
        "{name}: scale"
    );
    assert_eq!(
        role("offset").and_then(|v| v.parse::<f64>().ok()),
        band.offset(),
        "{name}: offset"
    );
    let description = band.description().ok().filter(|d| !d.is_empty());
    assert_eq!(role("description"), description, "{name}: description");
    let nodata = band.no_data_value();
    assert_eq!(
        tiff.header().nodata.map(f64::to_bits),
        nodata.map(f64::to_bits),
        "{name}: nodata"
    );
}

/// Writes a raster of `width` by `height` with `value(x, y)` as a `GeoTIFF` through `driver`.
#[allow(
    clippy::too_many_arguments,
    reason = "a test helper with one call per variant"
)]
fn write<T: GdalType + Copy>(
    dir: &Path,
    name: &str,
    driver: &str,
    size: (usize, usize),
    value: impl Fn(usize, usize) -> T,
    options: &[&str],
    nodata: Option<f64>,
    mask: bool,
) -> PathBuf {
    let value = |_: usize, x: usize, y: usize| value(x, y);
    write_bands(dir, name, driver, size, 1, value, options, nodata, mask)
}

/// As [`write`], with `bands` bands of `value(band, x, y)` (band from 0), each with a scale,
/// offset and description of its own, and a mask for all bands.
#[allow(
    clippy::too_many_arguments,
    reason = "a test helper with one call per variant"
)]
fn write_bands<T: GdalType + Copy>(
    dir: &Path,
    name: &str,
    driver: &str,
    (width, height): (usize, usize),
    bands: usize,
    value: impl Fn(usize, usize, usize) -> T,
    options: &[&str],
    nodata: Option<f64>,
    mask: bool,
) -> PathBuf {
    let memory = DriverManager::get_driver_by_name("MEM").unwrap();
    let mut dataset = memory
        .create_with_band_type::<T, _>("", width, height, bands)
        .unwrap();
    dataset
        .set_geo_transform(&[500_000.0, 10.0, 0.0, 5_800_000.0, 0.0, -10.0])
        .unwrap();
    dataset
        .set_spatial_ref(&SpatialRef::from_epsg(32_632).unwrap())
        .unwrap();
    for b in 0..bands {
        let mut band = dataset.rasterband(b + 1).unwrap();
        band.set_no_data_value(nodata).unwrap();
        let factor = (b + 1) as f64;
        band.set_scale(0.0001 * factor).unwrap();
        band.set_offset(-0.1 * factor).unwrap();
        let description = if b == 0 {
            "red & near".to_string()
        } else {
            format!("band {b}")
        };
        band.set_description(&description).unwrap();
        let data: Vec<T> = (0..height)
            .flat_map(|y| (0..width).map(move |x| (x, y)))
            .map(|(x, y)| value(b, x, y))
            .collect();
        band.write(
            (0, 0),
            (width, height),
            &mut Buffer::new((width, height), data),
        )
        .unwrap();
    }
    if mask {
        let mut band = dataset.rasterband(1).unwrap();
        band.create_mask_band(true).unwrap();
        let mut mask_band = band.open_mask_band().unwrap();
        let valid: Vec<u8> = (0..height)
            .flat_map(|y| (0..width).map(move |x| if (x + y) % 7 == 0 { 0 } else { 255 }))
            .collect();
        mask_band
            .write(
                (0, 0),
                (width, height),
                &mut Buffer::new((width, height), valid),
            )
            .unwrap();
    }
    let path = dir.join(name);
    let options = RasterCreationOptions::from_iter(options.iter().map(|o| (*o).to_string()));
    dataset
        .create_copy(
            &DriverManager::get_driver_by_name(driver).unwrap(),
            &path,
            &options,
        )
        .unwrap();
    path
}

/// Values that compress poorly, so that blocks have different sizes.
fn noise(x: usize, y: usize) -> usize {
    (x * 7919 + y * 104_729 + (x * y) % 13) % 65_521
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "values of a test pattern in the band's type"
)]
fn noise_u16(x: usize, y: usize) -> u16 {
    noise(x, y) as u16
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "values of a test pattern in the band's type"
)]
fn noise_u8(x: usize, y: usize) -> u8 {
    noise(x, y) as u8
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    reason = "values of a test pattern in the band's type"
)]
fn noise_i16(x: usize, y: usize) -> i16 {
    ((noise(x, y) % 60_000) as i32 - 30_000) as i16
}

/// With NaN on the diagonal, as the nodata value.
#[allow(
    clippy::cast_precision_loss,
    reason = "values of a test pattern in the band's type"
)]
fn noise_f32(x: usize, y: usize) -> f32 {
    if x == y {
        f32::NAN
    } else {
        noise(x, y) as f32 / 7.0
    }
}

#[tokio::test]
async fn it_reads_the_test_data_cogs_as_gdal_does() {
    for file in [
        "raster/cloud_optimized_geotiff_from_stream_compressed.tiff",
        "raster/cloud_optimized_geotiff_big_tiff_from_stream_compressed.tiff",
        "raster/geotiff_with_mask_from_stream_compressed.tiff",
    ] {
        assert_equal_to_gdal(&test_data(file)).await;
    }
}

#[tokio::test]
async fn it_reads_written_variants_as_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let size = (1000, 700);
    let variants = [
        write::<u16>(
            d,
            "u16_deflate.tif",
            "COG",
            size,
            noise_u16,
            &["COMPRESS=DEFLATE", "PREDICTOR=2", "BLOCKSIZE=256"],
            None,
            false,
        ),
        write::<u16>(
            d,
            "u16_zstd.tif",
            "COG",
            size,
            noise_u16,
            &["COMPRESS=ZSTD", "PREDICTOR=2", "BLOCKSIZE=512"],
            Some(0.0),
            false,
        ),
        write::<f32>(
            d,
            "f32_predictor3.tif",
            "COG",
            size,
            noise_f32,
            &["COMPRESS=DEFLATE", "PREDICTOR=3", "BLOCKSIZE=256"],
            Some(f64::NAN),
            false,
        ),
        write::<u8>(
            d,
            "u8_lzw_mask.tif",
            "COG",
            size,
            noise_u8,
            &["COMPRESS=LZW", "BLOCKSIZE=256"],
            None,
            true,
        ),
        write::<i16>(
            d,
            "i16_none.tif",
            "COG",
            size,
            noise_i16,
            &["COMPRESS=NONE", "BLOCKSIZE=256"],
            Some(-30_000.0),
            false,
        ),
        write::<u8>(
            d,
            "u8_packbits.tif",
            // the COG driver does not write PackBits
            "GTiff",
            size,
            noise_u8,
            &[
                "COMPRESS=PACKBITS",
                "TILED=YES",
                "BLOCKXSIZE=256",
                "BLOCKYSIZE=256",
            ],
            None,
            false,
        ),
        write::<u16>(
            d,
            "u16_lzma.tif",
            "COG",
            size,
            noise_u16,
            &["COMPRESS=LZMA", "PREDICTOR=2", "BLOCKSIZE=256"],
            None,
            false,
        ),
    ];
    for path in &variants {
        assert_equal_to_gdal(path).await;
    }
}

/// Each band other values, so that a read of the wrong band shows.
fn shifted<T>(noise: impl Fn(usize, usize) -> T) -> impl Fn(usize, usize, usize) -> T {
    move |band, x, y| noise(x + 31 * band, y + 17 * band)
}

/// Options of the `GTiff` driver for tiled files of planar bands in big-endian byte order, which
/// the COG driver does not write.
const BIG_ENDIAN: &[&str] = &[
    "TILED=YES",
    "BLOCKXSIZE=256",
    "BLOCKYSIZE=256",
    "INTERLEAVE=BAND",
    "ENDIANNESS=BIG",
];

#[tokio::test]
async fn it_reads_each_band_of_a_file_of_planar_bands_as_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let size = (1000, 700);
    let variants = [
        write_bands::<u16>(
            d,
            "u16_bands.tif",
            "COG",
            size,
            3,
            shifted(noise_u16),
            &[
                "COMPRESS=DEFLATE",
                "PREDICTOR=2",
                "BLOCKSIZE=256",
                "INTERLEAVE=BAND",
            ],
            Some(0.0),
            false,
        ),
        write_bands::<f32>(
            d,
            "f32_tiles.tif",
            "COG",
            size,
            2,
            shifted(noise_f32),
            &[
                "COMPRESS=ZSTD",
                "PREDICTOR=3",
                "BLOCKSIZE=256",
                "INTERLEAVE=TILE",
            ],
            Some(f64::NAN),
            false,
        ),
        write_bands::<u8>(
            d,
            "u8_mask_bands.tif",
            "COG",
            size,
            2,
            shifted(noise_u8),
            &["COMPRESS=LZW", "BLOCKSIZE=256", "INTERLEAVE=BAND"],
            None,
            true,
        ),
        write_bands::<i16>(
            d,
            "i16_big_endian.tif",
            "GTiff",
            size,
            2,
            shifted(noise_i16),
            &[BIG_ENDIAN, &["COMPRESS=DEFLATE", "PREDICTOR=2"]].concat(),
            Some(-30_000.0),
            false,
        ),
        write_bands::<f32>(
            d,
            "f32_big_endian.tif",
            "GTiff",
            size,
            2,
            shifted(noise_f32),
            &[BIG_ENDIAN, &["COMPRESS=DEFLATE", "PREDICTOR=3"]].concat(),
            Some(f64::NAN),
            false,
        ),
        write_bands::<u16>(
            d,
            "u16_big_endian_none.tif",
            "GTiff",
            size,
            2,
            shifted(noise_u16),
            BIG_ENDIAN,
            None,
            false,
        ),
    ];
    for path in &variants {
        assert_equal_to_gdal(path).await;
    }
}

#[tokio::test]
async fn it_reads_each_band_of_a_file_of_bands_interleaved_by_pixel_as_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let size = (1000, 700);
    let variants = [
        write_bands::<u16>(
            d,
            "u16_pixels.tif",
            "COG",
            size,
            3,
            shifted(noise_u16),
            &[
                "COMPRESS=DEFLATE",
                "PREDICTOR=2",
                "BLOCKSIZE=256",
                "INTERLEAVE=PIXEL",
            ],
            Some(0.0),
            false,
        ),
        write_bands::<f32>(
            d,
            "f32_pixels.tif",
            "COG",
            size,
            2,
            shifted(noise_f32),
            &[
                "COMPRESS=ZSTD",
                "PREDICTOR=3",
                "BLOCKSIZE=256",
                "INTERLEAVE=PIXEL",
            ],
            Some(f64::NAN),
            false,
        ),
        // the COG driver's default for bands of bytes: interleaved by pixel, as RGB
        write_bands::<u8>(
            d,
            "u8_rgb_mask.tif",
            "COG",
            size,
            3,
            shifted(noise_u8),
            &["COMPRESS=LZW", "BLOCKSIZE=256"],
            None,
            true,
        ),
        write_bands::<i16>(
            d,
            "i16_pixels_big_endian.tif",
            "GTiff",
            size,
            2,
            shifted(noise_i16),
            &[
                "TILED=YES",
                "BLOCKXSIZE=256",
                "BLOCKYSIZE=256",
                "INTERLEAVE=PIXEL",
                "ENDIANNESS=BIG",
                "COMPRESS=DEFLATE",
                "PREDICTOR=2",
            ],
            Some(-30_000.0),
            false,
        ),
    ];
    for path in &variants {
        let gdal = Dataset::open(path).unwrap();
        let interleave = gdal.metadata_item("INTERLEAVE", "IMAGE_STRUCTURE");
        assert_eq!(interleave.as_deref(), Some("PIXEL"), "{}", path.display());
        assert_equal_to_gdal(path).await;
    }
}

/// GDAL takes the last band as mask of the others if it is alpha, there are 2 or 4 bands of 8 or
/// 16 bits and the file has no nodata value in the type's range. Otherwise an alpha band is a band
/// as the others.
#[tokio::test]
async fn it_reads_an_alpha_band_as_gdal_does() {
    const TILED: [&str; 4] = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256", "ALPHA=YES"];
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let size = (600, 400);
    let options = |more: &[&'static str]| [&TILED[..], more].concat();
    let cases = [
        (
            write_bands::<u8>(
                d,
                "rgba.tif",
                "GTiff",
                size,
                4,
                shifted(noise_u8),
                &options(&["PHOTOMETRIC=RGB", "INTERLEAVE=PIXEL", "COMPRESS=DEFLATE"]),
                None,
                false,
            ),
            true,
        ),
        (
            write_bands::<u8>(
                d,
                "rgba_planar.tif",
                "GTiff",
                size,
                4,
                shifted(noise_u8),
                &options(&["PHOTOMETRIC=RGB", "INTERLEAVE=BAND"]),
                None,
                false,
            ),
            true,
        ),
        (
            write_bands::<u16>(
                d,
                "gray_alpha_u16.tif",
                "GTiff",
                size,
                2,
                |band, x, y| noise_u16(x, y + band) % 3,
                &options(&["INTERLEAVE=PIXEL", "COMPRESS=LZW", "PREDICTOR=2"]),
                None,
                false,
            ),
            true,
        ),
        (
            write_bands::<u8>(
                d,
                "three_and_alpha.tif",
                "GTiff",
                size,
                3,
                shifted(noise_u8),
                &options(&["INTERLEAVE=PIXEL"]),
                None,
                false,
            ),
            false,
        ),
        (
            write_bands::<u8>(
                d,
                "rgba_nodata.tif",
                "GTiff",
                size,
                4,
                shifted(noise_u8),
                &options(&["PHOTOMETRIC=RGB"]),
                Some(7.0),
                false,
            ),
            false,
        ),
    ];
    let store = store();
    for (path, alpha_is_mask) in &cases {
        let (_served, server) = serve(&[path]);
        let name = path.file_name().unwrap().to_str().unwrap();
        let tiff = Tiff::open(&store, &location(&server, name)).await.unwrap();
        assert_eq!(tiff.header().mask_is_alpha, *alpha_is_mask, "{name}");
        if *alpha_is_mask {
            let size = tiff.header().levels[0];
            let size = (size.width as usize, size.height as usize);
            let gdal = Dataset::open(path).unwrap();
            let (_, mask) = gdal_window(&gdal, 0, 0, (0, 0), size).unwrap();
            let mask = mask.expect(name);
            assert!(mask.contains(&true) && mask.contains(&false), "{name}");
        }
        assert_equal_to_gdal(path).await;
    }
}

/// The data and the mask in a file of its own are read within one limit per read.
/// GDAL ignores a nodata value outside the type's range, and then takes the alpha band as mask.
#[tokio::test]
async fn it_reads_an_alpha_band_next_to_a_nodata_value_outside_the_range_as_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let options = [
        "TILED=YES",
        "ALPHA=YES",
        "PHOTOMETRIC=RGB",
        "INTERLEAVE=PIXEL",
    ];
    let path = write_bands::<u8>(
        dir.path(),
        "rgba_nodata_out_of_range.tif",
        "GTiff",
        (600, 400),
        4,
        shifted(noise_u8),
        &options,
        Some(-9999.0),
        false,
    );
    let (_served, server) = serve(&[&path]);
    let store = store();
    let tiff = Tiff::open(&store, &location(&server, "rgba_nodata_out_of_range.tif"))
        .await
        .unwrap();
    assert_eq!(tiff.header().nodata, Some(-9999.0));
    assert!(tiff.header().mask_is_alpha);
    let gdal = Dataset::open(&path).unwrap();
    let (_, mask) = gdal_window(&gdal, 0, 0, (0, 0), (600, 400)).unwrap();
    let mask = mask.expect("GDAL's alpha mask");
    assert!(mask.contains(&true) && mask.contains(&false));
    assert_equal_to_gdal(&path).await;
}

#[tokio::test]
async fn it_counts_a_mask_file_into_the_limit_of_the_read() {
    let dir = tempfile::tempdir().unwrap();
    let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"];
    // masks go to a file of their own; for this thread only, as other tests write masks
    gdal::config::set_thread_local_config_option("GDAL_TIFF_INTERNAL_MASK", "NO").unwrap();
    // the same data, once with a mask next to it and once without
    let with_mask = (512, 512);
    let masked = write(
        dir.path(),
        "masked.tif",
        "GTiff",
        with_mask,
        noise_u16,
        &options,
        None,
        true,
    );
    let plain = write(
        dir.path(),
        "plain.tif",
        "GTiff",
        with_mask,
        noise_u16,
        &options,
        None,
        false,
    );
    gdal::config::clear_thread_local_config_option("GDAL_TIFF_INTERNAL_MASK").unwrap();
    assert!(dir.path().join("masked.tif.msk").exists());

    // whether all blocks of the full resolution can be read with a limit of `bytes`
    let fits = async |path: &Path, bytes: u64| {
        let store = RasterStore::new(RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: std::num::NonZeroU64::new(16 * KIB).unwrap(),
                max_bytes_per_read: bytes,
                ..ByteSourceConfig::default()
            },
            ..RasterStoreConfig::default()
        });
        let local = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
        let tiff = Tiff::open(&store, &local).await.unwrap();
        assert_eq!(tiff.header().has_mask, path == masked);
        match tiff.read_blocks(&store, pool(), 0, 0, 0..2, 0..2).await {
            Ok(_) => true,
            Err(Error::LimitExceeded { .. }) => false,
            Err(error) => panic!("{error}"),
        }
    };
    // the least limit for the data alone
    let (mut low, mut high) = (0, std::fs::metadata(&plain).unwrap().len());
    while low < high {
        let middle = u64::midpoint(low, high);
        if fits(&plain, middle).await {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    assert!(fits(&plain, low).await);
    assert!(!fits(&masked, low).await, "the mask counts too");
}

/// GDAL reads the files next to a local `GeoTIFF` with it: overviews from `.ovr`, the mask from
/// `.msk` and the mask's overviews from `.msk.ovr`, each only if the file has none of its own.
#[tokio::test]
async fn it_reads_overview_and_mask_files_next_to_a_local_file_as_gdal_does() {
    const TILED: [&str; 4] = [
        "TILED=YES",
        "BLOCKXSIZE=256",
        "BLOCKYSIZE=256",
        "COMPRESS=DEFLATE",
    ];
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let size = (1000, 700);
    // masks go to a file of their own; for this thread only, as other tests write masks
    gdal::config::set_thread_local_config_option("GDAL_TIFF_INTERNAL_MASK", "NO").unwrap();
    let files = [
        // (name, bands, nodata, mask, overviews in the file itself, files expected next to it)
        (
            "all.tif",
            1,
            None,
            true,
            false,
            vec!["ovr", "msk", "msk.ovr"],
        ),
        ("inside.tif", 1, None, true, true, vec!["msk"]),
        ("overviews.tif", 1, Some(0.0), false, false, vec!["ovr"]),
        (
            "bands.tif",
            3,
            None,
            true,
            false,
            vec!["ovr", "msk", "msk.ovr"],
        ),
    ];
    let store = store();
    for (name, bands, nodata, mask, inside, sidecars) in files {
        let options = [&TILED[..], &["INTERLEAVE=PIXEL"]].concat();
        let noise = shifted(noise_u16);
        let path = write_bands::<u16>(d, name, "GTiff", size, bands, noise, &options, nodata, mask);
        // GDAL writes overviews into a file opened for update, else next to it
        let flags = if inside {
            GdalOpenFlags::GDAL_OF_UPDATE
        } else {
            GdalOpenFlags::GDAL_OF_READONLY
        };
        let mut dataset = Dataset::open_ex(
            &path,
            DatasetOptions {
                open_flags: flags,
                ..DatasetOptions::default()
            },
        )
        .unwrap();
        dataset.build_overviews("NEAREST", &[2, 4], &[]).unwrap();
        drop(dataset);
        for suffix in ["ovr", "msk", "msk.ovr"] {
            let sidecar = d.join(format!("{name}.{suffix}"));
            assert_eq!(
                sidecar.exists(),
                sidecars.contains(&suffix),
                "{name}.{suffix}"
            );
        }

        let local = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
        let tiff = Tiff::open(&store, &local).await.unwrap();
        assert_eq!(tiff.header().levels.len(), 3, "{name}");
        assert_eq!(tiff.header().has_mask, mask, "{name}");
        assert_tiff_equal_to_gdal(&store, &tiff, &path).await;

        // alone, as GDAL reads it where it takes the directory as empty, and over HTTP
        let levels = if inside { 3 } else { 1 };
        let alone = Tiff::open(&store, &local.clone().without_sidecar_files())
            .await
            .unwrap();
        assert_eq!(alone.header().levels.len(), levels, "{name} alone");
        assert!(!alone.header().has_mask, "{name} alone");
        let (_served, server) = serve(&[&path]);
        let remote = Tiff::open(&store, &location(&server, name)).await.unwrap();
        assert_eq!(remote.header().levels.len(), levels, "{name} over HTTP");
        assert!(!remote.header().has_mask, "{name} over HTTP");

        // a file next to the raster that changes alone, here one that goes, is seen
        if sidecars.contains(&"ovr") {
            std::fs::remove_file(d.join(format!("{name}.ovr"))).unwrap();
            let tiff = Tiff::open(&store, &local).await.unwrap();
            assert_eq!(
                tiff.header().levels.len(),
                1,
                "{name} without its overviews"
            );
        }
    }
    gdal::config::clear_thread_local_config_option("GDAL_TIFF_INTERNAL_MASK").unwrap();
}

/// A tiled TIFF with overviews added later has their image directories behind its blocks.
/// Opening it fetches the directories, not the blocks before them.
#[tokio::test]
async fn it_opens_a_file_with_directories_at_its_end_without_downloading_the_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"];
    let size = (2048, 2048);
    let path = write::<u8>(
        dir.path(),
        "plain.tif",
        "GTiff",
        size,
        noise_u8,
        &options,
        None,
        false,
    );
    let update = DatasetOptions {
        open_flags: GdalOpenFlags::GDAL_OF_UPDATE,
        ..DatasetOptions::default()
    };
    let mut dataset = Dataset::open_ex(&path, update).unwrap();
    dataset.build_overviews("NEAREST", &[2, 4], &[]).unwrap();
    drop(dataset);
    let bytes = std::fs::read(&path).unwrap();
    let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let first = u32_at(4);
    let tags = usize::from(u16::from_le_bytes([bytes[first], bytes[first + 1]]));
    let second = u32_at(first + 2 + 12 * tags);
    assert!(second > 4_000_000, "behind the blocks, at {second}");

    let (_served, server) = serve(&[&path]);
    let store = store();
    let tiff = Tiff::open(&store, &location(&server, "plain.tif"))
        .await
        .unwrap();
    let (requests, downloaded) = server.totals();
    assert!(
        downloaded < 512 * 1024,
        "{downloaded} bytes in {requests} requests"
    );
    assert_eq!(tiff.header().levels.len(), 3);
}

/// A projection of the file's own has no EPSG code, for GDAL and for this reader: the code of its
/// geographic base CRS is not the raster's.
#[tokio::test]
async fn it_names_no_epsg_code_for_a_projection_without_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sinusoidal.tif");
    {
        let memory = gdal::DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<u8, _>("", 64, 64, 1)
            .unwrap();
        // world sinusoidal, on EPSG:4326
        dataset
            .set_spatial_ref(&SpatialRef::from_definition("ESRI:54008").unwrap())
            .unwrap();
        dataset
            .set_geo_transform(&[0., 10., 0., 0., 0., -10.])
            .unwrap();
        let options = gdal::raster::RasterCreationOptions::from_iter(["TILED=YES"]);
        let tiff = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
        dataset.create_copy(&tiff, &path, &options).unwrap();
    }
    // GDAL writes no code for the geographic CRS either; other writers name it, here EPSG:4326
    let mut bytes = std::fs::read(&path).unwrap();
    let key: Vec<u8> = [2048_u16, 0, 1, 32767]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let at = bytes.windows(8).position(|w| w == key).unwrap();
    bytes[at + 6..at + 8].copy_from_slice(&4326_u16.to_le_bytes());
    std::fs::write(&path, bytes).unwrap();

    let gdal = Dataset::open(&path).unwrap();
    let authority = gdal.spatial_ref().unwrap().auth_name();
    assert_ne!(authority.as_deref(), Some("EPSG"));

    let local = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
    let tiff = Tiff::open(&store(), &local).await.unwrap();
    assert_eq!(tiff.header().epsg, None);
    assert_eq!(tiff.header().geo_transform, gdal.geo_transform().ok());
}

/// GDAL takes a geo transform from `ModelTransformation` only with all 16 values of the matrix.
#[tokio::test]
async fn it_reads_no_geo_transform_from_a_transformation_matrix_of_other_than_16_values() {
    const MODEL_TRANSFORMATION: u16 = 34264;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rotated.tif");
    {
        let memory = gdal::DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<u8, _>("", 64, 64, 1)
            .unwrap();
        // a rotation, which GDAL writes as the matrix
        dataset
            .set_geo_transform(&[500_000., 10., 2., 5_800_000., 2., -10.])
            .unwrap();
        let options = gdal::raster::RasterCreationOptions::from_iter(["TILED=YES"]);
        let tiff = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
        dataset.create_copy(&tiff, &path, &options).unwrap();
    }
    let local = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
    let tiff = Tiff::open(&store(), &local).await.unwrap();
    let gdal = Dataset::open(&path).unwrap();
    assert!(gdal.geo_transform().is_ok());
    assert_eq!(tiff.header().geo_transform, gdal.geo_transform().ok());

    // the matrix's tag of a classic little-endian TIFF, with 12 of its values
    let mut bytes = std::fs::read(&path).unwrap();
    let ifd = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let tags = usize::from(u16::from_le_bytes([bytes[ifd], bytes[ifd + 1]]));
    let tag = (0..tags)
        .map(|index| ifd + 2 + 12 * index)
        .find(|&at| u16::from_le_bytes([bytes[at], bytes[at + 1]]) == MODEL_TRANSFORMATION)
        .unwrap();
    assert_eq!(
        u32::from_le_bytes(bytes[tag + 4..tag + 8].try_into().unwrap()),
        16
    );
    bytes[tag + 4..tag + 8].copy_from_slice(&12_u32.to_le_bytes());
    let short = dir.path().join("short_matrix.tif");
    std::fs::write(&short, bytes).unwrap();

    let local = Location::parse(short.to_str().unwrap(), StoreOptions::default()).unwrap();
    let tiff = Tiff::open(&store(), &local).await.unwrap();
    let gdal = Dataset::open(&short).unwrap();
    assert!(gdal.geo_transform().is_err());
    assert_eq!(tiff.header().geo_transform, None);
}

/// The pixels of a palette image are indices into its colours, for GDAL and for this reader.
#[tokio::test]
async fn it_reads_the_indices_of_a_palette_image() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("palette.tif");
    let (width, height) = (600, 400);
    let memory = DriverManager::get_driver_by_name("MEM").unwrap();
    let dataset = memory
        .create_with_band_type::<u8, _>("", width, height, 1)
        .unwrap();
    let mut band = dataset.rasterband(1).unwrap();
    let colors = ColorTable::color_ramp(
        0,
        &ColorEntry::rgba(0, 0, 255, 255),
        255,
        &ColorEntry::rgba(255, 255, 255, 255),
    )
    .unwrap();
    band.set_color_table(&colors);
    let data: Vec<u8> = (0..height)
        .flat_map(|y| (0..width).map(move |x| noise_u8(x, y)))
        .collect();
    band.write(
        (0, 0),
        (width, height),
        &mut Buffer::new((width, height), data),
    )
    .unwrap();
    let options = RasterCreationOptions::from_iter(
        [
            "TILED=YES",
            "BLOCKXSIZE=256",
            "BLOCKYSIZE=256",
            "COMPRESS=DEFLATE",
        ]
        .map(String::from),
    );
    dataset
        .create_copy(
            &DriverManager::get_driver_by_name("GTiff").unwrap(),
            &path,
            &options,
        )
        .unwrap();
    let written = Dataset::open(&path).unwrap();
    assert!(written.rasterband(1).unwrap().color_table().is_some());
    assert_equal_to_gdal(&path).await;
    // a file of the test data, big-endian and with a nodata value
    assert_equal_to_gdal(&test_data(
        "raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF",
    ))
    .await;
}

#[tokio::test]
async fn it_downloads_only_the_blocks_of_the_band_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_bands::<u16>(
        dir.path(),
        "four.tif",
        "COG",
        (1024, 1024),
        4,
        shifted(noise_u16),
        &[
            "COMPRESS=DEFLATE",
            "BLOCKSIZE=256",
            "INTERLEAVE=BAND",
            "OVERVIEWS=NONE",
        ],
        None,
        false,
    );
    let file_size = std::fs::metadata(&path).unwrap().len();
    let (_served, server) = serve(&[&path]);
    let store = store();
    let tiff = Tiff::open(&store, &location(&server, "four.tif"))
        .await
        .unwrap();
    assert_eq!(tiff.header().bands.get(), 4);

    let BlockRead { stats, .. } = tiff
        .read_blocks(&store, pool(), 2, 0, 0..4, 0..4)
        .await
        .unwrap();
    let downloaded = stats.bytes + stats.joined_bytes;
    // a quarter of the file, and the fetch size around it
    assert!(
        downloaded < file_size * 2 / 5,
        "{downloaded} of {file_size} bytes"
    );
    let result = tiff.read_blocks(&store, pool(), 4, 0, 0..1, 0..1).await;
    assert!(matches!(result, Err(Error::Invalid { .. })), "{result:?}");
}

/// The reads of the bands of blocks that hold all bands, and of their mask, share one decode: a
/// second band needs no bytes of the file, and reads what it would read alone.
#[tokio::test]
async fn it_decodes_a_block_of_all_bands_once_for_the_reads_of_its_bands() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_bands::<u8>(
        dir.path(),
        "rgb_mask.tif",
        "COG",
        (1000, 700),
        3,
        shifted(noise_u8),
        &["COMPRESS=LZW", "BLOCKSIZE=256", "OVERVIEWS=NONE"],
        None,
        true,
    );
    let (_served, server) = serve(&[&path]);
    let location = location(&server, "rgb_mask.tif");
    let store = store();
    let tiff = Tiff::open(&store, &location).await.unwrap();
    let alone = RasterStore::new(RasterStoreConfig {
        decoded_bytes: None,
        ..RasterStoreConfig::default()
    });
    let tiff_alone = Tiff::open(&alone, &location).await.unwrap();

    let BlockRead {
        block: first,
        stats,
    } = tiff
        .read_blocks(&store, pool(), 0, 0, 0..4, 0..3)
        .await
        .unwrap();
    assert!(stats.requests > 0 && first.mask.is_some());
    // the downloaded bytes are gone: what the next bands read is decoded blocks
    store.source.clear();
    for band in 1..3 {
        let BlockRead {
            block: shared,
            stats,
        } = tiff
            .read_blocks(&store, pool(), band, 0, 0..4, 0..3)
            .await
            .unwrap();
        assert_eq!(stats, ReadStats::default(), "band {band}");
        assert_eq!(shared, read_level(&alone, &tiff_alone, band, 0).await);
        assert_ne!(shared.pixels, first.pixels);
    }
    // of the bands' blocks and of the mask's
    let kept = store.decoded.as_ref().unwrap();
    kept.run_pending_tasks().await;
    assert_eq!(kept.entry_count(), 2 * 4 * 3);
}

#[tokio::test]
async fn it_fills_missing_blocks_of_a_sparse_file_as_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse.tif");
    {
        let driver = DriverManager::get_driver_by_name("GTiff").unwrap();
        let options = RasterCreationOptions::from_iter(
            [
                "TILED=YES",
                "SPARSE_OK=TRUE",
                "BLOCKXSIZE=256",
                "BLOCKYSIZE=256",
                "COMPRESS=DEFLATE",
            ]
            .map(str::to_string),
        );
        let dataset = driver
            .create_with_band_type_with_options::<u16, _>(&path, 1000, 700, 1, &options)
            .unwrap();
        let mut band = dataset.rasterband(1).unwrap();
        band.set_no_data_value(Some(7.0)).unwrap();
        band.write(
            (256, 256),
            (256, 256),
            &mut Buffer::new((256, 256), vec![42_u16; 256 * 256]),
        )
        .unwrap();
    }
    assert_equal_to_gdal(&path).await;
}

#[tokio::test]
async fn it_reads_the_header_with_one_request_and_a_unit_with_at_most_two() {
    let dir = tempfile::tempdir().unwrap();
    let path = write::<u16>(
        dir.path(),
        "big.tif",
        "COG",
        (2000, 2000),
        noise_u16,
        &["COMPRESS=DEFLATE", "PREDICTOR=2", "BLOCKSIZE=256"],
        None,
        false,
    );
    let (_served, server) = serve(&[&path]);
    let store = store();

    let tiff = Tiff::open(&store, &location(&server, "big.tif"))
        .await
        .unwrap();
    assert_eq!(server.totals().0, 1, "the header");
    assert_eq!(tiff.header().levels.len(), 4);

    server.reset();
    let BlockRead { block, stats } = tiff
        .read_blocks(&store, pool(), 0, 0, 2..4, 2..4)
        .await
        .unwrap();
    assert_eq!((block.width, block.height), (512, 512));
    assert!(server.totals().0 <= 2, "{} requests", server.totals().0);
    assert_eq!(stats.requests, server.totals().0);
}

/// Blocks of more pixels than the limit, in a file the reader reads otherwise: the file is not
/// supported, so GDAL reads it, not a read beyond a limit of one read.
#[tokio::test]
async fn it_leaves_a_file_with_too_large_blocks_to_gdal() {
    let file = "cloud_optimized_geotiff_from_stream_compressed.tiff";
    let (_served, server) = serve(&[&test_data(&format!("raster/{file}"))]);
    assert!(Tiff::open(&store(), &location(&server, file)).await.is_ok());
    let small_blocks = store_with(HeaderLimits {
        max_block_pixels: 100,
        ..HeaderLimits::default()
    });
    let result = Tiff::open(&small_blocks, &location(&server, file)).await;
    assert!(
        matches!(result, Err(Error::Unsupported { .. })),
        "{result:?}"
    );
}

/// Headers that would make `async-tiff` reserve memory without end, loop or panic.
#[tokio::test]
async fn it_refuses_broken_headers() {
    const TILE_OFFSETS: u16 = 324;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"];
    let good = write::<u8>(
        d,
        "good.tif",
        "GTiff",
        (600, 600),
        noise_u8,
        &options,
        None,
        false,
    );
    let good = std::fs::read(good).unwrap();
    // a classic little-endian TIFF: the first image's place, its number of tags, then 12 bytes
    // per tag (number, type, count of values, place), then the next image's place
    let u16_at = |at: usize| usize::from(u16::from_le_bytes([good[at], good[at + 1]]));
    let ifd = u32::from_le_bytes(good[4..8].try_into().unwrap()) as usize;
    let tags = u16_at(ifd);
    let tag = (0..tags)
        .map(|index| ifd + 2 + 12 * index)
        .find(|&at| u16_at(at) == usize::from(TILE_OFFSETS))
        .unwrap();
    let next = ifd + 2 + 12 * tags;
    let patched = |name: &str, at: usize, value: u32| {
        let mut bytes = good.clone();
        bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        let path = d.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    let files = [
        patched("circle.tif", next, ifd as u32),
        patched("many_values.tif", tag + 4, u32::MAX),
        patched("few_offsets.tif", tag + 4, 1),
    ];
    // a mask of 16 bits: the image after the first, whose bits per sample are one inline value
    let masked = write::<u8>(
        d,
        "masked.tif",
        "GTiff",
        (600, 600),
        noise_u8,
        &options,
        None,
        true,
    );
    let mut masked = std::fs::read(masked).unwrap();
    let u16_in =
        |bytes: &[u8], at: usize| usize::from(u16::from_le_bytes([bytes[at], bytes[at + 1]]));
    let first = u32::from_le_bytes(masked[4..8].try_into().unwrap()) as usize;
    let second = first + 2 + 12 * u16_in(&masked, first);
    let second = u32::from_le_bytes(masked[second..second + 4].try_into().unwrap()) as usize;
    let bits = (0..u16_in(&masked, second))
        .map(|index| second + 2 + 12 * index)
        .find(|&at| u16_in(&masked, at) == 258)
        .unwrap();
    assert!(
        matches!(masked[bits + 8], 1 | 8),
        "the mask's bits per sample"
    );
    masked[bits + 8] = 16;
    std::fs::write(d.join("wide_mask.tif"), masked).unwrap();

    let wide_mask = d.join("wide_mask.tif");
    let mut files: Vec<&Path> = files.iter().map(PathBuf::as_path).collect();
    files.push(&wide_mask);
    let (_served, server) = serve(&files);
    let store = store();

    let result = Tiff::open(&store, &location(&server, "wide_mask.tif")).await;
    assert!(
        matches!(result, Err(Error::Unsupported { .. })),
        "{result:?}"
    );

    for name in ["circle.tif", "many_values.tif", "few_offsets.tif"] {
        let place = location(&server, name);
        let open = Tiff::open(&store, &place);
        let result = tokio::time::timeout(std::time::Duration::from_secs(20), open)
            .await
            .expect(name);
        let refused = match name {
            "many_values.tif" => matches!(result, Err(Error::Unsupported { .. })),
            _ => matches!(result, Err(Error::Invalid { .. })),
        };
        assert!(refused, "{name}: {result:?}");
    }
}

#[tokio::test]
async fn it_refuses_a_read_beyond_the_decoded_limit() {
    let (_served, server) = serve(&[&test_data(
        "raster/cloud_optimized_geotiff_from_stream_compressed.tiff",
    )]);
    let store = store_with(HeaderLimits {
        max_decoded_bytes_per_read: 1000,
        ..HeaderLimits::default()
    });
    let tiff = Tiff::open(
        &store,
        &location(
            &server,
            "cloud_optimized_geotiff_from_stream_compressed.tiff",
        ),
    )
    .await
    .unwrap();
    let result = tiff.read_blocks(&store, pool(), 0, 0, 0..1, 0..1).await;
    assert!(
        matches!(result, Err(Error::LimitExceeded { .. })),
        "{result:?}"
    );
}

/// Bands that share their blocks are decoded together: a read of one band counts them all.
#[tokio::test]
async fn it_counts_all_bands_of_shared_blocks_for_the_decoded_limit() {
    let dir = tempfile::tempdir().unwrap();
    let block = 256 * 256;
    for (interleave, fits) in [("BAND", true), ("PIXEL", false)] {
        let name = format!("{interleave}.tif");
        let interleave = format!("INTERLEAVE={interleave}");
        let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256", &interleave];
        let noise = shifted(noise_u8);
        let path = write_bands::<u8>(
            dir.path(),
            &name,
            "GTiff",
            (256, 256),
            3,
            noise,
            &options,
            None,
            false,
        );
        let (_served, server) = serve(&[&path]);
        // one band of a block, but not three
        let store = store_with(HeaderLimits {
            max_decoded_bytes_per_read: 2 * block,
            ..HeaderLimits::default()
        });
        let tiff = Tiff::open(&store, &location(&server, &name)).await.unwrap();
        let result = tiff.read_blocks(&store, pool(), 0, 0, 0..1, 0..1).await;
        assert_eq!(result.is_ok(), fits, "{name}: {:?}", result.err());
    }
}

/// The parsing of the `GDAL_METADATA` tag.
mod metadata {
    use super::super::header::metadata_items;
    use crate::raster::{DataType, Header};

    #[test]
    fn it_reads_gdal_metadata_items() {
        let xml = r#"<GDALMetadata>
  <Item name="AREA_OR_POINT">Area</Item>
  <Item name="SCALE" sample="0" role="scale">0.0001</Item>
  <Item name="OFFSET" sample="0" role="offset">-0.1</Item>
  <Item name="DESCRIPTION" sample="0" role="description">Red &amp;amp; near</Item>
  <Item name="CLOUDS" domain="IMAGERY">12</Item>
</GDALMetadata>"#;
        let items = metadata_items(xml);
        assert_eq!(items.len(), 5);
        assert_eq!(items[0].sample, None);
        assert_eq!(items[4].domain.as_deref(), Some("IMAGERY"));
        let header = Header {
            levels: Vec::new(),
            data_type: DataType::U8,
            nodata: None,
            geo_transform: None,
            geo_transform_of_negative_scale_y: None,
            epsg: None,
            bands: std::num::NonZeroU16::MIN,
            has_mask: false,
            mask_is_alpha: false,
            metadata: items,
        };
        assert_eq!(header.band_role(0, "scale"), Some("0.0001"));
        assert_eq!(header.band_role(0, "offset"), Some("-0.1"));
        assert_eq!(header.band_role(0, "description"), Some("Red & near"));
    }

    #[test]
    fn it_survives_broken_metadata() {
        for xml in [
            "<Item",
            "<Item name=\"a\">no end",
            "<Item name=\"a",
            "",
            "<Item/>",
        ] {
            let _ = metadata_items(xml);
        }
    }
}

/// A read of the coarsest level downloads that level, and of the fetch size around it nothing of
/// the next level.
#[tokio::test]
async fn it_reads_ahead_only_within_the_level_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = write::<u16>(
        dir.path(),
        "levels.tif",
        "COG",
        (2000, 2000),
        noise_u16,
        &["COMPRESS=DEFLATE", "BLOCKSIZE=256"],
        None,
        false,
    );
    let (_served, server) = serve(&[&path]);
    let store = RasterStore::new(RasterStoreConfig {
        bytes: ByteSourceConfig {
            chunk_size: std::num::NonZeroU64::new(16 * KIB).unwrap(),
            ..ByteSourceConfig::default()
        },
        tiff: Fetch {
            open_bytes: std::num::NonZeroU64::new(16 * KIB).unwrap(),
            miss_bytes: 1024 * KIB,
        },
        ..RasterStoreConfig::default()
    });
    let tiff = Tiff::open(&store, &location(&server, "levels.tif"))
        .await
        .unwrap();
    let coarsest = tiff.header().levels.len() - 1;
    let span = tiff.ifds[coarsest].span.clone().unwrap();
    let next = tiff.ifds[coarsest - 1].span.clone().unwrap();
    assert!(
        span.end <= next.start,
        "GDAL writes the coarsest level first"
    );

    let BlockGrid { columns, rows } = tiff.header().levels[coarsest].blocks();
    let BlockRead { stats, .. } = tiff
        .read_blocks(&store, pool(), 0, coarsest, 0..columns, 0..rows)
        .await
        .unwrap();
    let downloaded = stats.bytes + stats.joined_bytes;
    assert!(
        downloaded <= span.end - span.start + 2 * 16 * KIB,
        "{downloaded} bytes for a level of {span:?}, the next is {next:?}"
    );
}

/// Replaces block (1, 1) of the data or of the mask of `path` by a valid DEFLATE stream of 10
/// bytes, so that it decodes to fewer samples than its level states.
fn shorten_block(path: &Path, mask: bool) {
    use std::io::{Seek, Write};
    let dataset = Dataset::open(path).unwrap();
    let band = dataset.rasterband(1).unwrap();
    let band = if mask {
        band.open_mask_band().unwrap()
    } else {
        band
    };
    let tag = |name: &str| -> u64 {
        band.metadata_item(&format!("{name}_1_1"), "TIFF")
            .unwrap()
            .parse()
            .unwrap()
    };
    let (offset, size) = (tag("BLOCK_OFFSET"), tag("BLOCK_SIZE"));
    let mut short = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    short.write_all(&[7; 10]).unwrap();
    let short = short.finish().unwrap();
    assert!((short.len() as u64) < size);
    drop(dataset);
    let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(std::io::SeekFrom::Start(offset)).unwrap();
    file.write_all(&short).unwrap();
}

/// GDAL reads a `PackBits` block of the last row of blocks that holds only the image's rows, as
/// some writers store it, and fails one that holds fewer.
#[tokio::test]
async fn it_reads_a_packbits_block_cut_at_the_image_as_gdal_does() {
    use std::io::{Seek, Write};
    let dir = tempfile::tempdir().unwrap();
    let options = [
        "TILED=YES",
        "BLOCKXSIZE=32",
        "BLOCKYSIZE=32",
        "COMPRESS=PACKBITS",
    ];
    let size = (64, 40);
    // the image's last 8 rows, and fewer
    for (name, rows, readable) in [("cut.tif", 8, true), ("shorter.tif", 4, false)] {
        let path = write::<u8>(
            dir.path(),
            name,
            "GTiff",
            size,
            noise_u8,
            &options,
            None,
            false,
        );
        let dataset = Dataset::open(&path).unwrap();
        let band = dataset.rasterband(1).unwrap();
        let tag = |name: &str, column: usize| -> u64 {
            band.metadata_item(&format!("{name}_{column}_1"), "TIFF")
                .unwrap()
                .parse()
                .unwrap()
        };
        let blocks: Vec<(u64, u64)> = (0..2)
            .map(|column| (tag("BLOCK_OFFSET", column), tag("BLOCK_SIZE", column)))
            .collect();
        drop(dataset);
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        for (column, (offset, stored)) in blocks.into_iter().enumerate() {
            // literal runs of at most 128 bytes, then no-ops (-128) up to the stored size
            let pixels: Vec<u8> = (32..32 + rows)
                .flat_map(|y| (0..32).map(move |x| noise_u8(column * 32 + x, y)))
                .collect();
            let mut packed: Vec<u8> = pixels
                .chunks(128)
                .flat_map(|run| std::iter::once(run.len() as u8 - 1).chain(run.iter().copied()))
                .collect();
            assert!(packed.len() as u64 <= stored, "{name}");
            packed.resize(crate::to_usize(stored), 0x80);
            file.seek(std::io::SeekFrom::Start(offset)).unwrap();
            file.write_all(&packed).unwrap();
        }
        drop(file);

        let gdal = Dataset::open(&path).unwrap();
        let read = gdal_window(&gdal, 0, 0, (0, 0), size);
        assert_eq!(read.is_some(), readable, "{name}: GDAL");
        if readable {
            assert_equal_to_gdal(&path).await;
        } else {
            let (_served, server) = serve(&[&path]);
            let store = store();
            let tiff = Tiff::open(&store, &location(&server, name)).await.unwrap();
            let result = tiff.read_blocks(&store, pool(), 0, 0, 0..1, 1..2).await;
            assert!(result.is_err(), "{name}: {result:?}");
        }
    }
}

/// A block that decodes to fewer samples than its level states fails a read of several blocks,
/// for the data and for the mask: the missing pixels never stay zeros.
#[tokio::test]
async fn it_refuses_a_cog_with_a_short_block_in_a_composed_read() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let options = ["COMPRESS=DEFLATE", "BLOCKSIZE=256"];
    let data = write::<u8>(
        d,
        "data.tif",
        "COG",
        (512, 512),
        noise_u8,
        &options,
        None,
        true,
    );
    let mask = write::<u8>(
        d,
        "mask.tif",
        "COG",
        (512, 512),
        noise_u8,
        &options,
        None,
        true,
    );
    shorten_block(&data, false);
    shorten_block(&mask, true);
    let (_served, server) = serve(&[&data, &mask]);
    let store = store();

    for name in ["data.tif", "mask.tif"] {
        let tiff = Tiff::open(&store, &location(&server, name)).await.unwrap();
        assert_eq!(
            tiff.header().levels[0].blocks(),
            BlockGrid {
                columns: 2,
                rows: 2
            }
        );
        let result = tiff.read_blocks(&store, pool(), 0, 0, 0..2, 0..2).await;
        assert!(
            matches!(result, Err(Error::Invalid { .. } | Error::Tiff { .. })),
            "{name}: {result:?}"
        );
    }
}

/// Through S3 in path style from the range server, see [`RangeServer::start_s3`]: the keys are
/// made up, the server checks only who signed.
mod s3 {
    use super::*;

    const FILE: &str = "raster/cloud_optimized_geotiff_from_stream_compressed.tiff";

    /// Serves [`FILE`] as `s3://bucket/cog.tif` to requests of `signer`.
    fn serve_s3(signer: crate::test_server::Signer) -> (tempfile::TempDir, RangeServer) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("bucket")).unwrap();
        std::fs::copy(test_data(FILE), dir.path().join("bucket/cog.tif")).unwrap();
        let server = RangeServer::start_s3(dir.path().into(), signer);
        (dir, server)
    }

    fn s3_location(server: &RangeServer, key: &str, options: StoreOptions) -> Location {
        let options = StoreOptions {
            endpoint: Some(server.url("").trim_end_matches('/').to_string()),
            allow_http: true,
            ..options
        };
        Location::parse(&format!("s3://bucket/{key}"), options).unwrap()
    }

    fn signed_by(key_id: &str, region: &str) -> StoreOptions {
        StoreOptions {
            region: Some(region.to_string()),
            access_key_id: Some(key_id.to_string()),
            secret_access_key: Some("made-up-secret".to_string()),
            ..StoreOptions::default()
        }
    }

    #[tokio::test]
    async fn it_reads_a_cog_from_s3_signed_with_the_datasets_key() {
        let signer = Some(("dataset-key".to_string(), "eu-central-1".to_string()));
        let (dir, server) = serve_s3(signer);
        let store = store();

        let other = s3_location(&server, "cog.tif", signed_by("other-key", "eu-central-1"));
        let denied = Tiff::open(&store, &other).await;
        assert!(matches!(denied, Err(Error::Denied { .. })), "{denied:?}");

        let location = s3_location(&server, "cog.tif", signed_by("dataset-key", "eu-central-1"));
        let tiff = Tiff::open(&store, &location).await.unwrap();
        assert_tiff_equal_to_gdal(&store, &tiff, &dir.path().join("bucket/cog.tif")).await;
        assert!(server.gets() > 1, "the blocks were read from the server");
    }

    #[tokio::test]
    async fn it_sends_no_signature_for_unsigned_s3() {
        let (dir, server) = serve_s3(None);
        let store = store();
        let unsigned = StoreOptions {
            skip_signature: true,
            ..signed_by("dataset-key", "eu-central-1")
        };

        let tiff = Tiff::open(&store, &s3_location(&server, "cog.tif", unsigned))
            .await
            .unwrap();
        assert_tiff_equal_to_gdal(&store, &tiff, &dir.path().join("bucket/cog.tif")).await;
    }

    #[tokio::test]
    async fn it_reports_a_missing_s3_object_as_missing() {
        let (_dir, server) = serve_s3(None);
        let unsigned = StoreOptions {
            skip_signature: true,
            ..StoreOptions::default()
        };

        let missing = Tiff::open(&store(), &s3_location(&server, "missing.tif", unsigned)).await;
        assert!(
            matches!(missing, Err(Error::NotFound { .. })),
            "{missing:?}"
        );
    }
}
