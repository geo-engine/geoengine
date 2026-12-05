//! The JPEG 2000 reader against GDAL: the levels it lists, and the pixels of every level.

use crate::bytes::{ByteSourceConfig, Fetch};
use crate::test_data::{location, serve, write_jpeg2000};
use crate::{DecodedTile, Error, RasterStore, RasterStoreConfig, Result, TileDecoder};
use gdal::Dataset;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const KIB: u64 = 1024;

/// A decoder for tests that only open files.
struct NoDecoder;

impl TileDecoder for NoDecoder {
    fn decode(&self, _: &str, _: &[u8], _: u32, _: u32) -> Result<DecodedTile> {
        panic!("this test decodes nothing")
    }
}

/// Chunks of 16 KiB; opening fetches 16 KiB, misses read ahead 16 KiB.
fn store(decoder: Arc<dyn TileDecoder>) -> RasterStore {
    RasterStore::new(RasterStoreConfig {
        bytes: ByteSourceConfig {
            chunk_size: 16 * KIB,
            ..ByteSourceConfig::default()
        },
        jp2: Fetch {
            open_bytes: 16 * KIB,
            miss_bytes: 16 * KIB,
        },
        ..RasterStoreConfig::default()
    })
    .with_tile_decoder(decoder)
}

/// A JPEG 2000 file of `width` by `height` written by GDAL, losslessly, with packet lengths.
fn write(dir: &Path, name: &str, size: (usize, usize), bands: usize, options: &[&str]) -> PathBuf {
    // poorly compressible, so tiles differ in size
    let value = |x: usize, y: usize| ((y * size.0 + x) * 2_654_435_761 % 4096) as u16;
    let options = [options, &["PLT=YES"]].concat();
    write_jpeg2000(dir, name, size, bands, value, &options)
}

/// GDAL's sizes and block sizes of the file and its overviews.
fn gdal_levels(path: &Path) -> Vec<(u64, u64, u64, u64)> {
    let dataset = Dataset::open(path).unwrap();
    let band = dataset.rasterband(1).unwrap();
    let level = |b: &gdal::raster::RasterBand| {
        let ((w, h), (bw, bh)) = (b.size(), b.block_size());
        (w as u64, h as u64, bw as u64, bh as u64)
    };
    let mut levels = vec![level(&band)];
    for i in 0..band.overview_count().unwrap() {
        levels.push(level(&band.overview(i as usize).unwrap()));
    }
    levels
}

#[tokio::test]
async fn it_lists_the_levels_and_blocks_gdal_does() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        (
            "a.jp2",
            (300, 260),
            ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=3"],
        ),
        (
            "b.jp2",
            (600, 520),
            ["BLOCKXSIZE=256", "BLOCKYSIZE=256", "RESOLUTIONS=3"],
        ),
        (
            "c.jp2",
            (1000, 700),
            ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=5"],
        ),
        (
            "d.jp2",
            (100, 90),
            ["BLOCKXSIZE=64", "BLOCKYSIZE=64", "RESOLUTIONS=3"],
        ),
    ];
    let paths: Vec<PathBuf> = cases
        .iter()
        .map(|(name, size, options)| write(dir.path(), name, *size, 1, options))
        .collect();
    let (_served, server) = serve(&paths.iter().map(PathBuf::as_path).collect::<Vec<_>>());
    let store = store(Arc::new(NoDecoder));
    for path in &paths {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap();
        let jp2 = store.open_jp2(&location(&server, name)).await.unwrap();
        let levels: Vec<_> = jp2
            .header()
            .levels
            .iter()
            .map(|l| (l.width, l.height, l.block_width, l.block_height))
            .collect();
        assert_eq!(levels, gdal_levels(path), "{name}");
        assert_eq!(jp2.header().data_type, crate::DataType::U16, "{name}");
    }
}

#[tokio::test]
async fn it_opens_a_small_file_with_one_request() {
    let dir = tempfile::tempdir().unwrap();
    let path = write(
        dir.path(),
        "a.jp2",
        (300, 260),
        1,
        &["BLOCKXSIZE=128", "BLOCKYSIZE=128", "TLM=YES"],
    );
    let (_served, server) = serve(&[&path]);
    store(Arc::new(NoDecoder))
        .open_jp2(&location(&server, "a.jp2"))
        .await
        .unwrap();
    assert_eq!(server.totals().0, 1);
}

#[tokio::test]
async fn it_refuses_what_it_does_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let rgb = write(
        dir.path(),
        "rgb.jp2",
        (300, 260),
        3,
        &["BLOCKXSIZE=128", "BLOCKYSIZE=128"],
    );
    let (_served, server) = serve(&[&rgb]);
    let error = store(Arc::new(NoDecoder))
        .open_jp2(&location(&server, "rgb.jp2"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");

    let without_decoder = RasterStore::new(RasterStoreConfig::default());
    let error = without_decoder
        .open_jp2(&location(&server, "rgb.jp2"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");
}

/// A tile whose first part does not say how many parts it has may go on elsewhere in the file.
#[tokio::test]
async fn it_refuses_tiles_with_an_unknown_number_of_parts() {
    let dir = tempfile::tempdir().unwrap();
    let path = write(
        dir.path(),
        "plain.jp2",
        (300, 260),
        1,
        &["BLOCKXSIZE=128", "BLOCKYSIZE=128"],
    );
    let mut bytes = std::fs::read(&path).unwrap();
    // SOT: marker, length 10, tile (2 bytes), tile-part length (4), part index, part count
    let sots: Vec<usize> = (0..bytes.len() - 12)
        .filter(|&i| bytes[i..i + 4] == [0xFF, 0x90, 0, 10] && bytes[i + 10..i + 12] == [0, 1])
        .collect();
    assert_eq!(sots.len(), 9, "one tile-part per tile");
    for sot in sots {
        bytes[sot + 11] = 0;
    }
    std::fs::write(&path, bytes).unwrap();

    let (_served, server) = serve(&[&path]);
    let store = store(Arc::new(NoDecoder));
    let jp2 = store
        .open_jp2(&location(&server, "plain.jp2"))
        .await
        .unwrap();
    let error = store
        .read_jp2_blocks(&jp2, 0, 0..1, 0..1)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");
}

mod decoded {
    use super::*;
    use crate::OpenJpeg;
    use crate::test_data::values;
    use gdal::DatasetOptions;

    /// GDAL's pixels of the whole `level` (0: full resolution).
    fn gdal_level(path: &Path, level: usize) -> Vec<f64> {
        let open_level = format!("OVERVIEW_LEVEL={}", level.saturating_sub(1));
        let open_level = [open_level.as_str()];
        let options = DatasetOptions {
            open_options: (level > 0).then_some(&open_level[..]),
            ..DatasetOptions::default()
        };
        let dataset = Dataset::open_ex(path, options).unwrap();
        let band = dataset.rasterband(1).unwrap();
        let size = band.size();
        band.read_as::<f64>((0, 0), size, size, None)
            .unwrap()
            .data()
            .to_vec()
    }

    /// Reads every level of `name` whole and compares it with GDAL's pixels.
    async fn assert_levels_equal_gdal(
        store: &RasterStore,
        server: &crate::test_server::RangeServer,
        path: &Path,
    ) {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap();
        let jp2 = store.open_jp2(&location(server, name)).await.unwrap();
        for (level, info) in jp2.header().levels.iter().enumerate() {
            let (columns, rows) = info.blocks();
            let (block, _) = store
                .read_jp2_blocks(&jp2, level, 0..columns, 0..rows)
                .await
                .unwrap();
            assert_eq!(
                (block.width as u64, block.height as u64),
                (info.width, info.height)
            );
            assert!(
                values(&block.pixels) == gdal_level(path, level),
                "{name} level {level}"
            );
        }
    }

    #[tokio::test]
    async fn it_reads_every_level_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        let tiles = ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=4"];
        let indexed = write(
            dir.path(),
            "indexed.jp2",
            (700, 520),
            1,
            &[&tiles[..], &["TLM=YES"]].concat(),
        );
        let plain = write(dir.path(), "plain.jp2", (700, 520), 1, &tiles);
        let (_served, server) = serve(&[&indexed, &plain]);
        let store = store(Arc::new(OpenJpeg::default()));
        assert_levels_equal_gdal(&store, &server, &indexed).await;
        assert_levels_equal_gdal(&store, &server, &plain).await;
    }

    /// Without a tile index, single tiles are found from the far end first, and each matches
    /// GDAL's pixels of the tile.
    #[tokio::test]
    async fn it_finds_tiles_without_an_index() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "plain.jp2",
            (1000, 900),
            1,
            &["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=3"],
        );
        let (_served, server) = serve(&[&path]);
        let store = store(Arc::new(OpenJpeg::default()));
        let jp2 = store
            .open_jp2(&location(&server, "plain.jp2"))
            .await
            .unwrap();
        let level = &jp2.header().levels[0];
        let (columns, rows) = level.blocks();
        let full = gdal_level(&path, 0);
        for ty in (0..rows).rev() {
            for tx in (0..columns).rev().step_by(3) {
                let (block, _) = store
                    .read_jp2_blocks(&jp2, 0, tx..tx + 1, ty..ty + 1)
                    .await
                    .unwrap();
                let want: Vec<f64> = (0..block.height)
                    .flat_map(|y| {
                        let row = (ty as usize * 128 + y) * 1000 + tx as usize * 128;
                        full[row..row + block.width].to_vec()
                    })
                    .collect();
                assert!(values(&block.pixels) == want, "tile {tx}, {ty}");
            }
        }
    }
}
