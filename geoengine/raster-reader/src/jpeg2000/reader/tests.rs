//! The JPEG 2000 reader against GDAL: the levels it lists, and the pixels of every level.

use super::Jp2;
use super::index::{self, MainHeader, Parse};
use crate::bytes::{ByteSourceConfig, Fetch};
use crate::test_data::{location, serve, write_jpeg2000};
use crate::{
    DecodedTile, Error, HeaderLimits, RasterFile, RasterStore, RasterStoreConfig, Result,
    TileDecoder,
};
use gdal::Dataset;
use std::ops::Range;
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
    .with_jp2_decoder(decoder)
}

/// A JPEG 2000 file of `width` by `height` written by GDAL, losslessly, with packet lengths.
fn write(dir: &Path, name: &str, size: (usize, usize), bands: usize, options: &[&str]) -> PathBuf {
    // poorly compressible, so tiles differ in size
    let value = |x: usize, y: usize| ((y * size.0 + x) * 2_654_435_761 % 4096) as u16;
    let options = [options, &["PLT=YES"]].concat();
    write_jpeg2000(dir, name, size, bands, value, &options)
}

/// GDAL's sizes of the file and its overviews.
fn gdal_levels(path: &Path) -> Vec<(u64, u64)> {
    let dataset = Dataset::open(path).unwrap();
    let band = dataset.rasterband(1).unwrap();
    let level = |b: &gdal::raster::RasterBand| (b.size().0 as u64, b.size().1 as u64);
    let mut levels = vec![level(&band)];
    for i in 0..band.overview_count().unwrap() {
        levels.push(level(&band.overview(i as usize).unwrap()));
    }
    levels
}

#[tokio::test]
async fn it_lists_the_levels_gdal_does_with_the_tiles_as_blocks() {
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
        // tiles of 75 by 65 pixels at the third level: GDAL lists no further one
        (
            "f.jp2",
            (600, 520),
            ["BLOCKXSIZE=300", "BLOCKYSIZE=260", "RESOLUTIONS=5"],
        ),
        // smaller than its one tile: the level is the block
        (
            "e.jp2",
            (300, 200),
            ["BLOCKXSIZE=2048", "BLOCKYSIZE=2048", "RESOLUTIONS=3"],
        ),
        // one tile over 1024 pixels, which GDAL reads in other blocks
        (
            "g.jp2",
            (1100, 1100),
            ["BLOCKXSIZE=1100", "BLOCKYSIZE=1100", "RESOLUTIONS=4"],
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
        let jp2 = Jp2::open(&store, &location(&server, name)).await.unwrap();
        let levels = &jp2.header().levels;
        let sizes: Vec<_> = levels.iter().map(|l| (l.width, l.height)).collect();
        assert_eq!(sizes, gdal_levels(path), "{name}");
        let (tile_width, tile_height) = (u64::from(jp2.main.tile.0), u64::from(jp2.main.tile.1));
        for (n, level) in levels.iter().enumerate() {
            let tile = (tile_width.div_ceil(1 << n), tile_height.div_ceil(1 << n));
            let block = (level.block_width, level.block_height);
            assert_eq!(block, (tile.0.min(level.width), tile.1.min(level.height)));
        }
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
    Jp2::open(&store(Arc::new(NoDecoder)), &location(&server, "a.jp2"))
        .await
        .unwrap();
    assert_eq!(server.totals().0, 1);
}

/// The georeference of a GMLJP2 box, a `GeoJP2` box, or both, is GDAL's.
#[tokio::test]
async fn it_reads_the_georeference_of_gmljp2_and_geojp2_boxes() {
    use gdal::raster::{Buffer, RasterCreationOptions};
    use gdal::{DriverManager, spatial_ref::SpatialRef};
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = DriverManager::get_driver_by_name("MEM")
        .unwrap()
        .create_with_band_type::<u8, _>("", 64, 64, 1)
        .unwrap();
    let geo_transform = [399_960.0, 10.0, 0.0, 5_900_040.0, 0.0, -10.0];
    dataset.set_geo_transform(&geo_transform).unwrap();
    dataset
        .set_spatial_ref(&SpatialRef::from_epsg(32632).unwrap())
        .unwrap();
    let data = Buffer::new((64, 64), vec![7_u8; 64 * 64]);
    dataset
        .rasterband(1)
        .unwrap()
        .write((0, 0), (64, 64), &mut { data })
        .unwrap();
    let driver = DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap();
    let names = ["gml.jp2", "geojp2.jp2", "both.jp2"];
    for (name, boxes) in names.into_iter().zip([
        ["GMLJP2=YES", "GeoJP2=NO"],
        ["GMLJP2=NO", "GeoJP2=YES"],
        ["GMLJP2=YES", "GeoJP2=YES"],
    ]) {
        let options = RasterCreationOptions::from_iter(boxes.map(str::to_string));
        drop(
            dataset
                .create_copy(&driver, dir.path().join(name), &options)
                .unwrap(),
        );
    }
    let paths = names.map(|name| dir.path().join(name));
    let (_served, server) = serve(&paths.iter().map(PathBuf::as_path).collect::<Vec<_>>());
    let store = store(Arc::new(NoDecoder));
    for name in names {
        let file = Jp2::open(&store, &location(&server, name)).await.unwrap();
        assert_eq!(file.header().geo_transform, Some(geo_transform), "{name}");
        assert_eq!(file.header().epsg, Some(32632), "{name}");
    }
}

#[tokio::test]
async fn it_refuses_what_it_does_not_read() {
    let dir = tempfile::tempdir().unwrap();

    // a file the reader reads, but not without a decoder
    let readable = write(dir.path(), "readable.jp2", (600, 600), 1, &[]);
    let (_served_readable, readable_server) = serve(&[&readable]);
    let readable = location(&readable_server, "readable.jp2");
    Jp2::open(&store(Arc::new(NoDecoder)), &readable)
        .await
        .unwrap();
    // tiles of more pixels than the limit: GDAL reads the file, it is no limit of one read
    let small_tiles = RasterStore::new(RasterStoreConfig {
        limits: HeaderLimits {
            max_block_pixels: 100,
            ..HeaderLimits::default()
        },
        ..RasterStoreConfig::default()
    })
    .with_jp2_decoder(Arc::new(NoDecoder));
    let error = Jp2::open(&small_tiles, &readable).await.unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");
    let without_decoder = RasterStore::new(RasterStoreConfig::default());
    let error = Jp2::open(&without_decoder, &readable).await.unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");
}

/// The codestream's main header and the tile-parts of `file` in file order: tile, index and
/// range in the file.
fn tile_parts_of(file: &[u8]) -> (MainHeader, Vec<(u16, u8, Range<usize>)>) {
    fn done<T>(parsed: Result<Parse<T>>) -> T {
        match parsed.unwrap() {
            Parse::Done(value) => value,
            Parse::Need(n) => panic!("the whole file should be enough, not {n} bytes"),
        }
    }
    let start = done(index::codestream("file", file, file.len() as u64)).start;
    let header = done(index::main_header(
        "file",
        file,
        0,
        start,
        HeaderLimits::default(),
    ));
    let mut parts = Vec::new();
    let mut at = usize::try_from(header.first_tile_part).unwrap();
    while file[at..at + 2] == [0xFF, 0x90] {
        let part = done(index::tile_part(
            "file",
            file,
            0,
            at as u64,
            file.len() as u64 - 2,
        ));
        let end = at + part.length as usize;
        parts.push((part.tile, part.index, at..end));
        at = end;
    }
    assert_eq!(file[at..at + 2], [0xFF, 0xD9], "the codestream ends");
    (header, parts)
}

/// Rewrites the file at `path` so that no tile-part states how many parts its tile has.
fn drop_part_counts(path: &Path) {
    let mut file = std::fs::read(path).unwrap();
    for (_, _, range) in tile_parts_of(&file).1 {
        // TNsot, the last byte of the SOT marker segment
        file[range.start + 11] = 0;
    }
    std::fs::write(path, file).unwrap();
}

/// Rewrites the file at `path` so that the tile-parts of its tiles are interleaved: the first
/// parts of all tiles, then their second parts, and so on. A tile index is rewritten with them.
fn interleave_parts(path: &Path) {
    let file = std::fs::read(path).unwrap();
    let (header, mut parts) = tile_parts_of(&file);
    let first = usize::try_from(header.first_tile_part).unwrap();
    let end = parts.last().unwrap().2.end;
    parts.sort_by_key(|&(tile, index, _)| (index, tile));

    let mut out = file[..first].to_vec();
    for (_, _, range) in &parts {
        out.extend_from_slice(&file[range.clone()]);
    }
    out.extend_from_slice(&file[end..]);

    // the marker segments of the main header, after SOC
    let mut at = usize::try_from(header.segments[0].0).unwrap();
    while at < first {
        let length = usize::from(u16::from_be_bytes([out[at + 2], out[at + 3]]));
        if out[at..at + 2] == [0xFF, 0x55] {
            // Stlm: the bytes of an entry's tile number and of its length
            let (tile_bytes, length_bytes) = (
                usize::from((out[at + 5] >> 4) & 3),
                if out[at + 5] & 0x40 == 0 { 2 } else { 4 },
            );
            assert!(tile_bytes > 0, "entries that name their tile");
            let entry = tile_bytes + length_bytes;
            let entries = &mut out[at + 6..at + 2 + length];
            assert_eq!(entries.len(), parts.len() * entry, "one TLM marker for all");
            for (entry, (tile, _, range)) in entries.chunks_mut(entry).zip(&parts) {
                entry[..tile_bytes].copy_from_slice(&tile.to_be_bytes()[2 - tile_bytes..]);
                let length = u32::try_from(range.len()).unwrap().to_be_bytes();
                entry[tile_bytes..].copy_from_slice(&length[4 - length_bytes..]);
            }
        }
        at += 2 + length;
    }
    std::fs::write(path, out).unwrap();
}

/// Without packet lengths, a tile index or a stated number of parts, nothing tells whether a
/// tile goes on elsewhere in the file. Parts that are interleaved are only found with an index.
#[tokio::test]
async fn it_refuses_tiles_whose_parts_it_cannot_find() {
    let dir = tempfile::tempdir().unwrap();
    let tiles = ["BLOCKXSIZE=128", "BLOCKYSIZE=128"];
    let value = |x: usize, y: usize| ((y * 300 + x) * 997 % 4096) as u16;
    let open_ended = write_jpeg2000(dir.path(), "open.jp2", (300, 260), 1, value, &tiles);
    drop_part_counts(&open_ended);
    let interleaved = write(
        dir.path(),
        "interleaved.jp2",
        (300, 260),
        1,
        &[&tiles[..], &["RESOLUTIONS=4", "TILEPARTS=RESOLUTIONS"]].concat(),
    );
    interleave_parts(&interleaved);
    let (_, parts) = tile_parts_of(&std::fs::read(&interleaved).unwrap());
    assert_eq!(parts.len(), 9 * 4, "four parts per tile");
    assert_eq!(
        (parts[1].0, parts[1].1),
        (1, 0),
        "the next tile's first part"
    );

    let (_served, server) = serve(&[&open_ended, &interleaved]);
    let store = store(Arc::new(NoDecoder));
    for name in ["open.jp2", "interleaved.jp2"] {
        let jp2 = Jp2::open(&store, &location(&server, name)).await.unwrap();
        let error = jp2.read_blocks(&store, 0, 0, 0..1, 0..1).await.unwrap_err();
        assert!(
            matches!(error, Error::Unsupported { .. }),
            "{name}: {error}"
        );
    }
}

/// A tile index lists four parts of a tile whose parts say that they are five: the read would
/// end with the four and decode a tile that misses packets.
#[tokio::test]
async fn it_refuses_a_tile_index_with_fewer_parts_than_the_tile_states() {
    let dir = tempfile::tempdir().unwrap();
    let options = [
        "BLOCKXSIZE=128",
        "BLOCKYSIZE=128",
        "RESOLUTIONS=4",
        "TILEPARTS=RESOLUTIONS",
        "TLM=YES",
    ];
    let path = write(dir.path(), "parts.jp2", (300, 300), 1, &options);
    let mut file = std::fs::read(&path).unwrap();
    let (header, parts) = tile_parts_of(&file);
    assert!(header.tile_parts.is_some(), "a file with a tile index");
    for (_, _, part) in parts.iter().filter(|(tile, _, _)| *tile == 0) {
        // TNsot, the number of the tile's parts, is the last byte of the part's 12
        assert_eq!(file[part.start + 11], 4);
        file[part.start + 11] = 5;
    }
    std::fs::write(&path, file).unwrap();

    let (_served, server) = serve(&[&path]);
    let store = store(Arc::new(NoDecoder));
    let jp2 = Jp2::open(&store, &location(&server, "parts.jp2"))
        .await
        .unwrap();
    let error = jp2.read_blocks(&store, 0, 0, 0..1, 0..1).await.unwrap_err();
    // the decoder's panic is an invalid file, too
    assert!(
        error.to_string().contains("number of tile-parts"),
        "{error}"
    );
}

/// Adds a comment segment (COM) to the main header of the file at `path`, which has no tile
/// index, holding what looks like the start of a tile-part of `tile` that ends beyond the bytes an
/// open fetches.
fn add_false_tile_part(path: &Path, tile: u16) {
    let file = std::fs::read(path).unwrap();
    let (header, _) = tile_parts_of(&file);
    assert!(header.tile_parts.is_none(), "a file without a tile index");
    let first = usize::try_from(header.first_tile_part).unwrap();
    let mut sot = vec![0xFF, 0x90, 0x00, 0x0A];
    sot.extend_from_slice(&tile.to_be_bytes());
    sot.extend_from_slice(&(512 * 1024_u32).to_be_bytes());
    sot.extend_from_slice(&[0, 1]);
    // Lcom, then Rcom 0: binary
    let mut com = vec![0xFF, 0x64];
    com.extend_from_slice(&u16::try_from(4 + sot.len()).unwrap().to_be_bytes());
    com.extend_from_slice(&[0, 0]);
    com.extend_from_slice(&sot);
    let mut out = [&file[..first], &com, &file[first..]].concat();
    grow_codestream_box(&mut out, com.len());
    std::fs::write(path, out).unwrap();
}

/// Grows the box of the codestream (jp2c) of `file` by `added` bytes, unless it states no length.
fn grow_codestream_box(file: &mut [u8], added: usize) {
    let start = match index::codestream("file", file, file.len() as u64).unwrap() {
        Parse::Done(codestream) => usize::try_from(codestream.start).unwrap(),
        Parse::Need(_) => unreachable!("the whole file"),
    };
    assert_eq!(
        &file[start - 4..start],
        b"jp2c",
        "a box of 8 bytes before the codestream"
    );
    let length = u32::from_be_bytes(file[start - 8..start - 4].try_into().unwrap());
    if length != 0 {
        let grown = length + u32::try_from(added).unwrap();
        file[start - 8..start - 4].copy_from_slice(&grown.to_be_bytes());
    }
}

/// Rewrites the file at `path`, which has no tile index, so that its tile `moved` is at the end.
fn move_tile_to_end(path: &Path, moved: u16) {
    let file = std::fs::read(path).unwrap();
    let (header, parts) = tile_parts_of(&file);
    assert!(header.tile_parts.is_none(), "a file without a tile index");
    let first = usize::try_from(header.first_tile_part).unwrap();
    let end = parts.last().unwrap().2.end;
    let mut out = file[..first].to_vec();
    let (others, last): (Vec<_>, Vec<_>) = parts.iter().partition(|(tile, _, _)| *tile != moved);
    for (_, _, range) in others.into_iter().chain(last) {
        out.extend_from_slice(&file[range.clone()]);
    }
    out.extend_from_slice(&file[end..]);
    std::fs::write(path, out).unwrap();
}

/// Rewrites the file at `path`, which has no tile index, so that tiles `a` and `b` swap places.
fn swap_tiles(path: &Path, a: u16, b: u16) {
    let file = std::fs::read(path).unwrap();
    let (header, parts) = tile_parts_of(&file);
    assert!(header.tile_parts.is_none(), "a file without a tile index");
    let first = usize::try_from(header.first_tile_part).unwrap();
    let end = parts.last().unwrap().2.end;
    let range_of = |tile: u16| parts.iter().find(|p| p.0 == tile).unwrap().2.clone();
    let mut out = file[..first].to_vec();
    for (tile, _, range) in &parts {
        let range = match *tile {
            t if t == a => range_of(b),
            t if t == b => range_of(a),
            _ => range.clone(),
        };
        out.extend_from_slice(&file[range]);
    }
    out.extend_from_slice(&file[end..]);
    std::fs::write(path, out).unwrap();
}

/// Adds a comment segment (COM) to the header of the tile-part of `tile` in the file at `path`,
/// which has no tile index, holding what looks like the start of a tile-part of `claimed` that ends
/// near the file's end, as bytes of packet lengths may.
fn add_false_tile_part_to_tile(path: &Path, tile: u16, claimed: u16) {
    let file = std::fs::read(path).unwrap();
    let (header, parts) = tile_parts_of(&file);
    assert!(header.tile_parts.is_none(), "a file without a tile index");
    let at = parts.iter().find(|p| p.0 == tile).unwrap().2.start;
    // Lcom, Rcom 0 (binary), then the false SOT segment
    let mut com = vec![0xFF, 0x64, 0x00, 0x10, 0x00, 0x00, 0xFF, 0x90, 0x00, 0x0A];
    com.extend_from_slice(&claimed.to_be_bytes());
    let false_length = u32::try_from(file.len() - at - 100).unwrap();
    com.extend_from_slice(&false_length.to_be_bytes());
    com.extend_from_slice(&[0, 1]);
    // after the tile-part's SOT segment, whose length grows with it
    let mut out = [&file[..at + 12], &com, &file[at + 12..]].concat();
    let length = u32::from_be_bytes(out[at + 6..at + 10].try_into().unwrap());
    let grown = length + u32::try_from(com.len()).unwrap();
    out[at + 6..at + 10].copy_from_slice(&grown.to_be_bytes());
    grow_codestream_box(&mut out, com.len());
    std::fs::write(path, out).unwrap();
}

/// Without a tile index, the tiles must be in order. A search for a tile out of order gives up
/// after a few windows of the file, and does not read through it.
#[tokio::test]
async fn it_gives_up_on_a_tile_out_of_order_after_a_few_windows() {
    let dir = tempfile::tempdir().unwrap();
    let value = |x: usize, y: usize| ((y * 1000 + x) * 997 % 4096) as u16;
    let path = write_jpeg2000(
        dir.path(),
        "moved.jp2",
        (1000, 900),
        1,
        value,
        &["BLOCKXSIZE=128", "BLOCKYSIZE=128"],
    );
    // tile 35 of 8 by 8: column 3, row 4
    move_tile_to_end(&path, 35);
    let size = std::fs::metadata(&path).unwrap().len();
    let (_served, server) = serve(&[&path]);
    let store = store(Arc::new(NoDecoder));
    let jp2 = Jp2::open(&store, &location(&server, "moved.jp2"))
        .await
        .unwrap();
    let error = jp2.read_blocks(&store, 0, 0, 3..4, 4..5).await.unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error}");
    let read = server.totals().1;
    // 475 KB of 1.45 MB when this was written
    assert!(read < size / 2, "{read} of {size} bytes read");
}

mod decoded {
    use super::*;
    use crate::OpenJpeg;
    use crate::test_data::values;
    use gdal::DatasetOptions;

    /// GDAL's pixels of the whole `level` (0: full resolution).
    fn gdal_level(path: &Path, level: usize) -> Vec<f64> {
        gdal_band_level(path, level, 1)
    }

    /// The file at `path` as GDAL opens `level` (0: full resolution) of it.
    fn gdal_open_level(path: &Path, level: usize) -> Dataset {
        let open_level = format!("OVERVIEW_LEVEL={}", level.saturating_sub(1));
        let open_level = [open_level.as_str()];
        let options = DatasetOptions {
            open_options: (level > 0).then_some(&open_level[..]),
            ..DatasetOptions::default()
        };
        Dataset::open_ex(path, options).unwrap()
    }

    /// Where GDAL's mask of `band` (from 1) of `level` says a pixel is valid.
    fn gdal_band_mask(path: &Path, level: usize, band: usize) -> Vec<bool> {
        let dataset = gdal_open_level(path, level);
        let band = dataset.rasterband(band).unwrap();
        let mask = band.open_mask_band().unwrap();
        let size = mask.size();
        mask.read_as::<u8>((0, 0), size, size, None)
            .unwrap()
            .data()
            .iter()
            .map(|&m| m != 0)
            .collect()
    }

    /// GDAL's pixels of `band` (from 1) of `level` of the file at `path`.
    fn gdal_band_level(path: &Path, level: usize, band: usize) -> Vec<f64> {
        let dataset = gdal_open_level(path, level);
        let band = dataset.rasterband(band).unwrap();
        let size = band.size();
        band.read_as::<f64>((0, 0), size, size, None)
            .unwrap()
            .data()
            .to_vec()
    }

    /// Reads every band and level of `name` whole and compares it with GDAL's pixels and mask.
    async fn assert_levels_equal_gdal(
        store: &RasterStore,
        server: &crate::test_server::RangeServer,
        path: &Path,
    ) {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap();
        let jp2 = Jp2::open(store, &location(server, name)).await.unwrap();
        for band in 0..jp2.header().bands {
            for (level, info) in jp2.header().levels.iter().enumerate() {
                let (columns, rows) = info.blocks();
                let (block, _) = jp2
                    .read_blocks(store, band, level, 0..columns, 0..rows)
                    .await
                    .unwrap();
                assert_eq!(
                    (block.width as u64, block.height as u64),
                    (info.width, info.height)
                );
                assert!(
                    values(&block.pixels) == gdal_band_level(path, level, usize::from(band) + 1),
                    "{name} band {band} level {level}"
                );
                let mask = block
                    .mask
                    .unwrap_or_else(|| vec![true; block.width * block.height]);
                assert!(
                    mask == gdal_band_mask(path, level, usize::from(band) + 1),
                    "{name} band {band} level {level}: mask"
                );
            }
        }
    }

    /// An alpha band, of 8, 16 and of 1 bit, is a band and the mask of the others, as in GDAL.
    #[tokio::test]
    async fn it_reads_alpha_bands_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        // zero in places, so that the mask has holes
        let value = |x: usize, y: usize| ((x * 7 + y * 13) % 23) as u8;
        let tiles = ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "PLT=YES", "ALPHA=YES"];
        let alpha = write_jpeg2000(dir.path(), "alpha.jp2", (300, 260), 4, value, &tiles);
        let one_bit = write_jpeg2000(
            dir.path(),
            "one_bit.jp2",
            (300, 260),
            4,
            value,
            &[&tiles[..], &["1BIT_ALPHA=YES"]].concat(),
        );
        let wide = |x: usize, y: usize| ((x * 7 + y * 13) % 23) as u16 * 1000;
        let sixteen = write_jpeg2000(dir.path(), "sixteen.jp2", (300, 260), 2, wide, &tiles);
        let (_served, server) = serve(&[&alpha, &one_bit, &sixteen]);
        let store = store(Arc::new(OpenJpeg::default()));
        for path in [&alpha, &one_bit, &sixteen] {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap();
            let jp2 = Jp2::open(&store, &location(&server, name)).await.unwrap();
            assert!(jp2.header().mask_is_alpha, "{name}");
            assert_levels_equal_gdal(&store, &server, path).await;
        }
    }

    /// A last tile-part may state no length; it runs to the end of the codestream.
    #[tokio::test]
    async fn it_reads_a_last_tile_part_without_length() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "open_ended.jp2",
            (300, 260),
            1,
            &["BLOCKXSIZE=512", "BLOCKYSIZE=512"],
        );
        let mut file = std::fs::read(&path).unwrap();
        let (_, parts) = tile_parts_of(&file);
        let [(_, _, part)] = &parts[..] else {
            panic!("one tile-part, not {}", parts.len());
        };
        // Psot, after the marker, its length and the tile's number
        file[part.start + 6..part.start + 10].fill(0);
        std::fs::write(&path, &file).unwrap();
        let (_served, server) = serve(&[&path]);
        assert_levels_equal_gdal(&store(Arc::new(OpenJpeg::default())), &server, &path).await;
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
        // resolution first, so a level needs the first packets also with several layers
        let rpcl = write(
            dir.path(),
            "rpcl.jp2",
            (700, 520),
            3,
            &[&tiles[..], &["PROGRESSION=RPCL", "QUALITY=50,100"]].concat(),
        );
        let rlcp = write(
            dir.path(),
            "rlcp.jp2",
            (700, 520),
            1,
            &[&tiles[..], &["PROGRESSION=RLCP", "QUALITY=20,50,100"]].concat(),
        );
        let pcrl = write(
            dir.path(),
            "pcrl.jp2",
            (700, 520),
            1,
            &[
                &tiles[..],
                &[
                    "PROGRESSION=PCRL",
                    "QUALITY=50,100",
                    // one precinct per resolution, GDAL's are 512 pixels
                    "PRECINCTS={1024,1024}",
                ],
            ]
            .concat(),
        );
        // the packets of a resolution are not together in these: their tiles are read whole
        let scattered = write(
            dir.path(),
            "scattered.jp2",
            (700, 520),
            3,
            &[&tiles[..], &["PROGRESSION=PCRL", "PLT=YES"]].concat(),
        );
        let layers = write(
            dir.path(),
            "layers.jp2",
            (700, 520),
            1,
            &[&tiles[..], &["QUALITY=50,100", "PLT=YES"]].concat(),
        );
        let big_tile = write(
            dir.path(),
            "big_tile.jp2",
            (1100, 1100),
            1,
            &["BLOCKXSIZE=1100", "BLOCKYSIZE=1100", "RESOLUTIONS=4"],
        );
        let small_tiles = write(
            dir.path(),
            "small_tiles.jp2",
            (250, 200),
            1,
            &["BLOCKXSIZE=16", "BLOCKYSIZE=16", "BLOCKSIZE_STRICT=YES"],
        );
        // markers after each packet header: such tiles are read whole
        let eph = ["PLT=YES", "EPH=YES", "PROGRESSION=RPCL"];
        let eph_parts = write(
            dir.path(),
            "eph_parts.jp2",
            (700, 520),
            1,
            &[&tiles[..], &eph[..], &["TILEPARTS=RESOLUTIONS"]].concat(),
        );
        let eph_whole = write(
            dir.path(),
            "eph_whole.jp2",
            (700, 520),
            1,
            &[&tiles[..], &eph[..]].concat(),
        );
        let files: [&Path; 11] = [
            &indexed,
            &plain,
            &rpcl,
            &rlcp,
            &pcrl,
            &eph_parts,
            &eph_whole,
            &scattered,
            &layers,
            &small_tiles,
            &big_tile,
        ];
        let (_served, server) = serve(&files);
        let store = store(Arc::new(OpenJpeg::default()));
        for path in files {
            assert_levels_equal_gdal(&store, &server, path).await;
        }
    }

    /// Several precincts per resolution: a level's packets are more than one per layer.
    #[tokio::test]
    async fn it_reads_every_level_of_a_file_with_several_precincts_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        let options = [
            "BLOCKXSIZE=128",
            "BLOCKYSIZE=128",
            "RESOLUTIONS=4",
            "PROGRESSION=RPCL",
            "PLT=YES",
            "PRECINCTS={64,64},{32,32}",
        ];
        let path = write(dir.path(), "precincts.jp2", (700, 520), 1, &options);
        let (_served, server) = serve(&[&path]);
        let store = store(Arc::new(OpenJpeg::default()));
        assert_levels_equal_gdal(&store, &server, &path).await;
    }

    /// Files of three components, as Sentinel-2's true colour image: every band of every level
    /// equals GDAL's, with and without the colour transform and the tile index.
    #[tokio::test]
    async fn it_reads_every_band_of_rgb_files_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        let value = |x: usize, y: usize| ((x * 7 + y * 13) % 251) as u8;
        let tiles = [
            "BLOCKXSIZE=128",
            "BLOCKYSIZE=128",
            "RESOLUTIONS=3",
            "PLT=YES",
        ];
        let files = [
            ("ycc.jp2", vec!["YCC=YES", "TLM=YES"], 1),
            ("rgb.jp2", vec!["YCC=NO"], 0),
        ];
        let mut paths = Vec::new();
        for (name, options, mct) in &files {
            let options = [&tiles[..], options].concat();
            let path = write_jpeg2000(dir.path(), name, (300, 260), 3, value, &options);
            // the multiple component transform flag of COD
            let file = std::fs::read(&path).unwrap();
            let (header, _) = tile_parts_of(&file);
            let cod = header
                .segments
                .iter()
                .find(|&&(at, _)| file[at as usize..at as usize + 2] == [0xFF, 0x52])
                .unwrap()
                .0 as usize;
            assert_eq!(file[cod + 8], *mct, "{name}");
            paths.push(path);
        }
        let (_served, server) = serve(&paths.iter().map(PathBuf::as_path).collect::<Vec<_>>());
        let store = store(Arc::new(OpenJpeg::default()));
        for path in &paths {
            assert_levels_equal_gdal(&store, &server, path).await;
        }
    }

    /// Counts its decodes, which `OpenJPEG` does.
    #[derive(Default)]
    struct Counting(std::sync::atomic::AtomicUsize);

    impl TileDecoder for Counting {
        fn decode(
            &self,
            location: &str,
            codestream: &[u8],
            tile: u32,
            reduce: u32,
        ) -> Result<DecodedTile> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            OpenJpeg::default().decode(location, codestream, tile, reduce)
        }
    }

    /// The reads of the three bands of a tile at once decode it once; without the cache of decoded
    /// tiles, once each. So do the reads of the windows of a file of one band and one tile.
    #[tokio::test]
    async fn it_decodes_a_tile_once_for_the_reads_that_share_it() {
        let dir = tempfile::tempdir().unwrap();
        let value = |x: usize, y: usize| ((x * 7 + y * 13) % 251) as u8;
        let options = ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "PLT=YES", "YCC=YES"];
        let rgb = write_jpeg2000(dir.path(), "rgb.jp2", (300, 260), 3, value, &options);
        let one_tile = ["BLOCKXSIZE=300", "BLOCKYSIZE=260", "PLT=YES"];
        let gray = write_jpeg2000(dir.path(), "gray.jp2", (300, 260), 1, value, &one_tile);
        let (_served, server) = serve(&[rgb.as_path(), gray.as_path()]);
        for (cache_bytes, per_tile) in [(64 << 20, 1), (0, 3)] {
            let decoder = Arc::new(Counting::default());
            let decodes = || decoder.0.load(std::sync::atomic::Ordering::Relaxed);
            let store = RasterStore::new(RasterStoreConfig {
                decoded_bytes: cache_bytes,
                ..RasterStoreConfig::default()
            })
            .with_jp2_decoder(decoder.clone());
            let jp2 = Jp2::open(&store, &location(&server, "rgb.jp2"))
                .await
                .unwrap();
            let (r, g, b) = tokio::join!(
                jp2.read_blocks(&store, 0, 0, 0..1, 0..1),
                jp2.read_blocks(&store, 1, 0, 0..1, 0..1),
                jp2.read_blocks(&store, 2, 0, 0..1, 0..1),
            );
            assert_ne!(r.unwrap().0.pixels, g.unwrap().0.pixels, "bands differ");
            b.unwrap();
            assert_eq!(decodes(), per_tile, "cache of {cache_bytes} bytes");
            jp2.read_blocks(&store, 0, 0, 1..2, 0..1).await.unwrap();
            assert_eq!(decodes(), per_tile + 1, "cache of {cache_bytes} bytes");
        }

        let decoder = Arc::new(Counting::default());
        let store =
            RasterStore::new(RasterStoreConfig::default()).with_jp2_decoder(decoder.clone());
        let jp2 = Jp2::open(&store, &location(&server, "gray.jp2"))
            .await
            .unwrap();
        // the windows of a view, at once and after each other
        let windows = (0..4).map(|_| jp2.read_blocks(&store, 0, 0, 0..1, 0..1));
        futures::future::try_join_all(windows).await.unwrap();
        jp2.read_blocks(&store, 0, 0, 0..1, 0..1).await.unwrap();
        assert_eq!(decoder.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    /// Reads single tiles of the full resolution of `name` (`width` wide), from the far end first,
    /// and compares each with GDAL's pixels of the tile.
    async fn assert_tiles_equal_gdal(
        store: &RasterStore,
        server: &crate::test_server::RangeServer,
        path: &Path,
        width: usize,
    ) {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap();
        let jp2 = Jp2::open(store, &location(server, name)).await.unwrap();
        let level = &jp2.header().levels[0];
        let (columns, rows) = level.blocks();
        let tile = level.block_width as usize;
        let full = gdal_level(path, 0);
        for ty in (0..rows).rev() {
            for tx in (0..columns).rev().step_by(3) {
                let (block, _) = jp2
                    .read_blocks(store, 0, 0, tx..tx + 1, ty..ty + 1)
                    .await
                    .unwrap();
                let want: Vec<f64> = (0..block.height)
                    .flat_map(|y| {
                        let row = (ty as usize * tile + y) * width + tx as usize * tile;
                        full[row..row + block.width].to_vec()
                    })
                    .collect();
                assert!(values(&block.pixels) == want, "{name} tile {tx}, {ty}");
            }
        }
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
        assert_tiles_equal_gdal(&store, &server, &path, 1000).await;
    }

    /// Without a tile index, tile-parts longer than a search window are found, too: the window
    /// grows until it shows a whole part.
    #[tokio::test]
    async fn it_finds_tiles_longer_than_a_search_window() {
        let dir = tempfile::tempdir().unwrap();
        // 3 by 2 tiles of noise, longer than a search window of 256 KiB
        let noise = |x: usize, y: usize| {
            (((y * 1536 + x) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 52) as u16
        };
        let path = write_jpeg2000(
            dir.path(),
            "long.jp2",
            (1536, 1024),
            1,
            noise,
            &["BLOCKXSIZE=512", "BLOCKYSIZE=512", "PLT=YES"],
        );
        let (_served, server) = serve(&[&path]);
        let (_, parts) = tile_parts_of(&std::fs::read(&path).unwrap());
        assert!(parts.iter().all(|part| part.2.len() > 300_000));
        let store = store(Arc::new(OpenJpeg::default()));
        assert_tiles_equal_gdal(&store, &server, &path, 1536).await;
    }

    /// A tile out of order leaves the search for the tiles in order between the known ones intact:
    /// a tile found after it in the file is still searched for, and read as GDAL does.
    #[tokio::test]
    async fn it_finds_tiles_next_to_a_tile_out_of_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "swapped.jp2",
            (1000, 900),
            1,
            &["BLOCKXSIZE=128", "BLOCKYSIZE=128"],
        );
        // tiles of 8 by 8; tile 20 lies where tile 40 was
        swap_tiles(&path, 20, 40);
        let (_served, server) = serve(&[&path]);
        let store = store(Arc::new(OpenJpeg::default()));
        let jp2 = Jp2::open(&store, &location(&server, "swapped.jp2"))
            .await
            .unwrap();
        // the search for tile 40 (column 0, row 5) finds tile 20 among tiles 37 to 43
        let _ = jp2.read_blocks(&store, 0, 0, 0..1, 5..6).await;
        // so for tile 25 (column 1, row 3), the nearest known tile below starts after the
        // nearest known tile above
        let (block, _) = jp2.read_blocks(&store, 0, 0, 1..2, 3..4).await.unwrap();
        let full = gdal_level(&path, 0);
        let want: Vec<f64> = (0..128)
            .flat_map(|y| {
                let row = (3 * 128 + y) * 1000 + 128;
                full[row..row + 128].to_vec()
            })
            .collect();
        assert!(values(&block.pixels) == want, "tile 25");
    }

    /// Bytes of a tile-part's header that look like a tile-part whose end the window does not show
    /// are not taken for one.
    #[tokio::test]
    async fn it_finds_no_tile_parts_in_a_tile_part_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "comment.jp2",
            (1000, 900),
            1,
            &["BLOCKXSIZE=128", "BLOCKYSIZE=128"],
        );
        add_false_tile_part_to_tile(&path, 10, 50);
        let (_served, server) = serve(&[&path]);
        let store = store(Arc::new(OpenJpeg::default()));
        let jp2 = Jp2::open(&store, &location(&server, "comment.jp2"))
            .await
            .unwrap();
        // a search window that starts in the header of tile 10's tile-part, before the comment
        let file = std::fs::read(&path).unwrap();
        let (_, parts) = tile_parts_of(&file);
        let from = parts.iter().find(|p| p.0 == 10).unwrap().2.start + 2;
        jp2.scan("comment.jp2", &file[from..from + 64 * 1024], from as u64)
            .unwrap();
        let full = gdal_level(&path, 0);
        // tile 11, which the window found, then tile 50, which it did not
        for (tx, ty) in [(3, 1), (2, 6)] {
            let (block, _) = jp2
                .read_blocks(&store, 0, 0, tx..tx + 1, ty..ty + 1)
                .await
                .unwrap();
            let want: Vec<f64> = (0..128)
                .flat_map(|y| {
                    let row = (ty as usize * 128 + y) * 1000 + tx as usize * 128;
                    full[row..row + 128].to_vec()
                })
                .collect();
            assert!(values(&block.pixels) == want, "tile {tx}, {ty}");
        }
    }

    /// Bytes of the main header that look like a tile-part are not taken for one.
    #[tokio::test]
    async fn it_finds_no_tile_parts_in_the_main_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            dir.path(),
            "comment.jp2",
            (1000, 900),
            1,
            &["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=3"],
        );
        add_false_tile_part(&path, 0);
        let (_served, server) = serve(&[&path]);
        let store = store(Arc::new(OpenJpeg::default()));
        assert_tiles_equal_gdal(&store, &server, &path, 1000).await;
    }

    const PARTS: [&str; 4] = [
        "BLOCKXSIZE=128",
        "BLOCKYSIZE=128",
        "RESOLUTIONS=4",
        "TILEPARTS=RESOLUTIONS",
    ];

    /// Tiles of one tile-part per resolution: with a tile index, also if the parts of the tiles
    /// are interleaved; without one, where the parts of a tile follow each other.
    #[tokio::test]
    async fn it_reads_tiles_of_several_parts_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        let size = (1000, 900);
        let indexed = write(
            dir.path(),
            "indexed.jp2",
            size,
            1,
            &[&PARTS[..], &["TLM=YES"]].concat(),
        );
        let interleaved = write(
            dir.path(),
            "interleaved.jp2",
            size,
            1,
            &[&PARTS[..], &["TLM=YES"]].concat(),
        );
        interleave_parts(&interleaved);
        let plain = write(dir.path(), "plain.jp2", size, 1, &PARTS);
        for path in [&indexed, &interleaved, &plain] {
            let (_, parts) = tile_parts_of(&std::fs::read(path).unwrap());
            assert_eq!(parts.len(), 8 * 8 * 4, "four parts per tile");
        }

        let (_served, server) = serve(&[&indexed, &interleaved, &plain]);
        for path in [&indexed, &interleaved, &plain] {
            // a store of its own, so that single tiles are searched for in a file not yet read
            let tiles = store(Arc::new(OpenJpeg::default()));
            assert_tiles_equal_gdal(&tiles, &server, path, size.0).await;
            let levels = store(Arc::new(OpenJpeg::default()));
            assert_levels_equal_gdal(&levels, &server, path).await;
        }
    }

    /// Without a stated number of parts, the packet lengths tell that a tile is complete: for
    /// tiles of one part and of several.
    #[tokio::test]
    async fn it_reads_tiles_that_do_not_state_their_number_of_parts() {
        let dir = tempfile::tempdir().unwrap();
        let single = write(
            dir.path(),
            "single.jp2",
            (700, 520),
            1,
            &["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=4"],
        );
        let several = write(dir.path(), "several.jp2", (700, 520), 1, &PARTS);
        drop_part_counts(&single);
        drop_part_counts(&several);

        let (_served, server) = serve(&[&single, &several]);
        let store = store(Arc::new(OpenJpeg::default()));
        assert_levels_equal_gdal(&store, &server, &single).await;
        assert_levels_equal_gdal(&store, &server, &several).await;
    }

    /// A coarse level needs only the first parts of a tile, so it downloads a fraction of the
    /// tile. With a tile index, full resolution fetches all parts of a tile with one request;
    /// without, with at most one per part.
    #[tokio::test]
    async fn it_reads_only_the_parts_a_level_needs() {
        let dir = tempfile::tempdir().unwrap();
        let options = [
            "BLOCKXSIZE=512",
            "BLOCKYSIZE=512",
            "RESOLUTIONS=4",
            "TILEPARTS=RESOLUTIONS",
        ];
        let indexed = write(
            dir.path(),
            "indexed.jp2",
            (1000, 900),
            1,
            &[&options[..], &["TLM=YES"]].concat(),
        );
        let plain = write(dir.path(), "plain.jp2", (1000, 900), 1, &options);
        let (_served, server) = serve(&[&indexed, &plain]);
        // the cost of a tile of a level, in a store of its own, so that nothing is cached
        let cost = |name: &'static str, level: usize, tile: u64| {
            let location = location(&server, name);
            async move {
                let store = store(Arc::new(OpenJpeg::default()));
                let jp2 = Jp2::open(&store, &location).await.unwrap();
                let (_, stats) = jp2
                    .read_blocks(&store, 0, level, tile..tile + 1, tile..tile + 1)
                    .await
                    .unwrap();
                stats
            }
        };

        // the last tile is not in what opening the file fetched
        let (coarse, full) = (
            cost("indexed.jp2", 3, 1).await,
            cost("indexed.jp2", 0, 1).await,
        );
        assert_eq!((coarse.requests, full.requests), (1, 1));
        assert!(coarse.bytes * 3 <= full.bytes, "{coarse:?} of {full:?}");

        // the first tile's first part comes with the header
        let (coarse, full) = (cost("plain.jp2", 3, 0).await, cost("plain.jp2", 0, 0).await);
        assert_eq!(coarse.requests, 0);
        assert!((1..=4).contains(&full.requests), "{full:?}");
    }
}

/// A file without a tile index of 512 tiles, of which the first half hold next to nothing: a
/// tile's place is not where tiles of one size would put it.
#[tokio::test]
async fn it_finds_a_tile_among_many_uneven_ones_with_few_requests() {
    let dir = tempfile::tempdir().unwrap();
    let uneven = |x: usize, y: usize| {
        if y < 4096 {
            0
        } else {
            (x.wrapping_mul(2_654_435_761) ^ y.wrapping_mul(40_503)) as u8
        }
    };
    let path = write_jpeg2000(
        dir.path(),
        "uneven.jp2",
        (4096, 8192),
        1,
        uneven,
        &["BLOCKXSIZE=256", "BLOCKYSIZE=256", "TLM=NO"],
    );
    let (_, parts) = tile_parts_of(&std::fs::read(&path).unwrap());
    assert_eq!(parts.len(), 512);
    let (_served, server) = serve(&[&path]);

    for (column, row) in [
        (8, 24),
        (15, 31),
        (3, 5),
        (0, 17),
        (12, 20),
        (5, 28),
        (0, 16),
    ] {
        let store = store(Arc::new(crate::OpenJpeg::default()));
        let jp2 = Jp2::open(&store, &location(&server, "uneven.jp2"))
            .await
            .unwrap();
        let (_, stats) = jp2
            .read_blocks(&store, 0, 0, column..column + 1, row..row + 1)
            .await
            .unwrap();
        assert!(stats.requests <= 5, "tile {column}, {row}: {stats:?}");
    }
}

/// Tiles of noise, which does not compress, in a file without a tile index: their parts lie far
/// apart, so that each search for one reads its own windows.
fn write_noise_without_tile_index(dir: &Path, name: &str) -> PathBuf {
    let noise = |x: usize, y: usize| (x.wrapping_mul(2_654_435_761) ^ y.wrapping_mul(40_503)) as u8;
    write_jpeg2000(
        dir,
        name,
        (2048, 2048),
        1,
        noise,
        &["BLOCKXSIZE=512", "BLOCKYSIZE=512", "TLM=NO", "PLT=YES"],
    )
}

/// The limit per read holds for the sum of its requests: the searches for all tiles of a level
/// and the reads of their parts, each of them well within it.
#[tokio::test]
async fn it_bounds_the_bytes_of_a_jpeg_2000_read_over_all_its_requests() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_noise_without_tile_index(dir.path(), "noise.jp2");
    let size = std::fs::metadata(&path).unwrap().len();
    let (_served, server) = serve(&[&path]);
    let store = || {
        RasterStore::new(RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: 16 * KIB,
                // one request per range, so that no request of the read comes near the limit
                merge_gap: 0,
                max_bytes_per_read: size / 2,
                ..ByteSourceConfig::default()
            },
            jp2: Fetch {
                open_bytes: 16 * KIB,
                miss_bytes: 16 * KIB,
            },
            ..RasterStoreConfig::default()
        })
        .with_jp2_decoder(Arc::new(crate::OpenJpeg::default()))
    };
    let place = location(&server, "noise.jp2");

    let store_of_level = store();
    let jp2 = Jp2::open(&store_of_level, &place).await.unwrap();
    let coarsest = jp2.header().levels.len() - 1;
    let (columns, rows) = jp2.header().levels[coarsest].blocks();
    let result = jp2
        .read_blocks(&store_of_level, 0, coarsest, 0..columns, 0..rows)
        .await;
    assert!(
        matches!(result, Err(Error::LimitExceeded { .. })),
        "{:?} of a file of {size} bytes",
        result.map(|(_, stats)| stats)
    );

    let store_of_tile = store();
    let jp2 = Jp2::open(&store_of_tile, &place).await.unwrap();
    let (_, stats) = jp2
        .read_blocks(&store_of_tile, 0, 0, 2..3, 1..2)
        .await
        .unwrap();
    assert!(stats.bytes < size / 2, "{stats:?}");
}

/// What it costs to reach tiles of real files without a tile index, with the server's sizes: a
/// tile alone in a file not read before, all tiles of the coarsest level's first block, and every
/// tile in order. Needs `GEOENGINE_BENCH_NO_TLM` with a folder of Sentinel-2 files of processing
/// baselines before N0512; prints requests and MB.
/// `cargo test -p geoengine-raster-reader --lib -- --ignored --nocapture tile_search`
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "a measurement on real files"]
#[allow(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a measurement prints what it measured"
)]
async fn it_measures_the_tile_search_without_a_tile_index() {
    let Some(data) = std::env::var_os("GEOENGINE_BENCH_NO_TLM") else {
        eprintln!("GEOENGINE_BENCH_NO_TLM is not set");
        return;
    };
    let server = crate::test_server::RangeServer::start(data.clone().into(), Default::default());
    let new_store = || {
        RasterStore::new(RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: 64 * KIB,
                ..ByteSourceConfig::default()
            },
            jp2: Fetch {
                open_bytes: 64 * KIB,
                miss_bytes: 4096 * KIB,
            },
            ..RasterStoreConfig::default()
        })
        .with_jp2_decoder(Arc::new(crate::OpenJpeg::default()))
    };
    let mut names: Vec<String> = std::fs::read_dir(&data)
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| Path::new(name).extension().is_some_and(|e| e == "jp2"))
        .collect();
    names.sort();
    let mb = |bytes: u64| bytes as f64 / 1e6;
    for name in names {
        let place = location(&server, &name);
        let (columns, rows) = {
            let store = new_store();
            let jp2 = Jp2::open(&store, &place).await.unwrap();
            jp2.header().levels[0].blocks()
        };
        println!("{name}: {columns} x {rows} tiles");
        let (mut requests, mut bytes) = (Vec::new(), 0);
        for tile in (0..columns * rows).step_by(7) {
            let store = new_store();
            let jp2 = Jp2::open(&store, &place).await.unwrap();
            let (column, row) = (tile % columns, tile / columns);
            let (_, stats) = jp2
                .read_blocks(&store, 0, 0, column..column + 1, row..row + 1)
                .await
                .unwrap();
            requests.push(stats.requests);
            bytes += stats.bytes;
        }
        println!(
            "  a tile alone, every 7th: requests {requests:?}, sum {}, {:.1} MB",
            requests.iter().sum::<u64>(),
            mb(bytes)
        );

        let store = new_store();
        let jp2 = Jp2::open(&store, &place).await.unwrap();
        let coarsest = jp2.header().levels.len() - 1;
        let (_, stats) = jp2
            .read_blocks(&store, 0, coarsest, 0..1, 0..1)
            .await
            .unwrap();
        println!(
            "  first block of level {coarsest}: {} requests, {:.1} MB",
            stats.requests,
            mb(stats.bytes)
        );

        let store = new_store();
        let jp2 = Jp2::open(&store, &place).await.unwrap();
        let (mut requests, mut bytes) = (0, 0);
        for tile in 0..columns * rows {
            let (column, row) = (tile % columns, tile / columns);
            let (_, stats) = jp2
                .read_blocks(&store, 0, 0, column..column + 1, row..row + 1)
                .await
                .unwrap();
            requests += stats.requests;
            bytes += stats.bytes;
        }
        println!(
            "  every tile in order: {requests} requests, {:.1} MB",
            mb(bytes)
        );
    }
}

/// A read of more tiles than the limit fails before any request or decode.
#[tokio::test]
async fn it_refuses_a_read_of_more_tiles_than_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    let path = write(
        dir.path(),
        "tiles.jp2",
        (256, 256),
        1,
        &["BLOCKXSIZE=64", "BLOCKYSIZE=64"],
    );
    let (_served, server) = serve(&[&path]);
    let store = RasterStore::new(RasterStoreConfig {
        limits: HeaderLimits {
            max_tiles_per_read: 3,
            ..HeaderLimits::default()
        },
        ..RasterStoreConfig::default()
    })
    .with_jp2_decoder(Arc::new(NoDecoder));
    let jp2 = Jp2::open(&store, &location(&server, "tiles.jp2"))
        .await
        .unwrap();
    store.source.clear();
    let gets = server.gets();
    let result = jp2.read_blocks(&store, 0, 0, 0..2, 0..2).await;
    assert!(
        matches!(result, Err(Error::LimitExceeded { .. })),
        "{result:?}"
    );
    assert_eq!(server.gets(), gets);
}
