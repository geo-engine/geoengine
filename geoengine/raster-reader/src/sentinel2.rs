//! Real Sentinel-2 files, as recorded in `test_data/sentinel2` (see the README there): the bytes
//! that the reads of a test need, and the levels and pixels that GDAL gave for them. The test
//! reads them as the range server serves them, with zeros where nothing was recorded, and
//! compares with GDAL's.

use crate::bytes::Location;
use crate::gdal_corpus::{Format, gdal_open};
use crate::test_data::{difference, gdal_levels, gdal_window, location, pool, values};
use crate::test_server::RangeServer;
use crate::{
    BlockRead, ByteSourceConfig, Jp2, RasterFile, RasterStore, RasterStoreConfig, Result, Tiff,
};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// A recorded file: its name in `test_data/sentinel2`, without `.recorded`, and the blocks read,
/// one `read_blocks` each and in this order, as (level, column, row) of band 0. One at a time,
/// because the tile search of a JPEG 2000 file without a tile index depends on the searches
/// before it.
struct Fixture {
    name: &'static str,
    format: Format,
    reads: &'static [(usize, u64, u64)],
}

/// The first block at full resolution, and a few blocks of a coarse level.
const FIXTURES: &[Fixture] = &[
    Fixture {
        name: "B08.jp2",
        format: Format::Jp2,
        reads: &[(0, 0, 0), (3, 1, 0), (3, 2, 0)],
    },
    Fixture {
        name: "T32UMG_20250718T104619_B04_10m.jp2",
        format: Format::Jp2,
        reads: &[(0, 0, 0), (3, 1, 0), (3, 2, 0)],
    },
    Fixture {
        name: "B04.tif",
        format: Format::Tiff,
        reads: &[(0, 0, 0), (4, 0, 0)],
    },
];

/// The byte source's default chunk size, in which the chunks are recorded.
fn chunk_size() -> u64 {
    ByteSourceConfig::default().chunk_size.get()
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data/sentinel2")
}

/// A store with the defaults of the tests, decoding JPEG 2000 with `j2k-native`.
fn store() -> RasterStore {
    RasterStore::new(RasterStoreConfig::default())
}

/// The levels as `width`x`height`/`block width`x`block height`.
fn levels_line(levels: impl IntoIterator<Item = (u64, u64, u64, u64)>) -> String {
    let levels: Vec<String> = levels
        .into_iter()
        .map(|(w, h, bw, bh)| format!("{w}x{h}/{bw}x{bh}"))
        .collect();
    levels.join(" ")
}

/// FNV-1a of the samples, as doubles, and of the mask.
fn hash(pixels: &[f64], mask: Option<&[bool]>) -> u64 {
    let samples = pixels.iter().flat_map(|v| v.to_bits().to_le_bytes());
    let mask = mask.into_iter().flatten().map(|&valid| u8::from(valid));
    samples
        .chain(mask)
        .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
}

/// The levels of a file, as `(width, height, block width, block height)`, and its reads.
type Reads = (Vec<(u64, u64, u64, u64)>, Vec<Result<BlockRead>>);

/// Opens the fixture's file from `server` and reads its blocks in order.
async fn read_all(
    store: &RasterStore,
    server: &RangeServer,
    fixture: &Fixture,
) -> (Location, Result<Reads>) {
    let location = location(server, fixture.name).without_sidecar_files();
    let opened = async {
        if fixture.format == Format::Jp2 {
            read_file(Jp2::open(store, &location).await?, store, fixture).await
        } else {
            read_file(Tiff::open(store, &location).await?, store, fixture).await
        }
    };
    (location.clone(), opened.await)
}

async fn read_file<F: RasterFile>(
    file: Arc<F>,
    store: &RasterStore,
    fixture: &Fixture,
) -> Result<Reads> {
    let levels = file
        .header()
        .levels
        .iter()
        .map(|l| (l.width, l.height, l.block.width.get(), l.block.height.get()))
        .collect();
    let mut reads = Vec::new();
    for &(level, x, y) in fixture.reads {
        reads.push(
            file.read_blocks(store, pool(), 0, level, x..x + 1, y..y + 1)
                .await,
        );
    }
    Ok((levels, reads))
}

/// The real files read as GDAL read them when they were recorded. The file without a tile index
/// is read tile by tile, so that its tile search asks for the same bytes in every run.
#[tokio::test]
#[allow(
    clippy::print_stdout,
    reason = "the test reports the requests of each read"
)]
async fn it_reads_recorded_sentinel_2_files_as_gdal_did() {
    let dir = tempfile::tempdir().unwrap();
    let mut expected = Vec::new();
    for fixture in FIXTURES {
        expected.push(serve_recorded(fixture, dir.path()));
    }
    let server = RangeServer::start(dir.path().into(), Duration::ZERO);

    for (fixture, (recorded, levels, hashes)) in FIXTURES.iter().zip(expected) {
        let name = fixture.name;
        let store = store();
        let (location, result) = read_all(&store, &server, fixture).await;
        // zeros where nothing was recorded could mislead a read into an error that hides this
        let needed = store.source.needed_chunks(&location);
        let missing: Vec<_> = needed.difference(&recorded).collect();
        assert!(
            missing.is_empty(),
            "re-record {name}: chunks {missing:?} are not recorded"
        );

        let (read_levels, reads) = result.unwrap();
        assert_eq!(levels_line(read_levels), levels, "{name}: the levels");
        for ((read, hash_of_gdal), place) in reads.into_iter().zip(hashes).zip(fixture.reads) {
            let BlockRead { block, stats } =
                read.unwrap_or_else(|e| panic!("{name} {place:?}: {e}"));
            let read = hash(&values(&block.pixels), block.mask.as_deref());
            assert_eq!(
                read, hash_of_gdal,
                "{name} {place:?}: other pixels than GDAL's"
            );
            println!("{name} {place:?}: {} requests", stats.requests);
        }
    }
}

/// Writes the recorded bytes of `fixture` into `dir` as a file of the recorded size, zeros
/// elsewhere, and returns the recorded chunks, levels and hashes of GDAL's pixels per read.
fn serve_recorded(fixture: &Fixture, dir: &Path) -> (BTreeSet<u64>, String, Vec<u64>) {
    let path = fixtures().join(format!("{}.recorded", fixture.name));
    let recorded = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let end = recorded
        .windows(2)
        .position(|w| w == b"\n\n")
        .expect("a header that ends with an empty line");
    let header = std::str::from_utf8(&recorded[..end]).unwrap();
    let mut bytes = &recorded[end + 2..];
    let field = |name: &str| {
        header
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .unwrap_or_else(|| panic!("{}: no `{name}`", fixture.name))
    };
    assert_eq!(
        field("chunk").parse::<u64>().unwrap(),
        chunk_size(),
        "re-record {}: the chunk size changed",
        fixture.name
    );
    let size: u64 = field("size").parse().unwrap();
    let chunks: BTreeSet<u64> = field("chunks")
        .split(' ')
        .flat_map(|run| {
            let (first, last) = run.split_once('-').unwrap_or((run, run));
            first.parse().unwrap()..=last.parse().unwrap()
        })
        .collect();
    let hashes = field("hashes")
        .split(' ')
        .map(|h| u64::from_str_radix(h, 16).unwrap())
        .collect();

    // sparse: only the recorded chunks take space
    let mut file = std::fs::File::create(dir.join(fixture.name)).unwrap();
    file.set_len(size).unwrap();
    for &chunk in &chunks {
        let length = chunk_size().min(size - chunk * chunk_size());
        let (this, rest) = bytes.split_at(usize::try_from(length).unwrap());
        file.seek(SeekFrom::Start(chunk * chunk_size())).unwrap();
        file.write_all(this).unwrap();
        bytes = rest;
    }
    assert!(
        bytes.is_empty(),
        "{}: bytes beyond the chunks",
        fixture.name
    );
    (chunks, field("levels").to_string(), hashes)
}

/// Records the fixtures from the original files in the directory `GEOENGINE_SENTINEL2_SOURCES`,
/// named as the fixtures; the README says where they come from. Each read must give GDAL's
/// pixels. Run it by hand:
/// `GEOENGINE_SENTINEL2_SOURCES=<dir> cargo test -p geoengine-raster-reader --lib -- --ignored record_sentinel_2_files`
#[tokio::test]
#[ignore = "records the fixtures from the original files"]
#[allow(clippy::print_stdout, reason = "it reports the size of each fixture")]
async fn record_sentinel_2_files() {
    let sources = PathBuf::from(
        std::env::var_os("GEOENGINE_SENTINEL2_SOURCES")
            .expect("GEOENGINE_SENTINEL2_SOURCES: the directory of the original files"),
    );
    let server = RangeServer::start(sources.clone(), Duration::ZERO);
    for fixture in FIXTURES {
        let source = sources.join(fixture.name);

        let gdal = gdal_open(source.to_str().unwrap(), fixture.format).unwrap();
        let store = store();
        let (location, result) = read_all(&store, &server, fixture).await;
        let (levels, reads) = result.unwrap();
        assert_eq!(Some(levels.clone()), gdal_levels(&gdal), "{}", fixture.name);

        let mut hashes = Vec::new();
        for (read, &(level, x, y)) in reads.into_iter().zip(fixture.reads) {
            let BlockRead { block, .. } = read.unwrap();
            let (block_width, block_height) = (levels[level].2, levels[level].3);
            let origin = (x * block_width, y * block_height);
            let want = gdal_window(&gdal, 0, level, origin, (block.width, block.height)).unwrap();
            assert_eq!(
                difference(&block, &want),
                None,
                "{} {level} {x} {y}",
                fixture.name
            );
            hashes.push(format!("{:016x}", hash(&want.0, want.1.as_deref())));
        }

        let chunks = store.source.needed_chunks(&location);
        let size = std::fs::metadata(&source).unwrap().len();
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for &chunk in &chunks {
            match runs.last_mut() {
                Some((_, last)) if *last + 1 == chunk => *last = chunk,
                _ => runs.push((chunk, chunk)),
            }
        }
        let runs: Vec<String> = runs
            .iter()
            .map(|&(first, last)| {
                if first == last {
                    first.to_string()
                } else {
                    format!("{first}-{last}")
                }
            })
            .collect();
        let mut recorded = String::new();
        writeln!(recorded, "size {size}").unwrap();
        writeln!(recorded, "chunk {}", chunk_size()).unwrap();
        writeln!(recorded, "chunks {}", runs.join(" ")).unwrap();
        writeln!(recorded, "levels {}", levels_line(levels)).unwrap();
        writeln!(recorded, "hashes {}\n", hashes.join(" ")).unwrap();
        let mut recorded = recorded.into_bytes();
        let mut file = std::fs::File::open(&source).unwrap();
        for &chunk in &chunks {
            file.seek(SeekFrom::Start(chunk * chunk_size())).unwrap();
            let length = chunk_size().min(size - chunk * chunk_size());
            (&mut file).take(length).read_to_end(&mut recorded).unwrap();
        }
        let path = fixtures().join(format!("{}.recorded", fixture.name));
        std::fs::write(&path, &recorded).unwrap();
        println!("{}: {} bytes", path.display(), recorded.len());
    }
}
