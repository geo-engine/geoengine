//! A [`TileDecoder`] on `j2k-native`, a JPEG 2000 decoder in Rust without unsafe code, so that a
//! crafted file cannot corrupt the server's memory as it could with a C decoder.
//!
//! Its pixels were checked against `OpenJPEG`'s: equal for the reversible 5/3 wavelet, but up to
//! one off for the irreversible 9/7 wavelet, without an error. So it refuses 9/7 tiles
//! (`Unsupported`), which GDAL then reads. Each cut-out is checked with the reader's own header
//! parser first ([`index::check_cut_out`]), which refuses header values it does not decode as
//! `OpenJPEG` does.

use super::index::{self, Wavelet};
use crate::Pixels;
use crate::error::{Error, Result};
use crate::jpeg2000::{DecodedTile, TileDecoder};
use j2k_native::{CpuDecodeParallelism, DecodeSettings, DecoderContext, Image};

/// Decodes tiles with `j2k-native`, one thread per decode. Each call has its own image and
/// context, so calls share no state.
#[derive(Clone, Copy, Debug, Default)]
pub struct J2kNative;

impl TileDecoder for J2kNative {
    fn decode(
        &self,
        location: &str,
        codestream: &[u8],
        tile: u32,
        reduce: u32,
    ) -> Result<DecodedTile> {
        let wavelet = index::check_cut_out(location, codestream, tile)?;
        self.supports(location, wavelet)?;
        let invalid = |message: String| Error::Invalid {
            location: location.to_string(),
            message: format!("j2k-native could not decode tile {tile}: {message}"),
        };
        let reduce = u8::try_from(reduce).map_err(|_| invalid(format!("reduce {reduce}")))?;
        // A cut-out ends after the packets of the kept resolutions. Its completeness report is no
        // check: with the cut length stated, it reports every tile complete; the decode fails
        // on packets it lacks.
        let settings = DecodeSettings::strict().with_partial_codestream(true);
        let mut image = Image::new_with_reduction(codestream, &settings, reduce)
            .map_err(|e| invalid(e.to_string()))?;
        // a raw codestream has no channel definitions; keep every component, as OpenJPEG does
        image.keep_ignored_components();
        let rect = tile_rect(codestream, tile, reduce)
            .ok_or_else(|| invalid("a tile outside the grid".to_string()))?;
        let mut context = DecoderContext::default();
        context.set_cpu_decode_parallelism(CpuDecodeParallelism::Serial);
        let decoded = image
            .decode_native_region_components_with_context(rect, &mut context)
            .map_err(|e| invalid(e.to_string()))?;
        let (width, height) = decoded.dimensions();
        let (width, height) = (width as usize, height as usize);
        let bands = decoded
            .planes()
            .iter()
            .map(|plane| {
                let n = usize::from(plane.bytes_per_sample());
                // the header check refuses subsampled components, so all have the tile's size
                if plane.dimensions() != decoded.dimensions()
                    || !(1..=4).contains(&n)
                    || plane.data().len() != width * height * n
                {
                    return Err(invalid("a component of another size".to_string()));
                }
                pixels(plane.data(), n, plane.bit_depth(), plane.signed()).ok_or_else(|| {
                    Error::Unsupported {
                        what: format!(
                            "JPEG 2000 samples of {} bits ({location})",
                            plane.bit_depth()
                        ),
                    }
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if bands.is_empty() {
            return Err(invalid("no components".to_string()));
        }
        Ok(DecodedTile {
            width,
            height,
            bands,
        })
    }

    fn supports(&self, location: &str, wavelet: Wavelet) -> Result<()> {
        match wavelet {
            Wavelet::Reversible => Ok(()),
            Wavelet::Irreversible => Err(Error::Unsupported {
                what: format!("JPEG 2000 of the 9/7 wavelet with j2k-native ({location})"),
            }),
        }
    }

    fn name(&self) -> &'static str {
        "j2k-native"
    }
}

/// Samples of `n` little-endian bytes each as the bands `OpenJPEG` gives for their precision.
fn pixels(data: &[u8], n: usize, bits: u8, signed: bool) -> Option<Pixels> {
    let unused = 64 - 8 * n as u32;
    let values = data.chunks_exact(n).map(|bytes| {
        let mut v = [0; 8];
        v[..n].copy_from_slice(bytes);
        let v = u64::from_le_bytes(v).cast_signed();
        if signed { (v << unused) >> unused } else { v }
    });
    // the casts keep the samples, which fit the precision
    Some(match (bits, signed) {
        (1..=8, false) => Pixels::U8(values.map(|v| v as u8).collect()),
        (1..=8, true) => Pixels::I8(values.map(|v| v as i8).collect()),
        (9..=16, false) => Pixels::U16(values.map(|v| v as u16).collect()),
        (9..=16, true) => Pixels::I16(values.map(|v| v as i16).collect()),
        (17..=31, false) => Pixels::U32(values.map(|v| v as u32).collect()),
        (17..=32, true) => Pixels::I32(values.map(|v| v as i32).collect()),
        _ => return None,
    })
}

/// `(x, y, width, height)` of `tile` in the image at `reduce`, as `Image` counts it: from the
/// image's first sample on the reduced grid (T.800 B.5: `ceil(x / 2^reduce)`).
fn tile_rect(codestream: &[u8], tile: u32, reduce: u8) -> Option<(u32, u32, u32, u32)> {
    // Xsiz, Ysiz, XOsiz, YOsiz, XTsiz, YTsiz, XTOsiz, YTOsiz of the SIZ after SOC; the check of
    // the cut-out read it already
    let siz = codestream.get(8..40)?;
    // in u64, as a tile-part may name a tile beyond the grid
    let [xs, ys, xo, yo, xt, yt, xto, yto]: [u64; 8] = std::array::from_fn(|i| {
        u64::from(u32::from_be_bytes([
            siz[4 * i],
            siz[4 * i + 1],
            siz[4 * i + 2],
            siz[4 * i + 3],
        ]))
    });
    // the check of the cut-out found the grid valid: tiles of at least one sample
    let columns = xs.checked_sub(xto)?.div_ceil(xt).max(1);
    let (tx, ty) = (u64::from(tile) % columns, u64::from(tile) / columns);
    let (x0, y0) = ((xto + tx * xt).max(xo), (yto + ty * yt).max(yo));
    let (x1, y1) = ((xto + (tx + 1) * xt).min(xs), (yto + (ty + 1) * yt).min(ys));
    let s = 1_u64 << reduce.min(32);
    let (ix, iy) = (xo.div_ceil(s), yo.div_ceil(s));
    let (rx0, ry0) = (x0.div_ceil(s), y0.div_ceil(s));
    let rect = (
        rx0.checked_sub(ix)?,
        ry0.checked_sub(iy)?,
        x1.div_ceil(s).checked_sub(rx0)?,
        y1.div_ceil(s).checked_sub(ry0)?,
    );
    Some((
        u32::try_from(rect.0).ok()?,
        u32::try_from(rect.1).ok()?,
        u32::try_from(rect.2).ok()?,
        u32::try_from(rect.3).ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::{ByteSourceConfig, Fetch, Location, StoreOptions};
    use crate::gdal_corpus::{Format, files};
    use crate::raster::HeaderLimits;
    use crate::test_data::write_jpeg2000;
    use crate::{Jp2, OpenJpeg, RasterFile, RasterStore, RasterStoreConfig};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    /// A cut-out as the reader handed it to its decoder.
    #[derive(Clone)]
    struct Cut {
        codestream: Vec<u8>,
        tile: u32,
        reduce: u32,
    }

    /// Decodes with `OpenJPEG` and keeps each cut-out it was given.
    #[derive(Default)]
    struct Recording(Mutex<Vec<Cut>>);

    impl TileDecoder for Recording {
        fn decode(
            &self,
            location: &str,
            codestream: &[u8],
            tile: u32,
            reduce: u32,
        ) -> Result<DecodedTile> {
            self.0.lock().unwrap().push(Cut {
                codestream: codestream.to_vec(),
                tile,
                reduce,
            });
            OpenJpeg::default().decode(location, codestream, tile, reduce)
        }
    }

    /// As the GDAL corpus test: small chunks, at most 16 MiB a read.
    fn store(decoder: Arc<dyn TileDecoder>) -> RasterStore {
        RasterStore::new(RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: 16 * 1024,
                ..ByteSourceConfig::default()
            },
            jp2: Fetch {
                open_bytes: 16 * 1024,
                miss_bytes: 64 * 1024,
            },
            limits: HeaderLimits {
                max_decoded_bytes_per_read: 16 * 1024 * 1024,
                ..HeaderLimits::default()
            },
            jp2_decoded_tiles_bytes: 0,
            ..RasterStoreConfig::default()
        })
        .with_jp2_decoder(decoder)
    }

    fn local(path: &Path) -> Location {
        Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap()
    }

    /// The cut-outs of the first, a middle and the last block of every level of the file at
    /// `path`; none if the reader refuses the file.
    async fn cut_outs(path: &Path) -> Vec<Cut> {
        let recording = Arc::new(Recording::default());
        let store = store(recording.clone());
        let Ok(jp2) = Jp2::open(&store, &local(path)).await else {
            return Vec::new();
        };
        for (level, info) in jp2.header().levels.iter().enumerate() {
            let (columns, rows) = info.blocks();
            let mut blocks = vec![(0, 0), (columns / 2, rows / 2), (columns - 1, rows - 1)];
            blocks.dedup();
            for (x, y) in blocks {
                // a refused block records its cut-out, if it got one
                let _ = jp2.read_blocks(&store, 0, level, x..x + 1, y..y + 1).await;
            }
        }
        std::mem::take(&mut *recording.0.lock().unwrap())
    }

    /// JPEG 2000 files written by GDAL in the layouts the reader reads: 3 by 3 tiles of 128
    /// pixels with packet lengths, 3 resolutions.
    fn written(dir: &Path) -> Vec<PathBuf> {
        let tiles = [
            "BLOCKXSIZE=128",
            "BLOCKYSIZE=128",
            "RESOLUTIONS=3",
            "PLT=YES",
        ];
        let with = |more: &[&'static str]| [more, &tiles[..]].concat();
        let u16s = |x: usize, y: usize| ((x * 997 + y * 31) % 4096) as u16;
        let bytes = |x: usize, y: usize| ((x * 7 + y * 13) % 256) as u8;
        let size = (300, 260);
        vec![
            write_jpeg2000(dir, "u16.jp2", size, 1, u16s, &with(&[])),
            write_jpeg2000(
                dir,
                "i16.jp2",
                size,
                1,
                |x, y| u16s(x, y) as i16 - 2048,
                &with(&[]),
            ),
            write_jpeg2000(dir, "rgb.jp2", size, 3, bytes, &with(&["YCC=YES"])),
            write_jpeg2000(dir, "rgba.jp2", size, 4, bytes, &with(&["ALPHA=YES"])),
            write_jpeg2000(
                dir,
                "parts.jp2",
                size,
                1,
                u16s,
                &with(&["TILEPARTS=RESOLUTIONS", "PROGRESSION=RPCL", "TLM=YES"]),
            ),
            write_jpeg2000(
                dir,
                "layers.jp2",
                size,
                1,
                u16s,
                &with(&["PROGRESSION=RPCL", "QUALITY=10,50,100"]),
            ),
            write_jpeg2000(
                dir,
                "irreversible.jp2",
                size,
                1,
                u16s,
                &with(&["REVERSIBLE=NO", "QUALITY=20"]),
            ),
        ]
    }

    /// Decodes every cut-out with both decoders: `j2k-native` gives `OpenJPEG`'s pixels of every
    /// component, refuses a cut-out of the 9/7 wavelet, or fails where `OpenJPEG` fails. Returns
    /// the cut-outs decoded equal and those refused.
    fn compare(file: &Path, cuts: &[Cut]) -> (usize, usize) {
        let (mut equal, mut refused) = (0, 0);
        for cut in cuts {
            let place = format!("{} tile {} reduce {}", file.display(), cut.tile, cut.reduce);
            let want = OpenJpeg::default().decode("t", &cut.codestream, cut.tile, cut.reduce);
            let got = J2kNative.decode("t", &cut.codestream, cut.tile, cut.reduce);
            match (want, got) {
                (Ok(want), Ok(got)) => {
                    assert!(got == want, "{place}: other pixels");
                    equal += 1;
                }
                (_, Err(Error::Unsupported { what })) if what.contains("9/7") => {
                    let wavelet = index::check_cut_out("t", &cut.codestream, cut.tile).unwrap();
                    assert_eq!(wavelet, Wavelet::Irreversible, "{place}");
                    refused += 1;
                }
                (Err(_), Err(_)) => {}
                (want, got) => panic!("{place}: OpenJPEG {want:?}, j2k-native {got:?}"),
            }
        }
        (equal, refused)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_decodes_the_test_files_as_openjpeg_does() {
        let dir = tempfile::tempdir().unwrap();
        let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data/gdal_autotest/files");
        let jp2s = files(&corpus)
            .into_iter()
            .filter(|(_, format)| *format == Format::Jp2)
            .map(|(path, _)| path);
        let (mut equal, mut refused) = (0, 0);
        for path in written(dir.path()).into_iter().chain(jp2s) {
            let (e, r) = compare(&path, &cut_outs(&path).await);
            (equal, refused) = (equal + e, refused + r);
        }
        assert!(
            equal > 60 && refused > 10,
            "{equal} equal, {refused} refused"
        );
    }

    /// The same on the files of `GEOENGINE_BENCH_DATA`, e.g. Sentinel-2 files.
    /// `GEOENGINE_BENCH_DATA=$HOME/data/wp7-bench cargo test --release -p geoengine-raster-reader
    /// --lib -- --ignored j2k_native`
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "a comparison on real files"]
    #[allow(clippy::print_stdout, reason = "the test reports what it compared")]
    async fn it_decodes_real_files_as_openjpeg_does() {
        let Some(data) = std::env::var_os("GEOENGINE_BENCH_DATA") else {
            println!("GEOENGINE_BENCH_DATA is not set");
            return;
        };
        for (path, _) in files(Path::new(&data))
            .into_iter()
            .filter(|(_, format)| *format == Format::Jp2)
        {
            let (equal, refused) = compare(&path, &cut_outs(&path).await);
            println!("{}: {equal} equal, {refused} refused", path.display());
        }
    }

    #[tokio::test]
    async fn it_leaves_files_of_the_9_7_wavelet_to_gdal() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test_data/gdal_autotest/files/gdrivers/data/jpeg2000/gtsmall_10_uint16.jp2");
        let native = store(Arc::new(J2kNative));
        let error = Jp2::open(&native, &local(&path)).await.unwrap_err();
        assert!(
            matches!(&error, Error::Unsupported { what } if what.contains("9/7")),
            "{error}"
        );

        let openjpeg = store(Arc::new(OpenJpeg::default()));
        let jp2 = Jp2::open(&openjpeg, &local(&path)).await.unwrap();
        jp2.read_blocks(&openjpeg, 0, 0, 0..1, 0..1).await.unwrap();
    }

    /// What a subscriber of a test writes.
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A trace of a read shows which decoder decoded its tiles.
    #[tokio::test]
    async fn it_names_the_decoder_in_the_decode_span() {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::NEW)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        // With one dispatcher alive, tracing asks only the current thread's when a callsite is
        // first hit, and threads of other tests would disable the decode span for all; a second
        // one makes it ask all.
        let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());

        let dir = tempfile::tempdir().unwrap();
        let path = &written(dir.path())[0];
        let store = store(Arc::new(J2kNative));
        let jp2 = Jp2::open(&store, &local(path)).await.unwrap();
        jp2.read_blocks(&store, 0, 0, 0..1, 0..1).await.unwrap();

        let log = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(
            log.contains(r#"raster_reader_decode{decoder="j2k-native""#),
            "{log}"
        );
    }

    /// The start of the marker segment `marker` in the main header of `codestream`.
    fn segment(codestream: &[u8], marker: u16) -> usize {
        let mut at = 2;
        loop {
            let found = u16::from_be_bytes([codestream[at], codestream[at + 1]]);
            if found == marker {
                return at;
            }
            assert_ne!(found, 0xFF90, "no marker {marker:04X}");
            at += 2 + usize::from(u16::from_be_bytes([codestream[at + 2], codestream[at + 3]]));
        }
    }

    /// The cut-out of tile 4 (the middle one), at reduce 1, of the file at `path`.
    async fn middle_tile(path: &Path) -> Cut {
        let cuts = cut_outs(path).await;
        cuts.into_iter()
            .find(|cut| cut.tile == 4 && cut.reduce == 1)
            .unwrap()
    }

    #[tokio::test]
    async fn it_refuses_a_cut_out_without_the_tile() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]).await;
        J2kNative
            .decode("t", &cut.codestream, cut.tile, cut.reduce)
            .unwrap();
        // the bytes of tile 4, asked as tile 3
        let error = J2kNative
            .decode("t", &cut.codestream, 3, cut.reduce)
            .unwrap_err();
        assert!(matches!(error, Error::Invalid { .. }), "{error}");
    }

    /// A tile of a coding style of its own with the 9/7 wavelet, in a file of the 5/3 one.
    #[tokio::test]
    async fn it_refuses_a_tile_of_the_9_7_wavelet() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]).await;
        let mut bytes = cut.codestream.clone();
        let cod = segment(&bytes, 0xFF52);
        let length = 2 + usize::from(u16::from_be_bytes([bytes[cod + 2], bytes[cod + 3]]));
        let mut own = bytes[cod..cod + length].to_vec();
        own[4 + 9] = 0;
        // the COD after the tile-part's SOT, which grows by it
        let sot = first_tile_part(&bytes);
        let psot = u32::from_be_bytes(bytes[sot + 6..sot + 10].try_into().unwrap());
        bytes[sot + 6..sot + 10].copy_from_slice(&(psot + length as u32).to_be_bytes());
        bytes.splice(sot + 12..sot + 12, own);

        let error = J2kNative
            .decode("t", &bytes, cut.tile, cut.reduce)
            .unwrap_err();
        assert!(
            matches!(&error, Error::Unsupported { what } if what.contains("9/7")),
            "{error}"
        );
    }

    /// The headers of which one decoder gave pixels without an error, while `OpenJPEG` failed,
    /// found by the broken cut-outs below: both fail on each.
    #[tokio::test]
    async fn it_refuses_header_values_decoders_read_differently() {
        let dir = tempfile::tempdir().unwrap();
        let rgb = middle_tile(&written(dir.path())[2]).await;
        let cod = segment(&rgb.codestream, 0xFF52);
        let siz = segment(&rgb.codestream, 0xFF51);
        let broken: [(&str, usize, u8); 4] = [
            // the code-block style of COD with bit 7 set, reserved without the HT bit 6
            ("code-block style", cod + 4 + 8, 0x80),
            // a multiple component transform other than none or the standard one
            ("component transform", cod + 4 + 4, 0x94),
            // Xsiz of SIZ 16 million samples larger
            ("image width", siz + 4 + 3, 0xEC),
            // Isot of the first tile-part: another tile
            ("tile index", first_tile_part(&rgb.codestream) + 5, 0x01),
        ];
        let mut decoded = Vec::new();
        for (what, at, xor) in broken {
            let mut bytes = rgb.codestream.clone();
            bytes[at] ^= xor;
            for decoder in [&OpenJpeg::default() as &dyn TileDecoder, &J2kNative] {
                if decoder.decode("t", &bytes, rgb.tile, rgb.reduce).is_ok() {
                    decoded.push(format!("{what}: {}", decoder.name()));
                }
            }
        }
        assert!(decoded.is_empty(), "decoded: {decoded:?}");
    }

    /// The start of the first tile-part of `codestream`.
    fn first_tile_part(codestream: &[u8]) -> usize {
        segment(codestream, 0xFF90)
    }

    /// A seeded xorshift.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n.max(1) as u64) as usize
        }
    }

    /// A tile-part of a cut-out: where its SOT, its PLT payloads, its SOD and its end are.
    struct Part {
        sot: usize,
        plt: Vec<std::ops::Range<usize>>,
        data: usize,
        end: usize,
    }

    /// The end of the main header and the tile-parts of `codestream`.
    fn layout(codestream: &[u8]) -> (usize, Vec<Part>) {
        let marker = |at: usize| u16::from_be_bytes([codestream[at], codestream[at + 1]]);
        let length = |at: usize| usize::from(marker(at + 2));
        let main_end = first_tile_part(codestream);
        let (mut at, mut parts) = (main_end, Vec::new());
        while at + 12 <= codestream.len() && marker(at) == 0xFF90 {
            let psot = u32::from_be_bytes(codestream[at + 6..at + 10].try_into().unwrap());
            let end = (at + psot as usize).min(codestream.len());
            let (mut plt, mut m) = (Vec::new(), at + 12);
            while m + 4 <= end && marker(m) != 0xFF93 {
                if marker(m) == 0xFF58 {
                    plt.push(m + 5..m + 2 + length(m));
                }
                m += 2 + length(m);
            }
            parts.push(Part {
                sot: at,
                plt,
                data: m + 2,
                end,
            });
            at = end;
        }
        (main_end, parts)
    }

    /// The lengths of the packets of the PLT payloads `plt`.
    fn packet_lengths(codestream: &[u8], plt: &[std::ops::Range<usize>]) -> Vec<usize> {
        let (mut lengths, mut value) = (Vec::new(), 0);
        for &b in plt.iter().flat_map(|range| &codestream[range.clone()]) {
            value = (value << 7) | usize::from(b & 0x7F);
            if b & 0x80 == 0 {
                lengths.push(value);
                value = 0;
            }
        }
        lengths
    }

    /// A broken copy of `codestream`: cut short, a byte of a packet or header flipped, a packet
    /// length changed, or the last whole packet dropped.
    fn mutate(rng: &mut Rng, codestream: &[u8]) -> Vec<u8> {
        let (main_end, parts) = layout(codestream);
        let mut bytes = codestream.to_vec();
        let part = &parts[rng.below(parts.len())];
        let xor = 1 + rng.below(255) as u8;
        match rng.below(5) {
            0 => bytes.truncate(main_end + rng.below(codestream.len() - main_end)),
            1 if part.end > part.data => bytes[part.data + rng.below(part.end - part.data)] ^= xor,
            2 => {
                let at = if rng.below(2) == 0 {
                    2 + rng.below(main_end - 2)
                } else {
                    part.sot + rng.below(part.data - part.sot)
                };
                bytes[at] ^= xor;
            }
            3 if !part.plt.is_empty() => {
                let plt = &part.plt[rng.below(part.plt.len())];
                // keeps the continuation bit, so that the count of packets stays
                bytes[plt.start + rng.below(plt.len())] ^= xor & 0x7F;
            }
            _ => {
                let last = parts.last().unwrap();
                let mut end = last.data;
                let mut dropped = None;
                for length in packet_lengths(codestream, &last.plt) {
                    if end + length > last.end {
                        break;
                    }
                    end += length;
                    dropped = Some(length);
                }
                if let Some(length) = dropped {
                    bytes.drain(end - length..end);
                }
            }
        }
        bytes
    }

    /// Broken cut-outs: `j2k-native` fails, gives `OpenJPEG`'s pixels, or those of the unbroken
    /// cut-out; never other pixels, never a panic.
    /// `cargo test --release -p geoengine-raster-reader --lib -- --ignored broken_cut_outs`
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "a seeded fuzz loop"]
    async fn it_declines_or_matches_on_broken_cut_outs() {
        let dir = tempfile::tempdir().unwrap();
        let mut cuts = Vec::new();
        for path in written(dir.path()) {
            let file = cut_outs(&path).await.into_iter();
            cuts.extend(file.filter(|cut| {
                index::check_cut_out("t", &cut.codestream, cut.tile)
                    .is_ok_and(|wavelet| wavelet == Wavelet::Reversible)
            }));
        }
        let clean: Vec<DecodedTile> = cuts
            .iter()
            .map(|c| {
                OpenJpeg::default()
                    .decode("t", &c.codestream, c.tile, c.reduce)
                    .unwrap()
            })
            .collect();
        let mut rng = Rng(0x5EED_1234_ABCD_9876);
        for case in 0..500 {
            let pick = rng.below(cuts.len());
            let cut = &cuts[pick];
            let bytes = mutate(&mut rng, &cut.codestream);
            let want = OpenJpeg::default().decode("t", &bytes, cut.tile, cut.reduce);
            let got =
                std::panic::catch_unwind(|| J2kNative.decode("t", &bytes, cut.tile, cut.reduce));
            let place = format!("case {case}, tile {} reduce {}", cut.tile, cut.reduce);
            let Ok(got) = got else {
                panic!("{place}: j2k-native panicked");
            };
            if let Ok(got) = got {
                assert!(
                    got == clean[pick] || want.is_ok_and(|want| want == got),
                    "{place}: other pixels"
                );
            }
        }
    }
}
