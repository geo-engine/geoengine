//! A [`TileDecoder`] on `j2k-native`, a JPEG 2000 decoder in Rust without unsafe code, so that a
//! crafted file cannot corrupt the server's memory as it could with a C decoder.
//!
//! Its pixels were checked against `OpenJPEG`'s: equal for the reversible 5/3 wavelet, but up to
//! one off for the irreversible 9/7 wavelet, without an error. So it refuses 9/7 tiles
//! (`Unsupported`), which GDAL then reads. The reader asks [`TileDecoder::supports`] for each
//! tile's coding before its decode; the cut-outs it hands over hold only headers it parsed.

use super::index::{self, Coding, MainHeader, Parse, Wavelet};
use crate::HeaderLimits;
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
        let invalid = |message: String| Error::Invalid {
            location: location.to_string(),
            message: format!("j2k-native could not decode tile {tile}: {message}"),
        };
        // the reader checked the tile's size against its limits and asked `supports` for it
        let limits = HeaderLimits {
            max_block_pixels: u64::MAX,
            max_decoded_bytes_per_read: u64::MAX,
            max_tiles_per_read: u64::MAX,
            max_header_values: u64::MAX,
        };
        let Parse::Done(header) = index::main_header(location, codestream, 0, 0, limits)? else {
            return Err(invalid(
                "a cut-out that ends inside its main header".to_string(),
            ));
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
        let rect = tile_rect(&header, tile, reduce)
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

    fn supports(&self, location: &str, coding: Coding) -> Result<()> {
        let what = if coding.wavelet == Wavelet::Irreversible {
            "the 9/7 wavelet"
        } else if coding.roi {
            "a region of interest (RGN)"
        } else if coding.quantized {
            "quantization steps with the 5/3 wavelet"
        } else {
            return Ok(());
        };
        Err(Error::Unsupported {
            what: format!("JPEG 2000 of {what} with j2k-native ({location})"),
        })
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
fn tile_rect(header: &MainHeader, tile: u32, reduce: u8) -> Option<(u32, u32, u32, u32)> {
    let (x0, y0, x1, y1) = header.tile_area(tile);
    let s = 1_u64 << reduce.min(32);
    let (ix, iy) = (
        u64::from(header.origin.0).div_ceil(s),
        u64::from(header.origin.1).div_ceil(s),
    );
    let (rx0, ry0) = (x0.div_ceil(s), y0.div_ceil(s));
    Some((
        u32::try_from(rx0.checked_sub(ix)?).ok()?,
        u32::try_from(ry0.checked_sub(iy)?).ok()?,
        u32::try_from(x1.div_ceil(s).checked_sub(rx0)?).ok()?,
        u32::try_from(y1.div_ceil(s).checked_sub(ry0)?).ok()?,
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    /// A cut-out as the reader handed it to its decoder.
    #[derive(Clone)]
    struct Cut {
        codestream: Vec<u8>,
        tile: u32,
        reduce: u32,
    }

    /// Decodes with `OpenJPEG` what `j2k-native` supports, keeps each cut-out it was given and
    /// counts the refusals.
    #[derive(Default)]
    struct Recording(Mutex<Vec<Cut>>, AtomicUsize);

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

        fn supports(&self, location: &str, coding: Coding) -> Result<()> {
            let supported = J2kNative.supports(location, coding);
            if supported.is_err() {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
            supported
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
            decoded_bytes: 0,
            ..RasterStoreConfig::default()
        })
        .with_jp2_decoder(decoder)
    }

    fn local(path: &Path) -> Location {
        Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap()
    }

    /// The cut-outs of the first, a middle and the last block of every level of the file at
    /// `path` that `j2k-native` supports, and the refusals of its coding.
    async fn cut_outs(path: &Path) -> (Vec<Cut>, usize) {
        let recording = Arc::new(Recording::default());
        let store = store(recording.clone());
        let Ok(jp2) = Jp2::open(&store, &local(path)).await else {
            return (Vec::new(), recording.1.load(Ordering::Relaxed));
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
        let cuts = std::mem::take(&mut *recording.0.lock().unwrap());
        (cuts, recording.1.load(Ordering::Relaxed))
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
    /// component, or fails where `OpenJPEG` fails. Returns the cut-outs decoded equal.
    fn compare(file: &Path, cuts: &[Cut]) -> usize {
        let mut equal = 0;
        for cut in cuts {
            let place = format!("{} tile {} reduce {}", file.display(), cut.tile, cut.reduce);
            let want = OpenJpeg::default().decode("t", &cut.codestream, cut.tile, cut.reduce);
            let got = J2kNative.decode("t", &cut.codestream, cut.tile, cut.reduce);
            match (want, got) {
                (Ok(want), Ok(got)) => {
                    assert!(got == want, "{place}: other pixels");
                    equal += 1;
                }
                (Err(_), Err(_)) => {}
                (want, got) => panic!("{place}: OpenJPEG {want:?}, j2k-native {got:?}"),
            }
        }
        equal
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
            let (cuts, r) = cut_outs(&path).await;
            (equal, refused) = (equal + compare(&path, &cuts), refused + r);
        }
        assert!(
            equal > 60 && refused > 10,
            "{equal} equal, {refused} refused"
        );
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
        let (cuts, _) = cut_outs(path).await;
        cuts.into_iter()
            .find(|cut| cut.tile == 4 && cut.reduce == 1)
            .unwrap()
    }

    /// Reads the tile of `cut` from `bytes`, a changed copy of the cut-out, as the reader reads
    /// a file of the 9 tiles of which only this one is there.
    async fn read_changed(bytes: &[u8], cut: &Cut) -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changed.j2k");
        std::fs::write(&path, bytes).unwrap();
        let store = store(Arc::new(J2kNative));
        let jp2 = Jp2::open(&store, &local(&path)).await?;
        let (x, y) = (u64::from(cut.tile % 3), u64::from(cut.tile / 3));
        let level = cut.reduce as usize;
        jp2.read_blocks(&store, 0, level, x..x + 1, y..y + 1)
            .await
            .map(drop)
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
        into_tile_part(&mut bytes, own);

        read_changed(&cut.codestream, &cut).await.unwrap();
        let error = read_changed(&bytes, &cut).await.unwrap_err();
        assert!(
            matches!(&error, Error::Unsupported { what } if what.contains("9/7")),
            "{error}"
        );
    }

    /// `segment` after the SOT of the first tile-part of `codestream`, which grows by it.
    fn into_tile_part(codestream: &mut Vec<u8>, segment: Vec<u8>) {
        let sot = first_tile_part(codestream);
        let psot = u32::from_be_bytes(codestream[sot + 6..sot + 10].try_into().unwrap());
        let grown = psot + u32::try_from(segment.len()).unwrap();
        codestream[sot + 6..sot + 10].copy_from_slice(&grown.to_be_bytes());
        codestream.splice(sot + 12..sot + 12, segment);
    }

    /// The marker segment at `at` of `codestream`, with its marker and length.
    fn segment_bytes(codestream: &[u8], at: usize) -> &[u8] {
        let length = usize::from(u16::from_be_bytes([codestream[at + 2], codestream[at + 3]]));
        &codestream[at..at + 2 + length]
    }

    /// A 5/3 tile whose QCD states quantization steps (style 2, scalar expounded) instead of
    /// none: `OpenJPEG` ignores them for the reversible wavelet, `j2k-native` scales by them.
    #[tokio::test]
    async fn it_refuses_quantization_steps_with_the_5_3_wavelet() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]).await;
        let original = OpenJpeg::default()
            .decode("t", &cut.codestream, cut.tile, cut.reduce)
            .unwrap();
        let mut bytes = cut.codestream.clone();
        let qcd = segment(&bytes, 0xFF5C);
        let old = segment_bytes(&bytes, qcd).to_vec();
        assert_eq!(old[4] & 0x1F, 0, "GDAL writes no quantization for 5/3");
        // each exponent as before, with a mantissa: steps of 1.5
        let steps: Vec<u8> = old[5..]
            .iter()
            .flat_map(|e| ((u16::from(e >> 3) << 11) | 1024).to_be_bytes())
            .collect();
        let mut new = vec![0xFF, 0x5C];
        new.extend(u16::try_from(3 + steps.len()).unwrap().to_be_bytes());
        new.push((old[4] & 0xE0) | 2);
        new.extend(steps);
        bytes.splice(qcd..qcd + old.len(), new);

        let openjpeg = OpenJpeg::default()
            .decode("t", &bytes, cut.tile, cut.reduce)
            .unwrap();
        assert!(openjpeg == original, "OpenJPEG ignores the steps");
        let native = read_changed(&bytes, &cut).await;
        assert!(
            matches!(&native, Err(Error::Unsupported { .. })),
            "j2k-native: {native:?}"
        );
    }

    /// A component's own coding style, which may switch the wavelet, is refused in the main
    /// header and in a tile-part header.
    #[tokio::test]
    async fn it_refuses_a_components_own_coding_style() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[2]).await;
        let cod = segment(&cut.codestream, 0xFF52);
        let body = &segment_bytes(&cut.codestream, cod)[4..];
        // Ccoc 0, Scoc the precinct bit of Scod, SPcoc as SPcod, with the 9/7 wavelet
        let mut coc = vec![0xFF, 0x53];
        coc.extend(u16::try_from(4 + body.len() - 5).unwrap().to_be_bytes());
        coc.extend([0, body[0] & 1]);
        coc.extend(&body[5..]);
        coc[6 + 4] = 0;

        let mut main = cut.codestream.clone();
        let after_cod = cod + segment_bytes(&main, cod).len();
        main.splice(after_cod..after_cod, coc.clone());
        let mut tile = cut.codestream.clone();
        into_tile_part(&mut tile, coc);
        for (place, bytes) in [("main header", main), ("tile-part header", tile)] {
            let error = read_changed(&bytes, &cut).await.unwrap_err();
            assert!(
                matches!(&error, Error::Unsupported { what } if what.contains("COC")),
                "{place}: {error}"
            );
        }
    }

    /// Regions of interest (RGN) are refused: no sample shows that `j2k-native` decodes them as
    /// `OpenJPEG` does, and GDAL does not write them.
    #[tokio::test]
    async fn it_refuses_regions_of_interest() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]).await;
        // Crgn 0, Srgn 0 (maxshift), SPrgn 4
        let rgn = vec![0xFF, 0x5E, 0, 5, 0, 0, 4];
        let mut main = cut.codestream.clone();
        let cod = segment(&main, 0xFF52);
        let after_cod = cod + segment_bytes(&main, cod).len();
        main.splice(after_cod..after_cod, rgn.clone());
        let mut tile = cut.codestream.clone();
        into_tile_part(&mut tile, rgn);
        for (place, bytes) in [("main header", main), ("tile-part header", tile)] {
            let read = read_changed(&bytes, &cut).await;
            assert!(
                matches!(&read, Err(Error::Unsupported { what }) if what.contains("RGN")),
                "{place}: {read:?}"
            );
        }
    }

    /// Headers of which `j2k-native` could give pixels without an error, while `OpenJPEG` fails:
    /// the reader refuses them.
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
            let openjpeg = OpenJpeg::default().decode("t", &bytes, rgb.tile, rgb.reduce);
            if openjpeg.is_ok() {
                decoded.push(format!("{what}: OpenJPEG"));
            }
            if read_changed(&bytes, &rgb).await.is_ok() {
                decoded.push(format!("{what}: the reader with j2k-native"));
            }
        }
        assert!(decoded.is_empty(), "decoded: {decoded:?}");
    }

    /// The start of the first tile-part of `codestream`.
    fn first_tile_part(codestream: &[u8]) -> usize {
        segment(codestream, 0xFF90)
    }
}
