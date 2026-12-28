//! The tile decoder: `j2k-native`, a JPEG 2000 decoder in Rust without unsafe code, so that a
//! crafted file cannot corrupt the server's memory as it could with a C decoder.
//!
//! Its pixels equal GDAL's for the reversible 5/3 wavelet, but are up to one off for the
//! irreversible 9/7 wavelet, without an error. So the reader refuses 9/7 tiles
//! (`Unsupported`, see `Coding::supported`), which GDAL then reads, unless
//! `[raster.native_reader.jp2] wavelet_9_7` is set; the cut-outs it hands over hold only headers
//! it parsed.

use crate::Pixels;
use crate::error::{Error, Result};
use crate::jpeg2000::index::TileRect;
use crate::jpeg2000::{DecodedTile, data_type};
use j2k_native::{
    CpuDecodeParallelism, DEFAULT_MAX_DECODE_BYTES, DecodeErrorClass, DecodeOperationControl,
    DecodeSettings, DecoderContext, Image,
};

/// Decodes every component of tile `tile` of `codestream` without its `reduce` finest
/// resolutions, i.e. at 1 / 2^`reduce` of its size, where it covers `rect`. `location` names the
/// file in errors. All components at once, as a multiple component transform needs them all. It
/// runs on the threads of the rayon pool it is called in; each call has its own image and
/// context, so calls share no state. Its working memory is limited to `max_working_bytes`.
///
/// Fails with `Unsupported` for samples the reader does not handle, `LimitExceeded` if it
/// needs more working memory, and `Invalid` if the decoder rejects the bytes.
pub(crate) fn decode(
    location: &str,
    codestream: &[u8],
    tile: u32,
    rect: TileRect,
    reduce: u32,
    max_working_bytes: usize,
) -> Result<DecodedTile> {
    let invalid = |message: String| Error::Invalid {
        location: location.to_string(),
        message: format!("j2k-native could not decode tile {tile}: {message}"),
    };
    // the reader checked the tile's size against its limits and its coding
    let reduce = u8::try_from(reduce).map_err(|_| invalid(format!("reduce {reduce}")))?;
    // A cut-out ends after the packets of the kept resolutions. Its completeness report is no
    // check: with the cut length stated, it reports every tile complete; the decode fails
    // on packets it lacks.
    let settings = DecodeSettings::strict().with_partial_codestream(true);
    // a decode over the limit fails the read: GDAL would need as much
    // the decoder lowers a larger limit to its own cap
    let applied = max_working_bytes.min(DEFAULT_MAX_DECODE_BYTES);
    let decoder_error = |error: j2k_native::DecodeError| match error.classify() {
        DecodeErrorClass::ResourceLimit { .. } => Error::LimitExceeded {
            what: format!(
                "a decode of tile {tile} of {location} that needs more than {} MiB of working \
                 memory ({error}; the limit follows from max_block_pixels and is at most {} MiB, \
                 the decoder's own cap)",
                applied >> 20,
                DEFAULT_MAX_DECODE_BYTES >> 20
            ),
        },
        _ => invalid(error.to_string()),
    };
    // `DecodeOperationControl`, `Image::new_with_operation_control` and
    // `DecoderContext::with_operation_control` are hidden API of j2k-native 0.15, the one its
    // `j2k` crate sets limits with; check them on every version bump. No cancellation flag: a
    // control with one makes every decode serial, 3 times slower.
    let control = DecodeOperationControl::new(Some(max_working_bytes), None);
    let mut image = Image::new_with_operation_control(codestream, &settings, reduce, 0, &control)
        .map_err(decoder_error)?;
    // a raw codestream has no channel definitions; keep every component, as GDAL does
    image.keep_ignored_components();
    let mut context = DecoderContext::default();
    // the threads of the rayon pool the decode runs in
    context.set_cpu_decode_parallelism(CpuDecodeParallelism::Auto);
    let decoded = context
        .with_operation_control(control, |context| {
            let TileRect {
                x,
                y,
                width,
                height,
            } = rect;
            image.decode_native_region_components_with_context((x, y, width, height), context)
        })
        .map_err(decoder_error)?;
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

/// Samples of `n` little-endian bytes each as the bands GDAL gives for their precision.
fn pixels(data: &[u8], n: usize, bits: u8, signed: bool) -> Option<Pixels> {
    let unused = 64 - 8 * n as u32;
    let values = data.chunks_exact(n).map(|bytes| {
        let mut v = [0; 8];
        v[..n].copy_from_slice(bytes);
        let v = u64::from_le_bytes(v).cast_signed();
        if signed { (v << unused) >> unused } else { v }
    });
    // the casts keep the samples, which fit the precision
    Some(Pixels::cast(data_type(bits.into(), signed)?, values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bytes::{ByteSourceConfig, Fetch, Location, StoreOptions};
    use crate::jpeg2000::index::{self, CutPart, Parse};
    use crate::raster::HeaderLimits;
    use crate::test_data::{Log, difference, gdal_window, pool, write_jpeg2000};
    use crate::{BlockGrid, BlockRead, Jp2, RasterFile, RasterStore, RasterStoreConfig};
    use gdal::Dataset;
    use std::path::{Path, PathBuf};

    /// A cut-out of one tile, as the reader hands it to the decoder.
    struct Cut {
        codestream: Vec<u8>,
        tile: u32,
        reduce: u32,
        /// the tile in the image at `reduce`
        rect: TileRect,
    }

    /// As the GDAL corpus test: small chunks, at most 16 MiB a read.
    fn store() -> RasterStore {
        RasterStore::new(RasterStoreConfig {
            bytes: ByteSourceConfig {
                chunk_size: std::num::NonZeroU64::new(16 * 1024).unwrap(),
                ..ByteSourceConfig::default()
            },
            jp2: Fetch {
                open_bytes: std::num::NonZeroU64::new(16 * 1024).unwrap(),
                miss_bytes: 64 * 1024,
            },
            limits: HeaderLimits {
                max_decoded_bytes_per_read: 16 * 1024 * 1024,
                ..HeaderLimits::default()
            },
            decoded_bytes: None,
            ..RasterStoreConfig::default()
        })
    }

    fn local(path: &Path) -> Location {
        Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap()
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

    /// Reads the first, a middle and the last block of every band and level of the file at
    /// `path`: each gives GDAL's pixels and mask, or the file is refused as `Unsupported`.
    /// Returns the blocks read equal, `None` if refused.
    async fn compare(path: &Path) -> Option<usize> {
        let store = store();
        let jp2 = match Jp2::open(&store, &local(path)).await {
            Ok(jp2) => jp2,
            Err(Error::Unsupported { .. }) => return None,
            Err(error) => panic!("{}: {error}", path.display()),
        };
        let gdal = Dataset::open(path).unwrap();
        let mut equal = 0;
        for band in 0..jp2.header().bands.get() {
            for (level, info) in jp2.header().levels.iter().enumerate() {
                let BlockGrid { columns, rows } = info.blocks();
                let mut blocks = vec![(0, 0), (columns / 2, rows / 2), (columns - 1, rows - 1)];
                blocks.dedup();
                for (x, y) in blocks {
                    let place = format!(
                        "{} band {band} level {level} block {x}, {y}",
                        path.display()
                    );
                    let BlockRead { block, .. } = jp2
                        .read_blocks(&store, pool(), band, level, x..x + 1, y..y + 1)
                        .await
                        .unwrap_or_else(|e| panic!("{place}: {e}"));
                    let origin = (x * info.block.width.get(), y * info.block.height.get());
                    let size = (block.width, block.height);
                    let want = gdal_window(&gdal, band, level, origin, size).unwrap();
                    assert_eq!(difference(&block, &want), None, "{place}");
                    equal += 1;
                }
            }
        }
        Some(equal)
    }

    /// The files written by GDAL give GDAL's pixels, but for the one of the 9/7 wavelet, which
    /// is refused. The files of GDAL's tests are compared with GDAL in `gdal_corpus`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_decodes_the_written_files_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        for path in written(dir.path()) {
            let irreversible = path.ends_with("irreversible.jp2");
            match compare(&path).await {
                Some(equal) => assert!(!irreversible && equal > 0, "{}", path.display()),
                None => assert!(irreversible, "{} refused", path.display()),
            }
        }
    }

    #[tokio::test]
    async fn it_leaves_files_of_the_9_7_wavelet_to_gdal() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test_data/gdal_autotest/files/gdrivers/data/jpeg2000/gtsmall_10_uint16.jp2");
        let native = store();
        let error = Jp2::open(&native, &local(&path)).await.unwrap_err();
        assert!(
            matches!(&error, Error::Unsupported { what } if what.contains("9/7")),
            "{error}"
        );

        let gdal = Dataset::open(&path).unwrap();
        assert!(
            gdal_window(&gdal, 0, 0, (0, 0), (1, 1)).is_some(),
            "GDAL reads it"
        );
    }

    /// A trace of a read shows which decoder decoded its tiles.
    #[tokio::test]
    async fn it_names_the_decoder_in_the_decode_span() {
        let log = Log::default();
        let _recording = log.record();

        let dir = tempfile::tempdir().unwrap();
        let path = &written(dir.path())[0];
        let store = store();
        let jp2 = Jp2::open(&store, &local(path)).await.unwrap();
        jp2.read_blocks(&store, pool(), 0, 0, 0..1, 0..1)
            .await
            .unwrap();

        let log = log.text();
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

    /// The cut-out of tile 4 (the middle one), at reduce 1, of the file at `path`, as the reader
    /// makes it: the main header and the tile's one tile-part up to the packets of the kept
    /// resolutions. It decodes.
    fn middle_tile(path: &Path) -> Cut {
        fn done<T>(parsed: Result<Parse<T>>) -> T {
            match parsed.unwrap() {
                Parse::Done(value) => value,
                Parse::Need(n) => panic!("the whole file should be enough, not {n} bytes"),
            }
        }
        let (tile, reduce): (u16, u8) = (4, 1);
        let file = std::fs::read(path).unwrap();
        let size = file.len() as u64;
        let start = done(index::codestream("file", &file, size)).start;
        let main = done(index::main_header(
            "file",
            &file,
            0,
            start,
            HeaderLimits::default(),
        ));
        let mut at = main.first_tile_part;
        let part = loop {
            let part = done(index::tile_part("file", &file, 0, at, size - 2));
            if part.tile == tile {
                break part;
            }
            at += u64::from(part.length);
        };
        let needed = part.needed(main.packets_up_to(tile, main.levels - reduce));
        assert!(
            needed < u64::from(part.length),
            "the finest resolution is cut off"
        );
        let bytes = &file[usize::try_from(part.start).unwrap()..];
        let parts = [CutPart {
            part,
            needed,
            bytes,
        }];
        let codestream = index::cut_out("file", &main, &file, 0, &parts).unwrap();
        let rect = main.tile_rect(tile, reduce).unwrap();
        let decoded = decode(
            "file",
            &codestream,
            tile.into(),
            rect,
            reduce.into(),
            usize::MAX,
        )
        .unwrap();
        assert_eq!(
            (decoded.width, decoded.height),
            (rect.width as usize, rect.height as usize)
        );
        Cut {
            codestream,
            tile: tile.into(),
            reduce: reduce.into(),
            rect,
        }
    }

    /// A decode over its working-memory limit fails as a limit, not as an invalid file; under the
    /// reader's limit it gives the pixels of j2k-native's built-in cap.
    #[test]
    fn it_fails_a_decode_over_the_working_memory_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[2]);
        let decode_with = |limit| {
            decode(
                "file",
                &cut.codestream,
                cut.tile,
                cut.rect,
                cut.reduce,
                limit,
            )
        };
        let reader_limit = HeaderLimits::default().max_decode_working_bytes();

        let tiny = decode_with(1024);
        assert!(
            matches!(&tiny, Err(Error::LimitExceeded { what }) if what.contains("max_block_pixels")),
            "{tiny:?}"
        );
        assert_eq!(
            decode_with(reader_limit).unwrap(),
            decode_with(usize::MAX).unwrap()
        );
    }

    /// Reads the tile of `cut` from `bytes`, a changed copy of the cut-out, as the reader reads
    /// a file of the 9 tiles of which only this one is there.
    async fn read_changed(bytes: &[u8], cut: &Cut) -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changed.j2k");
        std::fs::write(&path, bytes).unwrap();
        let store = store();
        let jp2 = Jp2::open(&store, &local(&path)).await?;
        let (x, y) = (u64::from(cut.tile % 3), u64::from(cut.tile / 3));
        let level = cut.reduce as usize;
        jp2.read_blocks(&store, pool(), 0, level, x..x + 1, y..y + 1)
            .await
            .map(drop)
    }

    /// A tile of a coding style of its own with the 9/7 wavelet, in a file of the 5/3 one.
    #[tokio::test]
    async fn it_refuses_a_tile_of_the_9_7_wavelet() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]);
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
    /// none: GDAL's decoder ignores them for the reversible wavelet, `j2k-native` scales by them.
    #[tokio::test]
    async fn it_refuses_quantization_steps_with_the_5_3_wavelet() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]);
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
        let cut = middle_tile(&written(dir.path())[2]);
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
    /// GDAL does, and GDAL does not write them.
    #[tokio::test]
    async fn it_refuses_regions_of_interest() {
        let dir = tempfile::tempdir().unwrap();
        let cut = middle_tile(&written(dir.path())[0]);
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

    /// Headers of which `j2k-native` could give pixels without an error, while GDAL's decoder
    /// fails: the reader refuses them.
    #[tokio::test]
    async fn it_refuses_header_values_decoders_read_differently() {
        let dir = tempfile::tempdir().unwrap();
        let rgb = middle_tile(&written(dir.path())[2]);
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
