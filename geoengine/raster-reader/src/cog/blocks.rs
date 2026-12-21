//! The blocks of a read: fetched with one read of the byte source, decoded, and copied into the
//! read's pixels.

use super::tiff_reader::{TiffReader, from_tiff};
use crate::bytes::OpenFile;
use crate::decode::DecodePool;
use crate::error::{Error, InvalidSnafu, Result};
use crate::jpeg2000::DecodedTile;
use crate::raster::Pixels;
use crate::store::DecodedKey;
use crate::to_usize;
use async_tiff::decoder::{Decoder, DecoderRegistry};
use async_tiff::error::{AsyncTiffError, AsyncTiffResult};
use async_tiff::reader::{AsyncFileReader, Endianness};
use async_tiff::tags::{Compression, PhotometricInterpretation, Predictor};
use async_tiff::{DataType, ImageFileDirectory, Tile, TileByteRange, TypedArray};
use bytes::{Buf, Bytes};
use futures::TryFutureExt;
use rayon::ThreadPool;
use std::io::Read;
use std::sync::Arc;

/// Unpacks a DEFLATE, LZW, ZSTD or LZMA block into a buffer of the block's size, and never more.
/// The decoders of `async-tiff` unpack whatever a block holds, so that a small block could fill
/// the memory, and start with an empty buffer, which grows and is copied several times per block.
#[derive(Debug)]
enum Bounded {
    Deflate(usize),
    Lzw(usize),
    Zstd(usize),
    Lzma(usize),
}

impl Decoder for Bounded {
    fn decode_tile(
        &self,
        buffer: Bytes,
        _: PhotometricInterpretation,
        _: Option<&[u8]>,
        _: u16,
        _: u16,
        _: Option<&[u32]>,
    ) -> AsyncTiffResult<Vec<u8>> {
        let (Self::Deflate(size) | Self::Lzw(size) | Self::Zstd(size) | Self::Lzma(size)) = *self;
        let mut out = Vec::with_capacity(size);
        let limit = size as u64;
        match self {
            Self::Deflate(_) => {
                // writes into the reserved space as it is: no fill before, and never more
                flate2::Decompress::new(true)
                    .decompress_vec(&buffer, &mut out, flate2::FlushDecompress::Finish)
                    .map_err(std::io::Error::other)?;
            }
            Self::Lzw(_) => {
                // as async-tiff sets it up; stops when `out` is full
                out.resize(size, 0);
                let mut decoder =
                    weezl::decode::Decoder::with_tiff_size_switch(weezl::BitOrder::Msb, 8);
                let (mut read, mut written) = (0, 0);
                while written < size {
                    let step = decoder.decode_bytes(&buffer[read..], &mut out[written..]);
                    read += step.consumed_in;
                    written += step.consumed_out;
                    let status = step.status.map_err(std::io::Error::other)?;
                    if !matches!(status, weezl::LzwStatus::Ok) {
                        break;
                    }
                }
                out.truncate(written);
            }
            Self::Zstd(_) => {
                let decoder = zstd::Decoder::new(buffer.reader())?;
                decoder.take(limit).read_to_end(&mut out)?;
            }
            Self::Lzma(_) => {
                let decoder = lzma_rust2::XzReader::new(buffer.reader(), false);
                decoder.take(limit).read_to_end(&mut out)?;
            }
        }
        Ok(out)
    }
}

/// Unpacks a `PackBits` block (a TIFF run-length encoding), into the block's `size`. Some
/// writers end a block of the last row of blocks with the image's last row: from `rows_end` on, a
/// short block is filled with zeros, as libtiff does.
#[derive(Debug)]
struct PackBits {
    size: usize,
    rows_end: usize,
}

impl Decoder for PackBits {
    fn decode_tile(
        &self,
        buffer: Bytes,
        _: PhotometricInterpretation,
        _: Option<&[u8]>,
        _: u16,
        _: u16,
        _: Option<&[u32]>,
    ) -> AsyncTiffResult<Vec<u8>> {
        let mut out = Vec::with_capacity(self.size);
        let mut rest = &buffer[..];
        while let [header, tail @ ..] = rest
            && out.len() < self.size
        {
            // n + 1 literal bytes, the next byte 1 - n times, or nothing for -128
            let n = i8::from_ne_bytes([*header]);
            rest = match n {
                0..=127 => {
                    let (literal, tail) = tail.split_at(tail.len().min(n as usize + 1));
                    out.extend_from_slice(literal);
                    tail
                }
                -127..=-1 => {
                    let Some((&byte, tail)) = tail.split_first() else {
                        break;
                    };
                    out.resize(out.len() + usize::from(n.unsigned_abs()) + 1, byte);
                    tail
                }
                -128 => tail,
            };
        }
        if out.len() >= self.rows_end {
            out.resize(self.size, 0);
        }
        Ok(out)
    }
}

/// The decoders for the blocks of `ifd`, each of which holds `samples` samples per pixel, with
/// the decoder of its compression.
fn decoders(ifd: &ImageFileDirectory, samples: usize) -> DecoderRegistry {
    let bytes_per_sample = ifd
        .bits_per_sample()
        .first()
        .map_or(1, |bits| bits.div_ceil(8) as usize);
    // the header check bounds a block's pixels; this only keeps the sizes from wrapping
    let row = (ifd.tile_width().unwrap_or(0) as usize)
        .saturating_mul(bytes_per_sample)
        .saturating_mul(samples.max(1));
    let rows = ifd.tile_height().unwrap_or(0) as usize;
    let block = row.saturating_mul(rows);
    // the image's rows in a block of the last row of blocks
    let last_rows = match ifd.image_height() as usize % rows.max(1) {
        0 => rows,
        some => some,
    };
    let mut registry = DecoderRegistry::default();
    let decoder: Box<dyn Decoder> = match ifd.compression() {
        Compression::Deflate | Compression::OldDeflate => Box::new(Bounded::Deflate(block)),
        Compression::PackBits => Box::new(PackBits {
            size: block,
            rows_end: row * last_rows,
        }),
        Compression::LZW => Box::new(Bounded::Lzw(block)),
        Compression::ZSTD => Box::new(Bounded::Zstd(block)),
        Compression::LZMA => Box::new(Bounded::Lzma(block)),
        _ => return registry,
    };
    registry.as_mut().insert(ifd.compression(), decoder);
    registry
}

/// Fetches `blocks` of `ifd`, a level of one band or its mask, with one read of the byte source
/// and decodes each in `pool`. Blocks without bytes (a sparse file) are left out.
pub(super) async fn fetch_and_decode(
    reader: &TiffReader,
    decode: &DecodePool,
    pool: &Arc<ThreadPool>,
    ifd: &ImageFileDirectory,
    blocks: &[(u64, u64)],
    location: &str,
) -> Result<Vec<((u64, u64), Pixels)>> {
    let tiles = fetch(reader, ifd, blocks, location).await?;
    let decoders = Arc::new(decoders(ifd, 1));
    let decodes = tiles.into_iter().map(|tile| {
        let block = (tile.x() as u64, tile.y() as u64);
        decode_block(decode, pool, decoders.clone(), tile, 1, location)
            .map_ok(move |mut decoded| (block, decoded.swap_remove(0)))
    });
    futures::future::try_join_all(decodes).await
}

/// The stored ones of `blocks` of `ifd`, as they are in the file, with one read of the byte
/// source.
async fn fetch(
    reader: &TiffReader,
    ifd: &ImageFileDirectory,
    blocks: &[(u64, u64)],
    location: &str,
) -> Result<Vec<Tile>> {
    let present: Vec<(usize, usize)> = blocks
        .iter()
        .map(|&(x, y)| (to_usize(x), to_usize(y)))
        .filter(|&(x, y)| {
            !matches!(ifd.tile_byte_range(x, y), Some(TileByteRange::Chunky(r)) if r.is_empty())
        })
        .collect();
    if present.is_empty() {
        return Ok(Vec::new());
    }
    ifd.fetch_tiles(&present, reader)
        .await
        .map_err(|e| from_tiff(location, e))
}

/// Decodes `tile`, whose pixels hold `bands` samples each, in `pool`, into one
/// `Pixels` per band.
async fn decode_block(
    decode: &DecodePool,
    pool: &Arc<ThreadPool>,
    decoders: Arc<DecoderRegistry>,
    tile: Tile,
    bands: u16,
    location: &str,
) -> Result<Vec<Pixels>> {
    decode
        .run("cog", pool, move || {
            tile.decode(&decoders)
                .map(|array| into_bands(array.into_inner().0, bands))
        })
        .await
        .ok_or_else(|| {
            InvalidSnafu {
                location: location.to_string(),
                message: "a decode panicked".to_string(),
            }
            .build()
        })?
        .map_err(|e| from_tiff(location, e))
}

/// Decoded blocks by their column and row, each shared with the reads that need it too.
pub(super) type SharedBlocks = Vec<((u64, u64), Arc<DecodedTile>)>;

/// Where the decoded blocks of an IFD are kept for the reads that share them.
pub(super) struct Kept<'a> {
    pub blocks: &'a moka::future::Cache<DecodedKey, Arc<DecodedTile>>,
    /// the file of the IFD
    pub file: &'a OpenFile,
    pub level: usize,
    /// whether the IFD is the level's mask
    pub mask: bool,
}

impl Kept<'_> {
    fn key(&self, block: (u64, u64)) -> DecodedKey {
        DecodedKey {
            location: self.file.location().clone(),
            version: self.file.version().to_string(),
            level: self.level,
            mask: self.mask,
            block,
        }
    }
}

/// As [`fetch_and_decode`], for blocks that several reads need: the bands of blocks interleaved
/// by pixel, or a mask of several bands. With `kept`, a block is decoded once for them, also
/// for reads at the same time, and only the blocks not kept are fetched.
pub(super) async fn fetch_and_decode_shared(
    reader: &TiffReader,
    decode: &DecodePool,
    pool: &Arc<ThreadPool>,
    ifd: &ImageFileDirectory,
    blocks: &[(u64, u64)],
    location: &str,
    kept: Option<&Kept<'_>>,
) -> Result<SharedBlocks> {
    let (width, height) = (
        ifd.tile_width().unwrap_or(0) as usize,
        ifd.tile_height().unwrap_or(0) as usize,
    );
    let bands = ifd.samples_per_pixel();
    let decoders = Arc::new(decoders(ifd, usize::from(bands)));
    let decode_tile = |tile| {
        decode_block(decode, pool, decoders.clone(), tile, bands, location).map_ok(move |bands| {
            Arc::new(DecodedTile {
                width,
                height,
                bands,
            })
        })
    };
    let Some(kept) = kept else {
        let tiles = fetch(reader, ifd, blocks, location).await?;
        let decodes = tiles.into_iter().map(|tile| {
            let block = (tile.x() as u64, tile.y() as u64);
            decode_tile(tile).map_ok(move |decoded| (block, decoded))
        });
        return futures::future::try_join_all(decodes).await;
    };
    let (mut decoded, mut missing) = (Vec::new(), Vec::new());
    for &block in blocks {
        match kept.blocks.get(&kept.key(block)).await {
            Some(array) => decoded.push((block, array)),
            None => missing.push(block),
        }
    }
    let tiles = fetch(reader, ifd, &missing, location).await?;
    let decodes = tiles.into_iter().map(|tile| {
        let block = (tile.x() as u64, tile.y() as u64);
        let decoding = decode_tile(tile);
        kept.blocks
            .try_get_with(kept.key(block), decoding)
            .map_ok(move |array| (block, array))
            .map_err(|error: Arc<Error>| (*error).clone())
    });
    decoded.extend(futures::future::try_join_all(decodes).await?);
    Ok(decoded)
}

/// One band of a file that stores each band in blocks of its own (`PlanarConfiguration` 2).
pub(super) struct Band {
    /// from 0
    pub index: u16,
    pub endianness: Endianness,
    pub data_type: crate::DataType,
}

/// As [`fetch_and_decode`], for one band of a file that stores each band in blocks of its own.
/// `async-tiff` would fetch the blocks of all bands, and its predictor takes them as one
/// interleaved block, so the band's blocks are fetched and decoded here.
pub(super) async fn fetch_and_decode_band(
    reader: &TiffReader,
    decode: &DecodePool,
    pool: &Arc<ThreadPool>,
    ifd: &ImageFileDirectory,
    band: &Band,
    blocks: &[(u64, u64)],
    location: &str,
) -> Result<Vec<((u64, u64), Pixels)>> {
    let invalid = |message: &str| {
        InvalidSnafu {
            location: location.to_string(),
            message: message.to_string(),
        }
        .build()
    };
    let (Some(offsets), Some(counts), Some((columns, rows))) =
        (ifd.tile_offsets(), ifd.tile_byte_counts(), ifd.tile_count())
    else {
        return Err(invalid("no block offsets"));
    };
    // the blocks of band b follow those of band b - 1; sizes of a file may be anything, so a
    // sum that overflows is a block the file does not have
    let first = usize::from(band.index).checked_mul(columns.saturating_mul(rows));
    let mut present = Vec::new();
    let mut ranges = Vec::new();
    for &(x, y) in blocks {
        let range = to_usize(y)
            .checked_mul(columns)
            .and_then(|row| row.checked_add(to_usize(x))?.checked_add(first?))
            .and_then(|index| Some((*offsets.get(index)?, *counts.get(index)?)))
            .and_then(|(offset, count)| Some(offset..offset.checked_add(count)?));
        let Some(range) = range else {
            return Err(invalid("fewer block offsets than blocks"));
        };
        // a block without bytes was never stored (a sparse file)
        if !range.is_empty() {
            present.push((x, y));
            ranges.push(range);
        }
    }
    if ranges.is_empty() {
        return Ok(Vec::new());
    }
    let fetched = reader
        .get_byte_ranges(ranges)
        .await
        .map_err(|e| from_tiff(location, e))?;

    let decoders = Arc::new(decoders(ifd, 1));
    let compression = ifd.compression();
    let photometric = ifd.photometric_interpretation();
    let predictor = ifd.predictor().unwrap_or(Predictor::None);
    let (width, height) = (
        ifd.tile_width().unwrap_or(0) as usize,
        ifd.tile_height().unwrap_or(0) as usize,
    );
    let size = band.data_type.size();
    let bits = ifd.bits_per_sample().first().copied().unwrap_or(8);
    let data_type = tiff_type(band.data_type);
    let big_endian = band.endianness == Endianness::BigEndian;
    let decodes = present.into_iter().zip(fetched).map(|(block, bytes)| {
        let decoders = decoders.clone();
        async move {
            let decoded = decode
                .run("cog", pool, move || {
                    let unsupported =
                        |what| AsyncTiffError::General(format!("a block of a band with {what}"));
                    let decoder = (*decoders)
                        .as_ref()
                        .get(&compression)
                        .ok_or_else(|| unsupported("a compression without a decoder"))?;
                    let mut raw = decoder.decode_tile(bytes, photometric, None, 1, bits, None)?;
                    // the predictors below work on whole rows of the block
                    if raw.len() != width * height * size {
                        return Err(unsupported("another size than its block's"));
                    }
                    match predictor {
                        Predictor::FloatingPoint => undo_float_predictor(&mut raw, width, size),
                        Predictor::Horizontal => {
                            to_native(&mut raw, big_endian, size);
                            undo_horizontal_predictor(&mut raw, width, size);
                        }
                        Predictor::None => to_native(&mut raw, big_endian, size),
                        // the header check lets no other predictor through
                        _ => return Err(unsupported("a predictor it does not know")),
                    }
                    TypedArray::try_new(raw, Some(data_type))
                })
                .await
                .ok_or_else(|| invalid("a decode panicked"))?
                .map_err(|e| from_tiff(location, e))?;
            Ok::<_, Error>((block, into_bands(decoded, 1).swap_remove(0)))
        }
    });
    futures::future::try_join_all(decodes).await
}

/// The samples of a decoded block whose pixels hold `bands` samples each, as one `Pixels` per
/// band; a block of one band without a copy, one of 1 bit as 0 and 1.
fn into_bands(decoded: TypedArray, bands: u16) -> Vec<Pixels> {
    fn split<T: Copy>(values: Vec<T>, bands: u16, pixels: fn(Vec<T>) -> Pixels) -> Vec<Pixels> {
        if bands <= 1 {
            return vec![pixels(values)];
        }
        let bands = usize::from(bands);
        (0..bands)
            .map(|band| pixels(values.iter().skip(band).step_by(bands).copied().collect()))
            .collect()
    }
    match decoded {
        TypedArray::Bool(values) => {
            let values = values.into_iter().map(u8::from).collect();
            split(values, bands, Pixels::U8)
        }
        TypedArray::UInt8(values) => split(values, bands, Pixels::U8),
        TypedArray::UInt16(values) => split(values, bands, Pixels::U16),
        TypedArray::UInt32(values) => split(values, bands, Pixels::U32),
        TypedArray::UInt64(values) => split(values, bands, Pixels::U64),
        TypedArray::Int8(values) => split(values, bands, Pixels::I8),
        TypedArray::Int16(values) => split(values, bands, Pixels::I16),
        TypedArray::Int32(values) => split(values, bands, Pixels::I32),
        TypedArray::Int64(values) => split(values, bands, Pixels::I64),
        TypedArray::Float32(values) => split(values, bands, Pixels::F32),
        TypedArray::Float64(values) => split(values, bands, Pixels::F64),
    }
}

fn tiff_type(data_type: crate::DataType) -> DataType {
    match data_type {
        crate::DataType::U8 => DataType::UInt8,
        crate::DataType::U16 => DataType::UInt16,
        crate::DataType::U32 => DataType::UInt32,
        crate::DataType::U64 => DataType::UInt64,
        crate::DataType::I8 => DataType::Int8,
        crate::DataType::I16 => DataType::Int16,
        crate::DataType::I32 => DataType::Int32,
        crate::DataType::I64 => DataType::Int64,
        crate::DataType::F32 => DataType::Float32,
        crate::DataType::F64 => DataType::Float64,
    }
}

/// Samples of `size` bytes in the file's byte order to the machine's.
fn to_native(buffer: &mut [u8], big_endian: bool, size: usize) {
    if size > 1 && big_endian != cfg!(target_endian = "big") {
        for sample in buffer.chunks_exact_mut(size) {
            sample.reverse();
        }
    }
}

/// Reverses `Predictor` 2 on rows of `width` samples of one band, in the machine's byte order.
fn undo_horizontal_predictor(buffer: &mut [u8], width: usize, size: usize) {
    macro_rules! undo {
        ($sample:ty, $bytes:literal) => {
            for row in buffer.chunks_exact_mut(width * $bytes) {
                let mut previous: $sample = 0;
                for sample in row.as_chunks_mut::<$bytes>().0 {
                    let value = <$sample>::from_ne_bytes(*sample).wrapping_add(previous);
                    *sample = value.to_ne_bytes();
                    previous = value;
                }
            }
        };
    }
    match size {
        1 => undo!(u8, 1),
        2 => undo!(u16, 2),
        4 => undo!(u32, 4),
        8 => undo!(u64, 8),
        _ => {}
    }
}

/// Reverses `Predictor` 3 on rows of `width` samples of one band: the bytes of a row are
/// differences, and hold first the most significant byte of every sample, then the next.
fn undo_float_predictor(buffer: &mut [u8], width: usize, size: usize) {
    let mut samples = vec![0; width * size];
    for row in buffer.chunks_exact_mut(width * size) {
        let mut previous = 0_u8;
        for byte in row.iter_mut() {
            *byte = byte.wrapping_add(previous);
            previous = *byte;
        }
        for (i, sample) in samples.chunks_exact_mut(size).enumerate() {
            for (b, byte) in sample.iter_mut().enumerate() {
                *byte = row.get(b * width + i).copied().unwrap_or_default();
            }
        }
        row.copy_from_slice(&samples);
    }
    to_native(buffer, true, size);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// A `PackBits` block that ends with the image's last row is filled with zeros; a shorter
    /// one stays short, which fails the read.
    #[test]
    fn it_fills_a_packbits_block_that_ends_with_the_image() {
        let decoder = PackBits {
            size: 8,
            rows_end: 4,
        };
        let unpack = |packed: &'static [u8]| {
            let photometric = PhotometricInterpretation::BlackIsZero;
            decoder
                .decode_tile(packed.into(), photometric, None, 1, 8, None)
                .unwrap()
        };
        // 7 repeated 4 times; 3 literal bytes
        assert_eq!(unpack(&[0xfd, 7]), [7, 7, 7, 7, 0, 0, 0, 0]);
        assert_eq!(unpack(&[2, 1, 2, 3]), [1, 2, 3]);
        // no more than the block
        assert_eq!(unpack(&[0x81, 9]).len(), 8);
    }

    /// A block that unpacks to far more than its size is cut at the size or fails; it never
    /// takes the memory of what it would unpack to.
    #[test]
    fn it_unpacks_no_more_than_a_block() {
        const SIZE: usize = 4096;
        let zeros = vec![0_u8; 8 * 1024 * 1024];
        let lzw = weezl::encode::Encoder::with_tiff_size_switch(weezl::BitOrder::Msb, 8)
            .encode(&zeros)
            .unwrap();
        let zstd = zstd::encode_all(&zeros[..], 3).unwrap();
        let mut xz =
            lzma_rust2::XzWriter::new(Vec::new(), lzma_rust2::XzOptions::default()).unwrap();
        xz.write_all(&zeros).unwrap();
        let lzma = xz.finish().unwrap();
        let packbits: Vec<u8> = [0x81, 0].repeat(128 * 1024);
        let mut deflate = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        deflate.write_all(&zeros).unwrap();
        let deflate = deflate.finish().unwrap();

        let bombs: [(Box<dyn Decoder>, Vec<u8>); 5] = [
            (Box::new(Bounded::Lzw(SIZE)), lzw),
            (Box::new(Bounded::Zstd(SIZE)), zstd),
            (Box::new(Bounded::Lzma(SIZE)), lzma),
            (
                Box::new(PackBits {
                    size: SIZE,
                    rows_end: SIZE,
                }),
                packbits,
            ),
            (Box::new(Bounded::Deflate(SIZE)), deflate),
        ];
        for (decoder, bomb) in bombs {
            assert!(bomb.len() < zeros.len() / 8, "{decoder:?}: a bomb");
            let unpacked = decoder.decode_tile(
                bomb.into(),
                PhotometricInterpretation::BlackIsZero,
                None,
                1,
                8,
                None,
            );
            assert!(
                unpacked.is_err() || unpacked.is_ok_and(|out| out.len() <= SIZE),
                "{decoder:?}"
            );
        }
    }
}
