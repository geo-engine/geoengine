//! The blocks of a read: fetched with one read of the byte source, decoded, and copied into the
//! read's pixels.

use super::tiff_reader::{TiffReader, from_tiff};
use crate::bytes::OpenFile;
use crate::decode::DecodeLimit;
use crate::error::{Error, InvalidSnafu, Result};
use crate::jpeg2000::{DecodedTile, SharedBlock};
use crate::raster::{BlockPosition, BlockShape, DecodedBlock, Pixels};
use crate::store::{DecodedKey, Plane};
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
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::Arc;

/// Unpacks a DEFLATE, LZW, ZSTD or LZMA block into a buffer of the block's size, and never more.
/// The decoders of `async-tiff` unpack whatever a block holds, so that a small block could fill
/// the memory, and start with an empty buffer, which grows and is copied several times per block.
#[derive(Debug)]
enum Bounded {
    Deflate(NonZeroUsize),
    Lzw(NonZeroUsize),
    Zstd(NonZeroUsize),
    Lzma(NonZeroUsize),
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
        let size = size.get();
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

/// Unpacks a `PackBits` block (the run-length encoding of TIFF 6.0), into the block's `size`. Some
/// writers end a block of the last row of blocks with the image's last row, which GDAL reads: from
/// `rows_end` on, a short block is filled with zeros.
#[derive(Debug)]
struct PackBits {
    size: NonZeroUsize,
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
        let size = self.size.get();
        let mut out = Vec::with_capacity(size);
        let mut rest = &buffer[..];
        while let [header, tail @ ..] = rest
            && out.len() < size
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
            out.resize(size, 0);
        }
        Ok(out)
    }
}

/// What the fetches and decodes of one file in a read share: the file's reader, the limit of
/// decodes, the pool they run in, and the file's location for errors.
pub(super) struct BlockSource<'a> {
    pub reader: &'a TiffReader,
    pub decode_limit: &'a DecodeLimit,
    pub pool: &'a Arc<ThreadPool>,
    pub location: &'a str,
}

impl BlockSource<'_> {
    fn invalid(&self, message: &str) -> Error {
        InvalidSnafu {
            location: self.location.to_string(),
            message: message.to_string(),
        }
        .build()
    }

    /// The decoders for the blocks of `ifd`, each of `shape` with `samples` samples per pixel,
    /// with the decoder of its compression.
    fn decoders(
        &self,
        ifd: &ImageFileDirectory,
        shape: BlockShape,
        samples: u16,
    ) -> Result<DecoderRegistry> {
        // `level_of` refuses IFDs without bits per sample, `check` IFDs without samples
        let pixel_bytes = (ifd.bits_per_sample().first())
            .map(|bits| usize::from(bits.div_ceil(8)) * usize::from(samples))
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| self.invalid("a block without samples"))?;
        // the header check bounds a block's pixels; this only keeps the sizes from wrapping
        let to_usize = |n: NonZeroU64| NonZeroUsize::try_from(n).unwrap_or(NonZeroUsize::MAX);
        let row = to_usize(shape.width).saturating_mul(pixel_bytes);
        let block = row.saturating_mul(to_usize(shape.height));
        // the image's rows in a block of the last row of blocks
        let last_rows = match u64::from(ifd.image_height()) % shape.height {
            0 => shape.height.get(),
            some => some,
        };
        let mut registry = DecoderRegistry::default();
        let decoder: Box<dyn Decoder> = match ifd.compression() {
            Compression::Deflate | Compression::OldDeflate => Box::new(Bounded::Deflate(block)),
            Compression::PackBits => Box::new(PackBits {
                size: block,
                rows_end: row.get().saturating_mul(crate::to_usize(last_rows)),
            }),
            Compression::LZW => Box::new(Bounded::Lzw(block)),
            Compression::ZSTD => Box::new(Bounded::Zstd(block)),
            Compression::LZMA => Box::new(Bounded::Lzma(block)),
            _ => return Ok(registry),
        };
        registry.as_mut().insert(ifd.compression(), decoder);
        Ok(registry)
    }

    /// Fetches `blocks` of `ifd`, a level of one band, with one read of the byte source and
    /// decodes each in the pool. Blocks without bytes (a sparse file) are left out.
    pub async fn fetch_and_decode(
        &self,
        ifd: &ImageFileDirectory,
        shape: BlockShape,
        blocks: &[BlockPosition],
    ) -> Result<Vec<DecodedBlock>> {
        let tiles = self.fetch(ifd, blocks).await?;
        let decoders = Arc::new(self.decoders(ifd, shape, 1)?);
        let decodes = tiles.into_iter().map(|tile| {
            let at = position(&tile);
            self.decode_block(decoders.clone(), tile, 1)
                .map_ok(move |mut decoded| DecodedBlock {
                    at,
                    pixels: decoded.swap_remove(0),
                })
        });
        futures::future::try_join_all(decodes).await
    }

    /// The stored ones of `blocks` of `ifd`, as they are in the file, with one read of the byte
    /// source.
    async fn fetch(&self, ifd: &ImageFileDirectory, blocks: &[BlockPosition]) -> Result<Vec<Tile>> {
        let present: Vec<(usize, usize)> = blocks
            .iter()
            .map(|at| (to_usize(at.column), to_usize(at.row)))
            .filter(|&(x, y)| {
                !matches!(ifd.tile_byte_range(x, y), Some(TileByteRange::Chunky(r)) if r.is_empty())
            })
            .collect();
        if present.is_empty() {
            return Ok(Vec::new());
        }
        ifd.fetch_tiles(&present, self.reader)
            .await
            .map_err(|e| from_tiff(self.location, e))
    }

    /// Decodes `tile`, whose pixels hold `bands` samples each, in the pool, into one `Pixels`
    /// per band.
    async fn decode_block(
        &self,
        decoders: Arc<DecoderRegistry>,
        tile: Tile,
        bands: u16,
    ) -> Result<Vec<Pixels>> {
        self.decode_limit
            .run(
                crate::decode::Decoder::Tiff,
                self.pool,
                self.location,
                move || {
                    tile.decode(&decoders)
                        .map(|array| into_bands(array.into_inner().0, bands))
                },
            )
            .await?
            .map_err(|e| from_tiff(self.location, e))
    }

    /// As [`Self::fetch_and_decode`], for blocks that several reads need: the bands of blocks
    /// interleaved by pixel, or a mask of several bands. With `shared`, a block is decoded once
    /// for them, also for reads at the same time, and only the blocks not shared yet are fetched.
    pub async fn fetch_and_decode_shared(
        &self,
        ifd: &ImageFileDirectory,
        shape: BlockShape,
        blocks: &[BlockPosition],
        shared: Option<&SharedDecodes<'_>>,
    ) -> Result<Vec<SharedBlock>> {
        let (width, height) = (to_usize(shape.width.get()), to_usize(shape.height.get()));
        let bands = ifd.samples_per_pixel();
        let decoders = Arc::new(self.decoders(ifd, shape, bands)?);
        let decode_tile = |tile| {
            self.decode_block(decoders.clone(), tile, bands)
                .map_ok(move |bands| {
                    Arc::new(DecodedTile {
                        width,
                        height,
                        bands,
                    })
                })
        };
        let Some(shared) = shared else {
            let tiles = self.fetch(ifd, blocks).await?;
            let decodes = tiles.into_iter().map(|tile| {
                let at = position(&tile);
                decode_tile(tile).map_ok(move |tile| SharedBlock { at, tile })
            });
            return futures::future::try_join_all(decodes).await;
        };
        let (mut decoded, mut missing) = (Vec::new(), Vec::new());
        for &at in blocks {
            match shared.blocks.get(&shared.key(at)).await {
                Some(tile) => decoded.push(SharedBlock { at, tile }),
                None => missing.push(at),
            }
        }
        let tiles = self.fetch(ifd, &missing).await?;
        let decodes = tiles.into_iter().map(|tile| {
            let at = position(&tile);
            let decoding = decode_tile(tile);
            shared
                .blocks
                .try_get_with(shared.key(at), decoding)
                .map_ok(move |tile| SharedBlock { at, tile })
                .map_err(|error: Arc<Error>| (*error).clone())
        });
        decoded.extend(futures::future::try_join_all(decodes).await?);
        Ok(decoded)
    }

    /// As [`Self::fetch_and_decode`], for one band of a file that stores each band in blocks of
    /// its own. `async-tiff` would fetch the blocks of all bands, and its predictor takes them as
    /// one interleaved block, so the band's blocks are fetched and decoded here.
    pub async fn fetch_and_decode_band(
        &self,
        ifd: &ImageFileDirectory,
        shape: BlockShape,
        band: &Band,
        blocks: &[BlockPosition],
    ) -> Result<Vec<DecodedBlock>> {
        let stored = self.stored_band_blocks(ifd, band, blocks)?;
        if stored.is_empty() {
            return Ok(Vec::new());
        }
        let ranges = stored.iter().map(|block| block.range.clone()).collect();
        let fetched = self
            .reader
            .get_byte_ranges(ranges)
            .await
            .map_err(|e| from_tiff(self.location, e))?;

        // `level_of` refuses IFDs without bits per sample
        let Some(&bits) = ifd.bits_per_sample().first() else {
            return Err(self.invalid("no bits per sample"));
        };
        let settings = Arc::new(BandDecode {
            decoders: self.decoders(ifd, shape, 1)?,
            compression: ifd.compression(),
            photometric: ifd.photometric_interpretation(),
            predictor: ifd.predictor().unwrap_or(Predictor::None),
            width: to_usize(shape.width.get()),
            height: to_usize(shape.height.get()),
            bits,
            data_type: band.data_type,
            endianness: band.endianness,
        });
        let decodes = stored.into_iter().zip(fetched).map(|(block, bytes)| {
            let settings = settings.clone();
            async move {
                let decoded = self
                    .decode_limit
                    .run(
                        crate::decode::Decoder::Tiff,
                        self.pool,
                        self.location,
                        move || decode_band_block(bytes, &settings),
                    )
                    .await?
                    .map_err(|e| from_tiff(self.location, e))?;
                Ok::<_, Error>(DecodedBlock {
                    at: block.at,
                    pixels: into_bands(decoded, 1).swap_remove(0),
                })
            }
        });
        futures::future::try_join_all(decodes).await
    }

    /// The stored ones of `blocks` of `band` of `ifd`, with their bytes in the file.
    fn stored_band_blocks(
        &self,
        ifd: &ImageFileDirectory,
        band: &Band,
        blocks: &[BlockPosition],
    ) -> Result<Vec<StoredBlock>> {
        let (Some(offsets), Some(counts), Some((columns, rows))) =
            (ifd.tile_offsets(), ifd.tile_byte_counts(), ifd.tile_count())
        else {
            return Err(self.invalid("no block offsets"));
        };
        // the blocks of band b follow those of band b - 1; sizes of a file may be anything, so a
        // sum that overflows is a block the file does not have
        let first_of_band = usize::from(band.index).checked_mul(columns.saturating_mul(rows));
        let mut stored = Vec::new();
        for &at in blocks {
            let range = to_usize(at.row)
                .checked_mul(columns)
                .and_then(|row| {
                    row.checked_add(to_usize(at.column))?
                        .checked_add(first_of_band?)
                })
                .and_then(|index| Some((*offsets.get(index)?, *counts.get(index)?)))
                .and_then(|(offset, count)| Some(offset..offset.checked_add(count)?));
            let Some(range) = range else {
                return Err(self.invalid("fewer block offsets than blocks"));
            };
            // a block without bytes was never stored (a sparse file)
            if !range.is_empty() {
                stored.push(StoredBlock { at, range });
            }
        }
        Ok(stored)
    }
}

/// A stored block and its bytes in the file.
struct StoredBlock {
    at: BlockPosition,
    range: Range<u64>,
}

/// What the decode of a block of one band needs, the same for all blocks of a level.
struct BandDecode {
    decoders: DecoderRegistry,
    compression: Compression,
    photometric: PhotometricInterpretation,
    predictor: Predictor,
    /// of a block, in pixels
    width: usize,
    height: usize,
    bits: u16,
    data_type: crate::DataType,
    endianness: Endianness,
}

/// The samples of the block of one band in `bytes`: unpacked, its predictor undone, in the
/// machine's byte order.
fn decode_band_block(bytes: Bytes, settings: &BandDecode) -> AsyncTiffResult<TypedArray> {
    let unsupported = |what| AsyncTiffError::General(format!("a block of a band with {what}"));
    let (width, size) = (settings.width, settings.data_type.size());
    let decoder = (settings.decoders.as_ref())
        .get(&settings.compression)
        .ok_or_else(|| unsupported("a compression without a decoder"))?;
    let mut raw = decoder.decode_tile(bytes, settings.photometric, None, 1, settings.bits, None)?;
    // the predictors below work on whole rows of the block
    if raw.len() != width * settings.height * size {
        return Err(unsupported("another size than its block's"));
    }
    match settings.predictor {
        Predictor::FloatingPoint => undo_float_predictor(&mut raw, width, size),
        Predictor::Horizontal => {
            to_native(&mut raw, settings.endianness, size);
            undo_horizontal_predictor(&mut raw, width, size);
        }
        Predictor::None => to_native(&mut raw, settings.endianness, size),
        // the header check lets no other predictor through
        _ => return Err(unsupported("a predictor it does not know")),
    }
    TypedArray::try_new(raw, Some(tiff_type(settings.data_type)))
}

/// The position of a fetched block in its level.
fn position(tile: &Tile) -> BlockPosition {
    BlockPosition {
        column: tile.x() as u64,
        row: tile.y() as u64,
    }
}

/// Where the decoded blocks of an IFD are shared between the reads that need them.
pub(super) struct SharedDecodes<'a> {
    pub blocks: &'a moka::future::Cache<DecodedKey, Arc<DecodedTile>>,
    /// the file of the IFD
    pub file: &'a OpenFile,
    pub level: usize,
    /// whether the IFD is the level's data or its mask
    pub plane: Plane,
}

impl SharedDecodes<'_> {
    fn key(&self, block: BlockPosition) -> DecodedKey {
        DecodedKey {
            location: self.file.location().clone(),
            version_tag: self.file.version_tag().to_string(),
            level: self.level,
            plane: self.plane,
            block,
        }
    }
}

/// One band of a file that stores each band in blocks of its own (`PlanarConfiguration` 2).
pub(super) struct Band {
    /// from 0
    pub index: u16,
    pub endianness: Endianness,
    pub data_type: crate::DataType,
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

/// Samples of `size` bytes in the file's byte order, `endianness`, to the machine's.
fn to_native(buffer: &mut [u8], endianness: Endianness, size: usize) {
    let big_endian = endianness == Endianness::BigEndian;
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
    to_native(buffer, Endianness::BigEndian, size);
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
            size: NonZeroUsize::new(8).unwrap(),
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
        const SIZE: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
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
                    rows_end: SIZE.get(),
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
                unpacked.is_err() || unpacked.is_ok_and(|out| out.len() <= SIZE.get()),
                "{decoder:?}"
            );
        }
    }
}
