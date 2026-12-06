//! The blocks of a read: fetched with one read of the byte source, decoded, and copied into the
//! read's pixels.

use super::tiff_reader::{TiffReader, from_tiff};
use crate::decode::DecodePool;
use crate::error::{Error, InvalidSnafu, Result};
use crate::raster::Pixels;
use crate::to_usize;
use async_tiff::decoder::{Decoder, DecoderRegistry};
use async_tiff::error::AsyncTiffResult;
use async_tiff::tags::{Compression, PhotometricInterpretation};
use async_tiff::{ImageFileDirectory, TileByteRange, TypedArray};
use bytes::Bytes;
use std::sync::Arc;

/// Inflates a block into a buffer of the block's size. The decoder of `async-tiff` starts with an
/// empty buffer, which grows and is copied several times per block. The size also bounds what a
/// block may inflate to.
#[derive(Debug)]
struct SizedDeflate(usize);

impl Decoder for SizedDeflate {
    fn decode_tile(
        &self,
        buffer: Bytes,
        _: PhotometricInterpretation,
        _: Option<&[u8]>,
        _: u16,
        _: u16,
        _: Option<&[u32]>,
    ) -> AsyncTiffResult<Vec<u8>> {
        // writes into the reserved space as it is: no fill before, and never more than the size
        let mut out = Vec::with_capacity(self.0);
        flate2::Decompress::new(true)
            .decompress_vec(&buffer, &mut out, flate2::FlushDecompress::Finish)
            .map_err(std::io::Error::other)?;
        Ok(out)
    }
}

/// The decoders for the blocks of `ifd`.
fn decoders(ifd: &ImageFileDirectory) -> DecoderRegistry {
    let bytes_per_sample = ifd
        .bits_per_sample()
        .iter()
        .map(|bits| bits.div_ceil(8) as usize);
    let block = ifd.tile_width().unwrap_or(0) as usize
        * ifd.tile_height().unwrap_or(0) as usize
        * bytes_per_sample.sum::<usize>().max(1);
    let mut registry = DecoderRegistry::default();
    for compression in [Compression::Deflate, Compression::OldDeflate] {
        registry
            .as_mut()
            .insert(compression, Box::new(SizedDeflate(block)));
    }
    registry
}

/// The rectangle of a read in a level's pixels, and the level's block size.
pub(super) struct Area {
    pub x0: u64,
    pub y0: u64,
    pub width: u64,
    pub height: u64,
    pub block_width: u64,
    pub block_height: u64,
}

/// Fetches `blocks` of `ifd` with one read of the byte source and decodes each on a blocking
/// thread. Blocks without bytes (a sparse file) are left out.
pub(super) async fn fetch_and_decode(
    reader: &TiffReader,
    decode: &DecodePool,
    ifd: &ImageFileDirectory,
    blocks: &[(u64, u64)],
    location: &str,
) -> Result<Vec<((u64, u64), TypedArray)>> {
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
    let tiles = ifd
        .fetch_tiles(&present, reader)
        .await
        .map_err(|e| from_tiff(location, e))?;
    let decoders = Arc::new(decoders(ifd));
    let decodes = tiles.into_iter().map(|tile| {
        let location = location.to_string();
        let decoders = decoders.clone();
        let block = (tile.x() as u64, tile.y() as u64);
        async move {
            let decoded = decode
                .run(1, move || {
                    tile.decode(&decoders).map(|array| array.into_inner().0)
                })
                .await
                .ok_or_else(|| {
                    InvalidSnafu {
                        location: location.clone(),
                        message: "a decode panicked".to_string(),
                    }
                    .build()
                })?
                .map_err(|e| from_tiff(&location, e))?;
            Ok::<_, Error>((block, decoded))
        }
    });
    futures::future::try_join_all(decodes).await
}

/// Copies the part of a decoded block that lies in the read into `pixels`.
pub(super) fn copy_block(
    pixels: &mut Pixels,
    decoded: &TypedArray,
    (bx, by): (u64, u64),
    area: &Area,
    location: &str,
) -> Result<()> {
    macro_rules! copy {
        ($($ours:ident = $theirs:ident),*) => {
            match (pixels, decoded) {
                $((Pixels::$ours(out), TypedArray::$theirs(block)) => {
                    copy_rows(out, block, (bx, by), area);
                    Ok(())
                })*
                (out, _) => InvalidSnafu {
                    location: location.to_string(),
                    message: format!("a block decoded to another type than {:?}", out.data_type()),
                }
                .fail(),
            }
        };
    }
    copy!(
        U8 = UInt8,
        U16 = UInt16,
        U32 = UInt32,
        U64 = UInt64,
        I8 = Int8,
        I16 = Int16,
        I32 = Int32,
        I64 = Int64,
        F32 = Float32,
        F64 = Float64
    )
}

/// A decoded block as the pixels of a read, without a copy.
pub(super) fn into_pixels(
    decoded: TypedArray,
    data_type: crate::DataType,
    location: &str,
) -> Result<Pixels> {
    macro_rules! take {
        ($($ours:ident = $theirs:ident),*) => {
            match decoded {
                $(TypedArray::$theirs(block) => Some(Pixels::$ours(block)),)*
                TypedArray::Bool(_) => None,
            }
        };
    }
    let pixels = take!(
        U8 = UInt8,
        U16 = UInt16,
        U32 = UInt32,
        U64 = UInt64,
        I8 = Int8,
        I16 = Int16,
        I32 = Int32,
        I64 = Int64,
        F32 = Float32,
        F64 = Float64
    );
    pixels
        .filter(|pixels| pixels.data_type() == data_type)
        .ok_or_else(|| {
            InvalidSnafu {
                location: location.to_string(),
                message: format!("a block decoded to another type than {data_type:?}"),
            }
            .build()
        })
}

/// Copies a decoded mask block into `valid`; any non-zero value is valid.
pub(super) fn copy_mask(valid: &mut [bool], decoded: &TypedArray, block: (u64, u64), area: &Area) {
    match decoded {
        TypedArray::Bool(values) => copy_rows(valid, values, block, area),
        TypedArray::UInt8(values) => {
            let values: Vec<bool> = values.iter().map(|&v| v != 0).collect();
            copy_rows(valid, &values, block, area);
        }
        // a mask of another type is ignored: every pixel stays invalid
        _ => {}
    }
}

/// Copies the rows of `block` (`block_width` by `block_height` samples) that lie in the area.
fn copy_rows<T: Copy>(out: &mut [T], block: &[T], (bx, by): (u64, u64), area: &Area) {
    let (left, top) = (bx * area.block_width, by * area.block_height);
    let columns = to_usize(area.block_width.min(area.x0 + area.width - left));
    for row in 0..area.block_height.min(area.y0 + area.height - top) {
        let from = to_usize(row * area.block_width);
        let to = to_usize((top + row - area.y0) * area.width + left - area.x0);
        if let (Some(source), Some(target)) = (
            block.get(from..from + columns),
            out.get_mut(to..to + columns),
        ) {
            target.copy_from_slice(source);
        }
    }
}
