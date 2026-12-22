//! What a reader of a raster needs to know about it, whatever its format.

use super::pixels::{Area, DataType};
use crate::error::{InvalidSnafu, LimitExceededSnafu, Result};
use snafu::ensure;
use std::num::{NonZeroU16, NonZeroU64};
use std::ops::Range;

/// Limits on sizes read from a header, checked before anything is allocated.
#[derive(Clone, Copy, Debug)]
#[allow(
    clippy::struct_field_names,
    reason = "every limit is a maximum, and the names should say so"
)]
pub struct HeaderLimits {
    /// pixels of one block; of a block of bands interleaved by pixel, its samples
    pub max_block_pixels: u64,
    /// decoded bytes of one read
    pub max_decoded_bytes_per_read: u64,
    /// blocks (tiles) of one read
    pub max_tiles_per_read: u64,
    /// values of all tags of a TIFF's header together; its block offsets are most of them
    pub max_header_values: u64,
}

impl HeaderLimits {
    /// 16 bytes per pixel of the largest block; a decode needs about 10 in all.
    pub fn max_decode_working_bytes(&self) -> usize {
        usize::try_from(self.max_block_pixels.saturating_mul(16)).unwrap_or(usize::MAX)
    }
}

/// Values for tests; a server sets every field from its settings.
#[cfg(test)]
impl Default for HeaderLimits {
    fn default() -> Self {
        Self {
            max_block_pixels: 4096 * 4096,
            max_decoded_bytes_per_read: 512 * 1024 * 1024,
            max_tiles_per_read: 2048,
            max_header_values: 1024 * 1024,
        }
    }
}

/// One level of a raster: its size and its block size, in pixels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Level {
    /// pixels per row
    pub width: u64,
    /// rows
    pub height: u64,
    pub block: BlockShape,
}

/// The size of the blocks of a level, in pixels. The header parsers refuse blocks without
/// pixels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockShape {
    /// pixels per row
    pub width: NonZeroU64,
    /// rows
    pub height: NonZeroU64,
}

/// The blocks of a level: per row and per column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockGrid {
    pub columns: u64,
    pub rows: u64,
}

/// Where a block is in its level, in blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BlockPosition {
    pub column: u64,
    pub row: u64,
}

impl Level {
    /// The level's blocks, the last ones cut at its edges.
    pub fn blocks(&self) -> BlockGrid {
        BlockGrid {
            columns: self.width.div_ceil(self.block.width.get()),
            rows: self.height.div_ceil(self.block.height.get()),
        }
    }
}

/// Whether GDAL takes an alpha band that is the last of `bands` bands of `data_type` as the mask
/// of the others, for any format (`GDALRasterBand::GetMaskBand`): only the last of 2 or 4 bands of
/// 8 or 16 bits. Any other alpha band is a band as the others.
pub(crate) fn last_alpha_band_is_mask(bands: u16, data_type: DataType) -> bool {
    matches!(bands, 2 | 4) && matches!(data_type, DataType::U8 | DataType::U16)
}

/// An entry of the `GDAL_METADATA` tag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetadataItem {
    /// the item's key
    pub name: String,
    /// the band, from 0; `None` for the dataset
    pub sample: Option<u32>,
    /// what a band item says of its band, e.g. `scale`, `offset` or `description`
    pub role: Option<String>,
    /// the metadata domain; `None` for the default one
    pub domain: Option<String>,
    /// the item's text
    pub value: String,
}

/// What a reader of the raster needs to know about it.
#[derive(Clone, Debug, PartialEq)]
pub struct Header {
    /// full resolution first, then the overviews from fine to coarse
    pub levels: Vec<Level>,
    /// the type of the samples
    pub data_type: DataType,
    /// the value that marks pixels without data, if the file names one
    pub nodata: Option<f64>,
    /// GDAL's order: origin x, pixel width, row rotation, origin y, column rotation, pixel height
    pub geo_transform: Option<[f64; 6]>,
    /// Of a TIFF with a negative Y pixel scale: the transform with the scale as the file states
    /// it, a south-up raster. GDAL reads it so only with `GTIFF_HONOUR_NEGATIVE_SCALEY`; else, and
    /// in `geo_transform`, such a file is north-up.
    pub geo_transform_of_negative_scale_y: Option<[f64; 6]>,
    /// the EPSG code of the CRS, if the file names one
    pub epsg: Option<u32>,
    /// the bands of the raster; a TIFF of several may store each in blocks of its own
    pub bands: NonZeroU16,
    /// whether a mask says which pixels are valid, the same for all bands
    pub has_mask: bool,
    /// whether that mask is an alpha band, which a dataset may not allow as mask
    pub mask_is_alpha: bool,
    /// the metadata items of the dataset and its bands
    pub metadata: Vec<MetadataItem>,
}

impl Header {
    /// The value of the item of `band` (from 0) with `role`, e.g. "scale".
    pub fn band_role(&self, band: u16, role: &str) -> Option<&str> {
        self.metadata
            .iter()
            .find(|item| item.sample == Some(u32::from(band)) && item.role.as_deref() == Some(role))
            .map(|item| item.value.as_str())
    }
}

impl Header {
    /// The pixels of the blocks `x` by `y` of `level`, cropped at the level's edges, if the band,
    /// level and blocks exist and a read of them stays within `limits`; its decode holds
    /// `samples` samples per pixel.
    pub(crate) fn area(
        &self,
        location: &str,
        band: u16,
        level: usize,
        // a pair, as a function of eight arguments is too many for clippy
        (x, y): (&Range<u64>, &Range<u64>),
        samples: u64,
        limits: HeaderLimits,
    ) -> Result<Area> {
        let invalid = |message: String| InvalidSnafu {
            location: location.to_string(),
            message,
        };
        ensure!(band < self.bands.get(), invalid(format!("no band {band}")));
        let Some(info) = self.levels.get(level) else {
            return invalid(format!("no level {level}")).fail();
        };
        let BlockGrid { columns, rows } = info.blocks();
        ensure!(
            x.start < x.end && y.start < y.end && x.end <= columns && y.end <= rows,
            invalid(format!("no blocks {x:?} by {y:?} in level {level}"))
        );
        let tiles = (x.end - x.start) * (y.end - y.start);
        ensure!(
            tiles <= limits.max_tiles_per_read,
            LimitExceededSnafu {
                what: format!("a read of {tiles} tiles of {location}"),
            }
        );
        let (block_width, block_height) = (info.block.width.get(), info.block.height.get());
        let x0 = x.start * block_width;
        let y0 = y.start * block_height;
        let width = (x.end * block_width).min(info.width) - x0;
        let height = (y.end * block_height).min(info.height) - y0;
        let decoded = width
            .saturating_mul(height)
            .saturating_mul(self.data_type.size().get() as u64)
            .saturating_mul(samples);
        ensure!(
            decoded <= limits.max_decoded_bytes_per_read,
            LimitExceededSnafu {
                what: format!("a read of {decoded} decoded bytes of {location}"),
            }
        );
        Ok(Area {
            x0,
            y0,
            width,
            height,
            block_width,
            block_height,
        })
    }
}
