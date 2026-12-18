//! What a reader of a raster needs to know about it, whatever its format.

use super::pixels::{Area, DataType};
use crate::error::{InvalidSnafu, LimitExceededSnafu, Result};
use snafu::ensure;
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
    /// pixels per row of a block
    pub block_width: u64,
    /// rows of a block
    pub block_height: u64,
}

impl Level {
    /// Blocks per row and per column.
    pub fn blocks(&self) -> (u64, u64) {
        (
            self.width.div_ceil(self.block_width),
            self.height.div_ceil(self.block_height),
        )
    }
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
    /// the bands of the raster; a COG of several stores each in blocks of its own
    pub bands: u16,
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
        (band, level): (u16, usize),
        (x, y): (&Range<u64>, &Range<u64>),
        samples: u64,
        limits: HeaderLimits,
    ) -> Result<Area> {
        let invalid = |message: String| InvalidSnafu {
            location: location.to_string(),
            message,
        };
        ensure!(band < self.bands, invalid(format!("no band {band}")));
        let Some(info) = self.levels.get(level) else {
            return invalid(format!("no level {level}")).fail();
        };
        let (columns, rows) = info.blocks();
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
        let x0 = x.start * info.block_width;
        let y0 = y.start * info.block_height;
        let width = (x.end * info.block_width).min(info.width) - x0;
        let height = (y.end * info.block_height).min(info.height) - y0;
        let decoded = width
            .saturating_mul(height)
            .saturating_mul(self.data_type.size() as u64)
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
            block_width: info.block_width,
            block_height: info.block_height,
        })
    }
}
