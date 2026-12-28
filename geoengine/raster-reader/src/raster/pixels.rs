//! Decoded pixels in the crate's own types, so its API does not depend on a decoder crate's.

use super::BlockPosition;
use crate::to_usize;
use std::num::NonZeroUsize;

/// The type of a raster's samples.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DataType {
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
}

impl DataType {
    /// Bytes per sample.
    pub fn size(self) -> NonZeroUsize {
        match self {
            Self::U8 | Self::I8 => NonZeroUsize::MIN,
            Self::U16 | Self::I16 => const { NonZeroUsize::new(2).expect("2 is not 0") },
            Self::U32 | Self::I32 | Self::F32 => {
                const { NonZeroUsize::new(4).expect("4 is not 0") }
            }
            Self::U64 | Self::I64 | Self::F64 => {
                const { NonZeroUsize::new(8).expect("8 is not 0") }
            }
        }
    }

    /// Whether `value` lies between the smallest and the largest value of the type; for float
    /// types also what is not a finite number. The type need not hold the value exactly: 1.5 is in
    /// the range of `U8`. GDAL masks by no nodata value outside the range
    /// (`GDALNoDataMaskBand::IsNoDataInRange`).
    pub fn is_in_value_range(self, value: f64) -> bool {
        let (min, max) = match self {
            Self::U8 => (f64::from(u8::MIN), f64::from(u8::MAX)),
            Self::U16 => (f64::from(u16::MIN), f64::from(u16::MAX)),
            Self::U32 => (f64::from(u32::MIN), f64::from(u32::MAX)),
            Self::U64 => (u64::MIN as f64, u64::MAX as f64),
            Self::I8 => (f64::from(i8::MIN), f64::from(i8::MAX)),
            Self::I16 => (f64::from(i16::MIN), f64::from(i16::MAX)),
            Self::I32 => (f64::from(i32::MIN), f64::from(i32::MAX)),
            Self::I64 => (i64::MIN as f64, i64::MAX as f64),
            Self::F32 => (f64::from(f32::MIN), f64::from(f32::MAX)),
            Self::F64 => (f64::MIN, f64::MAX),
        };
        let float = matches!(self, Self::F32 | Self::F64);
        (min..=max).contains(&value) || (float && !value.is_finite())
    }
}

/// Samples of one type, row by row.
#[derive(Clone, Debug, PartialEq)]
pub enum Pixels {
    U8(Vec<u8>),
    U16(Vec<u16>),
    U32(Vec<u32>),
    U64(Vec<u64>),
    I8(Vec<i8>),
    I16(Vec<i16>),
    I32(Vec<i32>),
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
}

/// What is the same for every sample type, written once: `$variant` names the type in
/// [`Pixels`] and [`DataType`], `$type` is its Rust type.
macro_rules! for_sample_types {
    ($($variant:ident: $type:ty),*) => {
        impl Pixels {
            /// `len` samples of `value`, converted as `as` does.
            pub(crate) fn filled(data_type: DataType, len: usize, value: f64) -> Self {
                match data_type {
                    $(DataType::$variant => Self::$variant(vec![value as $type; len]),)*
                }
            }

            /// `values` converted as `as` does.
            pub(crate) fn cast(data_type: DataType, values: impl Iterator<Item = i64>) -> Self {
                match data_type {
                    $(DataType::$variant => Self::$variant(values.map(|v| v as $type).collect()),)*
                }
            }

            /// The type of the samples.
            pub fn data_type(&self) -> DataType {
                match self {
                    $(Self::$variant(_) => DataType::$variant,)*
                }
            }

            /// The number of samples.
            pub fn len(&self) -> usize {
                match self {
                    $(Self::$variant(values) => values.len(),)*
                }
            }

            /// Copies the part of `block`, the decoded block at `at` (in blocks) of the area's
            /// level with `width` samples per row, that lies in `area` into these pixels, the
            /// area's; false if the sample types differ.
            pub(crate) fn copy_block(
                &mut self,
                block: &Self,
                width: usize,
                at: BlockPosition,
                area: &Area,
            ) -> bool {
                match (self, block) {
                    $((Self::$variant(out), Self::$variant(block)) => {
                        copy_rows(out, block, width, at, area);
                        true
                    })*
                    _ => false,
                }
            }
        }
    };
}
for_sample_types!(
    U8: u8, U16: u16, U32: u32, U64: u64, I8: i8, I16: i16, I32: i32, I64: i64, F32: f32, F64: f64
);

impl Pixels {
    /// Whether it has no sample.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The pixels of a rectangle of whole blocks of one level, cropped at the level's edges.
#[derive(Clone, Debug, PartialEq)]
pub struct Block {
    /// pixels per row
    pub width: usize,
    /// rows
    pub height: usize,
    /// `width * height` samples, row by row
    pub pixels: Pixels,
    /// one entry per sample, `true` where it is valid; `None` if the file has no mask
    pub mask: Option<Vec<bool>>,
    /// whether the file stores any of the read's blocks or their mask; `false` for an area of a
    /// sparse file that was never written, which GDAL reports as empty
    pub stored: bool,
}

/// A decoded block of one band at its position.
pub(crate) struct DecodedBlock {
    pub at: BlockPosition,
    pub pixels: Pixels,
}

/// The rectangle of a read in a level's pixels, and the level's block size.
pub(crate) struct Area {
    pub x0: u64,
    pub y0: u64,
    pub width: u64,
    pub height: u64,
    pub block_width: u64,
    pub block_height: u64,
}

/// Marks the pixels of `area` whose sample in `block`, a decoded mask or alpha block at `at` of
/// `width` samples per row, is not 0 as valid. A block of another type than 8 or 16 bits leaves
/// them invalid.
pub(crate) fn copy_mask(
    valid: &mut [bool],
    block: &Pixels,
    width: usize,
    at: BlockPosition,
    area: &Area,
) {
    let opaque: Vec<bool> = match block {
        Pixels::U8(samples) => samples.iter().map(|&s| s != 0).collect(),
        Pixels::U16(samples) => samples.iter().map(|&s| s != 0).collect(),
        _ => return,
    };
    copy_rows(valid, &opaque, width, at, area);
}

/// Copies the rows of `block` (`width` samples per row) that lie in the area.
fn copy_rows<T: Copy>(out: &mut [T], block: &[T], width: usize, at: BlockPosition, area: &Area) {
    let (left, top) = (at.column * area.block_width, at.row * area.block_height);
    let columns = to_usize(area.block_width.min(area.x0 + area.width - left));
    for row in 0..area.block_height.min(area.y0 + area.height - top) {
        let from = to_usize(row) * width;
        let to = to_usize((top + row - area.y0) * area.width + left - area.x0);
        if let (Some(source), Some(target)) = (
            block.get(from..from + columns),
            out.get_mut(to..to + columns),
        ) {
            target.copy_from_slice(source);
        }
    }
}
