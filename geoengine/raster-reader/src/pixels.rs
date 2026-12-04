//! Decoded pixels in the crate's own types, so its API does not depend on a decoder crate's.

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
    pub fn size(self) -> usize {
        match self {
            Self::U8 | Self::I8 => 1,
            Self::U16 | Self::I16 => 2,
            Self::U32 | Self::I32 | Self::F32 => 4,
            Self::U64 | Self::I64 | Self::F64 => 8,
        }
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

impl Pixels {
    /// `len` samples of `value`, converted as `as` does.
    pub(crate) fn filled(data_type: DataType, len: usize, value: f64) -> Self {
        match data_type {
            DataType::U8 => Self::U8(vec![value as u8; len]),
            DataType::U16 => Self::U16(vec![value as u16; len]),
            DataType::U32 => Self::U32(vec![value as u32; len]),
            DataType::U64 => Self::U64(vec![value as u64; len]),
            DataType::I8 => Self::I8(vec![value as i8; len]),
            DataType::I16 => Self::I16(vec![value as i16; len]),
            DataType::I32 => Self::I32(vec![value as i32; len]),
            DataType::I64 => Self::I64(vec![value as i64; len]),
            DataType::F32 => Self::F32(vec![value as f32; len]),
            DataType::F64 => Self::F64(vec![value; len]),
        }
    }

    /// The type of the samples.
    pub fn data_type(&self) -> DataType {
        match self {
            Self::U8(_) => DataType::U8,
            Self::U16(_) => DataType::U16,
            Self::U32(_) => DataType::U32,
            Self::U64(_) => DataType::U64,
            Self::I8(_) => DataType::I8,
            Self::I16(_) => DataType::I16,
            Self::I32(_) => DataType::I32,
            Self::I64(_) => DataType::I64,
            Self::F32(_) => DataType::F32,
            Self::F64(_) => DataType::F64,
        }
    }

    /// The number of samples.
    pub fn len(&self) -> usize {
        match self {
            Self::U8(v) => v.len(),
            Self::U16(v) => v.len(),
            Self::U32(v) => v.len(),
            Self::U64(v) => v.len(),
            Self::I8(v) => v.len(),
            Self::I16(v) => v.len(),
            Self::I32(v) => v.len(),
            Self::I64(v) => v.len(),
            Self::F32(v) => v.len(),
            Self::F64(v) => v.len(),
        }
    }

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
