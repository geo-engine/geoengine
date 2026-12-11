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
