//! Decoding of single JPEG 2000 tiles. The reader cuts a tile out of a file (the main header and
//! the tile's tile-parts, up to the resolutions it needs) and hands the bytes to a
//! [`TileDecoder`].
//!
//! What it reads: the progressions and layers of the index module's doc, and one component or
//! several of the same precision without subsampling, each a band; an alpha band, also of 1 bit,
//! is a band and the mask of the others, as in GDAL. As GDAL, it lists the levels whose tiles
//! halve evenly. A tile may be one tile-part or several; the reader's module says how it finds
//! them and when a file is left to GDAL.

mod geojp2;
pub(crate) mod gml;
pub(crate) mod index;
mod j2k_native;
mod reader;

pub use j2k_native::J2kNative;
pub use reader::Jp2;

use crate::error::Result;
use crate::{DataType, Pixels};

/// Decodes one tile of a JPEG 2000 codestream. [`J2kNative`] is the only decoder; the trait is
/// there for the fakes of the tests, see `RasterStore::jp2_decoder`.
pub trait TileDecoder: Send + Sync {
    /// Decodes every component of tile `tile` of `codestream` without its `reduce` finest
    /// resolutions, i.e. at 1 / 2^`reduce` of its size, where it covers `rect` (`x`, `y`, width
    /// and height in the image). `location` names the file in errors.
    /// All components at once, as a multiple component transform needs them all.
    ///
    /// Fails with `Unsupported` for samples the reader does not handle, and `Invalid` if the
    /// decoder rejects the bytes.
    fn decode(
        &self,
        location: &str,
        codestream: &[u8],
        tile: u32,
        rect: (u32, u32, u32, u32),
        reduce: u32,
    ) -> Result<DecodedTile>;
}

/// The type of samples of `bits` bits, which the header and the decoders agree on.
pub(crate) fn data_type(bits: u32, signed: bool) -> Option<DataType> {
    Some(match (bits, signed) {
        (1..=8, false) => DataType::U8,
        (1..=8, true) => DataType::I8,
        (9..=16, false) => DataType::U16,
        (9..=16, true) => DataType::I16,
        (17..=31, false) => DataType::U32,
        (17..=32, true) => DataType::I32,
        _ => return None,
    })
}

/// The samples of a decoded tile, row by row, per component.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedTile {
    /// pixels per row
    pub width: usize,
    /// rows
    pub height: usize,
    /// `width * height` samples of each component, a band each
    pub bands: Vec<Pixels>,
}

impl DecodedTile {
    /// The bytes of its samples.
    pub fn bytes(&self) -> usize {
        self.bands
            .iter()
            .map(|band| band.len() * band.data_type().size())
            .sum()
    }
}
