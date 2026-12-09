//! Decoding of single JPEG 2000 tiles. The reader cuts a tile out of a file (the main header and
//! the tile's tile-parts, up to the resolutions it needs) and hands the bytes to a
//! [`TileDecoder`].
//!
//! What it reads: one quality layer, progression LRCP or RLCP, tiles that halve evenly at every
//! level, and one component or several of the same precision without subsampling, each a band. A tile may be one tile-part or several; the reader's module says how
//! it finds them and when a file is left to GDAL.

pub(crate) mod index;
mod openjpeg;
mod reader;

pub use openjpeg::OpenJpeg;
pub use reader::Jp2;

use crate::Pixels;
use crate::error::Result;

/// Decodes one tile of a JPEG 2000 codestream. A trait, so that decoding can move into another
/// process without changing the reader.
pub trait TileDecoder: Send + Sync {
    /// Decodes component `band` (from 0) of tile `tile` of `codestream` without its `reduce`
    /// finest resolutions, i.e. at 1 / 2^`reduce` of its size. `location` names the file in
    /// errors.
    ///
    /// Fails with `Unsupported` for samples the reader does not handle, and `Invalid` if the
    /// decoder rejects the bytes or the codestream has no such component.
    fn decode(
        &self,
        location: &str,
        codestream: &[u8],
        tile: u32,
        reduce: u32,
        band: u16,
    ) -> Result<DecodedTile>;

    /// The threads one decode uses, which the store counts against its decode threads.
    fn threads(&self) -> u32 {
        1
    }
}

/// The samples of a decoded tile, row by row.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedTile {
    /// pixels per row
    pub width: usize,
    /// rows
    pub height: usize,
    /// `width * height` samples
    pub pixels: Pixels,
}
