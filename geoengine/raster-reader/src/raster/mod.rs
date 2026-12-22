//! What a read returns, whatever the format: a raster's header and its decoded pixels.

mod header;
mod pixels;

pub use header::{BlockGrid, BlockPosition, BlockShape, Header, HeaderLimits, Level, MetadataItem};
pub(crate) use pixels::{Area, DecodedBlock, copy_mask};
pub use pixels::{Block, DataType, Pixels};
