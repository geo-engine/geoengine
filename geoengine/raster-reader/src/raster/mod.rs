//! What a read returns, whatever the format: a raster's header and its decoded pixels.

mod header;
mod pixels;

pub use header::{Header, HeaderLimits, Level, MetadataItem};
pub use pixels::{Block, DataType, Pixels};
