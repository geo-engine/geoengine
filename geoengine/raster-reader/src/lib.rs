//! Reads the blocks of remote raster files without GDAL.
//!
//! A read is planned first (which byte ranges hold the requested blocks, no I/O), then fetched (all
//! missing ranges at once, shared with concurrent reads, under a connection limit per provider), then
//! decoded on a thread pool. The crate depends on no other Geo Engine crate; `geoengine-operators`
//! adapts it to the raster source.

mod cog;
mod decode;
mod error;
mod header;
mod jpeg2000;
mod location;
mod openjpeg;
mod pixels;
mod source;
mod store;
pub mod util;

pub use cog::Cog;
pub use error::{Error, Result};
pub use header::{Header, HeaderLimits, Level, MetadataItem};
pub use jpeg2000::{DecodedTile, Jp2, TileDecoder};
pub use location::{Location, Retries, StoreOptions};
pub use openjpeg::OpenJpeg;
pub use pixels::{Block, DataType, Pixels};
pub use source::{ByteSource, ByteSourceConfig, Fetch, OpenFile, ReadStats};
pub use store::{RasterStore, RasterStoreConfig};
