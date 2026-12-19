//! Reads the blocks of remote raster files without GDAL.
//!
//! A read is planned first (which byte ranges hold the requested blocks, no I/O), then fetched (all
//! missing ranges at once, shared with concurrent reads, under a connection limit per provider), then
//! decoded on a thread pool. Of Geo Engine's crates it depends only on `crs-constants`;
//! `geoengine-operators` adapts it to the raster source.
//!
//! The modules follow these layers:
//! - `bytes`: where a file is, the stores, and the byte source that caches, shares and limits
//!   the downloads;
//! - `cog` and `jpeg2000`: one format each, from its header and index to its decoded blocks;
//! - `raster`: the header and pixels a read returns, whatever the format;
//! - `store`: the entry point, [`RasterStore`], and [`RasterFile`], through which a file of any
//!   format is opened and read.

mod bytes;
mod cog;
mod decode;
mod error;
#[cfg(test)]
mod gdal_corpus;
mod jpeg2000;
mod raster;
#[cfg(test)]
#[cfg(feature = "openjpeg")]
mod sentinel2;
mod store;
#[cfg(test)]
mod test_data;
#[cfg(any(test, feature = "test-server"))]
pub mod test_server;

pub use bytes::{
    ByteSourceConfig, Fetch, Location, PacePer, RateLimited, ReadStats, Retries, StoreOptions,
};
pub use cog::Cog;
pub use error::{Error, Result};
#[cfg(feature = "openjpeg")]
pub use jpeg2000::OpenJpeg;
pub use jpeg2000::{Coding, DecodedTile, J2kNative, Jp2, TileDecoder, Wavelet};
pub use raster::{Block, DataType, Header, HeaderLimits, Level, MetadataItem, Pixels};
pub use store::{RasterFile, RasterStore, RasterStoreConfig};

/// `n` as an index; a value beyond the address space saturates, and the access it is used for
/// then fails its bounds check.
pub fn to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}
