//! Byte ranges of files in object stores: where a file is, the stores, and the byte source that
//! caches, shares and limits the downloads.

mod download;
mod host;
mod location;
mod source;
mod stores;

pub use host::RateLimited;
pub use location::{Location, StoreOptions};
pub use source::{
    ByteSource, ByteSourceConfig, Fetch, OpenFile, PacePer, RangeRead, RangesRead, ReadBudget,
    ReadStats,
};
pub use stores::Retries;
