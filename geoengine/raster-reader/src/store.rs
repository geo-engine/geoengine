//! The entry point: one per server, holding the byte source and the headers of open files.

use crate::bytes::Location;
use crate::bytes::{ByteSource, ByteSourceConfig, Fetch, ReadStats};
use crate::cog::Cog;
use crate::decode::DecodePool;
use crate::error::{Result, UnsupportedSnafu};
use crate::jpeg2000::{Jp2, TileDecoder};
use crate::raster::Block;
use crate::raster::HeaderLimits;
use std::ops::Range;
use std::sync::Arc;

/// How a raster store reads.
#[derive(Clone, Copy, Debug)]
pub struct RasterStoreConfig {
    /// how bytes are fetched and cached
    pub bytes: ByteSourceConfig,
    /// What COG reads fetch. The header of a COG is at its start; a miss reads ahead 1 MiB by
    /// default, because requests cost more than bytes.
    pub cog: Fetch,
    /// What JPEG 2000 reads fetch. The main header is at the start; misses read ahead, as a
    /// tile's bytes are known only after its tile-part header.
    pub jp2: Fetch,
    /// limits on what a file's header may ask for
    pub limits: HeaderLimits,
    /// headers kept in memory
    pub header_cache_entries: u64,
    /// The threads that decode blocks at the same time, over all reads; 0 is one per core. A
    /// JPEG 2000 decode counts with the threads its decoder uses.
    pub decode_threads: usize,
}

/// Values for tests; a server sets every field from its settings.
#[cfg(test)]
impl Default for RasterStoreConfig {
    fn default() -> Self {
        Self {
            bytes: ByteSourceConfig::default(),
            cog: Fetch {
                open_bytes: 64 * 1024,
                miss_bytes: 1024 * 1024,
            },
            jp2: Fetch {
                open_bytes: 64 * 1024,
                miss_bytes: 1024 * 1024,
            },
            limits: HeaderLimits::default(),
            header_cache_entries: 4096,
            decode_threads: 0,
        }
    }
}

/// Reads blocks of remote rasters: [`RasterFile::open`] a file in its format, then
/// [`RasterFile::read_blocks`] of it. One per server; share it through the query context.
pub struct RasterStore {
    source: Arc<ByteSource>,
    /// headers by location and version, so a changed file is parsed anew
    headers: moka::future::Cache<(Location, String), Arc<Cog>>,
    jp2_headers: moka::future::Cache<(Location, String), Arc<Jp2>>,
    cog: Fetch,
    jp2: Fetch,
    limits: HeaderLimits,
    /// decodes JPEG 2000 tiles; without one, JPEG 2000 is unsupported
    decoder: Option<Arc<dyn TileDecoder>>,
    decode: DecodePool,
}

impl RasterStore {
    /// A store without anything cached and without a JPEG 2000 decoder.
    pub fn new(config: RasterStoreConfig) -> Self {
        Self {
            source: Arc::new(ByteSource::new(config.bytes)),
            headers: moka::future::Cache::builder()
                .max_capacity(config.header_cache_entries)
                // see the chunk cache of the byte source
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
            jp2_headers: moka::future::Cache::builder()
                .max_capacity(config.header_cache_entries)
                // see the chunk cache of the byte source
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
            cog: config.cog,
            jp2: config.jp2,
            limits: config.limits,
            decoder: None,
            decode: DecodePool::new(config.decode_threads),
        }
    }

    /// The rate limits of the host of `location` from now on, see [`ByteSource::rate_limits`].
    pub fn rate_limits(
        &self,
        location: &Location,
    ) -> tokio::sync::watch::Receiver<Option<crate::RateLimited>> {
        self.source.rate_limits(location)
    }

    /// Forgets everything cached: downloaded bytes, file versions and headers.
    pub fn clear(&self) {
        self.source.clear();
        self.headers.invalidate_all();
        self.jp2_headers.invalidate_all();
    }

    /// The store, decoding JPEG 2000 tiles with `decoder`.
    #[must_use]
    pub fn with_tile_decoder(mut self, decoder: Arc<dyn TileDecoder>) -> Self {
        self.decoder = Some(decoder);
        self
    }

    /// The COG at `location`, its header from the cache or read once for concurrent callers.
    ///
    /// # Errors
    /// Fails if the file is missing or denied, is not a valid TIFF, or uses a feature the reader
    /// does not support ([`crate::Error::Unsupported`]: read it with GDAL instead).
    pub(crate) async fn open_cog(&self, location: &Location) -> Result<Arc<Cog>> {
        let file = self.source.open(location, self.cog).await?;
        let key = (location.clone(), file.version().to_string());
        let (source, limits) = (self.source.clone(), self.limits);
        self.headers
            .try_get_with(key, async move {
                Cog::open(source, file, limits).await.map(Arc::new)
            })
            .await
            .map_err(|e| (*e).clone())
    }

    /// The JPEG 2000 file at `location`, its header from the cache or read once for concurrent
    /// callers. The positions of its tiles are kept with the header as reads find them.
    ///
    /// # Errors
    /// As [`Self::open_cog`]; [`crate::Error::Unsupported`] also without a tile decoder.
    pub(crate) async fn open_jp2(&self, location: &Location) -> Result<Arc<Jp2>> {
        if self.decoder.is_none() {
            return UnsupportedSnafu {
                what: format!("JPEG 2000 without a tile decoder ({location})"),
            }
            .fail();
        }
        let file = self.source.open(location, self.jp2).await?;
        let key = (location.clone(), file.version().to_string());
        let (source, limits) = (self.source.clone(), self.limits);
        self.jp2_headers
            .try_get_with(key, async move {
                Jp2::open(&source, file, limits).await.map(Arc::new)
            })
            .await
            .map_err(|e| (*e).clone())
    }

    /// The tiles `x` by `y` of `level` of `jp2`, decoded, and what reading them cost.
    ///
    /// # Errors
    /// As [`Self::read_blocks`].
    pub(crate) async fn read_jp2_blocks(
        &self,
        jp2: &Jp2,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<(Block, ReadStats)> {
        let Some(decoder) = &self.decoder else {
            return UnsupportedSnafu {
                what: format!(
                    "JPEG 2000 without a tile decoder ({})",
                    jp2.file().location()
                ),
            }
            .fail();
        };
        jp2.read_blocks(
            &self.source,
            decoder,
            &self.decode,
            level,
            (x, y),
            self.limits,
        )
        .await
    }

    /// The blocks `x` by `y` (in blocks) of `band` (from 0) of `level` of `cog`, decoded, and what
    /// reading them cost. A read downloads only the blocks of its band.
    ///
    /// # Errors
    /// Fails if the band or the blocks are outside the file, exceed a limit, or cannot be read or
    /// decoded. [`crate::Error::Changed`] means the file changed: open it again.
    pub(crate) async fn read_blocks(
        &self,
        cog: &Cog,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<(Block, ReadStats)> {
        cog.read_blocks(
            self.source.clone(),
            &self.decode,
            band,
            level,
            x,
            y,
            self.limits,
        )
        .await
    }
}

/// A raster file in a format the store reads. A reader of several formats is generic over this
/// and picks the format once per file.
pub trait RasterFile: Send + Sync + Sized + 'static {
    /// The file at `location`, its header from the store's cache or read once for concurrent
    /// callers.
    ///
    /// # Errors
    /// Fails if the file is missing or denied, is not valid, or uses a feature the reader does
    /// not support ([`crate::Error::Unsupported`]: read it with GDAL instead).
    fn open(
        store: &RasterStore,
        location: &Location,
    ) -> impl Future<Output = Result<Arc<Self>>> + Send;

    /// The raster's header.
    fn header(&self) -> &crate::Header;

    /// The blocks `x` by `y` (in blocks) of `band` (from 0) of `level`, decoded, and what reading
    /// them cost. A read downloads only the blocks of its band.
    ///
    /// # Errors
    /// Fails if the band or the blocks are outside the file, exceed a limit, or cannot be read or
    /// decoded. [`crate::Error::Changed`] means the file changed: open it again.
    fn read_blocks(
        &self,
        store: &RasterStore,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> impl Future<Output = Result<(Block, ReadStats)>> + Send;
}

impl RasterFile for Cog {
    fn open(
        store: &RasterStore,
        location: &Location,
    ) -> impl Future<Output = Result<Arc<Self>>> + Send {
        store.open_cog(location)
    }

    fn header(&self) -> &crate::Header {
        self.header()
    }

    fn read_blocks(
        &self,
        store: &RasterStore,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> impl Future<Output = Result<(Block, ReadStats)>> + Send {
        store.read_blocks(self, band, level, x, y)
    }
}

impl RasterFile for Jp2 {
    fn open(
        store: &RasterStore,
        location: &Location,
    ) -> impl Future<Output = Result<Arc<Self>>> + Send {
        store.open_jp2(location)
    }

    fn header(&self) -> &crate::Header {
        self.header()
    }

    /// The files it reads have one band.
    async fn read_blocks(
        &self,
        store: &RasterStore,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<(Block, ReadStats)> {
        if band != 0 {
            return crate::error::InvalidSnafu {
                location: self.file().location().to_string(),
                message: format!("no band {band}"),
            }
            .fail();
        }
        store.read_jp2_blocks(self, level, x, y).await
    }
}
