//! The entry point: one per server, holding the byte source and the headers of open files.

use crate::bytes::Location;
use crate::bytes::{ByteSource, ByteSourceConfig, Fetch, ReadStats};
use crate::cog::Cog;
use crate::decode::DecodePool;
use crate::error::Result;
use crate::jpeg2000::{DecodedTile, J2kNative, Jp2, TileDecoder};
use crate::raster::{Block, Header, HeaderLimits};
use std::ops::Range;
use std::sync::Arc;

/// How a raster store reads.
#[derive(Clone, Copy, Debug)]
pub struct RasterStoreConfig {
    /// how bytes are fetched and cached
    pub bytes: ByteSourceConfig,
    /// What COG reads fetch. The header of a COG is at its start; a miss reads ahead, because
    /// requests cost more than bytes.
    pub cog: Fetch,
    /// What JPEG 2000 reads fetch. The main header is at the start; misses read ahead, as a
    /// tile's bytes are known only after its tile-part header.
    pub jp2: Fetch,
    /// limits on what a file's header may ask for
    pub limits: HeaderLimits,
    /// bytes of headers kept in memory, per format
    pub header_cache_bytes: u64,
    /// The decodes in flight at once, over all reads, which bounds the memory they hold; 0 is one
    /// per core. Each decode runs in the rayon pool its read passes, and uses its threads.
    pub decode_threads: usize,
    /// Bytes of decoded blocks kept for the reads that share them: the bands of a block of all
    /// bands, a COG's mask, and the reads of a JPEG 2000 tile; 0 keeps none.
    pub decoded_bytes: u64,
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
            header_cache_bytes: 64 * 1024 * 1024,
            decode_threads: 0,
            decoded_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Reads blocks of remote rasters: [`RasterFile::open`] a file in its format, then
/// [`RasterFile::read_blocks`] of it. One per server; share it through the query context.
///
/// What all formats share is here once: the byte source (one cache, one connection limit per
/// host, one download budget), the limit of decodes and the decoded blocks that reads share. Each
/// format adds its open files and, for JPEG 2000, the tile decoder.
pub struct RasterStore {
    pub(crate) source: Arc<ByteSource>,
    pub(crate) decode: DecodePool,
    pub(crate) limits: HeaderLimits,
    pub(crate) cogs: OpenFiles<Cog>,
    pub(crate) jp2s: OpenFiles<Jp2>,
    /// Decodes JPEG 2000 tiles: always [`J2kNative`] in the server. A trait object only so that
    /// tests can put a fake in its place, which refuses or blocks chosen tiles, panics, or
    /// counts and records its calls. A COG needs no such seam: a few bytes changed in a file
    /// break a block, while no file has a tile that this reader refuses and GDAL still reads.
    pub(crate) jp2_decoder: Arc<dyn TileDecoder>,
    /// Decoded blocks that several reads need, so that they decode them once. It bridges the
    /// reads of one view; the raster cache keeps finished tiles.
    pub(crate) decoded: Option<moka::future::Cache<DecodedKey, Arc<DecodedTile>>>,
}

/// A block of a level, or of the level's mask, in the file of one version that holds it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecodedKey {
    pub location: Location,
    pub version: String,
    pub level: usize,
    pub mask: bool,
    pub block: (u64, u64),
}

impl RasterStore {
    /// A store without anything cached, decoding JPEG 2000 tiles with [`J2kNative`].
    pub fn new(config: RasterStoreConfig) -> Self {
        Self {
            source: Arc::new(ByteSource::new(config.bytes)),
            decode: DecodePool::new(config.decode_threads),
            limits: config.limits,
            cogs: OpenFiles::new(config.header_cache_bytes, config.cog, Cog::header_bytes),
            jp2s: OpenFiles::new(config.header_cache_bytes, config.jp2, Jp2::header_bytes),
            jp2_decoder: Arc::new(J2kNative),
            decoded: (config.decoded_bytes > 0).then(|| {
                moka::future::Cache::builder()
                    // weighed in KiB, as weights are `u32`
                    .max_capacity(config.decoded_bytes / 1024)
                    // rounded up, so that an entry of less than 1 KiB still counts
                    .weigher(|_, tile: &Arc<DecodedTile>| {
                        u32::try_from(tile.bytes().div_ceil(1024)).unwrap_or(u32::MAX)
                    })
                    // the reads of a view come within moments of each other
                    .time_to_idle(std::time::Duration::from_secs(10))
                    .build()
            }),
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
        self.cogs.headers.invalidate_all();
        self.jp2s.headers.invalidate_all();
        if let Some(decoded) = &self.decoded {
            decoded.invalidate_all();
        }
    }

    /// `decode` of the block of `key`, once for the reads that need it at the same time and kept
    /// for those that follow; without a cache, only `decode`.
    pub(crate) async fn decode_shared(
        &self,
        key: DecodedKey,
        decode: impl Future<Output = Result<Arc<DecodedTile>>>,
    ) -> Result<Arc<DecodedTile>> {
        match &self.decoded {
            Some(decoded) => decoded
                .try_get_with(key, decode)
                .await
                .map_err(|error| (*error).clone()),
            None => decode.await,
        }
    }

    /// The store, decoding JPEG 2000 tiles with `decoder`, e.g. a fake of a test.
    #[must_use]
    pub fn with_jp2_decoder(mut self, decoder: Arc<dyn TileDecoder>) -> Self {
        self.jp2_decoder = decoder;
        self
    }
}

/// The open files of one format: their headers by location and version, so a changed file is
/// parsed anew, and what opening one fetches.
pub(crate) struct OpenFiles<F> {
    headers: moka::future::Cache<(Location, String), Arc<F>>,
    /// what opening a file of the format fetches
    pub(crate) fetch: Fetch,
}

impl<F: Send + Sync + 'static> OpenFiles<F> {
    /// Keeps headers of `bytes` in all, each as large as `header_bytes` says.
    fn new(bytes: u64, fetch: Fetch, header_bytes: fn(&F) -> u64) -> Self {
        let headers = moka::future::Cache::builder()
            // weighed in KiB, as weights are `u32`
            .max_capacity(bytes / 1024)
            .weigher(move |_, file: &Arc<F>| {
                u32::try_from(header_bytes(file).div_ceil(1024)).unwrap_or(u32::MAX)
            })
            // see the chunk cache of the byte source
            .eviction_policy(moka::policy::EvictionPolicy::lru())
            .build();
        Self { headers, fetch }
    }

    /// The file at `location` in `version`, its header from the cache or parsed by `parse` once
    /// for concurrent callers.
    pub(crate) async fn header(
        &self,
        location: &Location,
        version: String,
        parse: impl Future<Output = Result<F>>,
    ) -> Result<Arc<F>> {
        self.headers
            .try_get_with((location.clone(), version), async {
                parse.await.map(Arc::new)
            })
            .await
            .map_err(|e| (*e).clone())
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
    fn header(&self) -> &Header;

    /// The blocks `x` by `y` (in blocks) of `band` (from 0) of `level`, decoded in `pool`, and
    /// what reading them cost. A read downloads only the blocks of its band.
    ///
    /// # Errors
    /// Fails if the band or the blocks are outside the file, exceed a limit, or cannot be read or
    /// decoded. [`crate::Error::Changed`] means the file changed: open it again.
    fn read_blocks(
        &self,
        store: &RasterStore,
        pool: &Arc<rayon::ThreadPool>,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> impl Future<Output = Result<(Block, ReadStats)>> + Send;
}
