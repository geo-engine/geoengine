//! The entry point: one per server, holding the byte source and the headers of open files.

use crate::bytes::Location;
use crate::bytes::{ByteSource, ByteSourceConfig, Fetch, ReadStats};
use crate::cog::Cog;
use crate::decode::DecodePool;
use crate::error::Result;
use crate::jpeg2000::{DecodedTile, Jp2, TileDecoder};
use crate::raster::{Block, Header, HeaderLimits};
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
    /// bytes of headers kept in memory, per format
    pub header_cache_bytes: u64,
    /// The threads that decode blocks at the same time, over all reads; 0 is one per core. A
    /// JPEG 2000 decode counts with the threads its decoder uses.
    pub decode_threads: usize,
    /// Bytes of decoded JPEG 2000 tiles of files with several bands that are kept, so that the
    /// reads of a tile's bands decode it once; 0 keeps none.
    pub jp2_decoded_tiles_bytes: u64,
    /// Bytes of decoded blocks of COGs with several bands that are kept, so that the reads of the
    /// bands decode a block of all bands, or their mask, once; 0 keeps none.
    pub cog_decoded_blocks_bytes: u64,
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
            jp2_decoded_tiles_bytes: 64 * 1024 * 1024,
            cog_decoded_blocks_bytes: 64 * 1024 * 1024,
        }
    }
}

/// Reads blocks of remote rasters: [`RasterFile::open`] a file in its format, then
/// [`RasterFile::read_blocks`] of it. One per server; share it through the query context.
///
/// What all formats share is here once: the byte source (one cache, one connection limit per
/// host, one download budget) and the decode threads. Each format adds its open files and, for
/// JPEG 2000, its decode state: the tile decoder and the decoded tiles of files of several bands.
pub struct RasterStore {
    pub(crate) source: Arc<ByteSource>,
    pub(crate) decode: DecodePool,
    pub(crate) limits: HeaderLimits,
    pub(crate) cogs: OpenFiles<Cog>,
    pub(crate) jp2s: OpenFiles<Jp2>,
    /// decodes JPEG 2000 tiles; without one, JPEG 2000 is unsupported
    pub(crate) jp2_decoder: Option<Arc<dyn TileDecoder>>,
    /// Decoded tiles of JPEG 2000 files with several bands, so that the reads of a tile's bands
    /// decode it once. It bridges the bands of one view; the raster cache keeps finished tiles.
    pub(crate) jp2_tiles: Option<moka::future::Cache<DecodedTileKey, Arc<DecodedTile>>>,
    /// Decoded blocks of COGs with several bands, as `jp2_tiles`: blocks that hold all bands,
    /// and masks.
    pub(crate) cog_blocks: Option<DecodedBlocks>,
}

pub(crate) type DecodedBlocks = moka::future::Cache<DecodedBlockKey, Arc<async_tiff::TypedArray>>;

/// A block of a level of a COG, or of the level's mask, in the file of one version that holds it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecodedBlockKey {
    pub location: Location,
    pub version: String,
    pub level: usize,
    pub mask: bool,
    pub block: (u64, u64),
}

/// A tile of a file in one version, decoded without `reduce` resolutions.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecodedTileKey {
    pub location: Location,
    pub version: String,
    pub tile: u32,
    pub reduce: u8,
}

impl RasterStore {
    /// A store without anything cached and without a JPEG 2000 decoder.
    pub fn new(config: RasterStoreConfig) -> Self {
        Self {
            source: Arc::new(ByteSource::new(config.bytes)),
            decode: DecodePool::new(config.decode_threads),
            limits: config.limits,
            cogs: OpenFiles::new(config.header_cache_bytes, config.cog, Cog::header_bytes),
            jp2s: OpenFiles::new(config.header_cache_bytes, config.jp2, Jp2::header_bytes),
            jp2_decoder: None,
            jp2_tiles: decoded_cache(config.jp2_decoded_tiles_bytes, |tile: &Arc<DecodedTile>| {
                tile.bytes()
            }),
            cog_blocks: decoded_cache(config.cog_decoded_blocks_bytes, |block| {
                crate::cog::array_bytes(block)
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
        if let Some(tiles) = &self.jp2_tiles {
            tiles.invalidate_all();
        }
        if let Some(blocks) = &self.cog_blocks {
            blocks.invalidate_all();
        }
    }

    /// The store, decoding JPEG 2000 tiles with `decoder`.
    #[must_use]
    pub fn with_jp2_decoder(mut self, decoder: Arc<dyn TileDecoder>) -> Self {
        self.jp2_decoder = Some(decoder);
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

/// A cache of at most `bytes` of what the reads of a file's bands share of a decode, each entry
/// of `bytes_of` bytes; none for 0 `bytes`.
fn decoded_cache<K, V>(bytes: u64, bytes_of: fn(&V) -> usize) -> Option<moka::future::Cache<K, V>>
where
    K: std::hash::Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    (bytes > 0).then(|| {
        moka::future::Cache::builder()
            // weighed in KiB, as weights are `u32`
            .max_capacity(bytes / 1024)
            // rounded up, so that an entry of less than 1 KiB still counts
            .weigher(move |_, value| {
                u32::try_from(bytes_of(value).div_ceil(1024)).unwrap_or(u32::MAX)
            })
            // the bands of a view are read within moments of each other
            .time_to_idle(std::time::Duration::from_secs(10))
            .build()
    })
}
