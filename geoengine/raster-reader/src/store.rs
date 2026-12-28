//! The entry point: one per server, holding the byte source and the headers of open files.

use crate::bytes::Location;
use crate::bytes::{ByteSource, ByteSourceConfig, Fetch, ReadStats};
use crate::decode::DecodeLimit;
use crate::error::Result;
use crate::jpeg2000::{DecodedTile, Jp2};
use crate::raster::{Block, BlockPosition, Header, HeaderLimits};
use crate::tiff::Tiff;
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

/// How a raster store reads.
#[derive(Clone, Copy, Debug)]
pub struct RasterStoreConfig {
    /// how bytes are fetched and cached
    pub bytes: ByteSourceConfig,
    /// What TIFF reads fetch. The header of a COG is at its start; a miss reads ahead, because
    /// requests cost more than bytes.
    pub tiff: Fetch,
    /// What JPEG 2000 reads fetch. The main header is at the start; misses read ahead, as a
    /// tile's bytes are known only after its tile-part header.
    pub jp2: Fetch,
    /// limits on what a file's header may ask for
    pub limits: HeaderLimits,
    /// bytes of headers kept in memory, per format
    pub header_cache_bytes: u64,
    /// The decodes in flight at once, over all reads, which bounds the memory they hold; `None` is
    /// one per core. Each decode runs in the rayon pool its read passes, and uses its threads.
    pub max_decodes: Option<NonZeroUsize>,
    /// The seconds a decode may take after it got its turn; a decode over it fails the read.
    pub max_decode_seconds: NonZeroU64,
    /// Bytes of decoded blocks kept for the reads that share them: the bands of a block of all
    /// bands, a TIFF's mask, and the reads of a JPEG 2000 tile; `None` keeps none.
    pub decoded_bytes: Option<NonZeroU64>,
    /// whether JPEG 2000 files of the 9/7 wavelet are read, whose pixels may differ from GDAL's by
    /// 1; else they are `Unsupported`
    pub wavelet_9_7: bool,
}

/// Values for tests; a server sets every field from its settings.
#[cfg(test)]
impl Default for RasterStoreConfig {
    fn default() -> Self {
        Self {
            bytes: ByteSourceConfig::default(),
            tiff: Fetch {
                open_bytes: std::num::NonZeroU64::new(64 * 1024).unwrap(),
                miss_bytes: 1024 * 1024,
            },
            jp2: Fetch {
                open_bytes: std::num::NonZeroU64::new(64 * 1024).unwrap(),
                miss_bytes: 1024 * 1024,
            },
            limits: HeaderLimits::default(),
            header_cache_bytes: 64 * 1024 * 1024,
            max_decodes: None,
            max_decode_seconds: NonZeroU64::new(30).unwrap(),
            decoded_bytes: NonZeroU64::new(64 * 1024 * 1024),
            wavelet_9_7: false,
        }
    }
}

/// Reads blocks of remote rasters: [`RasterFile::open`] a file in its format, then
/// [`RasterFile::read_blocks`] of it. One per server; share it through the query context.
///
/// What all formats share is here once: the byte source (one cache, one connection limit per
/// host, one download budget), the limit of decodes and the decoded blocks that reads share. Each
/// format adds its open files.
pub struct RasterStore {
    pub(crate) source: Arc<ByteSource>,
    pub(crate) decode_limit: DecodeLimit,
    pub(crate) limits: HeaderLimits,
    pub(crate) tiffs: OpenFiles<Tiff>,
    pub(crate) jp2s: OpenFiles<Jp2>,
    /// see [`RasterStoreConfig::wavelet_9_7`]
    pub(crate) wavelet_9_7: bool,
    /// Decoded blocks that several reads need, so that they decode them once. It bridges the
    /// reads of one view; the raster cache keeps finished tiles.
    pub(crate) decoded: Option<moka::future::Cache<DecodedKey, Arc<DecodedTile>>>,
}

/// A block of a level, or of the level's mask, in the file of one version that holds it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DecodedKey {
    pub location: Location,
    /// the tag of the file's content: its `ETag`, or its size and modification time
    pub version_tag: String,
    pub level: usize,
    pub plane: Plane,
    pub block: BlockPosition,
}

/// What of a level a decoded block is of: its data, or its mask.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Plane {
    Data,
    Mask,
}

impl RasterStore {
    /// A store without anything cached.
    pub fn new(config: RasterStoreConfig) -> Self {
        Self {
            source: Arc::new(ByteSource::new(config.bytes)),
            decode_limit: DecodeLimit::new(
                config.max_decodes,
                Duration::from_secs(config.max_decode_seconds.get()),
            ),
            limits: config.limits,
            tiffs: OpenFiles::new(config.header_cache_bytes, config.tiff, Tiff::header_bytes),
            jp2s: OpenFiles::new(config.header_cache_bytes, config.jp2, Jp2::header_bytes),
            wavelet_9_7: config.wavelet_9_7,
            decoded: config.decoded_bytes.map(|bytes| {
                moka::future::Cache::builder()
                    // weighed in KiB, as weights are `u32`
                    .max_capacity(bytes.get() / 1024)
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
        self.tiffs.headers.invalidate_all();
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

    /// The file at `location` with `version_tag` (its `ETag`, or its size and modification time),
    /// its header from the cache or parsed by `parse` once for concurrent callers.
    pub(crate) async fn header(
        &self,
        location: &Location,
        version_tag: String,
        parse: impl Future<Output = Result<F>>,
    ) -> Result<Arc<F>> {
        self.headers
            .try_get_with((location.clone(), version_tag), async {
                parse.await.map(Arc::new)
            })
            .await
            .map_err(|e| (*e).clone())
    }
}

/// The pixels of a read and what reading them cost.
#[derive(Clone, Debug, PartialEq)]
pub struct BlockRead {
    pub block: Block,
    pub stats: ReadStats,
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
    ) -> impl Future<Output = Result<BlockRead>> + Send;
}
