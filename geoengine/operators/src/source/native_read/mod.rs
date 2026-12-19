//! Block reads of rasters without GDAL, through `geoengine-raster-reader`.
//!
//! [`NativeRasterReader`] is one of the two sources of block reads, next to the GDAL workers; it
//! knows nothing of them and uses none of their types. It reads remote files, and
//! local ones if the settings say so, whose extension is listed in the settings, with options it
//! understands. It builds grids and properties by the rules the workers follow, so the result
//! does not depend on who read a file; tests compare the two. A file it cannot read (a feature
//! the reader does not support, another sample type than the read's) it declines with
//! [`LevelReadError::Declined`]; who routes the reads decides what reads it instead. A refusal
//! that depends on the file (unsupported, invalid, changing) also turns the file down for a
//! while, for every dataset on it; one that depends on the dataset (its band, sample type or
//! alpha mask) does not.
//!
//! A read is in three layers, so that little code is compiled per format and per pixel type, and
//! none per pair of them. The format is picked once per file, by its extension, where a header or
//! a window is read and where a dataset is checked. What opens a file and reads its blocks is
//! generic over the format only ([`RasterFile`]). Only what builds the grid is generic over the
//! pixel type.
//!
//! The file is named by its dataset's loading information ([`GdalDatasetParameters`]), which is
//! the dataset's definition and not a GDAL type despite its name.
//!
//! This module is the reader and its reads. `routing` decides which files it reads and which it
//! leaves to GDAL; `conversion` turns what it read into the header, grid and properties that
//! block reads take.

mod conversion;
mod routing;

use conversion::*;
pub use routing::USE_TILE_AS_BLOCK;
use routing::*;

use crate::source::gdal_worker_process::{
    FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
};
use crate::source::grid_and_properties::GridAndProperties;
use crate::source::level_source::{
    DeniedSnafu, LevelRead, LevelReadError, NotFoundSnafu, RasterInfo,
};
use crate::source::read_status::{
    ObservedThrottle, ReadId, ReadStatusListener, ReportedThrottles, ThrottleEvent,
};
use crate::util::retry::{Backoff, RetryDecision, retry_async};
use gdal::raster::GdalType;
use geoengine_datatypes::raster::{
    GridBoundingBox2D, GridBounds, GridSize, Pixel, RasterDataType, RasterProperties,
};
use geoengine_datatypes::util::test::TestDefault;
#[cfg(feature = "openjpeg")]
pub use geoengine_raster_reader::OpenJpeg;
use geoengine_raster_reader::{
    Block, Cog, Error as ReaderError, Header, J2kNative, Jp2, Location, RasterFile, RasterStore,
    RateLimited, ReadStats, to_usize,
};
pub use geoengine_raster_reader::{
    ByteSourceConfig, Fetch, HeaderLimits, PacePer, RasterStoreConfig, Retries,
};
use num::FromPrimitive;
use serde::Deserialize;
use std::num::{NonZeroU16, NonZeroUsize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::Instrument;
use tracing::field::Empty;

/// A format the native reader reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NativeFormat {
    /// Tiled `GeoTIFF`s, cloud-optimized or not: files with the extension `tif` or `tiff`. Their
    /// images (IFDs) may lie anywhere in the file; one beyond the bytes of the first fetch costs
    /// more requests. Strips and the other features it does not read (some compressions, `YCbCr`,
    /// `SubIFDs`, …) are refused, and the GDAL workers read those files.
    Tif,
    /// JPEG 2000 of the codestreams the module doc of the reader's `jpeg2000::index` lists:
    /// files with the extension `jp2`, and codestreams with `j2k` or `j2c`
    Jp2,
}

impl NativeFormat {
    /// The format that the extension of a file's name stands for.
    fn of_extension(extension: &str) -> Option<Self> {
        match extension.to_ascii_lowercase().as_str() {
            "tif" | "tiff" => Some(Self::Tif),
            "jp2" | "j2k" | "j2c" => Some(Self::Jp2),
            _ => None,
        }
    }
}

/// How the native reader reads; from the server's settings.
#[derive(Clone, Debug)]
pub struct NativeReaderConfig {
    /// the formats it reads; empty: none
    pub formats: Vec<NativeFormat>,
    /// how the store fetches, caches, limits and decodes
    pub store: RasterStoreConfig,
    /// files the reader turned down that it remembers
    pub remembered_files: u64,
    /// how JPEG 2000 tiles are decoded, and whose
    pub jp2_decoding: Jp2Decoding,
    /// how long a file the reader cannot read is read with GDAL before it is tried again
    pub fallback_ttl: Duration,
    /// Whether it also reads local files (plain absolute paths). Block reads send it local files
    /// only if they read them through blocks (`block_reads = "on"`).
    pub local_files: bool,
    /// The pauses and time limit of retrying a read that failed for a while, as the GDAL workers
    /// retry (`WorkerRetryConfig::backoff`), as often as the read's dataset says.
    pub retry: Backoff,
}

/// The decoding of JPEG 2000 tiles in the server.
#[derive(Clone, Debug)]
pub struct Jp2Decoding {
    /// the decoder of the tiles
    pub decoder: Jp2Decoder,
    /// threads of one tile decode with `OpenJPEG`
    pub threads: NonZeroU16,
    /// The hosts whose JPEG 2000 files `OpenJPEG` decodes in the server, as `host` or `host:port`
    /// (`s3://bucket` for S3 without an endpoint); `*` is every remote host, `local` the local files. A
    /// crash of the C decoder on a crafted file would end the server, so files of other hosts are
    /// left to the GDAL workers. `j2k-native` needs no trust.
    pub trusted_hosts: Vec<String>,
}

/// Which decoder decodes JPEG 2000 tiles in the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Jp2Decoder {
    /// the system's `OpenJPEG`, C code, only for files of trusted hosts
    #[serde(rename = "openjpeg")]
    OpenJpeg,
    /// `j2k-native`, Rust without unsafe code, for files of every host; it refuses the 9/7
    /// wavelet, whose files GDAL reads
    J2kNative,
}

/// Reads rasters for block reads without the GDAL workers: remote ones, and local ones if the
/// settings say so. One per server.
pub struct NativeRasterReader {
    store: RasterStore,
    formats: Vec<NativeFormat>,
    /// lower-case hosts whose JPEG 2000 files it decodes, see [`NativeReaderConfig`]; every host
    /// with `None`, for a decoder that needs no trust
    jp2_trusted_hosts: Option<Vec<String>>,
    /// the workers' GDAL config options that it follows after a dataset's own, as GDAL does
    worker_options: Vec<(String, String)>,
    /// files it turned down, which it does not try again for a while
    turned_down: moka::future::Cache<Location, ()>,
    /// whether it reads local files
    local_files: bool,
    /// see [`NativeReaderConfig::retry`]
    retry: Backoff,
}

/// Lets structs that hold the reader, such as the STAC provider, derive `Debug`: it prints the
/// formats, not the caches.
impl std::fmt::Debug for NativeRasterReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeRasterReader")
            .field("formats", &self.formats)
            .finish_non_exhaustive()
    }
}

impl NativeRasterReader {
    /// The names of those of the server's GDAL settings with which GDAL may reach or read files
    /// otherwise than this reader: of the workers' GDAL config options those it does not follow,
    /// of the `environment`, which it never reads, those GDAL reads as config options; harmless
    /// ones aside. The standard proxy variables (`https_proxy`, ...) have no such name: the HTTP
    /// client follows them as GDAL does.
    pub fn ignored_server_settings<'a>(
        settings: impl IntoIterator<Item = (&'a String, &'a String)>,
        environment: bool,
    ) -> Vec<&'a str> {
        let read_by_gdal = |key: &str| {
            let key = key.to_ascii_uppercase();
            ["AWS_", "GDAL_", "CPL_", "VSI", "GTIFF_"]
                .iter()
                .any(|prefix| key.starts_with(prefix))
        };
        settings
            .into_iter()
            .filter(|(key, value)| {
                let ignored = if environment {
                    read_by_gdal(key)
                } else {
                    !followed(key)
                };
                ignored && !harmless(key, value)
            })
            .map(|(key, _)| key.as_str())
            .collect()
    }

    /// A reader that follows the GDAL config options of a file's dataset, and with
    /// [`Self::with_worker_options`] the workers'; it reads no environment (except the HTTP
    /// client's proxy variables). With `OpenJPEG`,
    /// it reads no JPEG 2000 if the system's `OpenJPEG` is of a version whose structs it does not
    /// know. Built without the feature `openjpeg`, it decodes with `j2k-native` instead.
    pub fn new(config: &NativeReaderConfig) -> Self {
        let decoder: Arc<dyn geoengine_raster_reader::TileDecoder> = match config
            .jp2_decoding
            .decoder
        {
            #[cfg(feature = "openjpeg")]
            Jp2Decoder::OpenJpeg => Arc::new(OpenJpeg::with_threads(config.jp2_decoding.threads)),
            #[cfg(not(feature = "openjpeg"))]
            Jp2Decoder::OpenJpeg => {
                tracing::warn!(
                    "raster.native_reader.jp2.decoder = \"openjpeg\", but the server is built without the feature `openjpeg`: JPEG 2000 tiles decode with j2k-native"
                );
                Arc::new(J2kNative)
            }
            Jp2Decoder::J2kNative => Arc::new(J2kNative),
        };
        #[cfg_attr(not(feature = "openjpeg"), expect(unused_mut))]
        let mut reader = Self::with_jp2_decoder(config, decoder);
        #[cfg(feature = "openjpeg")]
        if config.jp2_decoding.decoder == Jp2Decoder::OpenJpeg
            && reader.formats.contains(&NativeFormat::Jp2)
        {
            match OpenJpeg::checked_version() {
                Ok(version) => tracing::info!(version, "JPEG 2000 tiles decode with OpenJPEG"),
                Err(error) => {
                    tracing::error!(%error, "the native raster reader reads no JPEG 2000");
                    reader.formats.retain(|format| *format != NativeFormat::Jp2);
                }
            }
        }
        reader
    }

    /// [`Self::new`] with `decoder` for JPEG 2000 tiles; tests pass one that makes tiles fail.
    pub(crate) fn with_jp2_decoder(
        config: &NativeReaderConfig,
        decoder: Arc<dyn geoengine_raster_reader::TileDecoder>,
    ) -> Self {
        let store = RasterStore::new(config.store).with_jp2_decoder(decoder);
        Self {
            store,
            formats: config.formats.clone(),
            jp2_trusted_hosts: (cfg!(feature = "openjpeg")
                && config.jp2_decoding.decoder == Jp2Decoder::OpenJpeg)
                .then(|| {
                    config
                        .jp2_decoding
                        .trusted_hosts
                        .iter()
                        .map(|host| host.to_ascii_lowercase())
                        .collect()
                }),
            turned_down: moka::future::Cache::builder()
                .time_to_live(config.fallback_ttl)
                .max_capacity(config.remembered_files)
                // moka's default keeps a new entry out of a full cache
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
            local_files: config.local_files,
            retry: config.retry,
            worker_options: Vec::new(),
        }
    }

    /// It follows the workers' GDAL config `options` that a dataset does not state.
    #[must_use]
    pub fn with_worker_options<'a>(
        mut self,
        options: impl IntoIterator<Item = (&'a String, &'a String)>,
    ) -> Self {
        self.worker_options = options
            .into_iter()
            .filter(|(key, _)| followed(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        self
    }

    /// Forgets everything it cached and the files it turned down, as clearing the caches of the
    /// GDAL workers does for them.
    pub fn clear(&self) {
        self.store.clear();
        self.turned_down.invalidate_all();
    }

    /// Runs `read`, a read of the file at `target`, and reports the rate limits of the file's
    /// host meanwhile to `listener`, as the GDAL workers report those of their reads. The host's
    /// requests pause after a rate limit, whichever read it hit, so every read of the host takes
    /// longer then, also one that starts during the pause.
    pub async fn reporting_rate_limits<T>(
        &self,
        target: &Target,
        listener: &dyn ReadStatusListener,
        read: impl Future<Output = T>,
    ) -> T {
        let mut rate_limits = self.store.rate_limits(&target.location);
        let id = ReadId::next();
        // ends the reported read when this read is done or dropped
        let mut reported = ReportedThrottles::new(listener);
        let mut report = |limit: RateLimited| {
            let event = ThrottleEvent {
                http_status: limit.http_status,
                retry_in: limit.retry_in,
            };
            let at = limit.at;
            reported.report(id, ObservedThrottle { event, at });
        };
        // a pause that is still on when the read starts: `changed` sees only the next rate limit
        if let Some(limit) = *rate_limits.borrow_and_update()
            && limit.at + limit.retry_in > Instant::now()
        {
            report(limit);
        }
        tokio::pin!(read);
        loop {
            tokio::select! {
                result = &mut read => return result,
                Ok(()) = rate_limits.changed() => {
                    if let Some(limit) = *rate_limits.borrow_and_update() {
                        report(limit);
                    }
                }
            }
        }
    }

    /// The file of `params` as this reader reads it, if it does: a remote file (or a local one, if
    /// it reads those) with a listed extension and options it understands, which it has not
    /// turned down lately. Who routes the reads asks once per read and passes the answer on.
    ///
    /// # Errors
    /// Why it does not read the file, for who has no other source to read it with.
    pub fn target(&self, params: &GdalDatasetParameters) -> Result<Target, &'static str> {
        match self.target_or_reason(params) {
            Ok((location, _)) if self.turned_down.contains_key(&location) => {
                Err("a file it turned down in an earlier read")
            }
            Ok((location, format)) => Ok(Target { location, format }),
            Err(reason) => {
                // how often and why files are read without it
                tracing::debug!(
                    target: "native_raster_read",
                    dataset = %params.file_path.display(),
                    reason,
                    "left to GDAL"
                );
                Err(reason)
            }
        }
    }

    /// Whether it turned the file at `target` down since `target` was taken, e.g. in a read of
    /// another dataset on the file: a header it read before is not to be read with then.
    pub fn has_turned_down(&self, target: &Target) -> bool {
        self.turned_down.contains_key(&target.location)
    }

    /// The header of the file at `target`; `None` if the file is missing and its dataset counts
    /// that as no data.
    ///
    /// Each read is a span, like the reads of the GDAL workers (`gdal_pool_read`), so it shows
    /// with its time in the trace of the query that asked for it. A level read records what it
    /// cost on its span; the requests and decodes it caused are spans of the reader below it.
    ///
    /// # Errors
    /// [`LevelReadError::Declined`] for a file the reader does not read after all.
    pub async fn raster_info(
        &self,
        target: &Target,
        params: &GdalDatasetParameters,
    ) -> Result<Option<RasterInfo>, LevelReadError> {
        let span = tracing::info_span!(
            "native_raster_read_header",
            dataset = %params.file_path.display(),
            attempts = Empty,
        );
        async {
            let location = target.location.clone();
            without_sidecars(params, target).await?;
            self.retrying(params, || {
                let location = location.clone();
                async move {
                    match target.format {
                        NativeFormat::Tif => self.header_in::<Cog>(params, location).await,
                        NativeFormat::Jp2 => self.header_in::<Jp2>(params, location).await,
                    }
                }
            })
            .await
        }
        .instrument(span)
        .await
    }

    /// The pixels `window` of the level `factor` times coarser than the full resolution, at
    /// native size and without resampling. `window` is in the level's pixels, in stored row order.
    ///
    /// # Errors
    /// [`LevelReadError::Declined`] for a file the reader finds it does not read after all (a
    /// late refusal): the header is read again by the workers, who read the file then.
    pub async fn read_level<T: Pixel + GdalType + FromPrimitive>(
        &self,
        target: &Target,
        params: &GdalDatasetParameters,
        factor: NonZeroUsize,
        window: GridBoundingBox2D,
    ) -> Result<LevelRead<T>, LevelReadError> {
        let span = tracing::info_span!(
            "native_raster_read",
            dataset = %params.file_path.display(),
            band = params.rasterband_channel,
            level = Empty,
            blocks = Empty,
            requests = Empty,
            bytes = Empty,
            joined_requests = Empty,
            joined_bytes = Empty,
            cached_chunks = Empty,
            shared_chunks = Empty,
            attempts = Empty,
        );
        async {
            // the files next to it were checked when the header was read
            let read = self.retrying(params, || {
                let location = target.location.clone();
                let request = ReadRequest {
                    factor,
                    window,
                    data_type: T::TYPE,
                };
                async move {
                    match target.format {
                        NativeFormat::Tif => self.read_in::<Cog>(params, location, request).await,
                        NativeFormat::Jp2 => self.read_in::<Jp2>(params, location, request).await,
                    }
                }
            });
            let Some(mut read) = read.await? else {
                return Ok(None);
            };
            let Some(data) = crop_pixels::<T>(&mut read.block.pixels, &read.crop, read.block.width)
            else {
                return Err(LevelReadError::failed(
                    params,
                    "pixels of another type than the read's",
                ));
            };
            Ok(Some(GridAndProperties {
                grid: grid(window, params, &read, data)?,
                properties: read.properties,
            }))
        }
        .instrument(span)
        .await
    }
}

/// A file the native reader reads: where it is, and its format. From
/// [`NativeRasterReader::target`].
#[derive(Clone, Debug)]
pub struct Target {
    location: Location,
    format: NativeFormat,
}

impl NativeRasterReader {
    /// Runs `attempt`, a read of the file of `params`, again after a temporary failure (see
    /// [`is_temporary`]) within the dataset's retries, with the workers' pauses and time limit.
    /// Each attempt is a read of its own: what an earlier one fetched comes from the cache. Records
    /// the attempts on the current span.
    async fn retrying<T, Fut>(
        &self,
        params: &GdalDatasetParameters,
        mut attempt: impl FnMut() -> Fut,
    ) -> Result<T, LevelReadError>
    where
        Fut: Future<Output = Result<T, LevelReadError>>,
    {
        let limits = self.retry.with_retries(params.max_retries().unwrap_or(0));
        let mut attempts = 0_usize;
        let result = retry_async(
            &limits,
            || {
                attempts += 1;
                attempt()
            },
            |error| !is_temporary(error),
            |error, decision| {
                let dataset = params.file_path.display();
                let max_attempts = limits.max_retries.saturating_add(1);
                match decision {
                    RetryDecision::RetryAfter { attempt, delay } => tracing::warn!(
                        target: "native_raster_read",
                        %dataset, attempt, max_attempts, ?delay, %error,
                        "native read failed, retrying"
                    ),
                    // a first attempt that is not retried is the caller's error to report
                    RetryDecision::GiveUp { attempt: 1, .. } => {}
                    RetryDecision::GiveUp { attempt, reason } => tracing::warn!(
                        target: "native_raster_read",
                        %dataset, attempt, max_attempts, ?reason, %error,
                        "native read failed, giving up"
                    ),
                }
            },
        )
        .await;
        tracing::Span::current().record("attempts", attempts);
        result
    }

    async fn header_in<F: RasterFile>(
        &self,
        params: &GdalDatasetParameters,
        location: Location,
    ) -> Result<Option<RasterInfo>, LevelReadError> {
        // a file replaced while it is opened is opened once more
        for _ in 0..2 {
            match F::open(&self.store, &location).await {
                Ok(file) => {
                    alpha_mask_allowed(file.header(), params)?;
                    band_of(file.header(), params)?;
                    let mut info = raster_info(file.header());
                    let honoured = file.header().geo_transform_of_negative_scale_y;
                    let honours = self
                        .option(params, HONOUR_NEGATIVE_SCALE_Y)
                        .is_some_and(cpl_test_bool);
                    if let Some(honoured) = honoured.filter(|_| honours) {
                        info.geo_transform = GdalDatasetGeoTransform::try_from(honoured).ok();
                    }
                    return Ok(Some(info));
                }
                Err(ReaderError::Changed { .. }) => {}
                Err(error) => {
                    return self
                        .missing_or_error(error, params, &location)
                        .await
                        .map(|()| None);
                }
            }
        }
        Err(self.kept_changing(location, params).await)
    }

    async fn read_in<F: RasterFile>(
        &self,
        params: &GdalDatasetParameters,
        location: Location,
        request: ReadRequest,
    ) -> Result<Option<WindowRead>, LevelReadError> {
        // a file replaced since it was opened is opened once more
        for _ in 0..2 {
            let started = Instant::now();
            let file = match F::open(&self.store, &location).await {
                Ok(file) => file,
                Err(ReaderError::Changed { .. }) => continue,
                Err(error) => {
                    return self
                        .missing_or_error(error, params, &location)
                        .await
                        .map(|()| None);
                }
            };
            // the file may have been replaced since its header was read
            alpha_mask_allowed(file.header(), params)?;
            let plan = plan(file.header(), params, &request)?;
            let (columns, rows) = (plan.columns.clone(), plan.rows.clone());
            let read = file.read_blocks(&self.store, plan.band, plan.level, columns, rows);
            let (block, stats) = match read.await {
                Ok(read) => read,
                Err(ReaderError::Changed { .. }) => continue,
                Err(error) => {
                    return self
                        .missing_or_error(error, params, &location)
                        .await
                        .map(|()| None);
                }
            };
            report(&location, &plan, &stats, started);
            let header = file.header();
            return Ok(Some(WindowRead {
                crop: plan.crop,
                block,
                nodata: header.nodata,
                has_mask: header.has_mask,
                properties: properties(header, plan.band, params),
            }));
        }
        Err(self.kept_changing(location, params).await)
    }

    /// A file that changed twice while it was read, e.g. on a server whose nodes answer with
    /// different versions: left to another source.
    async fn kept_changing(
        &self,
        location: Location,
        params: &GdalDatasetParameters,
    ) -> LevelReadError {
        let reason = "it kept changing while it was read";
        self.turn_down(location, &reason).await;
        LevelReadError::declined(params, reason)
    }

    /// Leaves `location` to GDAL until it is forgotten, and says why, once per file: of reads
    /// that turn it down at the same time, only the one that remembers it logs. Says whether this
    /// call did.
    async fn turn_down(&self, location: Location, reason: &(dyn std::fmt::Display + Sync)) -> bool {
        let fresh = self
            .turned_down
            .entry_by_ref(&location)
            .or_insert(())
            .await
            .is_fresh();
        if fresh {
            tracing::info!(
                target: "native_raster_read",
                file = %location,
                %reason,
                "left to GDAL for a while"
            );
        }
        fresh
    }
}

/// What a read asks for, whatever its pixel type.
struct ReadRequest {
    factor: NonZeroUsize,
    window: GridBoundingBox2D,
    /// the read's pixel type, which the file's must be
    data_type: RasterDataType,
}

/// The blocks that hold a window of a level, and where the window lies in them.
struct ReadPlan {
    /// from 0
    band: u16,
    level: usize,
    columns: std::ops::Range<u64>,
    rows: std::ops::Range<u64>,
    /// the window in the read blocks
    crop: Crop,
}

/// The blocks of the file with `header` that a read needs.
fn plan(
    header: &Header,
    params: &GdalDatasetParameters,
    request: &ReadRequest,
) -> Result<ReadPlan, LevelReadError> {
    let band = band_of(header, params)?;
    if data_type(header.data_type) != request.data_type {
        return Err(LevelReadError::declined(
            params,
            "its sample type is not the dataset's, which needs a conversion",
        ));
    }
    // the native reader read the header that planned the read, which lists only its levels
    let Some(level) = raster_info(header).level_of_factor(request.factor) else {
        return Err(LevelReadError::failed(
            params,
            format!("no level {} in its own header", request.factor),
        ));
    };
    let level_info = header.levels[level];
    let [y0, x0]: [u64; 2] = request
        .window
        .min_index()
        .0
        .map(|index| u64::try_from(index).unwrap_or(0));
    let (width, height) = (
        request.window.axis_size_x() as u64,
        request.window.axis_size_y() as u64,
    );
    if width == 0 || height == 0 {
        return Err(LevelReadError::failed(params, "an empty read"));
    }
    let columns = x0 / level_info.block_width..(x0 + width - 1) / level_info.block_width + 1;
    let rows = y0 / level_info.block_height..(y0 + height - 1) / level_info.block_height + 1;
    Ok(ReadPlan {
        band,
        level,
        crop: Crop {
            x: to_usize(x0 - columns.start * level_info.block_width),
            y: to_usize(y0 - rows.start * level_info.block_height),
            width: to_usize(width),
            height: to_usize(height),
        },
        columns,
        rows,
    })
}

/// What a read cost: on its span, and a line for the log.
fn report(location: &Location, plan: &ReadPlan, stats: &ReadStats, started: Instant) {
    let level = plan.level;
    let blocks = (plan.columns.end - plan.columns.start) * (plan.rows.end - plan.rows.start);
    tracing::Span::current()
        .record("level", level)
        .record("blocks", blocks)
        .record("requests", stats.requests)
        .record("bytes", stats.bytes)
        .record("joined_requests", stats.joined_requests)
        .record("joined_bytes", stats.joined_bytes)
        .record("cached_chunks", stats.cached_chunks)
        .record("shared_chunks", stats.shared_chunks);
    // the log prints the span's fields with the line
    tracing::debug!(
        target: "native_raster_read",
        file = %location,
        ms = started.elapsed().as_secs_f64() * 1000.,
        "native read"
    );
}

/// The blocks of a read and what the grid and tile of its window need of the file, whatever the
/// file's format and the read's pixel type.
struct WindowRead {
    block: Block,
    crop: Crop,
    /// the file's nodata value
    nodata: Option<f64>,
    /// whether the file has a mask
    has_mask: bool,
    properties: RasterProperties,
}

impl NativeRasterReader {
    /// `Ok` for a missing file whose dataset counts that as no data; else the reader's error as
    /// block reads report it. A file the reader cannot read is turned down, and remembered.
    async fn missing_or_error(
        &self,
        error: ReaderError,
        params: &GdalDatasetParameters,
        location: &Location,
    ) -> Result<(), LevelReadError> {
        let file = params.file_path.display().to_string();
        match error {
            ReaderError::NotFound { .. }
                if params.file_not_found_handling == FileNotFoundHandling::NoData =>
            {
                Ok(())
            }
            ReaderError::NotFound { .. } => NotFoundSnafu { file }.fail(),
            ReaderError::Denied { .. } => DeniedSnafu { file }.fail(),
            // what the reader cannot read, another source may
            ReaderError::Unsupported { .. }
            | ReaderError::Invalid { .. }
            | ReaderError::Tiff { .. }
            | ReaderError::InvalidLocation { .. } => {
                self.turn_down(location.clone(), &error).await;
                Err(LevelReadError::declined(params, error))
            }
            // a limit of one read (`max_read_mb`, `max_decoded_mb_per_read`,
            // `max_tiles_per_read`), not of the file
            ReaderError::Changed { .. }
            | ReaderError::LimitExceeded { .. }
            | ReaderError::Store { .. }
            | ReaderError::Transient { .. } => Err(LevelReadError::failed(params, error)),
        }
    }
}

/// Whether a failed read may pass if it is read again: a failure of the store after its own
/// retries, or a download that broke off. Not a rate limit, which the requests waited out already,
/// nor a read over a limit, a missing file, a denied access or a file the reader refuses.
fn is_temporary(error: &LevelReadError) -> bool {
    let LevelReadError::Failed { source, .. } = error else {
        return false;
    };
    match source.downcast_ref::<ReaderError>() {
        Some(error @ ReaderError::Store { .. }) => error.rate_limit_status().is_none(),
        Some(ReaderError::Transient { .. }) => true,
        _ => false,
    }
}

/// The band of `params` in the file, from 0. A band the file does not have is left to GDAL,
/// which tells of it as it does for its other reads.
fn band_of(header: &Header, params: &GdalDatasetParameters) -> Result<u16, LevelReadError> {
    params
        .rasterband_channel
        .checked_sub(1)
        .and_then(|band| u16::try_from(band).ok())
        .filter(|&band| band < header.bands)
        .ok_or_else(|| LevelReadError::declined(params, "a band the file does not have"))
}

/// A mask from an alpha band only where the dataset allows it; else the workers read the file
/// and refuse it as they do.
fn alpha_mask_allowed(
    header: &Header,
    params: &GdalDatasetParameters,
) -> Result<(), LevelReadError> {
    if header.mask_is_alpha && !params.allow_alphaband_as_mask {
        return Err(LevelReadError::declined(
            params,
            "an alpha band as mask, which the dataset does not allow",
        ));
    }
    Ok(())
}

impl TestDefault for NativeReaderConfig {
    /// Small sizes and short pauses, every format on and every host trusted.
    fn test_default() -> Self {
        const MIB: u64 = 1024 * 1024;
        Self {
            formats: vec![NativeFormat::Tif, NativeFormat::Jp2],
            store: RasterStoreConfig {
                bytes: ByteSourceConfig {
                    chunk_size: 64 * 1024,
                    merge_gap: 64 * 1024,
                    max_request_size: 16 * MIB,
                    cache_size: 100 * MIB,
                    connections_per_host: NonZeroUsize::new(8).expect("not zero"),
                    pace_per: PacePer::Credentials,
                    max_bytes_in_flight: 256 * MIB,
                    max_bytes_per_read: 256 * MIB,
                    version_check: Duration::from_secs(60),
                    idle_host: Duration::from_secs(3600),
                    retries: Retries {
                        max: 3,
                        timeout: Duration::from_secs(30),
                        rate_limit_timeout: Duration::from_secs(10),
                        rate_limit_pause: Duration::from_millis(50),
                    },
                },
                cog: Fetch {
                    open_bytes: 64 * 1024,
                    miss_bytes: 64 * 1024,
                },
                jp2: Fetch {
                    open_bytes: 64 * 1024,
                    miss_bytes: 64 * 1024,
                },
                limits: HeaderLimits {
                    max_block_pixels: 4096 * 4096,
                    max_decoded_bytes_per_read: 512 * MIB,
                    max_tiles_per_read: 2048,
                    max_header_values: 1024 * 1024,
                },
                header_cache_bytes: 64 << 20,
                decode_threads: 0,
                decoded_bytes: 128 << 20,
            },
            jp2_decoding: Jp2Decoding {
                decoder: Jp2Decoder::OpenJpeg,
                threads: NonZeroU16::new(2).expect("not zero"),
                trusted_hosts: vec!["*".to_string()],
            },
            fallback_ttl: Duration::from_secs(60),
            remembered_files: 4096,
            local_files: false,
            // the workers' backoff, in milliseconds instead of seconds
            retry: Backoff {
                initial_delay: Duration::from_millis(10),
                factor: 2.,
                max_delay: Some(Duration::from_millis(80)),
                max_duration: Some(Duration::from_secs(2)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::new_raster_cache::NewRasterCacheEnum;
    use crate::cache::new_raster_cache::SupportedRasterDataType;
    use crate::source::gdal_read::{BlockIo, TilePlan, assemble_tile};
    use crate::source::gdal_worker_process::{
        GdalMetadataMapping, GdalPoolDispatcher, GdalProcessPool, GdalProcessPoolAccess,
        GdalReaderMode, OverviewReaderState, ReaderState, WorkerConfig,
    };
    use geoengine_datatypes::primitives::{CacheHint, CacheTtlSeconds, TimeInterval};
    use geoengine_datatypes::raster::{
        GeoTransform, GridOrEmpty2D, RasterPropertiesKey, RasterTile2D, TileInformation, TileSize,
    };
    use geoengine_datatypes::raster::{GridOrEmpty, RasterPropertiesEntryType};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use geoengine_datatypes::util::helpers::equals_or_both_nan;
    use geoengine_raster_reader::StoreOptions;
    use geoengine_raster_reader::test_server::RangeServer;
    use std::sync::Arc;

    fn native() -> Arc<NativeRasterReader> {
        Arc::new(NativeRasterReader::new(&NativeReaderConfig::test_default()))
    }

    /// Reads that turn a file down at the same time remember it once, and only that one logs.
    #[tokio::test]
    async fn it_turns_a_file_down_once_for_reads_at_the_same_time() {
        let native = native();
        let location =
            Location::parse("http://127.0.0.1:1/f.jp2", StoreOptions::default()).unwrap();
        let reason = "a test";
        let calls = (0..16).map(|_| native.turn_down(location.clone(), &reason));
        let fresh = futures::future::join_all(calls).await;
        assert_eq!(fresh.iter().filter(|&&f| f).count(), 1);
        assert!(
            !native.turn_down(location, &reason).await,
            "still remembered"
        );
    }

    /// A file of `test_data/raster` on the range server, 0.1 degrees per pixel from (-10, 80).
    fn remote(server: &RangeServer, file: &str, size: (usize, usize)) -> GdalDatasetParameters {
        at(&server.url(file), size)
    }

    fn at(path: &str, (width, height): (usize, usize)) -> GdalDatasetParameters {
        GdalDatasetParameters {
            file_path: path.into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-10., 80.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width,
            height,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: Some(vec![GdalMetadataMapping {
                source_key: RasterPropertiesKey {
                    domain: None,
                    // GDAL finds an item by its name without case
                    key: "Area_Or_Point".to_string(),
                },
                target_type: RasterPropertiesEntryType::String,
                target_key: RasterPropertiesKey {
                    domain: None,
                    key: "AREA_OR_POINT".to_string(),
                },
            }]),
            // as the STAC provider opens JPEG 2000
            gdal_open_options: std::path::Path::new(path)
                .extension()
                .is_some_and(|e| e == "jp2")
                .then(|| vec![USE_TILE_AS_BLOCK.to_string()]),
            gdal_config_options: Some(vec![
                (
                    "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
                    "EMPTY_DIR".to_string(),
                ),
                ("GDAL_HTTP_NETRC".to_string(), "NO".to_string()),
            ]),
            allow_alphaband_as_mask: true,
            retry: None,
        }
    }

    /// The tiles of `level` (1: full resolution) of the file of `params`, 256 pixels a side.
    async fn tiles(
        params: &GdalDatasetParameters,
        level: usize,
        pool: &Arc<GdalProcessPool>,
        native: Option<Arc<NativeRasterReader>>,
    ) -> Vec<RasterTile2D<u8>> {
        tiles_through(params, level, pool.get_gdal_worker(), native).await
    }

    /// Asserts that the native reader reads the tiles of `level` of the file of `params` as the
    /// GDAL workers do, pixels and masks, without a worker reading for it. Returns the tiles.
    async fn assert_reads_as_gdal<T>(
        params: &GdalDatasetParameters,
        level: usize,
        what: &str,
    ) -> Vec<RasterTile2D<T>>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        assert_reads_as_gdal_with(params, level, what, &[]).await
    }

    /// [`assert_reads_as_gdal`] with `worker_options` as the GDAL config options of the workers.
    async fn assert_reads_as_gdal_with<T>(
        params: &GdalDatasetParameters,
        level: usize,
        what: &str,
        worker_options: &[(String, String)],
    ) -> Vec<RasterTile2D<T>>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let pool = || {
            let config = WorkerConfig {
                gdal_config_options: Some(worker_options.to_vec()),
                ..WorkerConfig::default()
            };
            GdalProcessPool::new(2, 2, 2, config)
        };
        let with_gdal = tiles_through::<T>(params, level, pool().get_gdal_worker(), None).await;
        let natively_pool = pool();
        let worker = natively_pool.get_gdal_worker();
        let native = NativeRasterReader::new(&NativeReaderConfig::test_default())
            .with_worker_options(worker_options.iter().map(|(k, v)| (k, v)));
        let natively = tiles_through::<T>(params, level, worker, Some(Arc::new(native))).await;
        let stats = natively_pool.request_stats();
        assert_eq!(
            (stats.headers, stats.reads),
            (0, 0),
            "{what}: a worker read"
        );
        assert_eq!(natively.len(), with_gdal.len(), "{what}");
        for (index, (native, gdal)) in natively.iter().zip(&with_gdal).enumerate() {
            // not `assert_eq!`, which would print the grids
            assert!(
                same_grid(&native.grid_array, &gdal.grid_array),
                "{what}: tile {index}"
            );
        }
        natively
    }

    /// [`tiles`] with the GDAL reads, and the listener of rate limits, of `gdal_worker`.
    async fn tiles_through<T>(
        params: &GdalDatasetParameters,
        level: usize,
        gdal_worker: GdalPoolDispatcher,
        native: Option<Arc<NativeRasterReader>>,
    ) -> Vec<RasterTile2D<T>>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let cache = Arc::new(NewRasterCacheEnum::new_lru(100_000_000));
        let blocks = BlockIo::new(cache, gdal_worker.clone(), CacheTtlSeconds::new(60))
            .with_native_reader(native);
        let grid = params.spatial_grid_definition();
        let size = 0.1 * level as f64;
        let mut tiles = Vec::new();
        let per_side = params.width.div_ceil(256 * level);
        for y in 0..per_side as isize {
            for x in 0..per_side as isize {
                let plan = TilePlan {
                    tile: TileInformation::new(
                        [y, x].into(),
                        TileSize::new_unchecked(256, 256),
                        GeoTransform::new_unchecked((-10., 80.).into(), size, -size),
                    ),
                    time: TimeInterval::default(),
                    band: 0,
                    files: vec![params.clone()],
                    cache_hint: CacheHint::max_duration(),
                };
                let mode = if level == 1 {
                    GdalReaderMode::OriginalResolution(ReaderState {
                        dataset_spatial_grid: grid,
                    })
                } else {
                    GdalReaderMode::OverviewLevel(OverviewReaderState {
                        original_dataset_grid: grid,
                        overview_level: NonZeroUsize::new(level).unwrap(),
                    })
                };
                tiles.push(
                    assemble_tile::<T>(plan, mode, &gdal_worker, Some(&blocks))
                        .await
                        .unwrap(),
                );
            }
        }
        tiles
    }

    /// Whether the grids have the same pixels and masks, NaN being the same as NaN.
    fn same_grid<T: Pixel>(a: &GridOrEmpty2D<T>, b: &GridOrEmpty2D<T>) -> bool {
        match (a, b) {
            (GridOrEmpty::Grid(a), GridOrEmpty::Grid(b)) => {
                let same = |(a, b): (&T, &T)| equals_or_both_nan(a, b);
                a.validity_mask == b.validity_mask
                    && a.inner_grid.shape == b.inner_grid.shape
                    && a.inner_grid.data.iter().zip(&b.inner_grid.data).all(same)
            }
            (a, b) => a == b,
        }
    }

    fn pool() -> Arc<GdalProcessPool> {
        GdalProcessPool::new(2, 2, 2, WorkerConfig::default())
    }

    /// `/vsis3/` paths of a dataset, from the range server as S3, which answers only requests
    /// signed with the dataset's key: the key in the workers' options only, and the dataset's key
    /// before another in the workers' options.
    #[tokio::test]
    async fn it_reads_s3_files_natively_as_the_gdal_workers_do() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("bucket")).unwrap();
        std::fs::copy(
            test_data!("raster/cloud_optimized_geotiff_from_stream_compressed.tiff"),
            dir.path().join("bucket/cog.tif"),
        )
        .unwrap();
        let signer = Some(("dataset-key".to_string(), "eu-central-1".to_string()));
        let server = RangeServer::start_s3(dir.path().into(), signer);
        let options = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect()
        };
        let keys = |key_id| {
            options(&[
                ("AWS_ACCESS_KEY_ID", key_id),
                ("AWS_SECRET_ACCESS_KEY", "made-up-secret"),
            ])
        };
        let endpoint = server.url("").replace("http://", "").replace('/', "");
        let mut params = at("/vsis3/bucket/cog.tif", (600, 600));
        let s3 = [
            params.gdal_config_options.take().unwrap(),
            options(&[
                ("AWS_S3_ENDPOINT", &endpoint),
                ("AWS_HTTPS", "NO"),
                ("AWS_VIRTUAL_HOSTING", "FALSE"),
                ("AWS_REGION", "eu-central-1"),
            ]),
        ]
        .concat();

        for (what, of_dataset, of_workers) in [
            ("the workers' key", vec![], keys("dataset-key")),
            ("the dataset's key", keys("dataset-key"), keys("worker-key")),
        ] {
            params.gdal_config_options = Some([s3.clone(), of_dataset].concat());
            let tiles = assert_reads_as_gdal_with::<u8>(&params, 1, what, &of_workers).await;
            assert!(
                tiles.iter().all(|tile| !tile.is_empty()),
                "{what}: a refused request reads as no data"
            );
        }
    }

    #[tokio::test]
    async fn it_reads_cogs_as_the_gdal_workers_do() {
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        for (file, size) in [
            (
                "cloud_optimized_geotiff_from_stream_compressed.tiff",
                (600, 600),
            ),
            ("geotiff_with_mask_from_stream_compressed.tiff", (600, 600)),
        ] {
            let params = remote(&server, file, size);
            for level in [1, 2] {
                let with_gdal = tiles(&params, level, &pool(), None).await;
                let natively_pool = pool();
                let natively = tiles(&params, level, &natively_pool, Some(native())).await;
                assert_eq!(
                    natively_pool.request_stats().headers,
                    0,
                    "{file}: no worker read the header"
                );
                for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                    assert_eq!(
                        native_tile.grid_array, gdal_tile.grid_array,
                        "{file} level {level}"
                    );
                    assert_eq!(
                        native_tile.properties, gdal_tile.properties,
                        "{file} level {level}"
                    );
                }
                assert_eq!(natively.len(), with_gdal.len());
            }
        }
    }

    /// The nodata value of the file, one that its type cannot hold (GDAL does not mask by it) and
    /// the dataset's own instead of the file's; also for blocks that a sparse file does not store.
    #[tokio::test]
    async fn it_masks_by_nodata_values_as_the_gdal_workers_do() {
        use gdal::DriverManager;
        use gdal::raster::{Buffer, RasterCreationOptions};
        let dir = tempfile::tempdir().unwrap();
        let memory = DriverManager::get_driver_by_name("MEM").unwrap();
        let mut sizes = Vec::new();
        // a sparse file does not store its blocks of zeros
        for (file, nodata, sparse) in [
            ("in_range.tif", Some(0.), "FALSE"),
            ("out_of_range.tif", Some(-9999.), "FALSE"),
            ("sparse.tif", None, "TRUE"),
            ("sparse_nodata.tif", Some(0.), "TRUE"),
        ] {
            let mut dataset = memory
                .create_with_band_type::<u8, _>("", 600, 600, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
                .unwrap();
            let mut raster = dataset.rasterband(1).unwrap();
            raster.set_no_data_value(nodata).unwrap();
            // every third pixel is 0, and the last tile is all 0
            let data: Vec<u8> = (0..600 * 600_usize)
                .map(|i| {
                    if i / 600 >= 512 && i % 600 >= 512 {
                        0
                    } else {
                        (i % 3) as u8
                    }
                })
                .collect();
            raster
                .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
                .unwrap();
            let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"].map(str::to_string);
            let options = options.into_iter().chain([format!("SPARSE_OK={sparse}")]);
            let copy = dataset
                .create_copy(
                    &DriverManager::get_driver_by_name("GTiff").unwrap(),
                    dir.path().join(file),
                    &RasterCreationOptions::from_iter(options),
                )
                .unwrap();
            drop(copy);
            sizes.push(std::fs::metadata(dir.path().join(file)).unwrap().len());
        }
        assert!(sizes[2] < sizes[0] && sizes[3] < sizes[0], "{sizes:?}");
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut masked = Vec::new();
        for (file, of_dataset) in [
            ("in_range.tif", None),
            ("out_of_range.tif", None),
            ("out_of_range.tif", Some(2.)),
            ("sparse.tif", None),
            ("sparse.tif", Some(0.)),
            ("sparse_nodata.tif", None),
        ] {
            let mut params = remote(&server, file, (600, 600));
            params.properties_mapping = None;
            params.no_data_value = of_dataset;
            let what = format!("{file} with {of_dataset:?}");
            let natively = assert_reads_as_gdal::<u8>(&params, 1, &what).await;
            masked.push(natively.iter().filter(|tile| tile.is_empty()).count());
        }
        assert_eq!(masked, [1, 0, 0, 0, 1, 1], "tiles without a valid pixel");
    }

    /// A TIFF of 600 by 600 pixels in blocks of 256 with `data`, row by row.
    fn write_tiff<T: GdalType + Copy>(path: &std::path::Path, nodata: Option<f64>, data: Vec<T>) {
        use gdal::DriverManager;
        use gdal::raster::{Buffer, RasterCreationOptions};
        let memory = DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<T, _>("", 600, 600, 1)
            .unwrap();
        dataset
            .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
            .unwrap();
        let mut raster = dataset.rasterband(1).unwrap();
        raster.set_no_data_value(nodata).unwrap();
        raster
            .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
            .unwrap();
        let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"].map(str::to_string);
        dataset
            .create_copy(
                &DriverManager::get_driver_by_name("GTiff").unwrap(),
                path,
                &RasterCreationOptions::from_iter(options),
            )
            .unwrap();
    }

    /// Types of more than a byte: a nodata value at the end of the type's range, NaN as the
    /// file's nodata value, and a dataset's value instead of the file's.
    #[tokio::test]
    async fn it_masks_wider_types_by_nodata_values_as_the_gdal_workers_do() {
        let dir = tempfile::tempdir().unwrap();
        let pixels = 0..600 * 600_usize;
        // every third pixel is the nodata value
        let u16s = pixels.clone().map(|i| [u16::MAX, 1, 2][i % 3]).collect();
        write_tiff::<u16>(&dir.path().join("u16.tif"), Some(65535.), u16s);
        let f32s: Vec<f32> = pixels.map(|i| [f32::NAN, 1.5, -2.][i % 3]).collect();
        write_tiff::<f32>(&dir.path().join("nan.tif"), Some(f64::NAN), f32s.clone());
        write_tiff::<f32>(&dir.path().join("f32.tif"), None, f32s);
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let dataset = |file: &str, nodata: Option<f64>| {
            let mut params = remote(&server, file, (600, 600));
            params.properties_mapping = None;
            params.no_data_value = nodata;
            params
        };
        let masked = |valid: &[bool]| valid.iter().filter(|valid| !**valid).count();

        for nodata in [None, Some(1.)] {
            let what = format!("u16 with {nodata:?}");
            let tiles = assert_reads_as_gdal::<u16>(&dataset("u16.tif", nodata), 1, &what).await;
            let GridOrEmpty::Grid(first) = &tiles[0].grid_array else {
                panic!("{what}: an empty tile");
            };
            assert!((21_000..23_000).contains(&masked(&first.validity_mask.data)));
        }
        for (file, nodata, masks) in [
            ("nan.tif", None, true),
            ("nan.tif", Some(1.5), true),
            // Not compared: NaN as the dataset's value for a file without one. The request to a
            // worker is JSON, which has no NaN, so the workers read such a dataset without a
            // nodata value; the reader masks by it. The API is JSON too and cannot state it.
            ("f32.tif", None, false),
        ] {
            let what = format!("{file} with {nodata:?}");
            let tiles = assert_reads_as_gdal::<f32>(&dataset(file, nodata), 1, &what).await;
            let GridOrEmpty::Grid(first) = &tiles[0].grid_array else {
                panic!("{what}: an empty tile");
            };
            assert_eq!(masked(&first.validity_mask.data) > 0, masks, "{what}");
        }
    }

    /// A TIFF with a negative Y pixel scale is north-up for GDAL, and south-up only with
    /// `GTIFF_HONOUR_NEGATIVE_SCALEY`.
    #[tokio::test]
    async fn it_reads_a_negative_y_scale_as_the_gdal_workers_do() {
        use gdal::DriverManager;
        use gdal::raster::{Buffer, RasterCreationOptions};
        const MODEL_PIXEL_SCALE: u16 = 33550;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("negative.tif");
        {
            let memory = DriverManager::get_driver_by_name("MEM").unwrap();
            let mut dataset = memory
                .create_with_band_type::<u8, _>("", 600, 600, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
                .unwrap();
            let data: Vec<u8> = (0..600 * 600_usize)
                .map(|i| (i / 600 % 251) as u8)
                .collect();
            let mut raster = dataset.rasterband(1).unwrap();
            raster
                .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
                .unwrap();
            let options = ["TILED=YES", "BLOCKXSIZE=256", "BLOCKYSIZE=256"].map(str::to_string);
            dataset
                .create_copy(
                    &DriverManager::get_driver_by_name("GTiff").unwrap(),
                    &path,
                    &RasterCreationOptions::from_iter(options),
                )
                .unwrap();
        }
        // a classic little-endian TIFF: 12 bytes per tag, the place of its values last; the scale
        // is three doubles
        let mut bytes = std::fs::read(&path).unwrap();
        let u16_at = |bytes: &[u8], at: usize| u16::from_le_bytes([bytes[at], bytes[at + 1]]);
        let u32_at =
            |bytes: &[u8], at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let ifd = u32_at(&bytes, 4) as usize;
        let tag = (0..usize::from(u16_at(&bytes, ifd)))
            .map(|index| ifd + 2 + 12 * index)
            .find(|&at| u16_at(&bytes, at) == MODEL_PIXEL_SCALE)
            .unwrap();
        let scale_y = u32_at(&bytes, tag + 8) as usize + 8;
        let value = f64::from_le_bytes(bytes[scale_y..scale_y + 8].try_into().unwrap());
        assert!(value > 0.);
        bytes[scale_y..scale_y + 8].copy_from_slice(&(-value).to_le_bytes());
        std::fs::write(&path, bytes).unwrap();

        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut heights = Vec::new();
        for honour in [None, Some("NO"), Some("YES")] {
            let mut params = remote(&server, "negative.tif", (600, 600));
            params.properties_mapping = None;
            let option = honour.map(|value| (HONOUR_NEGATIVE_SCALE_Y.to_string(), value.into()));
            params
                .gdal_config_options
                .get_or_insert_default()
                .extend(option);
            if honour == Some("YES") {
                // the dataset states the file's transform as GDAL reads it
                params.geo_transform.y_pixel_size = NonZeroFiniteF64::new_unchecked(0.1);
            }
            assert!(native().target(&params).is_ok(), "{honour:?}");
            let with_gdal = tiles(&params, 1, &pool(), None).await;
            let natively_pool = pool();
            let natively = tiles(&params, 1, &natively_pool, Some(native())).await;
            assert_eq!(natively_pool.request_stats().headers, 0, "{honour:?}");
            assert_eq!(natively.len(), with_gdal.len());
            for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                assert_eq!(native_tile.grid_array, gdal_tile.grid_array, "{honour:?}");
            }
            // the header, which e.g. the STAC provider takes a dataset's transform from
            let of_workers = crate::source::gdal_worker_process::reader::GdalPoolReader::from(
                pool().get_gdal_worker(),
            );
            let of_workers = of_workers.raster_info(&params).await.unwrap().unwrap();
            let native = native();
            let target = native.target(&params).unwrap();
            let native = native.raster_info(&target, &params).await.unwrap();
            let native = native.unwrap();
            assert_eq!(native.geo_transform, of_workers.geo_transform, "{honour:?}");
            heights.push(native.geo_transform.unwrap().y_pixel_size.get());
        }
        assert_eq!(heights, [-0.1, -0.1, 0.1]);
    }

    /// With `local_files`, local COGs are read natively as the workers read them, and a missing
    /// one as no data; without, they are left to GDAL.
    #[tokio::test]
    async fn it_reads_local_files_only_if_the_settings_say_so() {
        let path = test_data!("raster/geotiff_with_mask_from_stream_compressed.tiff").to_path_buf();
        let params = at(path.to_str().unwrap(), (600, 600));
        assert!(native().target(&params).is_err());
        let local = Arc::new(NativeRasterReader::new(&NativeReaderConfig {
            local_files: true,
            ..NativeReaderConfig::test_default()
        }));
        assert!(local.target(&params).is_ok());

        let with_gdal = tiles(&params, 1, &pool(), None).await;
        let natively_pool = pool();
        let natively = tiles(&params, 1, &natively_pool, Some(local.clone())).await;
        assert_eq!(
            natively_pool.request_stats().headers,
            0,
            "no worker read it"
        );
        assert_eq!(natively.len(), with_gdal.len());
        for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
            assert_eq!(native_tile.grid_array, gdal_tile.grid_array);
            assert_eq!(native_tile.properties, gdal_tile.properties);
        }

        // With a file next to it, here one that sets a nodata value: GDAL does not look for it
        // where it takes the directory as empty, and neither does the reader. Where GDAL looks,
        // the file is the workers'.
        let dir = tempfile::tempdir().unwrap();
        let copy = dir.path().join("with_sidecar.tiff");
        std::fs::copy(&path, &copy).unwrap();
        std::fs::write(
            dir.path().join("with_sidecar.tiff.aux.xml"),
            "<PAMDataset><PAMRasterBand band=\"1\"><NoDataValue>1</NoDataValue></PAMRasterBand></PAMDataset>",
        )
        .unwrap();
        let alone = at(copy.to_str().unwrap(), (600, 600));
        let with_gdal = tiles(&alone, 1, &pool(), None).await;
        let natively_pool = pool();
        let natively = tiles(&alone, 1, &natively_pool, Some(local.clone())).await;
        assert_eq!(
            natively_pool.request_stats().headers,
            0,
            "no worker read it"
        );
        for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
            assert_eq!(native_tile.grid_array, gdal_tile.grid_array);
        }

        let mut with_sidecar = alone.clone();
        with_sidecar.gdal_config_options =
            Some(vec![(READDIR_ON_OPEN.to_string(), "FALSE".to_string())]);
        let target = local.target(&with_sidecar).unwrap();
        let read = local.raster_info(&target, &with_sidecar).await;
        assert!(
            matches!(read, Err(LevelReadError::Declined { .. })),
            "{:?}",
            read.err()
        );

        let missing = at(
            &path.with_file_name("missing.tif").to_string_lossy(),
            (600, 600),
        );
        let missing_pool = pool();
        let natively = tiles(&missing, 1, &missing_pool, Some(local)).await;
        assert!(natively.iter().all(|tile| tile.grid_array.is_empty()));
        assert_eq!(missing_pool.request_stats().headers, 0);
    }

    /// Each band of a COG of planar bands and of one of bands interleaved by pixel; a band the
    /// file does not have is left to GDAL.
    #[tokio::test]
    async fn it_reads_each_band_of_a_multi_band_cog_as_the_gdal_workers_do() {
        use gdal::raster::{Buffer, RasterCreationOptions};
        use gdal::{DriverManager, Metadata};
        let dir = tempfile::tempdir().unwrap();
        let memory = DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<u8, _>("", 600, 600, 3)
            .unwrap();
        dataset
            .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(4326).unwrap())
            .unwrap();
        dataset
            .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
            .unwrap();
        for band in 1..=3_usize {
            let mut raster = dataset.rasterband(band).unwrap();
            raster.set_scale(0.5 * band as f64).unwrap();
            raster.set_offset(band as f64).unwrap();
            raster.set_description(&format!("band {band}")).unwrap();
            let data: Vec<u8> = (0..600 * 600_usize)
                .map(|i| ((i * 2_654_435_761 + band * 77) % 251) as u8)
                .collect();
            raster
                .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
                .unwrap();
        }
        let files = [("bands.tif", "BAND"), ("pixels.tif", "PIXEL")];
        for (file, interleave) in files {
            let options = ["BLOCKSIZE=256", "COMPRESS=DEFLATE", "INTERLEAVE="].map(str::to_string);
            let options = options.map(|o| match o.as_str() {
                "INTERLEAVE=" => format!("{o}{interleave}"),
                _ => o,
            });
            dataset
                .create_copy(
                    &DriverManager::get_driver_by_name("COG").unwrap(),
                    dir.path().join(file),
                    &RasterCreationOptions::from_iter(options),
                )
                .unwrap();
        }
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);

        for (file, band) in files
            .iter()
            .flat_map(|(file, _)| [1, 2, 3].map(|b| (*file, b)))
        {
            let mut params = remote(&server, file, (600, 600));
            params.rasterband_channel = band;
            for level in [1, 2] {
                let with_gdal = tiles(&params, level, &pool(), None).await;
                let natively_pool = pool();
                let natively = tiles(&params, level, &natively_pool, Some(native())).await;
                assert_eq!(
                    natively_pool.request_stats().headers,
                    0,
                    "{file} band {band}: no worker read the header"
                );
                assert_eq!(natively.len(), with_gdal.len());
                for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                    assert_eq!(
                        native_tile.grid_array, gdal_tile.grid_array,
                        "{file} band {band} level {level}"
                    );
                    assert_eq!(
                        native_tile.properties, gdal_tile.properties,
                        "{file} band {band} level {level}"
                    );
                }
                assert_eq!(
                    natively[0].properties.description(),
                    Some(format!("band {band}").as_str()),
                    "{file}: the band's own properties"
                );
            }
        }

        let mut params = remote(&server, "bands.tif", (600, 600));
        params.rasterband_channel = 4;
        let window = GridBoundingBox2D::new([0, 0], [255, 255]).unwrap();
        let native = native();
        let target = native.target(&params).unwrap();
        let read = native
            .read_level::<u8>(&target, &params, NonZeroUsize::MIN, window)
            .await;
        assert!(
            matches!(read, Err(LevelReadError::Declined { .. })),
            "{:?}",
            read.err()
        );
    }

    /// A JPEG 2000 file of 600 by 600 pixels and `bands` in tiles of 256 with three resolutions
    /// and packet lengths, written by GDAL with `option`.
    fn write_jp2(dir: &std::path::Path, name: &str, option: &str, bands: usize) {
        use gdal::DriverManager;
        use gdal::raster::{Buffer, RasterCreationOptions};
        let memory = DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<u8, _>("", 600, 600, bands)
            .unwrap();
        dataset
            .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(4326).unwrap())
            .unwrap();
        dataset
            .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
            .unwrap();
        for band in 1..=bands {
            // with zeros, so that an alpha band masks pixels
            let data: Vec<u8> = (0..600 * 600_usize)
                .map(|i| (((i + band) * 2_654_435_761) % 251) as u8)
                .collect();
            dataset
                .rasterband(band)
                .unwrap()
                .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
                .unwrap();
        }
        let options = [
            "BLOCKXSIZE=256",
            "BLOCKYSIZE=256",
            "RESOLUTIONS=3",
            "REVERSIBLE=YES",
            "QUALITY=100",
            "PLT=YES",
            "TLM=YES",
            option,
        ];
        dataset
            .create_copy(
                &DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap(),
                dir.join(name),
                &RasterCreationOptions::from_iter(options.map(str::to_string)),
            )
            .unwrap();
    }

    #[tokio::test]
    async fn it_reads_jpeg_2000_as_the_gdal_workers_do() {
        let dir = tempfile::tempdir().unwrap();
        // tiles of one tile-part, and of one per resolution
        write_jp2(dir.path(), "tiles.jp2", "TILEPARTS=DISABLED", 1);
        write_jp2(dir.path(), "parts.jp2", "TILEPARTS=RESOLUTIONS", 1);
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let files = ["tiles.jp2", "parts.jp2"];
        // the open option changes no block of GDAL's (jp2opjlikedataset.cpp)
        let options = [Some(vec![USE_TILE_AS_BLOCK.to_string()]), None];
        let cases = files
            .into_iter()
            .flat_map(|name| [1, 2, 4].map(|level| (name, level)));
        for ((name, level), open_options) in
            cases.flat_map(|case| options.clone().map(|o| (case, o)))
        {
            let mut params = remote(&server, name, (600, 600));
            // shortcut: the reader does not read a JPEG 2000 file's metadata; map it by reading
            // such datasets with GDAL
            params.properties_mapping = None;
            params.gdal_open_options = open_options;
            let with_gdal = tiles(&params, level, &pool(), None).await;
            let natively_pool = pool();
            let natively = tiles(&params, level, &natively_pool, Some(native())).await;
            let stats = natively_pool.request_stats();
            let what = format!("{name} level {level} {:?}", params.gdal_open_options);
            assert_eq!((stats.headers, stats.reads), (0, 0), "{what}");
            assert_eq!(natively.len(), with_gdal.len());
            for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                assert_eq!(native_tile.grid_array, gdal_tile.grid_array, "{what}");
                assert_eq!(native_tile.properties, gdal_tile.properties, "{what}");
            }
        }
    }

    /// JPEG 2000 codestreams without boxes are named `.j2k` or `.j2c`; the GDAL corpus of the
    /// reader compares them with GDAL.
    #[test]
    fn it_takes_codestreams_for_jpeg_2000() {
        for extension in ["jp2", "j2k", "J2C"] {
            assert_eq!(
                NativeFormat::of_extension(extension),
                Some(NativeFormat::Jp2)
            );
        }
    }

    /// The alpha band of a JPEG 2000 file masks the others, as for the workers, only where the
    /// dataset allows it; else the file is left to the workers, which refuse it.
    #[tokio::test]
    async fn it_reads_an_alpha_band_as_mask_only_where_the_dataset_allows_it() {
        let dir = tempfile::tempdir().unwrap();
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut params = remote(&server, "alpha.jp2", (600, 600));
        // GDAL takes an alpha band as mask only next to one or three other bands
        for (bands, masks) in [(2, true), (3, false), (4, true), (5, false)] {
            let name = format!("alpha{bands}.jp2");
            write_jp2(dir.path(), &name, "ALPHA=YES", bands);
            params = remote(&server, &name, (600, 600));
            params.properties_mapping = None;
            params.gdal_open_options = Some(vec![USE_TILE_AS_BLOCK.to_string()]);
            for band in [1, bands] {
                params.rasterband_channel = band;
                let what = format!("band {band} of {bands}");
                let tiles = assert_reads_as_gdal::<u8>(&params, 1, &what).await;
                // the first tile lies within the raster
                let masked = match &tiles[0].grid_array {
                    GridOrEmpty::Grid(grid) => grid.validity_mask.data.contains(&false),
                    GridOrEmpty::Empty(_) => true,
                };
                assert_eq!(masked, masks && band != bands, "band {band} of {bands}");
            }
        }

        // the last file has an alpha band that masks nothing: any dataset may read it
        params.allow_alphaband_as_mask = false;
        params.rasterband_channel = 1;
        assert_reads_as_gdal::<u8>(&params, 1, "an alpha band that masks nothing").await;

        params = remote(&server, "alpha4.jp2", (600, 600));
        params.properties_mapping = None;
        params.gdal_open_options = Some(vec![USE_TILE_AS_BLOCK.to_string()]);
        params.allow_alphaband_as_mask = false;
        let window = GridBoundingBox2D::new([0, 0], [255, 255]).unwrap();
        let native = native();
        let target = native.target(&params).unwrap();
        let read = native
            .read_level::<u8>(&target, &params, NonZeroUsize::MIN, window)
            .await;
        assert!(
            matches!(read, Err(LevelReadError::Declined { .. })),
            "{:?}",
            read.err()
        );
    }

    /// A band the file does not have: refused with the header already, so no header of the
    /// native reader is cached for a read it would refuse.
    #[tokio::test]
    async fn it_refuses_a_band_the_file_does_not_have_at_its_header() {
        let dir = tempfile::tempdir().unwrap();
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        write_jp2(dir.path(), "a.jp2", "TILEPARTS=DISABLED", 1);
        let mut params = remote(&server, "a.jp2", (600, 600));
        params.properties_mapping = None;
        params.rasterband_channel = 2;
        let native = native();
        let target = native.target(&params).unwrap();
        let header = native.raster_info(&target, &params).await;
        assert!(
            matches!(header, Err(LevelReadError::Declined { .. })),
            "{header:?}"
        );
    }

    /// Counts the calls of a [`ReadStatusListener`].
    #[derive(Default)]
    struct CountingListener {
        throttled: std::sync::atomic::AtomicUsize,
        first: std::sync::atomic::AtomicUsize,
        ended: std::sync::atomic::AtomicUsize,
    }

    impl ReadStatusListener for CountingListener {
        fn read_throttled(&self, _: ReadId, throttle: ObservedThrottle, first: bool) {
            assert_eq!(throttle.event.http_status, 429);
            self.throttled
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.first
                .fetch_add(usize::from(first), std::sync::atomic::Ordering::Relaxed);
        }

        fn throttled_read_ended(&self, _: ReadId) {
            self.ended
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// A host that rate limits: the native reads wait and give the same tiles, and the listener
    /// of the query hears of each rate limited read and of its end.
    #[tokio::test]
    async fn it_waits_out_rate_limits_and_tells_the_listener() {
        use geoengine_raster_reader::test_server::RateLimit;
        use std::num::NonZeroU32;
        use std::sync::atomic::Ordering;
        let limit = RateLimit {
            requests: NonZeroU32::new(5).unwrap(),
            per: Duration::from_secs(1),
            burst: NonZeroU32::new(1).unwrap(),
        };
        let directory: std::path::PathBuf = test_data!("raster").into();
        let limited = RangeServer::start_rate_limited(directory.clone(), Duration::ZERO, limit);
        let unlimited = RangeServer::start(directory, Duration::ZERO);
        let mut config = NativeReaderConfig::test_default();
        // without the store's own retries, so that each rate limit reaches the reader
        config.store.bytes.retries.max = 0;
        let native = Arc::new(NativeRasterReader::new(&config));
        let listener = Arc::new(CountingListener::default());
        let pool = pool();
        let gdal_worker = pool
            .get_gdal_worker()
            .with_read_status_listener(listener.clone());

        // two files right after each other: more than the host answers
        for file in [
            "cloud_optimized_geotiff_from_stream_compressed.tiff",
            "geotiff_with_mask_from_stream_compressed.tiff",
        ] {
            let natively = tiles_through(
                &remote(&limited, file, (600, 600)),
                1,
                gdal_worker.clone(),
                Some(native.clone()),
            )
            .await;
            let with_gdal = tiles(
                &remote(&unlimited, file, (600, 600)),
                1,
                &self::pool(),
                None,
            )
            .await;
            assert_eq!(natively.len(), with_gdal.len());
            for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                assert_eq!(native_tile.grid_array, gdal_tile.grid_array, "{file}");
            }
        }
        assert!(limited.requests_answered_with_429() > 0, "the host limited");
        assert_eq!(
            pool.request_stats().reads,
            0,
            "no worker read the limited host"
        );
        let first = listener.first.load(Ordering::Relaxed);
        assert!(first > 0, "the listener heard of a rate limited read");
        assert!(listener.throttled.load(Ordering::Relaxed) >= first);
        assert_eq!(
            listener.ended.load(Ordering::Relaxed),
            first,
            "each ended once"
        );
    }

    /// A read that starts while its host pauses after a rate limit is reported as rate limited,
    /// although the host sends no new rate limit meanwhile.
    #[tokio::test]
    async fn it_reports_a_pause_that_a_read_meets_at_its_start() {
        use geoengine_raster_reader::test_server::RateLimit;
        use std::num::NonZeroU32;
        use std::sync::atomic::Ordering;
        // the open is answered, the next request is not
        let limit = RateLimit {
            requests: NonZeroU32::MIN,
            per: Duration::from_secs(60),
            burst: NonZeroU32::MIN,
        };
        let server =
            RangeServer::start_rate_limited(test_data!("raster").into(), Duration::ZERO, limit);
        let mut config = NativeReaderConfig::test_default();
        config.store.bytes.retries.max = 0;
        config.store.bytes.retries.rate_limit_pause = Duration::from_secs(5);
        let native = NativeRasterReader::new(&config);
        let params = remote(
            &server,
            "cloud_optimized_geotiff_from_stream_compressed.tiff",
            (600, 600),
        );
        let target = native.target(&params).unwrap();
        let mut rate_limits = native.store.rate_limits(&target.location);
        let window = GridBoundingBox2D::new([0, 0], [255, 255]).unwrap();
        let first = native.read_level::<u8>(&target, &params, NonZeroUsize::MIN, window);
        let listener = CountingListener::default();
        let second = async {
            rate_limits.changed().await.unwrap();
            // a read that needs no request: only the pause it meets can be reported
            native
                .reporting_rate_limits(&target, &listener, std::future::ready(()))
                .await;
        };
        tokio::select! {
            read = first => panic!("the first read was not rate limited: {:?}", read.err()),
            () = second => {}
        }
        assert_eq!(server.requests_answered_with_429(), 1);
        assert_eq!(listener.first.load(Ordering::Relaxed), 1);
        assert_eq!(listener.ended.load(Ordering::Relaxed), 1);
    }

    /// A file in strips, which the reader does not support: its header and its pixels come from
    /// the workers, and the reader remembers that it turned the file down.
    #[tokio::test]
    async fn it_reads_files_it_does_not_support_with_gdal() {
        use gdal::DriverManager;
        use gdal::raster::{Buffer, RasterCreationOptions};
        let dir = tempfile::tempdir().unwrap();
        {
            let memory = DriverManager::get_driver_by_name("MEM").unwrap();
            let mut dataset = memory
                .create_with_band_type::<u8, _>("", 600, 600, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[-180., 0.1, 0., 90., 0., -0.1])
                .unwrap();
            let data: Vec<u8> = (0..600 * 600_usize).map(|i| (i % 251) as u8).collect();
            let mut raster = dataset.rasterband(1).unwrap();
            raster
                .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
                .unwrap();
            dataset
                .create_copy(
                    &DriverManager::get_driver_by_name("GTiff").unwrap(),
                    dir.path().join("strips.tif"),
                    &RasterCreationOptions::new(),
                )
                .unwrap();
        }
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut params = remote(&server, "strips.tif", (600, 600));
        params.geo_transform.origin_coordinate = (-180., 90.).into();
        params.properties_mapping = None;
        let native = native();
        assert!(native.target(&params).is_ok());

        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let cache = Arc::new(NewRasterCacheEnum::new_lru(100_000_000));
        let blocks = BlockIo::new(cache, gdal_worker.clone(), CacheTtlSeconds::new(60))
            .with_native_reader(Some(native.clone()));
        let plan = TilePlan {
            tile: TileInformation::new(
                [0, 0].into(),
                TileSize::new_unchecked(256, 256),
                GeoTransform::new_unchecked((-180., 90.).into(), 0.1, -0.1),
            ),
            time: TimeInterval::default(),
            band: 0,
            files: vec![params.clone()],
            cache_hint: CacheHint::max_duration(),
        };
        let mode = GdalReaderMode::OriginalResolution(ReaderState {
            dataset_spatial_grid: params.spatial_grid_definition(),
        });
        let natively = assemble_tile::<u8>(plan.clone(), mode, &gdal_worker, Some(&blocks))
            .await
            .unwrap();
        let with_gdal = assemble_tile::<u8>(plan, mode, &gdal_worker, None)
            .await
            .unwrap();

        assert_eq!(natively.grid_array, with_gdal.grid_array);
        assert!(!natively.grid_array.is_empty());
        assert!(
            native.target(&params).is_err(),
            "turned down, and remembered"
        );
    }

    /// A file replaced since the reader opened it is opened anew and read, not left to GDAL.
    #[tokio::test]
    async fn it_reads_a_replaced_file_anew() {
        let dir = tempfile::tempdir().unwrap();
        // noise, so that a block is more than what opening the file downloads
        let write = |seed: usize| {
            let noise = |i: usize| ((i + seed).wrapping_mul(2_654_435_761) >> 7) as u8;
            let data: Vec<u8> = (0..600 * 600).map(noise).collect();
            write_tiff(&dir.path().join("a.tif"), None, data);
        };
        write(0);
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut params = remote(&server, "a.tif", (600, 600));
        params.properties_mapping = None;
        let read = |native: Arc<NativeRasterReader>, corner: isize| {
            let params = params.clone();
            async move {
                let target = native.target(&params).unwrap();
                let window =
                    GridBoundingBox2D::new([corner, corner], [corner + 87, corner + 87]).unwrap();
                let read = native.read_level::<u8>(&target, &params, NonZeroUsize::MIN, window);
                read.await.unwrap().unwrap().grid
            }
        };
        let native = native();
        // the first block; the last one is not downloaded with it
        read(native.clone(), 0).await;
        let before = read(self::native(), 512).await;

        write(1);
        let after = read(native.clone(), 512).await;

        // not `assert_eq!`, which would print the grids
        let same = |a, b| a == b;
        assert!(!same(&after, &before), "the pixels of the old file");
        assert!(same(&after, &read(self::native(), 512).await));
        assert!(native.target(&params).is_ok(), "not turned down");
    }

    /// Without GDAL workers, the files the reader reads are read natively, also for tiles whose
    /// blocks are not kept, and a file it does not read fails at once with its reason.
    #[tokio::test]
    async fn it_reads_without_gdal_workers() {
        let no_workers = GdalProcessPool::new(0, 1, 1, WorkerConfig::default());
        let gdal_worker = no_workers.get_gdal_worker();
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let params = remote(
            &server,
            "cloud_optimized_geotiff_from_stream_compressed.tiff",
            (600, 600),
        );
        for level in [1, 2] {
            let pixels = |tiles: Vec<RasterTile2D<u8>>| {
                tiles
                    .into_iter()
                    .map(|tile| (tile.grid_array, tile.properties))
                    .collect::<Vec<_>>()
            };
            let natively = tiles(&params, level, &no_workers, Some(native())).await;
            let with_gdal = tiles(&params, level, &pool(), None).await;
            assert!(pixels(natively) == pixels(with_gdal), "level {level}");
        }

        let tile = |params: &GdalDatasetParameters, cache_hint| {
            let gdal_worker = gdal_worker.clone();
            let plan = TilePlan {
                tile: TileInformation::new(
                    [0, 0].into(),
                    TileSize::new_unchecked(256, 256),
                    GeoTransform::new_unchecked(params.geo_transform.origin_coordinate, 0.1, -0.1),
                ),
                time: TimeInterval::default(),
                band: 0,
                files: vec![params.clone()],
                cache_hint,
            };
            let mode = GdalReaderMode::OriginalResolution(ReaderState {
                dataset_spatial_grid: params.spatial_grid_definition(),
            });
            async move {
                let cache = Arc::new(NewRasterCacheEnum::new_lru(100_000_000));
                let blocks = BlockIo::new(cache, gdal_worker.clone(), CacheTtlSeconds::new(0))
                    .with_native_reader(Some(native()));
                assemble_tile::<u8>(plan, mode, &gdal_worker, Some(&blocks)).await
            }
        };
        let uncached = tile(&params, CacheHint::no_cache()).await.unwrap();
        let cached = tile(&params, CacheHint::max_duration()).await.unwrap();
        assert_eq!(uncached.grid_array, cached.grid_array);

        let strips = RangeServer::start(test_data!("raster/landcover").into(), Duration::ZERO);
        let mut params = remote(&strips, "landcover.tif", (3600, 1800));
        params.geo_transform.origin_coordinate = (-180., 90.).into();
        params.properties_mapping = None;
        let error = tile(&params, CacheHint::max_duration()).await.unwrap_err();
        assert!(
            error.to_string().contains("declined to read"),
            "the reason, not only that there are no workers: {error}"
        );

        // a file the reader declines before the read: its reason, too
        params.file_path = test_data!("raster/landcover/landcover.tif").into();
        let error = tile(&params, CacheHint::max_duration()).await.unwrap_err();
        let error = error.to_string();
        assert!(
            error.contains("a local file") && error.contains("no GDAL workers"),
            "{error}"
        );
        no_workers.clear_caches().await.unwrap();
    }

    /// A file that changes again while it is read once more is left to GDAL, and remembered.
    #[tokio::test]
    async fn it_leaves_a_file_that_keeps_changing_to_gdal() {
        let file = "cloud_optimized_geotiff_from_stream_compressed.tiff";
        let dir = tempfile::tempdir().unwrap();
        std::fs::copy(test_data!("raster").join(file), dir.path().join(file)).unwrap();
        let server = RangeServer::start(dir.path().into(), Duration::from_millis(20));
        // a new version (ETag) every few milliseconds
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let touch = {
            let (stop, path) = (stop.clone(), dir.path().join(file));
            std::thread::spawn(move || {
                let mut at = std::time::SystemTime::now();
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    at += Duration::from_secs(1);
                    let handle = std::fs::File::options().write(true).open(&path).unwrap();
                    handle.set_modified(at).unwrap();
                    std::thread::sleep(Duration::from_millis(2));
                }
            })
        };
        let params = remote(&server, file, (600, 600));
        let native = native();
        let window = GridBoundingBox2D::new([0, 0], [255, 255]).unwrap();
        let target = native.target(&params).unwrap();
        let read = native
            .read_level::<u8>(&target, &params, NonZeroUsize::MIN, window)
            .await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        touch.join().unwrap();

        assert!(
            matches!(read, Err(LevelReadError::Declined { .. })),
            "{:?}",
            read.err()
        );
        assert!(
            native.target(&params).is_err(),
            "turned down, and remembered"
        );
    }

    /// A read beyond the decoded limit of a read fails: GDAL would decode as much. The reader
    /// keeps reading the file.
    #[tokio::test]
    async fn it_fails_a_read_over_the_decoded_limit() {
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let params = remote(
            &server,
            "cloud_optimized_geotiff_from_stream_compressed.tiff",
            (600, 600),
        );
        let mut config = NativeReaderConfig::test_default();
        // one block of 512 by 512 bytes, not the four of the whole file
        config.store.limits.max_decoded_bytes_per_read = 300_000;
        let native = NativeRasterReader::new(&config);
        let target = native.target(&params).unwrap();
        let read = |side: isize| {
            let window = GridBoundingBox2D::new([0, 0], [side - 1, side - 1]).unwrap();
            native.read_level::<u8>(&target, &params, NonZeroUsize::MIN, window)
        };

        let large = read(600).await;
        assert!(
            matches!(large, Err(LevelReadError::Failed { .. })),
            "{:?}",
            large.err()
        );
        assert!(native.target(&params).is_ok(), "not turned down");
        assert!(read(100).await.unwrap().is_some(), "a small read");
    }

    /// Block reads with `native` and the GDAL reads of `gdal_worker`, with a cache of their own.
    fn block_io(
        gdal_worker: &GdalPoolDispatcher,
        native: Option<Arc<NativeRasterReader>>,
    ) -> BlockIo {
        let cache = Arc::new(NewRasterCacheEnum::new_lru(100_000_000));
        BlockIo::new(cache, gdal_worker.clone(), CacheTtlSeconds::new(60))
            .with_native_reader(native)
    }

    /// The full-resolution tile at `at`, 256 pixels a side, of the file of `params` through
    /// `blocks`.
    async fn tile_at<T>(
        params: &GdalDatasetParameters,
        at: [isize; 2],
        gdal_worker: &GdalPoolDispatcher,
        blocks: &BlockIo,
    ) -> Result<RasterTile2D<T>, LevelReadError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let plan = TilePlan {
            tile: TileInformation::new(
                at.into(),
                TileSize::new_unchecked(256, 256),
                GeoTransform::new_unchecked(params.geo_transform.origin_coordinate, 0.1, -0.1),
            ),
            time: TimeInterval::default(),
            band: 0,
            files: vec![params.clone()],
            cache_hint: CacheHint::max_duration(),
        };
        let mode = GdalReaderMode::OriginalResolution(ReaderState {
            dataset_spatial_grid: params.spatial_grid_definition(),
        });
        assemble_tile::<T>(plan, mode, gdal_worker, Some(blocks)).await
    }

    /// Whoever read a file's header reads all its units: with the native reader's header no
    /// worker reads, and with the workers' header (e.g. one the STAC asset probe cached) the
    /// workers read every unit, also of a file the native reader reads.
    #[tokio::test]
    async fn it_reads_every_unit_with_the_reader_of_the_header() {
        use crate::source::gdal_read::file_id;
        use crate::source::gdal_worker_process::GdalPoolReader;
        use crate::source::level_source::{HeaderReader, ReadHeader};
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let file = "cloud_optimized_geotiff_from_stream_compressed.tiff";
        let params = remote(&server, file, (600, 600));
        // the tiles of the units [0, 0] and [1, 1]
        let corners = [[0, 0], [2, 2]];

        let natively_pool = pool();
        let gdal_worker = natively_pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native()));
        for at in corners {
            tile_at::<u8>(&params, at, &gdal_worker, &blocks)
                .await
                .unwrap();
        }
        let stats = natively_pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (0, 0), "a worker read");

        let gdal_pool = pool();
        let gdal_worker = gdal_pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native()));
        let info = GdalPoolReader::from(gdal_worker.clone())
            .raster_info(&params)
            .await
            .unwrap()
            .unwrap();
        let header = ReadHeader {
            info,
            reader: HeaderReader::Gdal,
        };
        blocks
            .headers()
            .put(file_id(&params), header, CacheHint::max_duration());
        for at in corners {
            tile_at::<u8>(&params, at, &gdal_worker, &blocks)
                .await
                .unwrap();
        }
        let stats = gdal_pool.request_stats();
        assert_eq!(
            stats.reads + stats.reads_joined,
            2,
            "the workers read both units"
        );
    }

    /// An uncompressed noise COG of 600 by 600 pixels in 256 pixel blocks on its own range server,
    /// whose units are read with requests of their own, and its dataset with `max_retries`.
    fn noise_file(max_retries: usize) -> (tempfile::TempDir, RangeServer, GdalDatasetParameters) {
        let dir = tempfile::tempdir().unwrap();
        let noise = |i: usize| (i.wrapping_mul(2_654_435_761) >> 7) as u8;
        write_tiff(
            &dir.path().join("a.tif"),
            None,
            (0..600 * 600).map(noise).collect(),
        );
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut params = remote(&server, "a.tif", (600, 600));
        params.properties_mapping = None;
        params.retry = Some(crate::source::gdal_worker_process::GdalRetryOptions { max_retries });
        (dir, server, params)
    }

    /// A reader of `config` whose store does not retry itself, so that each failed request fails
    /// an attempt of the reader.
    fn without_store_retries(mut config: NativeReaderConfig) -> Arc<NativeRasterReader> {
        config.store.bytes.retries.max = 0;
        Arc::new(NativeRasterReader::new(&config))
    }

    /// Pauses that a test would notice: a read that is retried does not end within it.
    fn retries_after_an_hour() -> Backoff {
        Backoff {
            initial_delay: Duration::from_secs(3600),
            max_delay: None,
            max_duration: None,
            ..NativeReaderConfig::test_default().retry
        }
    }

    /// A failing header read and a failing unit read are retried within the dataset's retries,
    /// and give the workers' tiles.
    #[tokio::test]
    async fn it_retries_a_failing_read_within_the_datasets_retries() {
        let (_dir, server, params) = noise_file(3);
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(
            &gdal_worker,
            Some(without_store_retries(NativeReaderConfig::test_default())),
        );

        // the header, then a unit whose blocks were not fetched with it
        for (at, failed) in [([0, 0], 2), ([2, 2], 4)] {
            server.fail_next_gets(2);
            let tile = tile_at::<u8>(&params, at, &gdal_worker, &blocks)
                .await
                .unwrap();
            assert_eq!(server.requests_answered_with_500(), failed, "{at:?}");
            assert!(same_grid(
                &tile.grid_array,
                &gdal_tile::<u8>(&params, at).await.grid_array
            ));
        }
        let stats = pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (0, 0), "a worker read");
    }

    /// A read that still fails after the dataset's retries fails with the store's error, and is
    /// not read by the workers instead.
    #[tokio::test]
    async fn it_gives_up_after_the_datasets_retries() {
        let (_dir, server, params) = noise_file(1);
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(
            &gdal_worker,
            Some(without_store_retries(NativeReaderConfig::test_default())),
        );

        server.fail_next_gets(3);
        let read = tile_at::<u8>(&params, [0, 0], &gdal_worker, &blocks).await;

        assert!(
            matches!(&read, Err(LevelReadError::Failed { source, .. }) if source.to_string().contains("500")),
            "{:?}",
            read.err()
        );
        assert_eq!(server.requests_answered_with_500(), 2, "two attempts");
        let stats = pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (0, 0), "a worker read");
    }

    /// A read beyond the download limit of a read fails at once, and is not read by the workers
    /// instead: it is too large, not a file the reader leaves to GDAL, and retrying does not make
    /// it smaller.
    #[tokio::test]
    async fn it_fails_a_read_over_the_limit_at_once() {
        let (_dir, _server, params) = noise_file(3);
        let mut config = NativeReaderConfig::test_default();
        // more than opening the file fetches, less than a unit
        config.store.bytes.max_bytes_per_read = 100 * 1024;
        config.retry = retries_after_an_hour();
        let native = without_store_retries(config);
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native.clone()));

        let read = tokio::time::timeout(
            Duration::from_secs(30),
            tile_at::<u8>(&params, [0, 0], &gdal_worker, &blocks),
        )
        .await
        .expect("no retry");

        assert!(
            matches!(read, Err(LevelReadError::Failed { .. })),
            "{:?}",
            read.err()
        );
        assert_eq!(pool.request_stats().reads, 0, "a worker read");
        assert!(native.target(&params).is_ok(), "not turned down");
    }

    /// A rate limit that the requests waited out for `rate_limit_timeout` is not waited out again
    /// by the dataset's retries.
    #[tokio::test]
    async fn it_does_not_retry_a_rate_limit() {
        let (dir, _server, mut params) = noise_file(3);
        // no request is ever answered; the stated wait of an hour is beyond the timeout
        let window = geoengine_raster_reader::test_server::FixedWindow {
            requests: 0,
            window: Duration::from_secs(3600),
        };
        let server = RangeServer::start_with_window(dir.path().into(), Duration::ZERO, window);
        params.file_path = server.url("a.tif").into();
        let mut config = NativeReaderConfig::test_default();
        config.store.bytes.retries.rate_limit_timeout = Duration::from_millis(200);
        config.retry = retries_after_an_hour();
        let native = without_store_retries(config);
        let target = native.target(&params).unwrap();

        let read = tokio::time::timeout(
            Duration::from_secs(30),
            native.raster_info(&target, &params),
        )
        .await
        .expect("no retry");

        assert!(
            matches!(read, Err(LevelReadError::Failed { .. })),
            "{:?}",
            read.err()
        );
    }

    /// A missing file is told at once.
    #[tokio::test]
    async fn it_does_not_retry_a_missing_file() {
        let (_dir, server, mut params) = noise_file(3);
        params.file_path = server.url("missing.tif").into();
        params.file_not_found_handling = FileNotFoundHandling::Error;
        let mut config = NativeReaderConfig::test_default();
        config.retry = retries_after_an_hour();
        let native = without_store_retries(config);
        let target = native.target(&params).unwrap();

        let read = tokio::time::timeout(
            Duration::from_secs(30),
            native.raster_info(&target, &params),
        )
        .await
        .expect("no retry");

        assert!(
            matches!(read, Err(LevelReadError::NotFound { .. })),
            "{:?}",
            read.err()
        );
    }

    /// A store may repeat in its answer what was sent, e.g. a token: no level of the report of a
    /// failed read shows the answer's body, nor of the errors of the sources that wrap it.
    #[tokio::test]
    async fn it_keeps_the_answer_of_a_store_out_of_the_error_report() {
        use crate::source::{GdalSourceError, MultiBandGdalSourceError};
        use geoengine_datatypes::error::ErrorReport;
        use httptest::{Expectation, Server, matchers::any, responders::status_code};

        let server = Server::run();
        server.expect(
            Expectation::matching(any())
                .times(1..)
                .respond_with(status_code(400).body("<Token>secret-marker</Token>")),
        );
        let (_dir, _range_server, mut params) = noise_file(0);
        params.file_path = server.url_str("/a.tif").into();
        let native = without_store_retries(NativeReaderConfig::test_default());
        let target = native.target(&params).unwrap();

        let error = native.raster_info(&target, &params).await.unwrap_err();

        assert!(matches!(error, LevelReadError::Failed { .. }), "{error}");
        let reports = [
            ErrorReport::new(&error),
            ErrorReport::new(&GdalSourceError::from(error.clone())),
            ErrorReport::new(&MultiBandGdalSourceError::from(error.clone())),
            ErrorReport::new(&crate::error::Error::from(GdalSourceError::from(error))),
        ];
        for report in reports {
            assert!(!report.to_string().contains("secret-marker"), "{report}");
        }
    }

    /// GDAL reads the overviews next to a local file unless it takes the directory as empty, and
    /// so does the reader.
    #[tokio::test]
    async fn it_reads_the_overviews_next_to_a_local_file_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.tif");
        std::fs::copy(
            test_data!("raster/geotiff_with_mask_from_stream_compressed.tiff"),
            &path,
        )
        .unwrap();
        // a file opened read-only gets its overviews next to it
        gdal::Dataset::open(&path)
            .unwrap()
            .build_overviews("NEAREST", &[2], &[])
            .unwrap();
        assert!(dir.path().join("a.tif.ovr").exists());
        let local = Arc::new(NativeRasterReader::new(&NativeReaderConfig {
            local_files: true,
            ..NativeReaderConfig::test_default()
        }));
        let alone = at(path.to_str().unwrap(), (600, 600));
        let mut looking = alone.clone();
        looking.gdal_config_options = Some(vec![(READDIR_ON_OPEN.to_string(), "NO".to_string())]);
        for (params, levels) in [(&alone, 1), (&looking, 2)] {
            let target = local.target(params).unwrap();
            let info = local.raster_info(&target, params).await.unwrap().unwrap();
            assert_eq!(info.levels.len(), levels);
            let with_gdal = tiles(params, 2, &pool(), None).await;
            let natively_pool = pool();
            let natively = tiles(params, 2, &natively_pool, Some(local.clone())).await;
            assert_eq!(natively_pool.request_stats().headers, 0, "{levels}");
            assert_eq!(natively.len(), with_gdal.len());
            for (native_tile, gdal_tile) in natively.iter().zip(&with_gdal) {
                assert_eq!(native_tile.grid_array, gdal_tile.grid_array, "{levels}");
            }
        }
    }

    /// The files next to a local file are looked for when its header is read, not on each read:
    /// a file next to it that turns up while its header is cached is not seen.
    #[tokio::test]
    async fn it_checks_the_sidecars_of_a_local_file_once_per_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.tiff");
        std::fs::copy(
            test_data!("raster/geotiff_with_mask_from_stream_compressed.tiff"),
            &path,
        )
        .unwrap();
        let mut params = at(path.to_str().unwrap(), (600, 600));
        // where GDAL looks for files next to it
        params.gdal_config_options = Some(vec![(READDIR_ON_OPEN.to_string(), "FALSE".to_string())]);
        let local = Arc::new(NativeRasterReader::new(&NativeReaderConfig {
            local_files: true,
            ..NativeReaderConfig::test_default()
        }));
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(local));

        tile_at::<u8>(&params, [0, 0], &gdal_worker, &blocks)
            .await
            .unwrap();
        std::fs::write(
            dir.path().join("a.tiff.aux.xml"),
            "<PAMDataset><PAMRasterBand band=\"1\"><NoDataValue>1</NoDataValue></PAMRasterBand></PAMDataset>",
        )
        .unwrap();
        // another unit
        tile_at::<u8>(&params, [2, 2], &gdal_worker, &blocks)
            .await
            .unwrap();
        let stats = pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (0, 0), "a worker read");
    }

    /// Whether the native reader read the cached header of the file of `params` in `blocks`.
    fn native_header(blocks: &BlockIo, params: &GdalDatasetParameters) -> bool {
        let header = blocks
            .headers()
            .get(&crate::source::gdal_read::file_id(params));
        header.expect("a cached header").reader.is_native()
    }

    /// The tile at `at` of the file of `params`, as the workers read it.
    async fn gdal_tile<T>(params: &GdalDatasetParameters, at: [isize; 2]) -> RasterTile2D<T>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let gdal_worker = pool().get_gdal_worker();
        tile_at::<T>(params, at, &gdal_worker, &block_io(&gdal_worker, None))
            .await
            .unwrap()
    }

    /// Holds a refused decode until the test says so.
    struct Gate {
        tile: u32,
        entered: std::sync::mpsc::SyncSender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    /// Decodes JPEG 2000 tiles with `OpenJpeg`, but refuses the tiles `refused` as a file the
    /// reader does not support: a refusal that depends on the file, found in a block read.
    struct RefusingDecoder {
        decoder: OpenJpeg,
        refused: Vec<u32>,
        gate: Option<Gate>,
    }

    impl geoengine_raster_reader::TileDecoder for RefusingDecoder {
        fn decode(
            &self,
            location: &str,
            codestream: &[u8],
            tile: u32,
            reduce: u32,
        ) -> geoengine_raster_reader::Result<geoengine_raster_reader::DecodedTile> {
            if let Some(gate) = self.gate.as_ref().filter(|gate| gate.tile == tile) {
                gate.entered.send(()).unwrap();
                gate.release.lock().unwrap().recv().unwrap();
            }
            if self.refused.contains(&tile) {
                return Err(ReaderError::Unsupported {
                    what: format!("tile {tile} in a test"),
                });
            }
            geoengine_raster_reader::TileDecoder::decode(
                &self.decoder,
                location,
                codestream,
                tile,
                reduce,
            )
        }
    }

    /// A JPEG 2000 file of 3 by 3 tiles of 256 px on a server, and a native reader that refuses
    /// the tiles `refused`. The tile [r, c] of 256 px reads the unit with the tile 3 r + c.
    fn file_with_refused_tiles(
        refused: Vec<u32>,
        gate: Option<Gate>,
    ) -> (
        tempfile::TempDir,
        RangeServer,
        GdalDatasetParameters,
        Arc<NativeRasterReader>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        write_jp2(dir.path(), "a.jp2", "TILEPARTS=DISABLED", 1);
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut params = remote(&server, "a.jp2", (600, 600));
        params.properties_mapping = None;
        let decoder = RefusingDecoder {
            decoder: OpenJpeg::with_threads(NonZeroU16::MIN),
            refused,
            gate,
        };
        let native = Arc::new(NativeRasterReader::with_jp2_decoder(
            &NativeReaderConfig::test_default(),
            Arc::new(decoder),
        ));
        (dir, server, params, native)
    }

    /// Two datasets on a file whose headers the native reader read, and a read of the first
    /// that the reader then refuses, in another unit: a refusal that depends on the file.
    struct RefusedFile {
        _dir: tempfile::TempDir,
        _server: RangeServer,
        params: GdalDatasetParameters,
        /// another dataset on the file, whose native header is cached too
        other: GdalDatasetParameters,
        pool: Arc<GdalProcessPool>,
        native: Arc<NativeRasterReader>,
        blocks: BlockIo,
        /// the tile [2, 2] of the refused read
        refused: RasterTile2D<u8>,
    }

    async fn refuse_a_tile() -> RefusedFile {
        let (dir, server, params, native) = file_with_refused_tiles(vec![8], None);
        let mut other = params.clone();
        other.no_data_value = Some(1.);
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native.clone()));
        for dataset in [&params, &other] {
            tile_at::<u8>(dataset, [0, 0], &gdal_worker, &blocks)
                .await
                .unwrap();
            assert!(native_header(&blocks, dataset), "the native header");
        }
        let refused = tile_at::<u8>(&params, [2, 2], &gdal_worker, &blocks).await;
        RefusedFile {
            _dir: dir,
            _server: server,
            params,
            other,
            pool,
            native,
            blocks,
            refused: refused.unwrap(),
        }
    }

    /// A late refusal that depends on the file: the read gives the workers' pixels, the
    /// workers' header replaces the native one, and the workers read the file from then on.
    #[tokio::test]
    async fn it_reads_a_file_with_gdal_after_a_late_refusal() {
        let file = refuse_a_tile().await;
        let (params, blocks) = (&file.params, &file.blocks);
        assert!(same_grid(
            &file.refused.grid_array,
            &gdal_tile::<u8>(params, [2, 2]).await.grid_array
        ));
        assert!(!native_header(blocks, params), "the workers' header");
        let stats = file.pool.request_stats();
        assert_eq!(stats.headers, 1, "the workers read the header again");

        // a unit whose tiles the native reader would read
        let gdal_worker = file.pool.get_gdal_worker();
        let other = tile_at::<u8>(params, [0, 2], &gdal_worker, blocks).await;
        assert!(same_grid(
            &other.unwrap().grid_array,
            &gdal_tile::<u8>(params, [0, 2]).await.grid_array
        ));
        let after = file.pool.request_stats();
        assert_eq!(after.headers, 1);
        assert!(after.reads > stats.reads, "the workers read it");
    }

    /// A TIFF in blocks of 128 whose block (1, 1) decodes to 10 bytes: a valid DEFLATE stream
    /// in the place of the block's own.
    fn write_tiff_with_a_short_block(path: &std::path::Path) {
        use gdal::raster::{Buffer, RasterCreationOptions};
        use gdal::{Dataset, DriverManager, Metadata};
        use std::io::{Seek, Write};
        let memory = DriverManager::get_driver_by_name("MEM").unwrap();
        let mut dataset = memory
            .create_with_band_type::<u8, _>("", 600, 600, 1)
            .unwrap();
        dataset
            .set_geo_transform(&[-10., 0.1, 0., 80., 0., -0.1])
            .unwrap();
        let data = (0..600 * 600_usize).map(|i| (i % 251) as u8).collect();
        let mut raster = dataset.rasterband(1).unwrap();
        raster
            .write((0, 0), (600, 600), &mut Buffer::new((600, 600), data))
            .unwrap();
        let options = [
            "TILED=YES",
            "BLOCKXSIZE=128",
            "BLOCKYSIZE=128",
            "COMPRESS=DEFLATE",
        ];
        let options = RasterCreationOptions::from_iter(options.map(str::to_string));
        let driver = DriverManager::get_driver_by_name("GTiff").unwrap();
        drop(dataset.create_copy(&driver, path, &options).unwrap());

        let dataset = Dataset::open(path).unwrap();
        let band = dataset.rasterband(1).unwrap();
        let tag =
            |name: &str| -> u64 { band.metadata_item(name, "TIFF").unwrap().parse().unwrap() };
        let (offset, size) = (tag("BLOCK_OFFSET_1_1"), tag("BLOCK_SIZE_1_1"));
        // zlib, one stored block of ten 7s, Adler-32
        let short = [
            0x78, 0x01, 0x01, 0x0a, 0x00, 0xf5, 0xff, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 0x01, 0x8b,
            0x00, 0x47,
        ];
        assert!((short.len() as u64) < size);
        let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.seek(std::io::SeekFrom::Start(offset)).unwrap();
        file.write_all(&short).unwrap();
    }

    /// A block that decodes to fewer pixels than its level states, in a tile of several blocks:
    /// the native reader refuses the file at the block read, and the read gives what the workers
    /// give for the file, never zeros in the block's place.
    #[tokio::test]
    async fn it_leaves_a_cog_with_a_short_block_to_gdal() {
        let dir = tempfile::tempdir().unwrap();
        write_tiff_with_a_short_block(&dir.path().join("short.tif"));
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let params = remote(&server, "short.tif", (600, 600));
        let native = native();
        let (native_pool, gdal_pool) = (pool(), pool());
        let gdal_worker = native_pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native.clone()));

        let read = tile_at::<u8>(&params, [0, 0], &gdal_worker, &blocks).await;
        let gdal_worker = gdal_pool.get_gdal_worker();
        let gdal_blocks = block_io(&gdal_worker, None);
        let gdal = tile_at::<u8>(&params, [0, 0], &gdal_worker, &gdal_blocks).await;
        match (read, gdal) {
            (Ok(read), Ok(gdal)) => assert!(same_grid(&read.grid_array, &gdal.grid_array)),
            (Err(_), Err(_)) => {}
            (read, gdal) => panic!("{read:?} where the workers give {gdal:?}"),
        }
        assert!(native.target(&params).is_err(), "turned down");
        assert!(native_pool.request_stats().reads > 0, "the workers read it");
    }

    /// A late refusal that depends on the file turns the file down for every dataset on it, also
    /// for one whose native header is cached.
    #[tokio::test]
    async fn it_turns_down_a_file_for_every_dataset_after_a_file_refusal() {
        let file = refuse_a_tile().await;
        assert!(file.native.target(&file.params).is_err(), "turned down");
        let before = file.pool.request_stats();
        let gdal_worker = file.pool.get_gdal_worker();
        // a unit whose tiles the native reader would read
        let read = tile_at::<u8>(&file.other, [0, 2], &gdal_worker, &file.blocks).await;
        assert!(same_grid(
            &read.unwrap().grid_array,
            &gdal_tile::<u8>(&file.other, [0, 2]).await.grid_array
        ));
        assert!(
            !native_header(&file.blocks, &file.other),
            "the workers' header"
        );
        let after = file.pool.request_stats();
        assert_eq!(after.headers, before.headers + 1);
        assert!(after.reads > before.reads, "the workers read it");
    }

    /// Two reads of a file at the same time with its native header, both refused: the second
    /// meets its refusal after the first cached the workers' header, and reads with that one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_keeps_the_gdal_header_of_a_read_that_met_a_refusal_first() {
        use std::sync::mpsc::sync_channel;
        let (entered, entered_rx) = sync_channel(1);
        let (release, release_rx) = sync_channel(1);
        let gate = Gate {
            tile: 2,
            entered,
            release: std::sync::Mutex::new(release_rx),
        };
        let (_dir, _server, params, native) = file_with_refused_tiles(vec![2, 8], Some(gate));
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native));
        tile_at::<u8>(&params, [0, 0], &gdal_worker, &blocks)
            .await
            .unwrap();

        // the first waits in the decode of its refused tile
        let first = tokio::spawn({
            let (params, gdal_worker, blocks) =
                (params.clone(), gdal_worker.clone(), blocks.clone());
            async move { tile_at::<u8>(&params, [0, 2], &gdal_worker, &blocks).await }
        });
        tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
            .await
            .unwrap();
        // the second meets its refusal and caches the workers' header
        let second = tile_at::<u8>(&params, [2, 2], &gdal_worker, &blocks).await;
        assert!(!native_header(&blocks, &params), "the workers' header");
        release.send(()).unwrap();
        let first = first.await.unwrap();

        assert!(same_grid(
            &first.unwrap().grid_array,
            &gdal_tile::<u8>(&params, [0, 2]).await.grid_array
        ));
        assert!(same_grid(
            &second.unwrap().grid_array,
            &gdal_tile::<u8>(&params, [2, 2]).await.grid_array
        ));
        assert!(!native_header(&blocks, &params), "the workers' header");
        let stats = pool.request_stats();
        assert_eq!(
            stats.headers + stats.headers_joined,
            1,
            "the workers' header once"
        );
    }

    /// A late refusal that depends on the dataset: its sample type is not the file's. The read
    /// gives the workers' pixels and the dataset reads with their header from then on, but the
    /// file is not turned down.
    #[tokio::test]
    async fn it_reads_a_file_of_another_sample_type_with_gdal() {
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let file = "cloud_optimized_geotiff_from_stream_compressed.tiff";
        let params = remote(&server, file, (600, 600));
        let native = native();
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native.clone()));

        // a file of bytes, read as `u16`
        let read = tile_at::<u16>(&params, [0, 0], &gdal_worker, &blocks).await;
        assert!(same_grid(
            &read.unwrap().grid_array,
            &gdal_tile::<u16>(&params, [0, 0]).await.grid_array
        ));
        assert!(native.target(&params).is_ok(), "not turned down");
        assert!(!native_header(&blocks, &params), "the workers' header");
        let stats = pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (1, 1));

        let read = tile_at::<u16>(&params, [2, 2], &gdal_worker, &blocks).await;
        assert!(same_grid(
            &read.unwrap().grid_array,
            &gdal_tile::<u16>(&params, [2, 2]).await.grid_array
        ));
        let stats = pool.request_stats();
        assert_eq!((stats.headers, stats.reads), (1, 2), "no native read first");
    }

    /// After a refusal that depends on one dataset, another dataset on the same file is still
    /// read natively.
    #[tokio::test]
    async fn it_reads_other_datasets_of_a_file_natively_after_a_dataset_refusal() {
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let file = "cloud_optimized_geotiff_from_stream_compressed.tiff";
        let params = remote(&server, file, (600, 600));
        let pool = pool();
        let gdal_worker = pool.get_gdal_worker();
        let blocks = block_io(&gdal_worker, Some(native()));
        tile_at::<u16>(&params, [0, 0], &gdal_worker, &blocks)
            .await
            .unwrap();
        let refused = pool.request_stats();

        let mut other = params.clone();
        other.properties_mapping = None;
        tile_at::<u8>(&other, [0, 0], &gdal_worker, &blocks)
            .await
            .unwrap();
        assert!(native_header(&blocks, &other), "the native header");
        let stats = pool.request_stats();
        assert_eq!(
            (stats.headers, stats.reads),
            (refused.headers, refused.reads)
        );
    }

    #[tokio::test]
    async fn it_reads_a_missing_file_as_no_data() {
        let server = RangeServer::start(test_data!("raster").into(), Duration::ZERO);
        let params = remote(&server, "missing.tif", (600, 600));
        let pool = pool();
        let natively = tiles(&params, 1, &pool, Some(native())).await;
        assert!(natively.iter().all(|tile| tile.grid_array.is_empty()));
        assert_eq!(pool.request_stats().headers, 0);
    }

    #[test]
    fn it_names_the_server_settings_with_which_gdal_may_read_otherwise() {
        let options = [
            "GDAL_HTTP_PROXY",
            "https_proxy",
            "gdal_http_headers",
            "AWS_REGION",
            "GTIFF_HONOUR_NEGATIVE_SCALEY",
            "GDAL_CACHEMAX",
            "GDAL_DISABLE_READDIR_ON_OPEN",
            "OPJ_TILE_SEARCH",
            "LD_LIBRARY_PATH",
            "GDAL_DATA",
            "RUST_LOG",
            "TMPDIR",
            "GDAL_HTTP_MAX_CONNECTIONS",
        ]
        .map(|key| (key.to_string(), "x".to_string()));
        let ignored = |environment| {
            NativeRasterReader::ignored_server_settings(
                options.iter().map(|(k, v)| (k, v)),
                environment,
            )
        };
        assert_eq!(
            ignored(false),
            [
                "GDAL_HTTP_PROXY",
                "https_proxy",
                "gdal_http_headers",
                "LD_LIBRARY_PATH",
                "RUST_LOG",
                "TMPDIR"
            ],
            "worker options"
        );
        assert_eq!(
            ignored(true),
            [
                "GDAL_HTTP_PROXY",
                "gdal_http_headers",
                "AWS_REGION",
                "GTIFF_HONOUR_NEGATIVE_SCALEY",
                "GDAL_DISABLE_READDIR_ON_OPEN"
            ],
            "environment"
        );
    }

    #[test]
    fn it_leaves_files_to_gdal_whose_mapped_metadata_it_does_not_read() {
        let native = native();
        let mapped = |path: &str, domain: Option<&str>, key: &str| {
            let key = RasterPropertiesKey {
                domain: domain.map(str::to_string),
                key: key.to_string(),
            };
            GdalDatasetParameters {
                properties_mapping: Some(vec![GdalMetadataMapping {
                    source_key: key.clone(),
                    target_type: RasterPropertiesEntryType::String,
                    target_key: key,
                }]),
                ..at(path, (1, 1))
            }
        };
        let reads = |p: &GdalDatasetParameters| native.target_or_reason(p).is_ok();

        assert!(reads(&mapped(
            "https://h.example/a.tif",
            None,
            "AREA_OR_POINT"
        )));
        assert!(reads(&mapped(
            "https://h.example/a.tif",
            Some(""),
            "CLOUD_COVER"
        )));
        assert!(!reads(&mapped(
            "https://h.example/a.tif",
            None,
            "TIFFTAG_DATETIME"
        )));
        assert!(!reads(&mapped(
            "https://h.example/a.tif",
            Some("IMAGE_STRUCTURE"),
            "COMPRESSION"
        )));
        assert!(!reads(&mapped(
            "https://h.example/a.jp2",
            None,
            "AREA_OR_POINT"
        )));
        let unmapped = GdalDatasetParameters {
            properties_mapping: None,
            ..mapped("https://h.example/a.jp2", None, "x")
        };
        assert!(reads(&unmapped));
    }

    #[test]
    fn it_reads_jpeg_2000_only_from_trusted_hosts() {
        let reader = |trusted: &[&str]| {
            NativeRasterReader::new(&NativeReaderConfig {
                jp2_decoding: Jp2Decoding {
                    trusted_hosts: trusted.iter().map(|h| (*h).to_string()).collect(),
                    ..NativeReaderConfig::test_default().jp2_decoding
                },
                ..NativeReaderConfig::test_default()
            })
        };
        let s3 = |endpoint: Option<&str>| GdalDatasetParameters {
            gdal_config_options: Some(
                [
                    ("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR"),
                    ("AWS_NO_SIGN_REQUEST", "YES"),
                    ("AWS_REGION", "eu-central-1"),
                ]
                .into_iter()
                .chain(endpoint.map(|e| ("AWS_S3_ENDPOINT", e)))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ),
            properties_mapping: None,
            ..at("/vsis3/bucket/a.jp2", (1, 1))
        };
        let reads =
            |r: &NativeRasterReader, p: &GdalDatasetParameters| r.target_or_reason(p).is_ok();
        let web = at("https://Data.Example:8443/a.jp2", (1, 1));
        let other = GdalDatasetParameters {
            properties_mapping: None,
            ..at("https://evil.example/a.jp2", (1, 1))
        };
        let web = GdalDatasetParameters {
            properties_mapping: None,
            ..web
        };

        assert!(!reads(&reader(&[]), &web), "no host is trusted by default");
        let without_option = GdalDatasetParameters {
            gdal_open_options: None,
            ..web.clone()
        };
        assert!(reads(&reader(&["*"]), &without_option));
        let with_another = GdalDatasetParameters {
            gdal_open_options: Some(vec![
                USE_TILE_AS_BLOCK.to_string(),
                "1BIT_ALPHA=YES".to_string(),
            ]),
            ..web.clone()
        };
        assert_eq!(
            reader(&["*"]).target_or_reason(&with_another).err(),
            Some("open options")
        );
        assert!(reads(&reader(&["*"]), &web));
        let some = reader(&["data.example:8443", "EODATA.example", "s3://bucket"]);
        assert!(reads(&some, &web), "host and port, in any case");
        assert!(!reads(&some, &other));
        assert!(reads(&some, &s3(Some("eodata.example"))), "an S3 endpoint");
        assert!(!reads(&some, &s3(Some("mirror.example"))));
        assert!(reads(&some, &s3(None)), "the bucket without an endpoint");
        assert!(
            !reads(&reader(&["bucket"]), &s3(None)),
            "a host of its name"
        );
        let local = |trusted: &[&str]| {
            let mut reader = reader(trusted);
            reader.local_files = true;
            reader
        };
        let file = GdalDatasetParameters {
            gdal_config_options: None,
            properties_mapping: None,
            ..at("/data/uploads/a.jp2", (1, 1))
        };
        assert!(!reads(&local(&["*"]), &file), "uploads are local files");
        assert!(reads(&local(&["local"]), &file));
        assert!(!reads(&reader(&["local"]), &file), "without local_files");
        // other formats are decoded by Rust code and need no trust
        let tif = GdalDatasetParameters {
            properties_mapping: None,
            ..at("https://evil.example/a.tif", (1, 1))
        };
        assert!(reads(&reader(&[]), &tif));
    }

    /// `j2k-native` is Rust code, as the COG decoders: files of every host, and local files with
    /// `local_files`.
    #[test]
    fn it_reads_jpeg_2000_of_every_host_with_j2k_native() {
        let rust = |local_files: bool| {
            let mut reader = NativeRasterReader::new(&NativeReaderConfig {
                jp2_decoding: Jp2Decoding {
                    decoder: Jp2Decoder::J2kNative,
                    ..NativeReaderConfig::test_default().jp2_decoding
                },
                ..NativeReaderConfig::test_default()
            });
            reader.local_files = local_files;
            reader
        };
        let reads =
            |r: &NativeRasterReader, p: &GdalDatasetParameters| r.target_or_reason(p).is_ok();
        let other = GdalDatasetParameters {
            properties_mapping: None,
            ..at("https://evil.example/a.jp2", (1, 1))
        };
        let file = GdalDatasetParameters {
            gdal_config_options: None,
            properties_mapping: None,
            ..at("/data/uploads/a.jp2", (1, 1))
        };
        assert!(reads(&rust(false), &other));
        assert!(reads(&rust(true), &file));
        assert!(!reads(&rust(false), &file), "without local_files");
    }

    /// Why a file is left to GDAL.
    #[test]
    fn it_says_why_it_leaves_a_file_to_gdal() {
        let native = native();
        let why = |params: &GdalDatasetParameters| native.target_or_reason(params).err().unwrap();
        let remote = || GdalDatasetParameters {
            properties_mapping: None,
            ..at("https://h.example/a.tif", (1, 1))
        };
        assert!(native.target_or_reason(&remote()).is_ok());

        let mut options = remote();
        options.gdal_open_options = Some(vec!["NUM_THREADS=2".to_string()]);
        assert_eq!(why(&options), "open options");
        let mut headers = remote();
        headers.gdal_config_options =
            Some(vec![("GDAL_HTTP_HEADERS".to_string(), "X: y".to_string())]);
        assert_eq!(why(&headers), "a GDAL config option it does not know");
        let mut readdir = remote();
        readdir.gdal_config_options = Some(vec![(
            "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
            "TRUE".to_string(),
        )]);
        assert_eq!(
            why(&readdir),
            "a remote file with files next to it that GDAL looks for; `GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR` reads it alone"
        );
        let s3 = GdalDatasetParameters {
            properties_mapping: None,
            ..at("/vsis3/bucket/a.tif", (1, 1))
        };
        assert_eq!(why(&s3), "S3 credentials that the options do not state");
        let keys = |path: &str, more: &[(&str, &str)]| GdalDatasetParameters {
            gdal_config_options: Some(
                [
                    ("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR"),
                    ("AWS_NO_SIGN_REQUEST", "YES"),
                ]
                .iter()
                .chain(more)
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ),
            ..at(path, (1, 1))
        };
        assert_eq!(
            why(&keys("/vsis3/bucket/a.tif", &[])),
            "an S3 bucket without a region or endpoint in the options"
        );
        let region = [("AWS_REGION", "eu-central-1")];
        // an option that changes no byte GDAL reads
        let harmless = [
            ("AWS_REGION", "eu-central-1"),
            ("CPL_VSIL_CURL_CHUNK_SIZE", "65536"),
        ];
        let (location, _) = native
            .target_or_reason(&keys("/vsis3/bucket/a%20b.tif", &harmless))
            .ok()
            .unwrap();
        assert_eq!(
            location.to_string(),
            "s3://bucket/a%20b.tif",
            "the key as it is"
        );
        let by_path = |virtual_hosted_style| {
            let options = StoreOptions {
                region: Some("eu-central-1".to_string()),
                skip_signature: true,
                virtual_hosted_style,
                ..StoreOptions::default()
            };
            Location::parse("s3://data.example.org/a.tif", options)
                .unwrap()
                .alone()
        };
        let dotted = keys("/vsis3/data.example.org/a.tif", &region);
        let (location, _) = native.target_or_reason(&dotted).ok().unwrap();
        assert_eq!(
            location,
            by_path(false),
            "GDAL asks by path for a bucket with dots"
        );
        let mut virtual_hosting = dotted;
        virtual_hosting
            .gdal_config_options
            .as_mut()
            .unwrap()
            .push(("AWS_VIRTUAL_HOSTING".to_string(), "TRUE".to_string()));
        let (location, _) = native.target_or_reason(&virtual_hosting).ok().unwrap();
        assert_eq!(location, by_path(true), "unless the options say otherwise");

        let local = GdalDatasetParameters {
            properties_mapping: None,
            ..at("/data/a.tif", (1, 1))
        };
        assert_eq!(why(&local), "a local file");
        let other = GdalDatasetParameters {
            properties_mapping: None,
            ..at("https://h.example/a.nc", (1, 1))
        };
        assert_eq!(why(&other), "not a listed format");
    }

    /// GDAL's rules for the S3 options, the dataset's before the workers' (which the settings
    /// name in lower case): a scheme in the endpoint decides over `AWS_HTTPS`, every value but a
    /// "no" is true, and `AWS_DEFAULT_REGION` goes before `AWS_REGION`.
    #[test]
    fn it_takes_the_s3_options_as_gdal_does() {
        let workers = [
            ("aws_access_key_id", "worker-id"),
            ("aws_secret_access_key", "worker-secret"),
            ("aws_s3_endpoint", "127.0.0.1:9000"),
            ("Aws_Https", "NO"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let native = NativeRasterReader::new(&NativeReaderConfig::test_default())
            .with_worker_options(workers.iter().map(|(k, v)| (k, v)));
        let location = |options: &[(&str, &str)]| {
            let options = [("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")]
                .iter()
                .chain(options)
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            let params = GdalDatasetParameters {
                gdal_config_options: Some(options),
                properties_mapping: None,
                ..at("/vsis3/bucket/a.tif", (1, 1))
            };
            native.target_or_reason(&params).ok().unwrap().0
        };
        let expected = |options| {
            Location::parse("s3://bucket/a.tif", options)
                .unwrap()
                .alone()
        };
        let of_workers = StoreOptions {
            endpoint: Some("http://127.0.0.1:9000".to_string()),
            access_key_id: Some("worker-id".to_string()),
            secret_access_key: Some("worker-secret".to_string()),
            virtual_hosted_style: true,
            allow_http: true,
            ..StoreOptions::default()
        };
        assert_eq!(location(&[]), expected(of_workers.clone()));
        let keys = [
            ("AWS_ACCESS_KEY_ID", "id"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
        ];
        let with_keys = StoreOptions {
            access_key_id: Some("id".to_string()),
            secret_access_key: Some("secret".to_string()),
            ..of_workers.clone()
        };
        assert_eq!(location(&keys), expected(with_keys), "the dataset's keys");

        let https = StoreOptions {
            endpoint: Some("https://127.0.0.1:9000".to_string()),
            allow_http: false,
            ..of_workers.clone()
        };
        assert_eq!(location(&[("AWS_HTTPS", "YES")]), expected(https));
        let scheme = [
            ("AWS_HTTPS", "YES"),
            ("AWS_S3_ENDPOINT", "http://minio:9000"),
        ];
        let http = StoreOptions {
            endpoint: Some("http://minio:9000".to_string()),
            ..of_workers.clone()
        };
        assert_eq!(location(&scheme), expected(http), "the endpoint's scheme");
        let options = [
            ("AWS_NO_SIGN_REQUEST", "Y"),
            ("AWS_VIRTUAL_HOSTING", "off"),
            ("AWS_DEFAULT_REGION", "eu-1"),
            ("AWS_REGION", "us-1"),
        ];
        let flags = StoreOptions {
            skip_signature: true,
            virtual_hosted_style: false,
            region: Some("eu-1".to_string()),
            ..of_workers.clone()
        };
        assert_eq!(location(&options), expected(flags));
        let regions = [("AWS_DEFAULT_REGION", ""), ("AWS_REGION", "us-1")];
        let region = StoreOptions {
            region: Some("us-1".to_string()),
            ..of_workers
        };
        assert_eq!(location(&regions), expected(region));
    }

    /// Credentials never show in `Debug`, which errors and logs may print.
    #[test]
    fn it_does_not_show_credentials() {
        let workers = [("AWS_SECRET_ACCESS_KEY", "worker-secret")]
            .map(|(k, v)| (k.to_string(), v.to_string()));
        let native = NativeRasterReader::new(&NativeReaderConfig::test_default())
            .with_worker_options(workers.iter().map(|(k, v)| (k, v)));
        let params = GdalDatasetParameters {
            gdal_config_options: Some(
                [
                    ("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR"),
                    ("AWS_ACCESS_KEY_ID", "the-id"),
                    ("AWS_SESSION_TOKEN", "the-token"),
                    ("AWS_REGION", "eu-1"),
                ]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .to_vec(),
            ),
            properties_mapping: None,
            ..at("/vsis3/bucket/a.tif", (1, 1))
        };
        let target = native.target(&params).unwrap();
        let shown = format!("{target:?} {native:?}");
        for secret in ["worker-secret", "the-id", "the-token"] {
            assert!(!shown.contains(secret));
        }
    }
}
