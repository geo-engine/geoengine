//! Block reads of rasters without GDAL, through `geoengine-raster-reader`.
//!
//! [`NativeRasterReader`] is one of the two readers of block reads, next to the GDAL workers; it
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
use crate::source::level_reader::{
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
use geoengine_raster_reader::{
    Block, BlockRead, Error as ReaderError, Header, Jp2, Location, RasterFile, RasterStore,
    RateLimited, ReadStats, Tiff, to_usize,
};
pub use geoengine_raster_reader::{
    ByteSourceConfig, Fetch, HeaderLimits, PacePer, RasterStoreConfig, Retries,
};
use num::FromPrimitive;
use rayon::ThreadPool;
use serde::Deserialize;
use std::num::{NonZeroU64, NonZeroUsize};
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
    /// how long a file the reader cannot read is read with GDAL before it is tried again
    pub fallback_ttl: Duration,
    /// Whether it also reads local files (plain absolute paths). Block reads send it local files
    /// only if they read them through blocks (`block_reads = "on"`).
    pub local_files: bool,
    /// The pauses and time limit of retrying a read that failed for a while, as the GDAL workers
    /// retry (`WorkerRetryConfig::backoff`), as often as the read's dataset says.
    pub retry: Backoff,
}

/// Reads rasters for block reads without the GDAL workers: remote ones, and local ones if the
/// settings say so. One per server.
pub struct NativeRasterReader {
    store: RasterStore,
    formats: Vec<NativeFormat>,
    /// the workers' GDAL config options that it follows after a dataset's own, as GDAL does
    worker_options: Vec<(String, String)>,
    /// files it turned down, which it does not try again for a while
    turned_down: moka::future::Cache<Location, ()>,
    /// files whose decode did not end in time, whose block reads fail for as long
    timed_out: moka::future::Cache<Location, ()>,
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
            ["AWS_", "GDAL_", "CPL_", "VSI", "GTIFF_", "JP2OPENJPEG_"]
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
    /// client's proxy variables). JPEG 2000 tiles decode with `j2k-native`.
    pub fn new(config: &NativeReaderConfig) -> Self {
        let remembered = || {
            moka::future::Cache::builder()
                .time_to_live(config.fallback_ttl)
                .max_capacity(config.remembered_files)
                // moka's default keeps a new entry out of a full cache
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build()
        };
        Self {
            store: RasterStore::new(config.store),
            formats: config.formats.clone(),
            turned_down: remembered(),
            timed_out: remembered(),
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
        self.timed_out.invalidate_all();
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
                        NativeFormat::Tif => self.header_in::<Tiff>(params, location).await,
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
    /// native size and without resampling, decoded in `thread_pool`, the query's. `window` is in
    /// the level's pixels, in stored row order.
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
        thread_pool: &Arc<ThreadPool>,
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
            // a file whose decode did not end in time would hold a decode again
            if self.timed_out.contains_key(&target.location) {
                let again_after = self.timed_out.policy().time_to_live().unwrap_or_default();
                return Err(LevelReadError::failed(
                    params,
                    format!(
                        "a decode of the file did not end within max_decode_seconds in an earlier \
                         read; its block reads fail for up to {again_after:?} \
                         (fallback_ttl_seconds) from then"
                    ),
                ));
            }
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
                        NativeFormat::Tif => {
                            self.read_in::<Tiff>(params, location, request, thread_pool)
                                .await
                        }
                        NativeFormat::Jp2 => {
                            self.read_in::<Jp2>(params, location, request, thread_pool)
                                .await
                        }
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
    /// the attempts on the current span. No jitter, on purpose: the reads that failed on one
    /// request retry at the same time and share their requests again.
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
        thread_pool: &Arc<ThreadPool>,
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
            let read = file.read_blocks(
                &self.store,
                thread_pool,
                plan.band,
                plan.level,
                columns,
                rows,
            );
            let BlockRead { block, stats } = match read.await {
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
        remember(
            &self.turned_down,
            location,
            reason,
            "left to GDAL for a while",
        )
        .await
    }
}

/// Remembers `location` in `files`, and logs `outcome` with `reason` once per file: of reads that
/// remember it at the same time, only the one that does logs. Says whether this call did.
async fn remember(
    files: &moka::future::Cache<Location, ()>,
    location: Location,
    reason: &(dyn std::fmt::Display + Sync),
    outcome: &str,
) -> bool {
    let fresh = files.entry_by_ref(&location).or_insert(()).await.is_fresh();
    if fresh {
        tracing::info!(
            target: "native_raster_read",
            file = %location,
            %reason,
            "{outcome}"
        );
    }
    fresh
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
    let (block_width, block_height) = (level_info.block.width, level_info.block.height);
    let columns = x0 / block_width..(x0 + width - 1) / block_width + 1;
    let rows = y0 / block_height..(y0 + height - 1) / block_height + 1;
    Ok(ReadPlan {
        band,
        level,
        crop: Crop {
            x: to_usize(x0 - columns.start * block_width.get()),
            y: to_usize(y0 - rows.start * block_height.get()),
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
            // what the reader cannot read, another source may; a panic may be a decoder's bug on
            // a file GDAL reads, and the workers run GDAL apart from the server
            ReaderError::Unsupported { .. }
            | ReaderError::Invalid { .. }
            | ReaderError::Tiff { .. }
            | ReaderError::Panicked { .. }
            | ReaderError::InvalidLocation { .. } => {
                self.turn_down(location.clone(), &error).await;
                Err(LevelReadError::declined(params, error))
            }
            // a limit of the file: its next reads would decode as long
            ReaderError::DecodeTimedOut { .. } => {
                let reason = &error;
                remember(
                    &self.timed_out,
                    location.clone(),
                    reason,
                    "fails for a while",
                )
                .await;
                Err(LevelReadError::failed(params, error))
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
/// nor a client error other than a timeout (4xx but 408), whose answer does not change, nor a
/// read over a limit, a missing file, a denied access or a file the reader refuses.
fn is_temporary(error: &LevelReadError) -> bool {
    let LevelReadError::Failed { source, .. } = error else {
        return false;
    };
    match source.downcast_ref::<ReaderError>() {
        Some(error @ ReaderError::Store { .. }) => {
            let is_client_error = error
                .http_status()
                .is_some_and(|status| (400..500).contains(&status) && status != 408);
            error.rate_limit_status().is_none() && !is_client_error
        }
        Some(ReaderError::Transient { .. }) => true,
        _ => false,
    }
}

/// The band of `params` in the file, from 0. A band the file does not have is an error: GDAL
/// counts the bands the same way and fails such a read, too.
fn band_of(header: &Header, params: &GdalDatasetParameters) -> Result<u16, LevelReadError> {
    params
        .rasterband_channel
        .checked_sub(1)
        .and_then(|band| u16::try_from(band).ok())
        .filter(|&band| band < header.bands.get())
        .ok_or_else(|| {
            LevelReadError::failed(
                params,
                format!(
                    "the dataset reads band {}, the file has {} bands",
                    params.rasterband_channel, header.bands
                ),
            )
        })
}

/// A mask from an alpha band only where the dataset allows it; else an error, as from the
/// workers. The alpha band itself, the last one, has no mask and is read for any dataset.
fn alpha_mask_allowed(
    header: &Header,
    params: &GdalDatasetParameters,
) -> Result<(), LevelReadError> {
    let band = band_of(header, params)?;
    let masked_by_alpha = header.mask_is_alpha && band + 1 != header.bands.get();
    if masked_by_alpha && !params.allow_alphaband_as_mask {
        return Err(LevelReadError::failed(
            params,
            crate::error::Error::AlphaBandAsMaskNotAllowed,
        ));
    }
    Ok(())
}

impl TestDefault for NativeReaderConfig {
    /// Small sizes and short pauses and every format on.
    fn test_default() -> Self {
        const MIB: u64 = 1024 * 1024;
        Self {
            formats: vec![NativeFormat::Tif, NativeFormat::Jp2],
            store: RasterStoreConfig {
                bytes: ByteSourceConfig {
                    chunk_size: std::num::NonZeroU64::new(64 * 1024).expect("not zero"),
                    merge_gap: 64 * 1024,
                    max_request_size: 16 * MIB,
                    cache_size: 100 * MIB,
                    connections_per_host: NonZeroUsize::new(8).expect("not zero"),
                    pace_per: PacePer::Credentials,
                    max_bytes_in_flight: std::num::NonZeroU64::new(256 * MIB).expect("not zero"),
                    max_bytes_per_read: 256 * MIB,
                    version_check: Duration::from_secs(60),
                    idle_host: Duration::from_secs(3600),
                    retries: Retries {
                        max_retry_count: 3,
                        timeout: Duration::from_secs(30),
                        rate_limit_timeout: Duration::from_secs(10),
                        rate_limit_pause: Duration::from_millis(50),
                    },
                },
                tiff: Fetch {
                    open_bytes: std::num::NonZeroU64::new(64 * 1024).expect("not zero"),
                    miss_bytes: 64 * 1024,
                },
                jp2: Fetch {
                    open_bytes: std::num::NonZeroU64::new(64 * 1024).expect("not zero"),
                    miss_bytes: 64 * 1024,
                },
                limits: HeaderLimits {
                    max_block_pixels: 4096 * 4096,
                    max_decoded_bytes_per_read: 512 * MIB,
                    max_tiles_per_read: 2048,
                    max_header_values: 1024 * 1024,
                },
                header_cache_bytes: 64 << 20,
                max_decodes: None,
                max_decode_seconds: NonZeroU64::new(30).expect("not zero"),
                decoded_bytes: NonZeroU64::new(128 << 20),
                wavelet_9_7: false,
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
mod tests;
