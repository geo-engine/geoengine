use super::{
    GdalDatasetGeoTransform, GdalDatasetParameters, GdalMetadataMapping,
    process_common::{
        GdalDataGridVariant, GdalIpcPayload, GdalReadAdvise, GdalReadWindow, InvalidMdAxisMapping,
        IpcProcessError, IpcProcessGdalErrorKind, MdArrayInfo, MdArrayRead, MdAxisCoordinates,
        MdAxisMapping, RasterInfo, level_of_factor, validate_md_axis_mapping,
    },
    throttle::{report_throttled, take_rate_limit_status},
};
use crate::util::{
    GdalConfigOptions,
    gdal::{band_levels, gdal_open_ex_gdal_error, identify_spatial_reference},
    retry::{
        GiveUpReason, RetryDecision, RetryOutcome, RetryProgress, SyncRetryLimits,
        retry_sync_resumable,
    },
};
use float_cmp::approx_eq;
use gdal::{
    Dataset as GdalDataset, DatasetOptions, GdalOpenFlags, Metadata as GdalMetadata,
    cpl::CslStringList,
    errors::GdalError,
    raster::{GdalDataType, GdalType, RasterBand as GdalRasterBand},
    spatial_ref::SpatialRef,
};
use gdal_sys::{GDALGetDataCoverageStatus, VSICurlPartialClearCache};
use geoengine_datatypes::{
    primitives::Coordinate2D,
    raster::{
        GridSize, Pixel, RasterDataType, RasterProperties, RasterPropertiesEntry,
        RasterPropertiesEntryType,
    },
    spatial_reference::{SpatialReference, SpatialReferenceOption},
    util::{FiniteF64, helpers::equals_or_both_nan},
};
use ipc_channel::ipc::{self, IpcReceiver, IpcSender};
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use std::num::NonZeroUsize;
use std::{
    env,
    ffi::{CStr, CString},
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
    time::{Duration, Instant},
};
use tracing::debug;

/// Global storage for the detected path, initialized on first access.
static GDALSOURCE_PROCESS_PATH: OnceLock<PathBuf> = OnceLock::new();

/// `GDALGetDataCoverageStatus` flags from `gdal.h`; they are defines and thus missing in `gdal_sys`.
const GDAL_DATA_COVERAGE_STATUS_DATA: i32 = 0x02;
const GDAL_DATA_COVERAGE_STATUS_EMPTY: i32 = 0x04;

const GDAL_RETRY_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const GDAL_RETRY_EXPONENTIAL_BACKOFF_FACTOR: f64 = 2.;

/// Returns a reference to the cached `gdalsource-process` path.
/// The detection logic runs exactly once on the very first call.
pub(crate) fn get_gdalsource_path() -> &'static Path {
    GDALSOURCE_PROCESS_PATH
        .get_or_init(|| sibling_binary_path("gdalsource-process", "GDALSOURCE_PROCESS_PATH"))
}

/// Resolves the path of a helper binary: the file in `env_var` if it exists,
/// otherwise the executable `name` next to the current executable or in one of its ancestors.
pub fn sibling_binary_path(name: &str, env_var: &str) -> PathBuf {
    // 1. Try the environment variable path first
    if let Ok(env_path) = env::var(env_var)
        && !env_path.is_empty()
    {
        let path = PathBuf::from(env_path);
        if path.is_file() {
            tracing::debug!(
                "Using {name} path from environment variable: {}",
                path.display()
            );
            return path;
        }
    }

    // 2. Fallback detection logic
    let mut exe_dir = env::current_exe()
        .unwrap_or_else(|_| env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));

    if exe_dir.is_file() {
        exe_dir.pop();
    }

    let binary_name = format!("{name}{}", std::env::consts::EXE_SUFFIX);

    // A server binary has the helper as a sibling. Test binaries run from a subdirectory of
    // the profile directory that holds the helper: `deps/` or `build/<package>/<hash>/out/`.
    let path = exe_dir
        .ancestors()
        .map(|dir| dir.join(&binary_name))
        .find(|path| path.is_file())
        .unwrap_or_else(|| exe_dir.join(&binary_name));

    tracing::debug!("Detected {name} path: {}", path.display());

    path
}

pub struct ChildProcessGuard {
    child: std::process::Child,
}

impl ChildProcessGuard {
    /// Wraps an already-running child in a guard. For unit tests only.
    #[cfg(test)]
    pub(crate) fn from_child(child: std::process::Child) -> Self {
        Self { child }
    }

    /// Waits up to `timeout` for the child to exit on its own, so the guard only kills a stuck child.
    /// Blocks the calling thread.
    pub fn wait_for_exit(&mut self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while matches!(self.child.try_wait(), Ok(None)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for ChildProcessGuard {
    fn drop(&mut self) {
        // Forcefully kill the process when the guard is dropped
        let _ = self.child.kill();
        let _ = self.child.wait(); // Prevent zombie processes
    }
}

/// Configuration passed from the main process to each GDAL worker at spawn time via a JSON CLI argument.
/// The worker binary deserializes this instead of reading config files from disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    #[serde(default)]
    pub gdal_config_options: Option<Vec<(String, String)>>,
    /// Environment variables of the worker process, e.g. for libraries that read them with
    /// `getenv` instead of GDAL's config options.
    #[serde(default)]
    pub environment: Vec<(String, String)>,
    #[serde(default)]
    pub logging: WorkerLoggingConfig,
    #[serde(default)]
    pub open_telemetry: OpenTelemetryConfig,
    #[serde(default)]
    pub retry: WorkerRetryConfig,
}

/// The HTTP statuses that GDAL retries itself in a worker: those of GDAL's default
/// (`GDAL_HTTP_RETRY_CODES`) without 429 and 503, which the worker and the pool retry, see
/// [`WorkerRetryConfig::rate_limit_wait_in_worker`]. A worker sets it unless its
/// `gdal_config_options` set `GDAL_HTTP_RETRY_CODES` themselves.
pub const GDAL_HTTP_RETRY_CODES_WITHOUT_RATE_LIMITS: &str = "500,502,504";

/// The debug categories (`CPL_DEBUG`) of GDAL's `/vsicurl/` and its relatives for object stores,
/// which a worker turns on. GDAL tells of a rate limited range request of a block only in their
/// debug messages (`VSICURL: Got response_code=429`), and fails the read with an error that does
/// not name the status, see [`super::throttle::note_gdal_debug_message`]. A configured
/// `CPL_DEBUG` keeps them, see [`cpl_debug_with_http_keys`].
pub const GDAL_CPL_DEBUG_HTTP_KEYS: &str = "VSICURL,S3,GS,AZURE,ADLS,OSS,SWIFT,WEBHDFS";

/// `CPL_DEBUG` with [`GDAL_CPL_DEBUG_HTTP_KEYS`] added to a configured `value`, so that no
/// configuration turns off the detection of rate limited block reads.
///
/// GDAL shows all categories for `ON` and an empty value, and otherwise those that occur in the
/// value, so `OFF` becomes `OFF,VSICURL,…`.
pub fn cpl_debug_with_http_keys(value: Option<&str>) -> String {
    let Some(value) = value else {
        return GDAL_CPL_DEBUG_HTTP_KEYS.to_owned();
    };
    if value.is_empty() || value.eq_ignore_ascii_case("ON") {
        return value.to_owned();
    }

    let value_upper = value.to_ascii_uppercase();
    GDAL_CPL_DEBUG_HTTP_KEYS
        .split(',')
        .filter(|key| !value_upper.contains(key))
        .fold(value.to_owned(), |mut cpl_debug, key| {
            cpl_debug.push(',');
            cpl_debug.push_str(key);
            cpl_debug
        })
}

/// Limits for retrying a failed GDAL open or read in a worker. They apply on top of the number
/// of retries of a dataset (`GdalDatasetParameters::retry`), and a missing file or a denied
/// access is never retried. `[gdal_process_pool.worker.retry]` in the settings; a worker passes
/// them to its [`GdalDatasetHolder`] at start.
#[serde_with::serde_as]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerRetryConfig {
    /// The longest pause between two attempts. Pauses start at 1 s and double. Whole seconds in
    /// the settings, as for the other fields.
    #[serde(rename = "max_backoff_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub max_backoff: Duration,
    /// No retry starts if its pause would end later than this after the first attempt.
    #[serde(rename = "max_duration_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub max_duration: Duration,
    /// How long a worker waits out the rate limit of a read itself, as the sum of its pauses,
    /// before it hands the read back to the pool, which pauses all reads of the data source.
    /// Waiting in the worker spares the pool and the other reads of the data source a short
    /// rate limit; the pool keeps the workers free for other data sources during a long one.
    #[serde(rename = "rate_limit_wait_in_worker_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub rate_limit_wait_in_worker: Duration,
}

impl Default for WorkerRetryConfig {
    fn default() -> Self {
        // as `Settings-default.toml`
        Self {
            max_backoff: Duration::from_secs(8),
            max_duration: Duration::from_secs(180),
            rate_limit_wait_in_worker: Duration::from_secs(2),
        }
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            gdal_config_options: None,
            // as `Settings-default.toml`: GDAL links Armadillo, which links BLAS, and a threaded
            // OpenBLAS starts one idle thread per core in every worker as soon as it is loaded
            environment: vec![
                ("OPENBLAS_NUM_THREADS".to_string(), "1".to_string()),
                ("OMP_NUM_THREADS".to_string(), "1".to_string()),
            ],
            logging: WorkerLoggingConfig::default(),
            open_telemetry: OpenTelemetryConfig::default(),
            retry: WorkerRetryConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerLoggingConfig {
    pub log_spec: String,
    #[serde(default)]
    pub log_to_file: bool,
    #[serde(default = "default_worker_log_prefix")]
    pub filename_prefix: String,
    pub log_directory: Option<String>,
    /// Set by the pool at spawn time. Used in log filenames to separate per-worker output.
    pub worker_id: usize,
}

fn default_worker_log_prefix() -> String {
    "geo_engine_worker".to_string()
}

impl Default for WorkerLoggingConfig {
    fn default() -> Self {
        Self {
            log_spec: "info".to_string(),
            log_to_file: false,
            filename_prefix: default_worker_log_prefix(),
            log_directory: None,
            worker_id: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenTelemetryConfig {
    pub enabled: bool,
    pub endpoint: String,
}

impl Default for OpenTelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: "http://127.0.0.1:4317".to_string(),
        }
    }
}

/// Spawns the helper binary `exe_path` and establishes the IPC channels with it.
///
/// Returns a guard for the child process (which will automatically clean up on drop),
/// as well as the sender and receiver for communication with it.
///
/// # Errors
/// Returns an `IpcProcessError` if the process fails to start, or if the IPC channels fail to establish communication.
///
/// # Panics
/// Panics if the `WorkerConfig` cannot be serialized, which should not happen.
pub fn spawn_ipc_process<S, R>(
    exe_path: &Path,
    worker_config: &WorkerConfig,
) -> Result<(ChildProcessGuard, IpcSender<S>, IpcReceiver<R>), IpcProcessError> {
    let (server, token) = ipc::IpcOneShotServer::<(IpcSender<S>, IpcReceiver<R>)>::new()
        .map_err(IpcProcessError::from)?;

    tracing::debug!("spawn_ipc_server token: {}", token);

    let config_json =
        serde_json::to_string(worker_config).expect("WorkerConfig should always serialize");

    let mut cmd = Command::new(exe_path);

    cmd.arg(token)
        .arg(&config_json)
        .stderr(std::process::Stdio::inherit())
        // set at `exec`, so they also reach the dynamic loader (`LD_LIBRARY_PATH`) and libraries
        // that read variables only at load time, such as OpenBLAS (`OPENBLAS_NUM_THREADS`)
        .envs(worker_config.environment.iter().cloned());

    if std::cfg!(debug_assertions) {
        // llcov inserts these env params. We need to remove them from the gdal-processor processes. Otherwise the processes overwrite the main process data and the files become corrupt.
        cmd.env_remove("LLVM_PROFILE_FILE")
            .env_remove("LLVM_PROFILE_FILE_NAME");
    }

    let child = cmd.spawn().map_err(IpcProcessError::from)?;

    let (_rx, channels) = server.accept().map_err(IpcProcessError::from)?;
    Ok((ChildProcessGuard { child }, channels.0, channels.1))
}

/// Creates channels and connects to the IPC server with the given token,
/// sending the channels to the server, so that communication can be established.
///
/// Assumes that the server is already running and listening for connections.
pub fn setup_client<S, C>(
    token: String,
) -> crate::util::Result<(IpcSender<C>, IpcReceiver<S>), IpcProcessError>
where
    S: for<'de> serde::Deserialize<'de> + serde::Serialize,
    C: for<'de> serde::Deserialize<'de> + serde::Serialize,
{
    let (server_sender, client_reciever) = ipc::channel::<S>()?;
    let (client_sender, server_reciever) = ipc::channel::<C>()?;

    let sender = ipc::IpcSender::<(IpcSender<S>, IpcReceiver<C>)>::connect(token)?;

    sender.send((server_sender, server_reciever))?;
    Ok((client_sender, client_reciever))
}

/// A simple, single-entry cache for an open GDAL dataset tile, together with the limits for
/// retrying opens and reads of the worker that owns it.
#[derive(Default)]
pub struct GdalDatasetHolder {
    params: Option<GdalDatasetParameters>,
    multidim: bool,
    dataset: Option<GdalDataset>,
    thread_local: Option<GdalConfigOptions>,
    retry: WorkerRetryConfig,
}

struct PrevDatasetOpt {
    _prev_dataset: Option<GdalDataset>,
}

impl GdalDatasetHolder {
    /// An empty cache whose opens and reads are retried within `retry`.
    pub fn new(retry: WorkerRetryConfig) -> Self {
        Self {
            params: None,
            multidim: false,
            dataset: None,
            thread_local: None,
            retry,
        }
    }

    fn open_ex(
        dataset_params: &GdalDatasetParameters,
        multidim: bool,
    ) -> Result<(GdalDataset, Option<GdalConfigOptions>), GdalError> {
        let options = dataset_params
            .gdal_open_options
            .as_ref()
            .map(|o| o.iter().map(String::as_str).collect::<Vec<_>>());

        // reverts the process-global configs on drop
        let thread_local_configs: Option<GdalConfigOptions> = dataset_params
            .gdal_config_options_for_request()
            .as_ref()
            .map(|config_options| GdalConfigOptions::new(config_options))
            .transpose()
            .expect("GdalConfigOptions must not fail");

        // With the multidim flag GDAL returns NULL for classic `NETCDF:<file>:/group/array` subdatasets
        let open_flags = if multidim {
            GdalOpenFlags::GDAL_OF_RASTER | GdalOpenFlags::GDAL_OF_MULTIDIM_RASTER
        } else {
            GdalOpenFlags::GDAL_OF_RASTER
        };

        let ds = gdal_open_ex_gdal_error(
            &dataset_params.file_path_for_open(),
            DatasetOptions {
                open_flags,
                open_options: options.as_deref(),
                ..DatasetOptions::default()
            },
        )?;

        Ok((ds, thread_local_configs))
    }

    pub fn get(
        &mut self,
        params: &GdalDatasetParameters,
        multidim: bool,
    ) -> Option<&mut GdalDataset> {
        if self.is_hit(params, multidim) {
            self.dataset.as_mut()
        } else {
            None
        }
    }

    /// Retrieves the open dataset if the parameters and the open mode match, otherwise opens a new dataset with the given parameters, updates the stored dataset, and returns it.
    /// The current open dataset is kept alive until the new one is successfully opened to maintain GDAL's internal caching benefits.
    /// This method ensures that only one dataset is open at a time, and that the state is updated atomically to prevent stale data.
    /// The caller is responsible for ensuring that the returned dataset is not used concurrently across threads, as GDAL datasets are generally not thread-safe.
    /// # Errors
    /// Returns a `GdalError` if opening the new dataset fails. In this case, the stored dataset remains unchanged and the previous dataset (if any) is still valid.
    ///
    /// # Panics
    /// Panics if the dataset is unexpectedly missing after a it was detected as open, which should never happen.
    /// Panics if the configuration options fail to apply, which should also not happen under normal circumstances.
    /// Panics if the caller attempts to use the returned dataset concurrently across threads, which is not allowed due to GDAL's thread safety constraints.
    pub fn get_or_open(
        &mut self,
        params: &GdalDatasetParameters,
        multidim: bool,
    ) -> Result<&mut GdalDataset, GdalError> {
        let hit = self.is_hit(params, multidim);

        if hit {
            let _span = tracing::debug_span!("gdal_dataset_cache_hit").entered();
            Ok(self.dataset.as_mut().expect("Dataset must be set"))
        } else {
            let _prev_dataset = self.clear(); // keep old dataset alive untill new one to keep Gdal internal cache alive

            let _span = tracing::debug_span!(
                "gdal_dataset_open",
                path = %params.file_path.display(),
                band = params.rasterband_channel,
            )
            .entered();

            let (ds, tlo) = Self::open_ex(params, multidim)?;

            self.params = Some(params.clone());
            self.multidim = multidim;
            self.dataset = Some(ds);
            self.thread_local = tlo;

            Ok(self.dataset.as_mut().expect("Dataset must be set"))
        }
    }

    fn is_hit(&self, other: &GdalDatasetParameters, multidim: bool) -> bool {
        // TODO: we could optimize this by hashing the parameters and comparing the hash for a quick check before doing the full equality check, if it turns out to be a bottleneck.
        if let Some(current_ds_params) = self.params.as_ref() {
            current_ds_params.file_path == other.file_path
                && current_ds_params.gdal_open_options == other.gdal_open_options
                && current_ds_params.gdal_config_options == other.gdal_config_options
                && self.multidim == multidim
        } else {
            false
        }
    }

    fn clear(&mut self) -> PrevDatasetOpt {
        let prev = PrevDatasetOpt {
            _prev_dataset: self.dataset.take(),
        };
        self.params = None;
        self.thread_local = None;
        prev
    }

    pub fn contains(&self, params: &GdalDatasetParameters, multidim: bool) -> bool {
        self.is_hit(params, multidim)
    }

    /// Close the retained dataset before clearing GDAL's process-wide remote file caches.
    pub fn clear_caches(&mut self) {
        // Closing the dataset releases raster blocks and per-file VSI caches.
        drop(self.clear());
        // SAFETY: this worker processes commands sequentially, with no open dataset remaining.
        unsafe { gdal_sys::VSICurlClearCache() };
    }
}

/// The most bytes of source pixels that one GDAL read of a strided MD read loads, see
/// [`read_md_slice`].
const MD_STRIDED_READ_BYTES: usize = 64 * 1024 * 1024;

/// The most coordinates of one axis that a header read loads, far more than any raster has rows or
/// columns.
const MD_MAX_COORDINATES: usize = 10_000_000;

/// Builds GDAL's per-dimension `[start, count]` vectors from the explicit axis mapping.
fn md_read_window(
    axis_mapping: &[MdAxisMapping],
    z_index: usize,
    read_window: GdalReadWindow,
) -> Result<(Vec<u64>, Vec<usize>), IpcProcessError> {
    let (start_x, start_y) = (
        usize::try_from(read_window.start_x).map_err(|_| IpcProcessError::IpcOther {
            msg: format!(
                "negative read window start x {} is invalid for MD reads",
                read_window.start_x
            ),
        })?,
        usize::try_from(read_window.start_y).map_err(|_| IpcProcessError::IpcOther {
            msg: format!(
                "negative read window start y {} is invalid for MD reads",
                read_window.start_y
            ),
        })?,
    );

    let mut start = vec![0u64; axis_mapping.len()];
    let mut count = vec![1usize; axis_mapping.len()];
    for (axis, role) in axis_mapping.iter().enumerate() {
        match role {
            MdAxisMapping::X => {
                start[axis] = start_x as u64;
                count[axis] = read_window.size_x;
            }
            MdAxisMapping::Y => {
                start[axis] = start_y as u64;
                count[axis] = read_window.size_y;
            }
            MdAxisMapping::Time => {
                start[axis] = z_index as u64;
            }
            MdAxisMapping::Fixed { index } => start[axis] = *index,
        }
    }

    Ok((start, count))
}

pub struct GdalHandling;

impl GdalHandling {
    fn clear_gdal_vsi_cache_for_path(file_path: &Path) {
        // SAFETY: `c_string` is a valid C string that lives until the end of the call
        unsafe {
            if let Some(Some(c_string)) = file_path.to_str().map(|s| CString::new(s).ok()) {
                VSICurlPartialClearCache(c_string.as_ptr());
            }
        }
    }

    /// The limits of retrying `dataset_params` under `config`.
    fn retry_limits(
        dataset_params: &GdalDatasetParameters,
        config: WorkerRetryConfig,
    ) -> SyncRetryLimits {
        SyncRetryLimits {
            max_retries: dataset_params.max_retries().unwrap_or(0),
            initial_delay: GDAL_RETRY_INITIAL_BACKOFF,
            backoff_factor: GDAL_RETRY_EXPONENTIAL_BACKOFF_FACTOR,
            max_delay: Some(config.max_backoff),
            max_duration: Some(config.max_duration),
        }
    }

    /// Logs a failed attempt of [`Self::open_with_retry`]. A first attempt that is not retried
    /// is only logged at debug level, since the caller handles its error.
    fn log_retry_decision(
        dataset_params: &GdalDatasetParameters,
        limits: &SyncRetryLimits,
        error: &IpcProcessError,
        decision: RetryDecision,
    ) {
        let path = dataset_params.file_path.display();
        let max_attempts = limits.max_retries.saturating_add(1);
        match decision {
            RetryDecision::RetryAfter { attempt, delay } => tracing::warn!(
                "GDAL attempt {attempt}/{max_attempts} for {path} failed, retrying in {delay:?}: {error}"
            ),
            RetryDecision::GiveUp { attempt: 1, reason } => {
                tracing::debug!("GDAL access to {path} failed ({reason:?}): {error}");
            }
            RetryDecision::GiveUp { attempt, reason } => tracing::warn!(
                "GDAL attempt {attempt}/{max_attempts} for {path} failed, giving up ({reason:?}): {error}"
            ),
        }
    }

    /// Opens the dataset (or reuses the cached one) and runs `read` on it, retrying both the
    /// open and the read with backoff within the dataset's number of retries and the
    /// [`WorkerRetryConfig`] of `cache`. Remote paths clear their VSI cache on failure. A missing
    /// file or a denied access is never retried.
    ///
    /// With a `progress`, the retries continue from it, and rate limited attempts are retried
    /// here only while their pauses add up to at most `rate_limit_wait_in_worker_seconds` of the
    /// [`WorkerRetryConfig`]. A longer rate limit is returned as [`RetryOutcome::Deferred`]: the
    /// pool then pauses all reads of the data source instead of each worker on its own. GDAL
    /// itself does not retry rate limited requests (`GDAL_HTTP_RETRY_CODES`, see
    /// [`GDAL_HTTP_RETRY_CODES_WITHOUT_RATE_LIMITS`]). A failed attempt clears what GDAL cached
    /// of the file, see [`Self::clear_caches_after_failure`].
    fn open_with_retry<R>(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        progress: Option<RetryProgress>,
        multidim: bool,
        read: impl Fn(&mut GdalDataset, &GdalDatasetParameters) -> Result<R, IpcProcessError>,
    ) -> RetryOutcome<R, IpcProcessError> {
        let is_remote = dataset_params.is_remote();
        let limits = Self::retry_limits(dataset_params, cache.retry);
        // a read handed back waited in the queue of the pool, which counts towards its retries:
        // without time left, it does not ask the data source again
        if let Some(progress) = progress
            && progress.next_attempt.get() > 1
            && limits
                .max_duration
                .is_some_and(|max_duration| progress.elapsed >= max_duration)
        {
            let error = IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::RateLimited,
                details: format!(
                    "rate limited for longer than max_duration_seconds ({:?})",
                    progress.elapsed
                ),
            };
            Self::log_retry_decision(
                dataset_params,
                &limits,
                &error,
                RetryDecision::GiveUp {
                    attempt: progress.next_attempt.get(),
                    reason: GiveUpReason::DurationExhausted,
                },
            );
            return RetryOutcome::Done(Err(error));
        }
        let wait_in_worker = cache.retry.rate_limit_wait_in_worker;
        let mut waited_in_worker = Duration::ZERO;
        let dp = &dataset_params;

        // Wrap both OPEN and READ actions inside the retry loop

        retry_sync_resumable(
            &limits,
            progress.unwrap_or_default(),
            || {
                // only the rate limits of this attempt
                let _ = take_rate_limit_status();
                let mut opened = false;
                let result = cache
                    .get_or_open(dp, multidim)
                    .map_err(IpcProcessError::from)
                    .and_then(|ds| {
                        opened = true;
                        read(ds, dataset_params)
                    })
                    .map_err(|error| match take_rate_limit_status() {
                        // GDAL reported a rate limit, but failed with another error, e.g.
                        // `IReadBlock failed`, as it does not retry rate limits itself
                        Some(status) if !error.is_rate_limited() && !error.is_permanent() => {
                            error.into_rate_limited(status)
                        }
                        _ => error,
                    });
                if let Err(error) = &result
                    && is_remote
                {
                    Self::clear_caches_after_failure(cache, dp, error, opened);
                }
                result
            },
            IpcProcessError::is_permanent,
            // a rate limit is retried within `max_duration_seconds`, also for datasets without
            // retries, as GDAL did before it left rate limits to the worker
            |error| !error.is_rate_limited(),
            // a short rate limit is waited out here, a longer one by the pool
            |error, delay| {
                if progress.is_none() || !error.is_rate_limited() {
                    return false;
                }
                let waited = waited_in_worker.saturating_add(delay);
                if waited > wait_in_worker {
                    return true;
                }
                waited_in_worker = waited;
                false
            },
            |error, decision| {
                Self::log_retry_decision(dp, &limits, error, decision);
                Self::report_rate_limited_retry(error, decision);
            },
        )
    }

    /// Clears what GDAL cached of a remote file after a failed attempt, so that the next one
    /// asks the data source again. After a rate limit while the file was opened, the worker
    /// closes the dataset and clears all of GDAL's remote file caches: GDAL keeps a failed state
    /// of the file that clearing the cache of its path does not remove, so that every further
    /// attempt fails without a request (GDAL 3.12, with `GDAL_HTTP_RETRY_CODES` set). A worker
    /// holds only one dataset open, so this only drops the caches of that file.
    ///
    /// After a rate limit of a block read of an `opened` file, it keeps the dataset open and
    /// clears only the cache of its path, so that the retry does not open the file again: under
    /// a rate limit, every request of a new open risks another 429.
    fn clear_caches_after_failure(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        error: &IpcProcessError,
        opened: bool,
    ) {
        if error.is_rate_limited() && !opened {
            cache.clear_caches();
        } else {
            Self::clear_gdal_vsi_cache_for_path(&dataset_params.file_path_for_open());
        }
    }

    /// The result of [`Self::open_with_retry`] without a progress, which never defers.
    fn retried_in_place<R>(
        outcome: RetryOutcome<R, IpcProcessError>,
    ) -> Result<R, IpcProcessError> {
        match outcome {
            RetryOutcome::Done(result) => result,
            RetryOutcome::Deferred { error, .. } => Err(error),
        }
    }

    /// Reports a retry of a read that the data source rate limited, see [`report_throttled`].
    fn report_rate_limited_retry(error: &IpcProcessError, decision: RetryDecision) {
        if let RetryDecision::RetryAfter { delay, .. } = decision
            && let Some(event) = error.throttle_event(delay)
        {
            report_throttled(event);
        }
    }

    ///
    /// A method to load single tiles from a GDAL dataset.
    ///
    /// Reads `read_advise` from the full-resolution band, resampled to `read_window_bounds`
    /// (`level_factor` = `None`), or from the level `factor` times coarser at native size.
    pub fn load_tile_data_with_dataset_retry<T: Pixel + GdalType + FromPrimitive>(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        level_factor: Option<NonZeroUsize>,
    ) -> Result<super::process_common::GdalIpcPayload<T>, IpcProcessError> {
        Self::retried_in_place(Self::load_tile_data_resumable(
            cache,
            dataset_params,
            read_advise,
            level_factor,
            None,
        ))
    }

    /// [`Self::load_tile_data_with_dataset_retry`] that continues the retries from `progress`
    /// and defers rate limited ones to the caller, see [`Self::open_with_retry`].
    pub fn load_tile_data_resumable<T: Pixel + GdalType + FromPrimitive>(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        level_factor: Option<NonZeroUsize>,
        progress: Option<RetryProgress>,
    ) -> RetryOutcome<super::process_common::GdalIpcPayload<T>, IpcProcessError> {
        Self::open_with_retry(cache, dataset_params, progress, false, |ds, params| {
            Self::load_tile_data(ds, params, read_advise, level_factor)
        })
    }

    /// Reads the data type of the `rasterband_channel` band and the dataset's CRS, without
    /// pixel data.
    ///
    /// # Errors
    /// Returns an `IpcProcessError` if the file or band cannot be opened or the data type is
    /// not supported.
    pub fn load_raster_info_with_dataset_retry(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
    ) -> Result<RasterInfo, IpcProcessError> {
        Self::retried_in_place(Self::load_raster_info_resumable(
            cache,
            dataset_params,
            None,
        ))
    }

    /// [`Self::load_raster_info_with_dataset_retry`] that continues the retries from `progress`
    /// and defers rate limited ones to the caller, see [`Self::open_with_retry`].
    pub fn load_raster_info_resumable(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        progress: Option<RetryProgress>,
    ) -> RetryOutcome<RasterInfo, IpcProcessError> {
        Self::open_with_retry(cache, dataset_params, progress, false, |ds, params| {
            let band = ds.rasterband(params.rasterband_channel)?;
            let band_type = band.band_type();
            let data_type = RasterDataType::from_gdal_data_type(band_type).map_err(|_| {
                IpcProcessError::IpcOther {
                    msg: format!("unsupported raster data type {band_type:?}"),
                }
            })?;
            // GDAL reports a file without a CRS as an error
            let spatial_reference = match ds.spatial_ref() {
                Ok(spatial_ref) => identify_spatial_reference(spatial_ref)
                    .map_err(|e| IpcProcessError::IpcOther { msg: e.to_string() })?
                    .into(),
                Err(_) => SpatialReferenceOption::Unreferenced,
            };
            // GDAL reports a file without a geo transform as an error
            let geo_transform = ds
                .geo_transform()
                .ok()
                .and_then(|geo_transform| GdalDatasetGeoTransform::try_from(geo_transform).ok());

            Ok(RasterInfo {
                data_type,
                spatial_reference,
                geo_transform,
                no_data_value: band.no_data_value(),
                levels: band_levels(&band)?,
            })
        })
    }

    /// This method reads the data for a single grid with a specified size from the GDAL dataset.
    /// It fails if the tile is not within the dataset.
    pub fn read_grid_from_raster<T, D>(
        rasterband: &GdalRasterBand,
        read_window: &GdalReadWindow,
        out_shape: &D,
        dataset_params: &GdalDatasetParameters,
    ) -> Result<GdalDataGridVariant<T>, IpcProcessError>
    where
        T: Pixel + GdalType + Default + FromPrimitive,
        D: Clone + GridSize + PartialEq,
    {
        let _span = tracing::debug_span!(
            "gdal_rasterband_read",
            window = %format!("({},{})", read_window.size_x, read_window.size_y),
        )
        .entered();
        let gdal_out_shape = (out_shape.axis_size_x(), out_shape.axis_size_y());

        let dataset_mask_flags = rasterband.mask_flags()?;

        if dataset_mask_flags.is_alpha() && !dataset_params.allow_alphaband_as_mask {
            return Err(IpcProcessError::AlphaBandAsMaskNotAllowed);
        }

        if Self::is_missing_in_file::<T>(
            rasterband,
            read_window,
            !(dataset_mask_flags.is_all_valid() || dataset_mask_flags.is_nodata()),
            dataset_params,
        )? {
            debug!("read window is not stored in the file --> skip reading.");
            return Ok(GdalDataGridVariant::Empty);
        }

        let read_start = Instant::now();
        let buffer = rasterband.read_as::<T>(
            read_window.gdal_window_start(), // pixelspace origin
            read_window.gdal_window_size(),  // pixelspace size
            gdal_out_shape,                  // requested raster size
            None,                            // sampling mode
        )?;
        let read_duration = read_start.elapsed();
        tracing::debug!(
            "GDAL rasterband read took {read_duration:?} for window size ({}, {})",
            read_window.size_x,
            read_window.size_y,
        );
        let (_, buffer_data) = buffer.into_shape_and_vec();

        if dataset_mask_flags.is_all_valid() {
            // Even if GDAL reports all pixels as valid, honor an explicit
            // no_data_value override
            if let Some(no_data_value) = dataset_params.no_data_value {
                debug!("all pixels are valid but no-data override is set");
                return Ok(GdalDataGridVariant::WithNoData {
                    data: buffer_data,
                    no_data_value,
                });
            }
            debug!("all pixels are valid --> skip no-data and mask handling.");
            return Ok(GdalDataGridVariant::AllValid { data: buffer_data });
        }

        if dataset_mask_flags.is_nodata() {
            debug!("raster uses a no-data value --> use no-data handling.");
            let no_data_value = dataset_params
                .no_data_value
                .or_else(|| rasterband.no_data_value());

            if let Some(no_data_value) = no_data_value {
                return Ok(GdalDataGridVariant::WithNoData {
                    data: buffer_data,
                    no_data_value,
                });
            }
            return Ok(GdalDataGridVariant::AllValid { data: buffer_data });
        }

        if dataset_mask_flags.is_alpha() {
            debug!("raster uses alpha band to mask pixels.");
        }

        debug!("use mask based no-data handling.");

        let mask_band = rasterband.open_mask_band()?;
        let mask_buffer = mask_band.read_as::<u8>(
            read_window.gdal_window_start(), // pixelspace origin
            read_window.gdal_window_size(),  // pixelspace size
            gdal_out_shape,                  // requested raster size
            None,                            // sampling mode
        )?;
        let (_, mask_buffer_data) = mask_buffer.into_shape_and_vec();
        Ok(GdalDataGridVariant::WithExplicitMask {
            data: buffer_data,
            validity_mask: mask_buffer_data,
        })
    }

    /// Checks if the read window is missing in a sparse file (e.g. written with `SPARSE_OK`), so that reading it would only return no-data.
    fn is_missing_in_file<T: Pixel>(
        rasterband: &GdalRasterBand,
        read_window: &GdalReadWindow,
        uses_mask_band: bool,
        dataset_params: &GdalDatasetParameters,
    ) -> Result<bool, IpcProcessError> {
        if !Self::is_missing_in_band(rasterband, read_window) {
            return Ok(false);
        }

        if !uses_mask_band {
            // GDAL fills missing blocks with the band's no-data value or 0, which might be valid data
            let fill_value = T::from_(rasterband.no_data_value().unwrap_or(0.));
            let no_data_value = dataset_params
                .no_data_value
                .or_else(|| rasterband.no_data_value());
            return Ok(no_data_value.is_some_and(|v| equals_or_both_nan(&T::from_(v), &fill_value)));
        }

        // the mask must be missing as well, otherwise it can mark the filled pixels as valid
        let mask_band = rasterband.open_mask_band()?;
        Ok(Self::is_missing_in_band(&mask_band, read_window))
    }

    /// Asks the driver whether the window has no data stored. Drivers that cannot tell report data.
    fn is_missing_in_band(band: &GdalRasterBand, read_window: &GdalReadWindow) -> bool {
        let (x, y) = read_window.gdal_window_start();
        let (width, height) = read_window.gdal_window_size();
        let (Ok(x), Ok(y), Ok(width), Ok(height)) = (
            x.try_into(),
            y.try_into(),
            width.try_into(),
            height.try_into(),
        ) else {
            return false;
        };

        // stops at the first block with data
        // SAFETY: the band is open while it is borrowed, GDAL checks the window itself and allows null for the percentage
        let status = unsafe {
            GDALGetDataCoverageStatus(
                band.c_rasterband(),
                x,
                y,
                width,
                height,
                GDAL_DATA_COVERAGE_STATUS_DATA,
                std::ptr::null_mut(),
            )
        };

        status & GDAL_DATA_COVERAGE_STATUS_DATA == 0
            && status & GDAL_DATA_COVERAGE_STATUS_EMPTY != 0
    }

    pub fn properties_from_gdal_metadata<'a, I, M>(
        properties: &mut RasterProperties,
        gdal_dataset: &M,
        properties_mapping: I,
    ) where
        I: IntoIterator<Item = &'a GdalMetadataMapping>,
        M: GdalMetadata,
    {
        let mapping_iter = properties_mapping.into_iter();

        for m in mapping_iter {
            let data = if let Some(domain) = &m.source_key.domain {
                gdal_dataset.metadata_item(&m.source_key.key, domain)
            } else {
                gdal_dataset.metadata_item(&m.source_key.key, "")
            };

            if let Some(d) = data {
                let entry = match m.target_type {
                    RasterPropertiesEntryType::Number => d.parse::<f64>().map_or_else(
                        |_| RasterPropertiesEntry::String(d),
                        RasterPropertiesEntry::Number,
                    ),
                    RasterPropertiesEntryType::String => RasterPropertiesEntry::String(d),
                };

                debug!(
                    "gdal properties key \"{:?}\" => target key \"{:?}\". Value: {:?} ",
                    &m.source_key, &m.target_key, &entry
                );

                properties.insert_property(m.target_key.clone(), entry);
            }
        }
    }

    pub fn properties_from_band(properties: &mut RasterProperties, gdal_dataset: &GdalRasterBand) {
        if let Some(scale) = gdal_dataset.scale() {
            properties.set_scale(scale);
        }
        if let Some(offset) = gdal_dataset.offset() {
            properties.set_offset(offset);
        }

        // ignore if there is no description
        if let Ok(description) = gdal_dataset.description() {
            properties.set_description(description);
        }
    }

    /// This method reads the data for a single tile with a specified size from the GDAL dataset and adds the requested metadata as properties to the tile.
    pub fn read_raster_properties(
        dataset: &GdalDataset,
        dataset_params: &GdalDatasetParameters,
        rasterband: &GdalRasterBand,
    ) -> RasterProperties {
        let mut properties = RasterProperties::default();

        // always read the scale and offset values from the rasterband
        Self::properties_from_band(&mut properties, rasterband);

        // read the properties from the dataset and rasterband metadata
        if let Some(properties_mapping) = dataset_params.properties_mapping.as_ref() {
            Self::properties_from_gdal_metadata(&mut properties, dataset, properties_mapping);
            Self::properties_from_gdal_metadata(&mut properties, rasterband, properties_mapping);
        }

        properties
    }

    ///
    /// A method to load single tiles from a GDAL dataset.
    ///
    fn load_tile_data<T: Pixel + GdalType + FromPrimitive>(
        dataset: &mut GdalDataset,
        dataset_params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        level_factor: Option<NonZeroUsize>,
    ) -> Result<GdalIpcPayload<T>, IpcProcessError> {
        let _span = tracing::debug_span!(
            "gdal_load_tile_data",
            data_type = ?T::TYPE,
            window = ?read_advise.bounds_of_target,
        )
        .entered();
        let start = Instant::now();

        debug!(
            "GridOrEmpty2D<{:?}> requested for {:?}.",
            T::TYPE,
            &read_advise.bounds_of_target,
        );

        // [origin_x, x_pixel_size, rotation, origin_y, rotation, y_pixel_size]
        let gdal_geo_transform = dataset.geo_transform()?;
        let gdal_origin_coordinate =
            Coordinate2D::new(gdal_geo_transform[0], gdal_geo_transform[3]);
        // check that the dataset geo transform is the same as the one we get from GDAL
        debug_assert!(
            approx_eq!(
                Coordinate2D,
                gdal_origin_coordinate,
                dataset_params.geo_transform.origin_coordinate
            ),
            "expected dataset geo transform origin coordinate {:?} to be approximately equal to GDAL dataset geo transform origin coordinate {:?}",
            dataset_params.geo_transform.origin_coordinate,
            gdal_origin_coordinate
        );

        debug_assert!(
            approx_eq!(
                f64,
                gdal_geo_transform[1],
                dataset_params.geo_transform.x_pixel_size.get()
            ),
            "expected dataset geo transform x pixel size {:?} to be approximately equal to GDAL dataset geo transform x pixel size {:?}",
            dataset_params.geo_transform.x_pixel_size,
            gdal_geo_transform[1]
        );

        debug_assert!(
            approx_eq!(
                f64,
                gdal_geo_transform[5],
                dataset_params.geo_transform.y_pixel_size.get()
            ),
            "expected dataset geo transform y pixel size {:?} to be approximately equal to GDAL dataset geo transform y pixel size {:?}",
            dataset_params.geo_transform.y_pixel_size,
            gdal_geo_transform[5]
        );

        let (gdal_dataset_pixels_x, gdal_dataset_pixels_y) = dataset.raster_size();
        // check that the dataset pixel size is the same as the one we get from GDAL
        debug_assert_eq!(gdal_dataset_pixels_x, dataset_params.width);
        debug_assert_eq!(gdal_dataset_pixels_y, dataset_params.height);

        let rasterband = dataset.rasterband(dataset_params.rasterband_channel)?;

        // properties, scale and offset always come from the full-resolution band
        let result_gdal_raster = match level_factor.filter(|factor| factor.get() > 1) {
            None => Self::read_grid_from_raster(
                &rasterband,
                &read_advise.gdal_read_widow,
                &read_advise.read_window_bounds,
                dataset_params,
            )?,
            Some(factor) => {
                let (size_x, size_y) = read_advise.gdal_read_widow.gdal_window_size();
                if (
                    read_advise.read_window_bounds.axis_size_x(),
                    read_advise.read_window_bounds.axis_size_y(),
                ) != (size_x, size_y)
                {
                    return Err(IpcProcessError::IpcOther {
                        msg: "a level read must not resample".to_string(),
                    });
                }
                let overview = level_of_factor(&band_levels(&rasterband)?, factor)
                    .map(|level| rasterband.overview(level - 1))
                    .transpose()?;
                let Some(overview) = overview else {
                    return Err(IpcProcessError::MissingOverviewLevel {
                        file: dataset_params.file_path.display().to_string(),
                        factor,
                    });
                };
                Self::read_grid_from_raster(
                    &overview,
                    &read_advise.gdal_read_widow,
                    &read_advise.read_window_bounds,
                    dataset_params,
                )?
            }
        };

        let properties = Self::read_raster_properties(dataset, dataset_params, &rasterband);

        let elapsed = start.elapsed();
        debug!("data loaded -> returning data grid, took {elapsed:?}");

        Ok(GdalIpcPayload {
            dimensions: read_advise.read_window_bounds,
            properties,
            data_variant: result_gdal_raster,
        })
    }

    ///
    /// A method to load a z-slice from a GDAL multidimensional array.
    ///
    /// Retries like [`Self::load_tile_data_resumable`]: it continues the retries from `progress`
    /// and defers rate limited ones to the caller, see [`Self::open_with_retry`].
    pub fn load_md_tile_data_resumable<T: Pixel + GdalType + FromPrimitive>(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        md_read: &MdArrayRead,
        progress: Option<RetryProgress>,
    ) -> RetryOutcome<GdalIpcPayload<T>, IpcProcessError> {
        Self::open_with_retry(cache, dataset_params, progress, true, |ds, params| {
            Self::load_md_tile_data(ds, params, read_advise, md_read)
        })
    }

    /// Reads the header of a multidimensional array ([`MdArrayInfo`]), without pixel data. It
    /// continues the retries from `progress` and defers rate limited ones to the caller, see
    /// [`Self::open_with_retry`]. The result is an error if the file, group or array cannot be
    /// opened.
    pub fn load_md_array_info_resumable(
        cache: &mut GdalDatasetHolder,
        dataset_params: &GdalDatasetParameters,
        group: Option<&str>,
        array_name: &str,
        progress: Option<RetryProgress>,
    ) -> RetryOutcome<MdArrayInfo, IpcProcessError> {
        Self::open_with_retry(cache, dataset_params, progress, true, |ds, _| {
            let mut info = with_md_array(ds, group, array_name, md_array_info)?;
            info.crs = md_array_crs(ds, group, array_name)?.or(info.crs);
            Ok(info)
        })
    }

    /// Reads a z-slice from a multidimensional array, as the rows and columns of a raster read,
    /// only every `step`-th of them, see [`MdArrayRead`].
    fn load_md_tile_data<T: Pixel + GdalType + FromPrimitive>(
        dataset: &mut GdalDataset,
        dataset_params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        md_read: &MdArrayRead,
    ) -> Result<GdalIpcPayload<T>, IpcProcessError> {
        let MdArrayRead {
            group,
            array_name,
            z_index,
            axis_mapping,
            step,
        } = md_read;
        let (group, z_index, step) = (group.as_deref(), *z_index, *step);
        let _span = tracing::debug_span!(
            "gdal_load_md_tile_data",
            data_type = ?T::TYPE,
            group = ?group,
            array = array_name,
            z_index,
            window = ?read_advise.gdal_read_widow,
        )
        .entered();
        let start = Instant::now();

        with_md_array(dataset, group, array_name, |_, md_array| {
            let mut properties = RasterProperties::default();
            let (scale, offset) = md_array_scale_offset(dataset, group, array_name)?;
            if let Some(scale) = scale {
                properties.set_scale(scale);
            }
            if let Some(offset) = offset {
                properties.set_offset(offset);
            }

            let axis_sizes: Vec<usize> = md_array
                .dimensions()?
                .iter()
                .map(gdal::raster::Dimension::size)
                .collect();
            validate_md_axis_mapping(axis_mapping, &axis_sizes)
                .context(InvalidMdAxisMapping { array: array_name })?;

            let (array_start_index, array_count) =
                md_read_window(axis_mapping, z_index, read_advise.gdal_read_widow)?;

            let read_start = Instant::now();
            let data = read_md_slice(
                |start, count| Ok(md_array.read_as::<T>(start, count)?),
                array_start_index,
                &array_count,
                axis_mapping,
                step,
                MD_STRIDED_READ_BYTES,
            )?;
            // the server builds its grid from these bounds and would panic on a mismatch
            if data.len() != read_advise.read_window_bounds.number_of_elements() {
                return Err(IpcProcessError::IpcOther {
                    msg: format!(
                        "MD read of {} values does not fill the bounds {:?} with step {step}",
                        data.len(),
                        read_advise.read_window_bounds
                    ),
                });
            }
            tracing::debug!(
                "GDAL md array read took {:?} for window size ({}, {})",
                read_start.elapsed(),
                read_advise.gdal_read_widow.size_x,
                read_advise.gdal_read_widow.size_y,
            );

            // no-data classification: MD arrays have no mask band, only a scalar no-data value
            let no_data_value = dataset_params
                .no_data_value
                .or_else(|| md_array.no_data_value_as_double());

            let data_variant = match no_data_value {
                Some(no_data_value) => GdalDataGridVariant::WithNoData {
                    data,
                    no_data_value,
                },
                None => GdalDataGridVariant::AllValid { data },
            };

            let elapsed = start.elapsed();
            debug!("md data loaded -> returning z-slice, took {elapsed:?}");

            Ok(GdalIpcPayload {
                dimensions: read_advise.read_window_bounds,
                properties,
                data_variant,
            })
        })
    }
}

/// The group names of a "/"-separated MD group path, from the root; `None` is the root group.
fn md_group_segments(group: Option<&str>) -> impl Iterator<Item = &str> {
    group
        .into_iter()
        .flat_map(|g| g.split('/'))
        .filter(|s| !s.is_empty())
}

/// Opens `array_name` below the (possibly nested, "/"-separated) MD `group` and passes the
/// group and the array to `read`; `None` is the root group. A callback, because the array
/// borrows its group.
fn with_md_array<R>(
    dataset: &GdalDataset,
    group: Option<&str>,
    array_name: &str,
    read: impl FnOnce(
        &gdal::raster::Group<'_>,
        &gdal::raster::MDArray<'_>,
    ) -> Result<R, IpcProcessError>,
) -> Result<R, IpcProcessError> {
    let mut group_h = dataset.root_group()?;
    for segment in md_group_segments(group) {
        group_h = group_h
            .open_group(segment, CslStringList::new())
            .map_err(|e| IpcProcessError::OpenMdGroup {
                group: segment.to_owned(),
                array: array_name.to_owned(),
                source: Box::new(IpcProcessError::from(e)),
            })?;
    }
    let md_array = group_h.open_md_array(array_name, CslStringList::new())?;
    read(&group_h, &md_array)
}

// TODO: use MDArray::scale, MDArray::offset and MDArray::spatial_reference once georust/gdal releases them (branch feat/mdarray-scale-offset-srs)
/// Runs `read` on the raw handle of an MD array, for what the `gdal` crate has no getter for
/// or panics on. The crate keeps its handle private, so the array is opened again by full name,
/// which can fail even after the first open succeeded, e.g. on a remote file.
fn with_c_md_array<R>(
    dataset: &GdalDataset,
    group: Option<&str>,
    array_name: &str,
    read: impl FnOnce(gdal_sys::GDALMDArrayH) -> R,
) -> Result<R, IpcProcessError> {
    let full_name = md_group_segments(group).fold(String::new(), |mut name, segment| {
        name.push('/');
        name.push_str(segment);
        name
    }) + "/"
        + array_name;
    let full_name = CString::new(full_name).map_err(GdalError::from)?;

    // SAFETY: every handle is checked for null before use and released exactly once; the
    // array keeps its own reference to the group, so the group can be released first.
    unsafe {
        let root = gdal_sys::GDALDatasetGetRootGroup(dataset.c_dataset());
        if root.is_null() {
            return Err(last_null_pointer_error("GDALDatasetGetRootGroup"));
        }
        let array = gdal_sys::GDALGroupOpenMDArrayFromFullname(
            root,
            full_name.as_ptr(),
            std::ptr::null_mut(),
        );
        gdal_sys::GDALGroupRelease(root);
        if array.is_null() {
            return Err(last_null_pointer_error("GDALGroupOpenMDArrayFromFullname"));
        }
        let result = read(array);
        gdal_sys::GDALMDArrayRelease(array);
        Ok(result)
    }
}

/// The error of a GDAL function that returned null, with GDAL's last error message, like the
/// errors of the `gdal` crate.
fn last_null_pointer_error(method_name: &'static str) -> IpcProcessError {
    // SAFETY: GDAL returns a pointer to a NUL-terminated message of this thread, which is copied
    // before the reset
    let msg = unsafe {
        let msg = CStr::from_ptr(gdal_sys::CPLGetLastErrorMsg())
            .to_string_lossy()
            .into_owned();
        gdal_sys::CPLErrorReset();
        msg
    };
    GdalError::NullPointer { method_name, msg }.into()
}

/// The scale and offset of an MD array, e.g. from netCDF's CF `scale_factor`/`add_offset`,
/// which the driver turns into these and no longer lists as attributes.
fn md_array_scale_offset(
    dataset: &GdalDataset,
    group: Option<&str>,
    array_name: &str,
) -> Result<(Option<f64>, Option<f64>), IpcProcessError> {
    with_c_md_array(dataset, group, array_name, |array| {
        // SAFETY: `array` is a valid handle for the duration of the callback
        unsafe {
            let mut has_scale = 0;
            let scale = gdal_sys::GDALMDArrayGetScale(array, &raw mut has_scale);
            let mut has_offset = 0;
            let offset = gdal_sys::GDALMDArrayGetOffset(array, &raw mut has_offset);
            (
                (has_scale != 0).then_some(scale),
                (has_offset != 0).then_some(offset),
            )
        }
    })
}

/// The CRS of an MD array as GDAL resolves it, e.g. from CF's `grid_mapping`, which names a
/// variable rather than holding a CRS. `None` if it has none or it has no authority code.
fn md_array_crs(
    dataset: &GdalDataset,
    group: Option<&str>,
    array_name: &str,
) -> Result<Option<SpatialReference>, IpcProcessError> {
    with_c_md_array(dataset, group, array_name, |array| {
        // SAFETY: `array` is valid for the callback; a non-null SRS is ours to destroy, and
        // `from_c_obj` clones it first
        unsafe {
            let srs = gdal_sys::GDALMDArrayGetSpatialRef(array);
            if srs.is_null() {
                return None;
            }
            let cloned = SpatialRef::from_c_obj(srs);
            gdal_sys::OSRDestroySpatialReference(srs);
            SpatialReference::try_from(cloned.ok()?).ok()
        }
    })
}

/// The data type, shape, CRS attribute and coordinates of an open MD array.
fn md_array_info(
    group: &gdal::raster::Group<'_>,
    md_array: &gdal::raster::MDArray<'_>,
) -> Result<MdArrayInfo, IpcProcessError> {
    let gdal_data_type = md_array.datatype().numeric_datatype();
    let data_type = GdalDataType::try_from(gdal_data_type)
        .ok()
        .and_then(|data_type| RasterDataType::from_gdal_data_type(data_type).ok())
        .ok_or_else(|| IpcProcessError::DataType {
            datatype: format!(
                "MD array of class {:?} with GDAL data type {gdal_data_type}",
                md_array.datatype().class()
            )
            .into(),
        })?;
    let dimensions = md_array.dimensions()?;
    let axis_sizes = dimensions
        .iter()
        .map(gdal::raster::Dimension::size)
        .collect();
    let crs = ["crs", "spatial_ref", "grid_mapping"]
        .into_iter()
        .find_map(|name| md_array.attribute(name).ok().map(|a| a.read_as_string()))
        .and_then(|definition| SpatialRef::from_definition(definition.trim()).ok())
        .and_then(|srs| SpatialReference::try_from(srs).ok());
    let coordinates = dimensions
        .iter()
        .map(|dimension| md_axis_coordinates(group, dimension))
        .collect::<Result<_, _>>()?;
    Ok(MdArrayInfo {
        data_type,
        axis_sizes,
        crs,
        coordinates,
    })
}

/// The coordinate variable of `dimension`, by the CF/Zarr convention of an array with the
/// dimension's name. Only degrees and metres are read, the units a geo transform is stated in;
/// e.g. the scan angles of a geostationary product are skipped. Fails if the first or last
/// coordinate is not finite, or if there are more than [`MD_MAX_COORDINATES`].
fn md_axis_coordinates(
    group: &gdal::raster::Group<'_>,
    dimension: &gdal::raster::Dimension<'_>,
) -> Result<Option<MdAxisCoordinates>, IpcProcessError> {
    let Ok(coordinates) = group.open_md_array(&dimension.name(), CslStringList::new()) else {
        return Ok(None);
    };
    let unit = coordinates.unit();
    if coordinates.num_dimensions() != 1 || !(unit.starts_with("degree") || unit == "m") {
        return Ok(None);
    }
    // the size is only declared: a small file can state one that does not fit into memory
    if dimension.size() > MD_MAX_COORDINATES {
        return Err(IpcProcessError::TooManyMdCoordinates {
            dimension: dimension.name(),
            size: dimension.size(),
            limit: MD_MAX_COORDINATES,
        });
    }
    let Ok(values) = coordinates.read_as::<f64>(vec![0], vec![dimension.size()]) else {
        return Ok(None);
    };
    let (Some(&first), Some(&last)) = (values.first(), values.last()) else {
        return Ok(None);
    };
    let finite = |value: f64| {
        FiniteF64::new(value).map_err(|_| IpcProcessError::NonFiniteMdCoordinate {
            dimension: dimension.name(),
        })
    };
    let step = (last - first) / (values.len().max(2) - 1) as f64;
    // far above float32 rounding, far below the half pixel of a centre-vs-edge mix-up
    let uniform = values
        .windows(2)
        .all(|pair| (pair[1] - pair[0] - step).abs() <= 1e-3 * step.abs());
    Ok(Some(MdAxisCoordinates {
        first: finite(first)?,
        last: finite(last)?,
        uniform,
    }))
}

/// Reads the window `start`, `count` of an MD array with `read` and gathers every `step`-th row and
/// column of it, see [`gather_md_slice`]. A strided window is up to `step`² times larger than its
/// result, so it is read in strips of rows of at most `max_bytes` (but at least one row).
fn read_md_slice<T: Copy>(
    read: impl Fn(Vec<u64>, Vec<usize>) -> Result<Vec<T>, IpcProcessError>,
    start: Vec<u64>,
    count: &[usize],
    axis_mapping: &[MdAxisMapping],
    step: NonZeroUsize,
    max_bytes: usize,
) -> Result<Vec<T>, IpcProcessError> {
    if step == NonZeroUsize::MIN {
        let data = read(start, count.to_vec())?;
        return Ok(gather_md_slice(data, count, axis_mapping, step));
    }

    let y_axis = md_axis_position(axis_mapping, MdAxisMapping::Y);
    let (size_y, size_x) = (
        count[y_axis],
        count[md_axis_position(axis_mapping, MdAxisMapping::X)],
    );
    let max_rows = max_bytes / (size_x * size_of::<T>()).max(1);
    // a strip starts and ends with a picked row, the rows up to the next strip are not read
    let strip_rows = max_rows.saturating_sub(1) / step * step.get() + 1;

    let mut slice = Vec::with_capacity(size_y.div_ceil(step.get()) * size_x.div_ceil(step.get()));
    for first_row in (0..size_y).step_by(strip_rows + step.get() - 1) {
        let (mut strip_start, mut strip_count) = (start.clone(), count.to_vec());
        strip_start[y_axis] += first_row as u64;
        strip_count[y_axis] = strip_rows.min(size_y - first_row);
        let data = read(strip_start, strip_count.clone())?;
        slice.extend(gather_md_slice(data, &strip_count, axis_mapping, step));
    }
    Ok(slice)
}

/// The position of the axis `role` (X or Y) in a mapping that `validate_md_axis_mapping` accepted.
fn md_axis_position(axis_mapping: &[MdAxisMapping], role: MdAxisMapping) -> usize {
    axis_mapping
        .iter()
        .position(|axis| *axis == role)
        .expect("an MD axis mapping has one X and one Y axis")
}

/// Gathers every `step`-th row and column of the z-slice of a worker buffer, from the first,
/// into row-major `[y, x]` order. The buffer has the array's own axis order with `axis_sizes`, as
/// validated by `validate_md_axis_mapping`; the worker reads one z index, so a z axis has size 1.
fn gather_md_slice<T: Copy>(
    data: Vec<T>,
    axis_sizes: &[usize],
    axis_mapping: &[MdAxisMapping],
    step: NonZeroUsize,
) -> Vec<T> {
    let y_axis = md_axis_position(axis_mapping, MdAxisMapping::Y);
    let x_axis = md_axis_position(axis_mapping, MdAxisMapping::X);

    let mut strides = vec![1usize; axis_sizes.len()];
    for axis in (0..axis_sizes.len().saturating_sub(1)).rev() {
        strides[axis] = strides[axis + 1] * axis_sizes[axis + 1];
    }

    let step = step.get();
    let (y_stride, x_stride) = (strides[y_axis] * step, strides[x_axis] * step);
    let (size_y, size_x) = (
        axis_sizes[y_axis].div_ceil(step),
        axis_sizes[x_axis].div_ceil(step),
    );
    // the usual `[.., y, x]` layout already is the slice: no copy in the worker
    if (y_stride, x_stride) == (size_x, 1) {
        return data;
    }
    let mut slice = Vec::with_capacity(size_y * size_x);
    for y in 0..size_y {
        let row = y * y_stride;
        if x_stride == 1 {
            slice.extend_from_slice(&data[row..row + size_x]);
        } else {
            slice.extend((0..size_x).map(|x| data[row + x * x_stride]));
        }
    }
    slice
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::util::NonZeroFiniteF64;

    use super::super::{
        FileNotFoundHandling, GdalDatasetGeoTransform, GridAndProperties,
        process_common::{
            GdalReadKind, GdalRequest, IpcChannelMessage, IpcChannelMessagePayload,
            IpcChannelResult, IpcProcessGdalErrorKind, IpcProcessRasterResult, WorkerRequest,
            WorkerResponse,
        },
    };
    use super::*;
    use float_cmp::assert_approx_eq;
    use geoengine_datatypes::raster::TileIdx;
    use geoengine_datatypes::raster::TileSize;
    use geoengine_datatypes::{
        primitives::{AxisAlignedRectangle, SpatialPartition2D, TimeInstance, TimeInterval},
        raster::{
            GeoTransform, GridBoundingBox2D, GridShape2D, RasterDataType, RasterPropertiesKey,
            SpatialGridDefinition, TileInformation,
        },
        spatial_reference::SpatialReference,
        test_data,
        util::{gdal::hide_gdal_errors, test::TestDefault},
    };
    use httptest::{Expectation, Server, matchers::request, responders};

    #[test]
    fn it_builds_the_md_read_window_from_axis_roles() {
        let mapping = [MdAxisMapping::Y, MdAxisMapping::Time, MdAxisMapping::X];
        let window = GdalReadWindow {
            start_x: 10,
            start_y: 3,
            size_x: 4,
            size_y: 6,
        };

        let (start, count) = md_read_window(&mapping, 5, window).unwrap();

        assert_eq!(start, vec![3, 5, 10]);
        assert_eq!(count, vec![6, 1, 4]);

        let mapping = [
            MdAxisMapping::Fixed { index: 1 },
            MdAxisMapping::Time,
            MdAxisMapping::Y,
            MdAxisMapping::X,
        ];
        let (start, count) = md_read_window(&mapping, 5, window).unwrap();

        assert_eq!(start, vec![1, 5, 3, 10]);
        assert_eq!(count, vec![1, 1, 6, 4]);
    }

    fn get_params() -> GdalDatasetParameters {
        GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF").into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(0.),
            properties_mapping: Some(vec![
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                },
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE_INFO".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                },
            ]),
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        }
    }

    fn tile_information_with_partition_and_shape(
        partition: SpatialPartition2D,
        shape: GridShape2D,
    ) -> TileInformation {
        let real_geotransform = GeoTransform::new_unchecked(
            partition.upper_left(),
            partition.size_x() / shape.axis_size_x() as f64,
            -partition.size_y() / shape.axis_size_y() as f64,
        );

        TileInformation {
            tile_size: TileSize::new_unchecked(shape.y(), shape.x()),
            tile_position: TileIdx::new_y_x(0, 0),
            global_geo_transform: real_geotransform,
        }
    }

    /// The dataset cache is keyed on the *file* and the open mode, not on the shape of the request.
    ///
    /// This is what makes two things safe: issuing one request per z slice
    /// must not cost extra GDAL opens, and two arrays of one file must share the open handle.
    /// Both fall out of `is_hit` looking only at the path, the open/config options and the open mode.
    #[test]
    #[serial_test::serial]
    fn it_keys_the_dataset_cache_on_the_file_not_the_request() {
        let params = get_params();
        let mut holder = GdalDatasetHolder::default();
        assert!(
            holder.get_or_open(&params, false).is_ok(),
            "the fixture must open"
        );
        assert!(holder.contains(&params, false));

        // another band of the same file is the same open dataset
        let mut other = params.clone();
        other.rasterband_channel = 7;
        assert!(
            holder.contains(&other, false),
            "band must not be part of the cache key"
        );

        // nothing request-shaped short of the open/config options may evict the handle: the
        // z slice arrives in `GdalReadKind`, which is not in these parameters at all
        let mut other = params.clone();
        other.no_data_value = Some(42.0);
        other.width = 1;
        assert!(
            holder.contains(&other, false),
            "the read window must not be part of the cache key"
        );

        // ...but the open mode is: a multidim read needs a handle opened with the multidim flag
        assert!(
            !holder.contains(&params, true),
            "a multidim read must not reuse a classic handle"
        );

        // ...and a different file is
        let mut other = params.clone();
        other.file_path = test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-02.TIFF").into();
        assert!(
            !holder.contains(&other, false),
            "a different file must not reuse the handle"
        );
    }

    #[test]
    #[serial_test::serial]
    fn it_opens_a_netcdf_subdataset_path_without_the_multidim_flag() {
        let mut params = get_params();
        params.file_path = format!(
            "NETCDF:{}:/metric_1/ebv_cube",
            test_data!("netcdf4d/dataset_irr_ts.nc").display()
        )
        .into();

        let mut holder = GdalDatasetHolder::default();
        assert!(
            holder.get_or_open(&params, false).is_ok(),
            "a classic open of a netCDF subdataset must not use the multidim flag"
        );
    }

    #[test]
    fn it_keeps_the_http_debug_messages_in_cpl_debug() {
        assert_eq!(cpl_debug_with_http_keys(None), GDAL_CPL_DEBUG_HTTP_KEYS);
        assert_eq!(cpl_debug_with_http_keys(Some("ON")), "ON");
        assert_eq!(cpl_debug_with_http_keys(Some("on")), "on");
        assert_eq!(cpl_debug_with_http_keys(Some("")), "");
        assert_eq!(
            cpl_debug_with_http_keys(Some("OFF")),
            "OFF,VSICURL,S3,GS,AZURE,ADLS,OSS,SWIFT,WEBHDFS"
        );
        assert_eq!(
            cpl_debug_with_http_keys(Some("GTiff,vsicurl,S3")),
            "GTiff,vsicurl,S3,GS,AZURE,ADLS,OSS,SWIFT,WEBHDFS"
        );
        assert_eq!(
            cpl_debug_with_http_keys(Some(GDAL_CPL_DEBUG_HTTP_KEYS)),
            GDAL_CPL_DEBUG_HTTP_KEYS
        );
    }

    #[test]
    #[serial_test::serial]
    fn ipc_process_error_ipc_channel_roundtrip() {
        let error = IpcProcessError::GdalError {
            kind: IpcProcessGdalErrorKind::FileNotFound,
            details: "not found".into(),
        };

        let (sender, receiver) = ipc::channel::<IpcProcessRasterResult>().unwrap();
        sender.send(Err(error.clone())).unwrap();
        let decoded = receiver.recv().unwrap();

        assert_eq!(decoded, Err(error));
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_gdal_dataset_parameters_via_string() {
        let msg = get_params();

        let (sender, receiver) = ipc_channel::ipc::channel::<String>().unwrap();

        sender.send(serde_json::to_string(&msg).unwrap()).unwrap();
        let recv = receiver.recv().unwrap();
        let recv = serde_json::from_str::<GdalDatasetParameters>(&recv).unwrap();
        assert_eq!(msg.properties_mapping, recv.properties_mapping);
        assert_eq!(msg, recv);
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_gdal_dataset_parameters() {
        let msg = get_params();

        let (sender, receiver) = ipc_channel::ipc::channel().unwrap();

        sender.send(msg.clone()).unwrap();
        let recv = receiver.recv().unwrap();
        assert_eq!(msg.properties_mapping, recv.properties_mapping);

        assert_eq!(msg, recv);
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_tile_information() {
        let output_shape: GridShape2D = [8, 8].into();
        let output_bounds =
            SpatialPartition2D::new_unchecked((-180., 90.).into(), (180., -90.).into());

        let msg = tile_information_with_partition_and_shape(output_bounds, output_shape);

        let (sender, receiver) = ipc_channel::ipc::channel().unwrap();

        sender.send(msg).unwrap();
        let recv = receiver.recv().unwrap();
        assert_eq!(msg, recv);
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_time() {
        let msg = TimeInstance::from_millis(10).unwrap();

        let (sender, receiver) = ipc_channel::ipc::channel().unwrap();

        sender.send(msg).unwrap();
        let recv = receiver.recv().unwrap();
        assert_eq!(msg, recv);
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_time_interval() {
        let msg = TimeInterval::default();

        let (sender, receiver) = ipc_channel::ipc::channel().unwrap();

        sender.send(msg).unwrap();
        let recv = receiver.recv().unwrap();
        assert_eq!(msg, recv);
    }

    #[test]
    #[serial_test::serial]
    fn test_sending_request_tile_data() {
        let output_shape: GridShape2D = [8, 8].into();

        let read_advise = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), output_shape),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let payload = IpcChannelMessagePayload {
            dataset_params: GdalDatasetParameters {
                file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF").into(),
                rasterband_channel: 1,
                geo_transform: GdalDatasetGeoTransform {
                    origin_coordinate: (-180., 90.).into(),
                    x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
                },
                width: 3600,
                height: 1800,
                file_not_found_handling: FileNotFoundHandling::NoData,
                no_data_value: Some(0.),
                properties_mapping: Some(vec![
                    GdalMetadataMapping {
                        source_key: RasterPropertiesKey {
                            domain: None,
                            key: "AREA_OR_POINT".to_string(),
                        },
                        target_type: RasterPropertiesEntryType::String,
                        target_key: RasterPropertiesKey {
                            domain: None,
                            key: "AREA_OR_POINT".to_string(),
                        },
                    },
                    GdalMetadataMapping {
                        source_key: RasterPropertiesKey {
                            domain: Some("IMAGE_STRUCTURE".to_string()),
                            key: "COMPRESSION".to_string(),
                        },
                        target_type: RasterPropertiesEntryType::String,
                        target_key: RasterPropertiesKey {
                            domain: Some("IMAGE_STRUCTURE_INFO".to_string()),
                            key: "COMPRESSION".to_string(),
                        },
                    },
                ]),
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: true,
                retry: None,
            },
            read_id: None,
            request: GdalRequest::Read {
                read_advise,
                data_type: RasterDataType::U8,
                kind: GdalReadKind::Raster { level_factor: None },
            },
        };

        let msg = IpcChannelMessage::new_request_tile_message(payload);

        let (sender, receiver) = ipc_channel::ipc::channel().unwrap();

        sender.send(msg.clone()).unwrap();
        let recv = receiver.recv().unwrap();

        assert_eq!(msg, recv);
    }

    #[test]
    fn it_starts_workers_with_the_configured_environment() {
        let mut config = WorkerConfig::default();
        config
            .environment
            .push(("OPJ_TILE_INDEX_CACHE".to_string(), "NO".to_string()));
        let (child_guard, _sender, _receiver) =
            spawn_ipc_process::<WorkerRequest, WorkerResponse>(get_gdalsource_path(), &config)
                .unwrap();

        let environment =
            std::fs::read(format!("/proc/{}/environ", child_guard.child.id())).unwrap();
        let environment: Vec<&[u8]> = environment.split(|&byte| byte == 0).collect();
        assert!(environment.contains(&b"OPJ_TILE_INDEX_CACHE=NO".as_slice()));
        assert!(environment.contains(&b"OPENBLAS_NUM_THREADS=1".as_slice()));
        assert!(environment.contains(&b"OMP_NUM_THREADS=1".as_slice()));
    }

    #[test]
    #[serial_test::serial]
    fn test_ipc_channel_roundtrip_tile() {
        let output_shape: GridShape2D = [8, 8].into();

        let read_advise = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), output_shape),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let payload = IpcChannelMessagePayload {
            dataset_params: GdalDatasetParameters {
                file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF").into(),
                rasterband_channel: 1,
                geo_transform: GdalDatasetGeoTransform {
                    origin_coordinate: (-180., 90.).into(),
                    x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
                },
                width: 3600,
                height: 1800,
                file_not_found_handling: FileNotFoundHandling::NoData,
                no_data_value: Some(0.),
                properties_mapping: Some(vec![
                    GdalMetadataMapping {
                        source_key: RasterPropertiesKey {
                            domain: None,
                            key: "AREA_OR_POINT".to_string(),
                        },
                        target_type: RasterPropertiesEntryType::String,
                        target_key: RasterPropertiesKey {
                            domain: None,
                            key: "AREA_OR_POINT".to_string(),
                        },
                    },
                    GdalMetadataMapping {
                        source_key: RasterPropertiesKey {
                            domain: Some("IMAGE_STRUCTURE".to_string()),
                            key: "COMPRESSION".to_string(),
                        },
                        target_type: RasterPropertiesEntryType::String,
                        target_key: RasterPropertiesKey {
                            domain: Some("IMAGE_STRUCTURE_INFO".to_string()),
                            key: "COMPRESSION".to_string(),
                        },
                    },
                ]),
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: true,
                retry: None,
            },
            read_id: None,
            request: GdalRequest::Read {
                read_advise,
                data_type: RasterDataType::U8,
                kind: GdalReadKind::Raster { level_factor: None },
            },
        };

        let msg = IpcChannelMessage::new_request_tile_message(payload);

        let (_child_guard, sender, receiver) = spawn_ipc_process::<WorkerRequest, WorkerResponse>(
            get_gdalsource_path(),
            &WorkerConfig::default(),
        )
        .unwrap();

        sender
            .send(WorkerRequest::Read {
                message: Box::new(msg),
                retry: None,
            })
            .unwrap();
        let rx_result = receiver
            .recv()
            .inspect_err(|e| panic!("IPC receive: {e:?}"))
            .unwrap();

        let WorkerResponse::ReadResult(result) = rx_result else {
            panic!("Expected read result");
        };
        let IpcChannelResult::Raster(byte_payload) = result.unwrap() else {
            panic!("expected a classic raster result for a 2D read");
        };

        let result_2: GdalIpcPayload<u8> = (&byte_payload).try_into().unwrap();

        let grid_and_props: GridAndProperties<u8, GridBoundingBox2D> = result_2.into();

        assert!(!grid_and_props.grid.is_empty());

        let grid = grid_and_props.grid.into_materialized_masked_grid();

        assert_eq!(grid.inner_grid.data.len(), 64);
        assert_eq!(grid.validity_mask.data.len(), 64);
    }

    // This method loads raster data from a cropped MODIS NDVI raster.
    // To inspect the byte values first convert the file to XYZ with GDAL:
    // 'gdal_translate -of xyz MOD13A2_M_NDVI_2014-04-01_30X30.tif MOD13A2_M_NDVI_2014-04-01_30x30.xyz'
    // Then you can convert them to gruped bytes:
    // 'cut -d ' ' -f 1,2 --complement MOD13A2_M_NDVI_2014-04-01_30x30.xyz | xargs -n 30 > MOD13A2_M_NDVI_2014-04-01_30x30_bytes.txt'.
    fn load_ndvi_apr_2014_cropped(
        gdal_read_advice: GdalReadAdvise,
    ) -> Result<GridAndProperties<u8>, IpcProcessError> {
        let dataset_params = GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/cropped/MOD13A2_M_NDVI_2014-04-01_30x30.tif")
                .into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (8.0, 57.4).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 30,
            height: 30,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(255.),
            properties_mapping: Some(vec![GdalMetadataMapping {
                source_key: RasterPropertiesKey {
                    domain: None,
                    key: "AREA_OR_POINT".to_string(),
                },
                target_type: RasterPropertiesEntryType::String,
                target_key: RasterPropertiesKey {
                    domain: None,
                    key: "AREA_OR_POINT".to_string(),
                },
            }]),
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let mut gdc = GdalDatasetHolder::default();
        let dataset = gdc.get_or_open(&dataset_params, false).unwrap();

        let reader_payload =
            GdalHandling::load_tile_data::<u8>(dataset, &dataset_params, gdal_read_advice, None)?;

        let grid_and_props: GridAndProperties<u8, GridBoundingBox2D> = reader_payload.into();
        Ok(grid_and_props.into())
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_load_tile_data_top_left() {
        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [8, 8].into()),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let GridAndProperties { grid, properties } =
            load_ndvi_apr_2014_cropped(gdal_read_advice).unwrap();

        assert!(!grid.is_empty());

        let grid = grid.into_materialized_masked_grid();

        assert_eq!(grid.inner_grid.data.len(), 64);
        // pixel value are the top left 8x8 block from MOD13A2_M_NDVI_2014-04-01_27x27_bytes.txt
        assert_eq!(
            grid.inner_grid.data,
            &[
                255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
                255, 255, 255, 255, 255, 255, 127, 107, 255, 255, 255, 255, 255, 164, 185, 182,
                255, 255, 255, 175, 186, 190, 167, 140, 255, 255, 161, 175, 184, 173, 170, 188,
                255, 255, 128, 177, 165, 145, 191, 174, 255, 117, 100, 174, 159, 147, 99, 135
            ]
        );

        assert_eq!(grid.validity_mask.data.len(), 64);
        // pixel mask is pixel > 0 from the top left 8x8 block from MOD13A2_M_NDVI_2014-04-01_27x27_bytes.txt
        assert_eq!(
            grid.validity_mask.data,
            &[
                false, false, false, false, false, false, false, false, false, false, false, false,
                false, false, false, false, false, false, false, false, false, false, true, true,
                false, false, false, false, false, true, true, true, false, false, false, true,
                true, true, true, true, false, false, true, true, true, true, true, true, false,
                false, true, true, true, true, true, true, false, true, true, true, true, true,
                true, true
            ]
        );

        assert_eq!(
            properties.get_property(&RasterPropertiesKey {
                key: "AREA_OR_POINT".to_string(),
                domain: None,
            }),
            Some(&RasterPropertiesEntry::String("Area".to_string()))
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_load_tile_data_overlaps_dataset_bounds_top_left_out1() {
        // shift world bbox one pixel up and to the left
        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [7, 7].into()), // this is the data we can read
            read_window_bounds: GridBoundingBox2D::new([1, 1], [7, 7]).unwrap(), // this is the area we can fill in target
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(), // this is the area of the target
            flip_y: false,
        };

        let GridAndProperties {
            grid,
            properties: _properties,
        } = load_ndvi_apr_2014_cropped(gdal_read_advice).unwrap();

        assert!(!grid.is_empty());

        let x = grid.into_materialized_masked_grid();

        assert_eq!(x.inner_grid.data.len(), 49);
        assert_eq!(
            x.inner_grid.data,
            &[
                255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
                255, 255, 255, 255, 127, 255, 255, 255, 255, 255, 164, 185, 255, 255, 255, 175,
                186, 190, 167, 255, 255, 161, 175, 184, 173, 170, 255, 255, 128, 177, 165, 145,
                191,
            ]
        );

        assert_eq!(x.validity_mask.data.len(), 49);
        // pixel mask is pixel == 255 from the top left 8x8 block from MOD13A2_M_NDVI_2014-04-01_27x27_bytes.txt
        assert_eq!(
            x.validity_mask.data,
            &[
                false, false, false, false, false, false, false, false, false, false, false, false,
                false, false, false, false, false, false, false, false, true, false, false, false,
                false, false, true, true, false, false, false, true, true, true, true, false,
                false, true, true, true, true, true, false, false, true, true, true, true, true,
            ]
        );
    }

    #[test]
    #[serial_test::serial]
    fn it_creates_no_data_only_for_missing_files() {
        hide_gdal_errors();

        let ds = GdalDatasetParameters {
            file_path: "nonexisting_file.tif".into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [8, 8].into()),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let mut gdc = GdalDatasetHolder::default();

        let result = GdalHandling::load_tile_data_with_dataset_retry::<u8>(
            &mut gdc,
            &ds,
            gdal_read_advice,
            None,
        );

        // file not found => specific error
        match result {
            Err(IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::FileNotFound,
                ..
            }) => {}
            _ => panic!("expected FileNotFound error"),
        }

        let ds = GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF").into(),
            rasterband_channel: 100, // invalid channel
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        // invalid channel => error
        let result = GdalHandling::load_tile_data_with_dataset_retry::<u8>(
            &mut gdc,
            &ds,
            gdal_read_advice,
            None,
        );
        match result {
            Err(IpcProcessError::GdalError { .. }) => {}
            _ => panic!("expected GdalError error"),
        }
    }

    /// Parameters of `s3://bucket/{key}` on the S3 mock `server`, retried as often as STAC does.
    fn s3_mock_params(server: &Server, key: &str) -> GdalDatasetParameters {
        GdalDatasetParameters {
            file_path: format!("s3://bucket/{key}").into(),
            rasterband_channel: 1,
            geo_transform: TestDefault::test_default(),
            width: 100,
            height: 100,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: Some(
                [
                    ("AWS_S3_ENDPOINT", server.addr().to_string()),
                    ("AWS_HTTPS", "NO".to_string()),
                    ("AWS_VIRTUAL_HOSTING", "FALSE".to_string()),
                    ("AWS_NO_SIGN_REQUEST", "YES".to_string()),
                    ("CPL_VSIL_CURL_ALLOWED_EXTENSIONS", ".tif".to_string()),
                    ("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR".to_string()),
                    ("GDAL_HTTP_NETRC", "NO".to_string()),
                    ("GDAL_HTTP_MAX_RETRY", "0".to_string()),
                ]
                .map(|(name, value)| (name.to_string(), value))
                .to_vec(),
            ),
            allow_alphaband_as_mask: true,
            retry: Some(super::super::GdalRetryOptions { max_retries: 99 }),
        }
    }

    /// An S3 error response as object stores send it.
    fn s3_error(status: u16, code: &str) -> responders::ResponseBuilder<String> {
        responders::status_code(status)
            .insert_header("Content-Type", "application/xml")
            .body(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{code}</Message></Error>"
            ))
    }

    /// Answers the listings with which GDAL checks whether a missing object is a directory with
    /// an empty listing, as S3 does.
    fn expect_empty_s3_listings(server: &Server) {
        server.expect(
            Expectation::matching(request::path("/bucket/"))
                .times(..)
                .respond_with(
                    responders::status_code(200)
                        .insert_header("Content-Type", "application/xml")
                        .body(
                            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult><Name>bucket</Name><KeyCount>0</KeyCount><MaxKeys>100</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>",
                        ),
                ),
        );
    }

    #[test]
    #[serial_test::serial]
    fn it_does_not_retry_a_missing_s3_object() {
        hide_gdal_errors();

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/bucket/missing.tif"))
                .times(1..)
                .respond_with(s3_error(404, "NoSuchKey")),
        );

        expect_empty_s3_listings(&server);

        let start = Instant::now();
        let result = GdalHandling::load_raster_info_with_dataset_retry(
            &mut GdalDatasetHolder::default(),
            &s3_mock_params(&server, "missing.tif"),
        );

        let error = result.expect_err("the object does not exist");
        assert!(error.is_file_not_found(), "{error:?}");
        // a retry would pause for 1 s first
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    /// A worker waits out a rate limit itself while the pauses add up to at most
    /// `rate_limit_wait_in_worker_seconds`, then hands the read to the pool.
    #[test]
    #[serial_test::serial]
    fn it_waits_out_rate_limits_up_to_the_threshold_before_handing_them_back() {
        hide_gdal_errors();

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/bucket/slow.tif"))
                .times(1..)
                .respond_with(s3_error(429, "SlowDown")),
        );
        expect_empty_s3_listings(&server);
        let params = s3_mock_params(&server, "slow.tif");
        let holder = |seconds| {
            GdalDatasetHolder::new(WorkerRetryConfig {
                rate_limit_wait_in_worker: Duration::from_secs(seconds),
                ..WorkerRetryConfig::default()
            })
        };

        // the first pause of 1 s fits into 2 s, the second of 2 s does not
        let start = Instant::now();
        let outcome = GdalHandling::load_raster_info_resumable(
            &mut holder(2),
            &params,
            Some(RetryProgress::default()),
        );
        let RetryOutcome::Deferred {
            error,
            progress,
            delay,
        } = outcome
        else {
            panic!("expected a read handed back, got {outcome:?}");
        };
        assert!(error.is_rate_limited(), "{error:?}");
        assert_eq!(progress.next_attempt.get(), 3);
        assert_eq!(delay, Duration::from_secs(2));
        assert!(start.elapsed() >= Duration::from_secs(1));

        // without a threshold, the first rate limit goes to the pool
        let start = Instant::now();
        let outcome = GdalHandling::load_raster_info_resumable(
            &mut holder(0),
            &params,
            Some(RetryProgress::default()),
        );
        assert!(
            matches!(outcome, RetryOutcome::Deferred { progress, .. } if progress.next_attempt.get() == 2),
            "{outcome:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    /// A rate limit does not count against the retries of a dataset: one without retries is
    /// retried too, within `max_duration_seconds`.
    #[test]
    #[serial_test::serial]
    fn it_retries_rate_limits_of_datasets_without_retries() {
        hide_gdal_errors();

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/bucket/slow.tif"))
                .times(1..)
                .respond_with(s3_error(429, "SlowDown")),
        );
        expect_empty_s3_listings(&server);
        let params = GdalDatasetParameters {
            retry: None,
            ..s3_mock_params(&server, "slow.tif")
        };

        let outcome = GdalHandling::load_raster_info_resumable(
            &mut GdalDatasetHolder::new(WorkerRetryConfig {
                rate_limit_wait_in_worker: Duration::ZERO,
                ..WorkerRetryConfig::default()
            }),
            &params,
            Some(RetryProgress::default()),
        );

        assert!(
            matches!(outcome, RetryOutcome::Deferred { ref error, .. } if error.is_rate_limited()),
            "the rate limit is retried by the pool, not given up: {outcome:?}"
        );
    }

    /// An attempt during which GDAL reported a rate limit is retried as one, also if GDAL failed
    /// it with another error, e.g. `IReadBlock failed`.
    #[test]
    #[serial_test::serial]
    fn it_retries_failures_after_a_reported_rate_limit_as_rate_limits() {
        let mut holder = GdalDatasetHolder::new(WorkerRetryConfig {
            rate_limit_wait_in_worker: Duration::ZERO,
            ..WorkerRetryConfig::default()
        });

        let outcome = GdalHandling::open_with_retry(
            &mut holder,
            &get_params(),
            Some(RetryProgress::default()),
            false,
            |_, _| -> Result<(), IpcProcessError> {
                // as GDAL tells of a rate limited range request of a block
                super::super::throttle::note_gdal_debug_message("VSICURL: Got response_code=429");
                Err(IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::Unknown,
                    details: "IReadBlock failed at X offset 0, Y offset 0".to_owned(),
                })
            },
        );

        let RetryOutcome::Deferred { error, .. } = outcome else {
            panic!("expected a rate limit handed back, got {outcome:?}");
        };
        assert!(error.is_rate_limited(), "{error:?}");
        assert_eq!(
            error.throttle_event(Duration::ZERO).unwrap().http_status,
            429
        );
    }

    /// A read that waited in the queue of the pool for longer than `max_duration_seconds` gives
    /// up without asking the data source again.
    #[test]
    #[serial_test::serial]
    fn it_gives_up_a_resumed_read_without_time_left_before_the_attempt() {
        // the server fails the test on any request
        let server = Server::run();
        let progress = RetryProgress {
            next_attempt: NonZeroUsize::new(2).unwrap(),
            counted_failures: 0,
            elapsed: WorkerRetryConfig::default().max_duration,
        };

        let outcome = GdalHandling::load_raster_info_resumable(
            &mut GdalDatasetHolder::default(),
            &s3_mock_params(&server, "slow.tif"),
            Some(progress),
        );

        assert!(
            matches!(outcome, RetryOutcome::Done(Err(ref error)) if error.is_rate_limited()),
            "{outcome:?}"
        );
    }

    #[test]
    #[serial_test::serial]
    fn it_does_not_retry_a_denied_s3_object() {
        hide_gdal_errors();

        let server = Server::run();
        server.expect(
            Expectation::matching(request::path("/bucket/denied.tif"))
                .times(1..)
                .respond_with(s3_error(403, "AccessDenied")),
        );

        expect_empty_s3_listings(&server);

        let start = Instant::now();
        let result = GdalHandling::load_raster_info_with_dataset_retry(
            &mut GdalDatasetHolder::default(),
            &s3_mock_params(&server, "denied.tif"),
        );

        let error = result.expect_err("access is denied");
        assert!(
            matches!(
                error,
                IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::AccessDenied,
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn it_limits_retries_by_the_worker_config() {
        let params = GdalDatasetParameters {
            retry: Some(super::super::GdalRetryOptions { max_retries: 99 }),
            ..get_params()
        };

        let limits = GdalHandling::retry_limits(
            &params,
            WorkerRetryConfig {
                max_backoff: Duration::from_secs(8),
                max_duration: Duration::from_secs(180),
                rate_limit_wait_in_worker: Duration::from_secs(2),
            },
        );

        assert_eq!(
            limits,
            SyncRetryLimits {
                max_retries: 99,
                initial_delay: Duration::from_secs(1),
                backoff_factor: 2.,
                max_delay: Some(Duration::from_secs(8)),
                max_duration: Some(Duration::from_secs(180)),
            }
        );
        assert_eq!(
            GdalHandling::retry_limits(&get_params(), WorkerRetryConfig::default()).max_retries,
            0
        );
    }

    #[test]
    #[serial_test::serial]
    fn it_creates_no_data_only_for_http_404() {
        let server = Server::run();

        server.expect(
            Expectation::matching(request::method_path("HEAD", "/non_existing.tif"))
                .times(1)
                .respond_with(responders::cycle![responders::status_code(404),]),
        );

        server.expect(
            Expectation::matching(request::method_path("HEAD", "/internal_error.tif"))
                .times(1)
                .respond_with(responders::cycle![responders::status_code(500),]),
        );

        let ds = GdalDatasetParameters {
            file_path: server.url_str("/non_existing.tif").into(),
            rasterband_channel: 1,
            geo_transform: TestDefault::test_default(),
            width: 100,
            height: 100,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: Some(vec![
                (
                    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS".to_owned(),
                    ".tif".to_owned(),
                ),
                (
                    "GDAL_DISABLE_READDIR_ON_OPEN".to_owned(),
                    "EMPTY_DIR".to_owned(),
                ),
                ("GDAL_HTTP_NETRC".to_owned(), "NO".to_owned()),
                ("GDAL_HTTP_MAX_RETRY".to_owned(), "0".to_string()),
            ]),
            allow_alphaband_as_mask: true,
            retry: None,
        };

        // 404 => no data
        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [8, 8].into()),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let mut gdc = GdalDatasetHolder::default();

        let result = GdalHandling::load_tile_data_with_dataset_retry::<u8>(
            &mut gdc,
            &ds,
            gdal_read_advice,
            None,
        );

        // file not found => specific error
        match result {
            Err(IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::FileNotFound,
                ..
            }) => {}
            _ => panic!("expected FileNotFound error"),
        }

        let ds = GdalDatasetParameters {
            file_path: server.url_str("/internal_error.tif").into(),
            rasterband_channel: 1,
            geo_transform: TestDefault::test_default(),
            width: 100,
            height: 100,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: Some(vec![
                (
                    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS".to_owned(),
                    ".tif".to_owned(),
                ),
                (
                    "GDAL_DISABLE_READDIR_ON_OPEN".to_owned(),
                    "EMPTY_DIR".to_owned(),
                ),
                ("GDAL_HTTP_NETRC".to_owned(), "NO".to_owned()),
                ("GDAL_HTTP_MAX_RETRY".to_owned(), "0".to_string()),
            ]),
            allow_alphaband_as_mask: true,
            retry: None,
        };

        // 500 => error
        let result = GdalHandling::load_tile_data_with_dataset_retry::<u8>(
            &mut gdc,
            &ds,
            gdal_read_advice,
            None,
        );
        match result {
            Err(IpcProcessError::GdalError { .. }) => {}
            _ => panic!("expected GdalError error"),
        }
    }

    #[test]
    #[serial_test::serial]
    fn it_retries_only_after_clearing_vsi_cache() {
        hide_gdal_errors();

        let server = Server::run();

        server.expect(
            Expectation::matching(request::method_path("HEAD", "/foo.tif"))
                .times(2)
                .respond_with(responders::cycle![
                    // first generic error
                    responders::status_code(500),
                    // then 404 file not found
                    responders::status_code(404)
                ]),
        );

        let params = GdalDatasetParameters {
            file_path: server.url_str("/foo.tif").into(),
            rasterband_channel: 1,
            geo_transform: TestDefault::test_default(),
            width: 100,
            height: 100,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: Some(vec![
                (
                    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS".to_owned(),
                    ".tif".to_owned(),
                ),
                (
                    "GDAL_DISABLE_READDIR_ON_OPEN".to_owned(),
                    "EMPTY_DIR".to_owned(),
                ),
                ("GDAL_HTTP_NETRC".to_owned(), "NO".to_owned()),
                ("GDAL_HTTP_MAX_RETRY".to_owned(), "0".to_string()),
            ]),
            allow_alphaband_as_mask: true,
            retry: None,
        };

        // The `/vsicurl/` prefix is added when the dataset is opened
        let file_path = params.file_path_for_open();

        let _thread_local_configs = params
            .gdal_config_options
            .as_ref()
            .map(|config_options| GdalConfigOptions::new(config_options));

        // first fail
        let result = gdal_open_ex_gdal_error(
            file_path.as_path(),
            DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_RASTER,
                ..DatasetOptions::default()
            },
        );

        // it failed, but not with file not found
        assert!(result.is_err());
        if let Err(error) = result {
            assert!(!IpcProcessError::from(error).is_file_not_found());
        }

        // second fail doesn't even try, so still not "file not found", even though it should be now
        let result = gdal_open_ex_gdal_error(
            file_path.as_path(),
            DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_RASTER,
                ..DatasetOptions::default()
            },
        );

        assert!(result.is_err());
        if let Err(error) = result {
            assert!(!IpcProcessError::from(error).is_file_not_found());
        }

        GdalHandling::clear_gdal_vsi_cache_for_path(file_path.as_path());

        // after clearing the cache, it tries again
        let result = gdal_open_ex_gdal_error(
            file_path.as_path(),
            DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_RASTER,
                ..DatasetOptions::default()
            },
        );

        // now we get the file not found error
        assert!(result.is_err());
        if let Err(error) = result {
            assert!(IpcProcessError::from(error).is_file_not_found());
        }
    }

    #[test]
    #[serial_test::serial]
    #[allow(clippy::too_many_lines)]
    fn read_up_side_down_raster() {
        let up_side_down_params = GdalDatasetParameters {
            file_path: test_data!(
                "raster/modis_ndvi/flipped_axis_y/MOD13A2_M_NDVI_2014-01-01_flipped_y.tiff"
            )
            .into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., -90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(0.),
            properties_mapping: Some(vec![
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                },
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE_INFO".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                },
            ]),
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let ge_global_dataset_grid = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(-180., 90.), 0.1, -0.1),
            GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap(),
        );

        let gdal_dataset_grid = ge_global_dataset_grid.flip_axis_y(); // first, flip axis
        assert_approx_eq!(
            Coordinate2D,
            gdal_dataset_grid.geo_transform().origin_coordinate,
            Coordinate2D::new(-180., 90.)
        );
        assert_approx_eq!(
            f64,
            gdal_dataset_grid.geo_transform.y_pixel_size().get(),
            0.1
        );
        assert_approx_eq!(
            f64,
            gdal_dataset_grid.geo_transform.x_pixel_size().get(),
            0.1
        );
        assert_eq!(
            gdal_dataset_grid.grid_bounds,
            GridBoundingBox2D::new_min_max(-1800, -1, 0, 3599).unwrap()
        );

        let gdal_dataset_grid = gdal_dataset_grid
            .with_moved_origin_exact_grid(Coordinate2D::new(-180., -90.))
            .unwrap(); // second, move origin (to other side of axis)
        assert_approx_eq!(
            Coordinate2D,
            gdal_dataset_grid.geo_transform().origin_coordinate,
            Coordinate2D::new(-180., -90.)
        );
        assert_approx_eq!(
            f64,
            gdal_dataset_grid.geo_transform.y_pixel_size().get(),
            0.1
        );
        assert_approx_eq!(
            f64,
            gdal_dataset_grid.geo_transform.x_pixel_size().get(),
            0.1
        );
        assert_eq!(
            gdal_dataset_grid.grid_bounds,
            GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap()
        );

        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([1466, 1880].into(), [8, 8].into()),
            read_window_bounds: GridBoundingBox2D::new([326, 1880], [326 + 7, 1880 + 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([326, 1880], [326 + 7, 1880 + 7]).unwrap(),
            flip_y: true,
        };

        let mut gdc = GdalDatasetHolder::default();
        let dataset = gdc.get_or_open(&up_side_down_params, false).unwrap();

        let reader_payload = GdalHandling::load_tile_data::<u8>(
            dataset,
            &up_side_down_params,
            gdal_read_advice,
            None,
        )
        .unwrap();

        let GridAndProperties { grid, properties } = reader_payload.into();
        assert!(!grid.is_empty());
        let grid = grid.into_materialized_masked_grid();

        assert_eq!(grid.inner_grid.data.len(), 64);

        assert_eq!(
            grid.inner_grid.data,
            &[
                // this is not yet flipped!
                255, 47, 42, 82, 81, 76, 73, 98, 255, 255, 59, 95, 85, 66, 105, 104, 255, 255, 91,
                97, 100, 86, 78, 106, 255, 255, 255, 97, 102, 91, 73, 72, 255, 255, 255, 255, 255,
                68, 81, 93, 255, 255, 255, 255, 255, 255, 53, 47, 255, 255, 255, 255, 255, 255,
                255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
            ]
        );

        assert_eq!(grid.validity_mask.data.len(), 64);
        assert_eq!(grid.validity_mask.data, &[true; 64]);

        assert!(properties.offset_option().is_none());
        assert!(properties.scale_option().is_none());
    }

    #[test]
    #[serial_test::serial]
    fn read_raster_and_offset_scale() {
        let up_side_down_params = GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/cropped/MOD13A2_M_NDVI_2014-04-01_30x30.tif")
                .into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (8.0, 57.4).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 30,
            height: 30,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(255.),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [8, 8].into()),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [7, 7]).unwrap(),
            flip_y: false,
        };

        let mut gdc = GdalDatasetHolder::default();
        let dataset = gdc.get_or_open(&up_side_down_params, false).unwrap();

        let GridAndProperties { grid, properties } = GdalHandling::load_tile_data::<u8>(
            dataset,
            &up_side_down_params,
            gdal_read_advice,
            None,
        )
        .unwrap()
        .into();

        assert!(!grid.is_empty());

        let grid = grid.into_materialized_masked_grid();

        assert_eq!(grid.inner_grid.data.len(), 64);
        // pixel value are the top left 8x8 block from MOD13A2_M_NDVI_2014-04-01_27x27_bytes.txt
        assert_eq!(
            grid.inner_grid.data,
            &[
                255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
                255, 255, 255, 255, 255, 255, 127, 107, 255, 255, 255, 255, 255, 164, 185, 182,
                255, 255, 255, 175, 186, 190, 167, 140, 255, 255, 161, 175, 184, 173, 170, 188,
                255, 255, 128, 177, 165, 145, 191, 174, 255, 117, 100, 174, 159, 147, 99, 135
            ]
        );

        assert_eq!(grid.validity_mask.data.len(), 64);
        // pixel mask is pixel > 0 from the top left 8x8 block from MOD13A2_M_NDVI_2014-04-01_27x27_bytes.txt
        assert_eq!(
            grid.validity_mask.data,
            &[
                false, false, false, false, false, false, false, false, false, false, false, false,
                false, false, false, false, false, false, false, false, false, false, true, true,
                false, false, false, false, false, true, true, true, false, false, false, true,
                true, true, true, true, false, false, true, true, true, true, true, true, false,
                false, true, true, true, true, true, true, false, true, true, true, true, true,
                true, true
            ]
        );

        assert_eq!(properties.offset_option(), Some(1.));
        assert_eq!(properties.scale_option(), Some(2.));

        assert!(approx_eq!(f64, properties.offset(), 1.));
        assert!(approx_eq!(f64, properties.scale(), 2.));
    }

    #[test]
    #[serial_test::serial]
    #[allow(clippy::float_cmp)]
    fn read_all_valid_with_no_data_override() {
        // This test verifies that when GDAL reports all pixels as valid
        // (is_all_valid returns true), but an explicit no_data_value is set
        // in the parameters, the override is honored and the result is
        // WithNoData variant instead of AllValid.
        //
        // The file grid_blit_valid_only/expected.tif is used because:
        // - It has no NoData value set in GDAL
        // - It has no mask band
        // - Therefore, is_all_valid() returns true
        // - We provide an explicit no_data_value override in parameters
        // - The code should return WithNoData with that override value

        let params = GdalDatasetParameters {
            file_path: test_data!("raster/grid_blit_valid_only/expected.tif").into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (0., 4.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
            },
            width: 4,
            height: 4,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(100.), // Set explicit override on a file with no nodata
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [4, 4].into()),
            read_window_bounds: GridBoundingBox2D::new([0, 0], [3, 3]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, 0], [3, 3]).unwrap(),
            flip_y: false,
        };

        let mut gdc = GdalDatasetHolder::default();
        let dataset = gdc.get_or_open(&params, false).unwrap();

        let reader_payload =
            GdalHandling::load_tile_data::<u8>(dataset, &params, gdal_read_advice, None).unwrap();

        // Verify that the override no_data_value is being used
        // Without the fix, this would return AllValid and the test would fail
        match &reader_payload.data_variant {
            GdalDataGridVariant::WithNoData {
                data,
                no_data_value,
            } => {
                // If we get here, the override is being honored
                assert_ne!(*data, [] as [u8; 0]);
                assert_eq!(
                    *no_data_value, 100.,
                    "no_data_value should be the override (100.0)"
                );
            }
            GdalDataGridVariant::AllValid { .. } => {
                // This would fail without the fix, as the override would be ignored
                panic!(
                    "Override was not honored: got AllValid variant instead of WithNoData variant. \
                     The no_data_value override from parameters is not being applied. \
                     This indicates the fix for honoring explicit no_data_value on all-valid rasters is missing."
                );
            }
            other => {
                panic!("Expected WithNoData or AllValid variant, but got {other:?}");
            }
        }
    }

    /// Reads one 256x256 tile of the sparse test files. Only the left tile (`x = 0`) is stored in the files.
    fn load_sparse_tile(
        file_name: &str,
        x: isize,
        no_data_value: Option<f64>,
    ) -> GdalDataGridVariant<u8> {
        let params = GdalDatasetParameters {
            file_path: test_data!("raster/sparse").join(file_name),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (8.0, 57.4).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 512,
            height: 256,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let gdal_read_advice = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, x].into(), [256, 256].into()),
            read_window_bounds: GridBoundingBox2D::new([0, x], [255, x + 255]).unwrap(),
            bounds_of_target: GridBoundingBox2D::new([0, x], [255, x + 255]).unwrap(),
            flip_y: false,
        };

        let mut gdc = GdalDatasetHolder::default();
        let dataset = gdc.get_or_open(&params, false).unwrap();

        GdalHandling::load_tile_data::<u8>(dataset, &params, gdal_read_advice, None)
            .unwrap()
            .data_variant
    }

    #[test]
    #[serial_test::serial]
    fn it_skips_reading_tiles_missing_in_sparse_files() {
        // the band's no-data value fills the missing tile
        assert!(matches!(
            load_sparse_tile("sparse_nodata.tif", 256, None),
            GdalDataGridVariant::Empty
        ));
        // the override matches the fill value 0
        assert!(matches!(
            load_sparse_tile("sparse_no_nodata.tif", 256, Some(0.)),
            GdalDataGridVariant::Empty
        ));
        // data and mask are both missing
        assert!(matches!(
            load_sparse_tile("sparse_mask.tif", 256, None),
            GdalDataGridVariant::Empty
        ));
    }

    #[test]
    #[serial_test::serial]
    fn it_reads_tiles_missing_in_sparse_files_if_the_fill_value_is_valid() {
        // without no-data, the fill value 0 is valid data
        assert!(matches!(
            load_sparse_tile("sparse_no_nodata.tif", 256, None),
            GdalDataGridVariant::AllValid { .. }
        ));
        // the override differs from the fill value 0
        assert!(matches!(
            load_sparse_tile("sparse_nodata.tif", 256, Some(255.)),
            GdalDataGridVariant::WithNoData { .. }
        ));
        // the stored mask marks the filled pixels as valid
        assert!(matches!(
            load_sparse_tile("sparse_dense_mask.tif", 256, None),
            GdalDataGridVariant::WithExplicitMask { .. }
        ));
    }

    #[test]
    #[serial_test::serial]
    fn it_reads_tiles_stored_in_sparse_files() {
        assert!(matches!(
            load_sparse_tile("sparse_nodata.tif", 0, None),
            GdalDataGridVariant::WithNoData { .. }
        ));
        assert!(matches!(
            load_sparse_tile("sparse_mask.tif", 0, None),
            GdalDataGridVariant::WithExplicitMask { .. }
        ));
    }

    #[test]
    fn it_reports_a_file_without_crs_as_unreferenced() {
        let dir = tempfile::tempdir().unwrap();
        let mut params = get_params();
        params.file_path = dir.path().join("no_crs.tif");
        gdal::DriverManager::get_driver_by_name("GTiff")
            .unwrap()
            .create_with_band_type::<u8, _>(&params.file_path, 4, 4, 1)
            .unwrap()
            .close()
            .unwrap();

        let info = GdalHandling::load_raster_info_with_dataset_retry(
            &mut GdalDatasetHolder::default(),
            &params,
        )
        .unwrap();
        assert_eq!(info.spatial_reference, SpatialReferenceOption::Unreferenced);
    }

    #[test]
    fn it_reads_raster_info_without_pixels() {
        let mut holder = GdalDatasetHolder::default();

        let info = GdalHandling::load_raster_info_with_dataset_retry(&mut holder, &get_params())
            .expect("the NDVI fixture opens");
        assert_eq!(info.data_type, RasterDataType::U8);
        assert_eq!(info.spatial_reference, SpatialReference::epsg_4326().into());
        assert_eq!(info.levels.len(), 1, "the NDVI fixture has no overviews");

        // a missing file is an error, whatever `file_not_found_handling` says
        let mut missing = get_params();
        missing.file_path = test_data!("raster/does_not_exist.tif").into();
        assert!(GdalHandling::load_raster_info_with_dataset_retry(&mut holder, &missing).is_err());
    }

    #[test]
    fn it_reads_the_grid_and_crs_of_a_netcdf_header() {
        let mut params = get_params();
        params.file_path = test_data!("raster/netcdf_stac/s3_syn_v10_ndvi.nc").into();

        let info = GdalHandling::load_raster_info_with_dataset_retry(
            &mut GdalDatasetHolder::default(),
            &params,
        )
        .expect("the NetCDF fixture opens");

        assert_eq!(info.data_type, RasterDataType::U8);
        // an unnamed geographic CRS on the WGS 84 ellipsoid
        assert_eq!(info.spatial_reference, SpatialReference::epsg_4326().into());
        assert_eq!(info.no_data_value, Some(255.));
        assert_eq!((info.levels[0].size_x, info.levels[0].size_y), (16, 8));
        let geo_transform = info.geo_transform.expect("the fixture has a geo transform");
        assert_approx_eq!(
            f64,
            geo_transform.origin_coordinate.x,
            -10.995_535_714_285_715,
            epsilon = 1e-12
        );
        assert_approx_eq!(
            f64,
            geo_transform.origin_coordinate.y,
            75.004_464_285_714_29,
            epsilon = 1e-12
        );
        // GDAL derives the pixel size from the coordinate vectors, rounded to 15 digits
        assert_approx_eq!(
            f64,
            geo_transform.x_pixel_size.get(),
            0.008_928_571_428_571,
            epsilon = 1e-15
        );
        assert_approx_eq!(
            f64,
            geo_transform.y_pixel_size.get(),
            -0.008_928_571_428_571,
            epsilon = 1e-15
        );
    }

    /// A 64x64 u16 `GeoTIFF` in 16x16 blocks. Its overviews (2, 4) hold 7, its full resolution 9.
    fn tiled_tiff_with_overviews(dir: &Path) -> GdalDatasetParameters {
        use gdal::cpl::CslStringList;

        let file_path = dir.join("tiled_with_overviews.tif");
        let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
        let options: CslStringList = ["TILED=YES", "BLOCKXSIZE=16", "BLOCKYSIZE=16"]
            .into_iter()
            .collect();
        let mut dataset = driver
            .create_with_band_type_with_options::<u16, _>(&file_path, 64, 64, 1, &options)
            .unwrap();
        dataset
            .set_geo_transform(&[0., 1., 0., 64., 0., -1.])
            .unwrap();
        let write = |dataset: &GdalDataset, value: u16| {
            let mut band = dataset.rasterband(1).unwrap();
            let mut buffer = gdal::raster::Buffer::new((64, 64), vec![value; 64 * 64]);
            band.write((0, 0), (64, 64), &mut buffer).unwrap();
        };
        write(&dataset, 7);
        // GDAL does not update the overviews when the full resolution changes afterwards
        dataset.build_overviews("NEAREST", &[2, 4], &[]).unwrap();
        write(&dataset, 9);
        dataset.close().unwrap();

        GdalDatasetParameters {
            file_path,
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (0., 64.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
            },
            width: 64,
            height: 64,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        }
    }

    #[test]
    fn it_reads_the_levels_and_one_level_at_native_size() {
        let dir = tempfile::tempdir().unwrap();
        let params = tiled_tiff_with_overviews(dir.path());
        let mut holder = GdalDatasetHolder::default();

        let layout =
            GdalHandling::load_raster_info_with_dataset_retry(&mut holder, &params).unwrap();
        let sizes: Vec<_> = layout.levels.iter().map(|l| (l.size_x, l.size_y)).collect();
        assert_eq!(sizes, vec![(64, 64), (32, 32), (16, 16)]);
        assert_eq!(
            (layout.levels[0].block_size_x, layout.levels[0].block_size_y),
            (16, 16)
        );

        assert_eq!(
            layout.missing_overview_level(std::num::NonZeroU32::new(4).unwrap()),
            None
        );
        assert_eq!(
            layout.missing_overview_level(std::num::NonZeroU32::new(8).unwrap()),
            std::num::NonZeroU32::new(8)
        );

        let window = GridBoundingBox2D::new([0, 0], [7, 7]).unwrap();
        let read_advise = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new([0, 0].into(), [8, 8].into()),
            read_window_bounds: window,
            bounds_of_target: window,
            flip_y: false,
        };
        for (factor, expected) in [(1, 9), (2, 7), (4, 7)] {
            let payload = GdalHandling::load_tile_data_with_dataset_retry::<u16>(
                &mut holder,
                &params,
                read_advise,
                NonZeroUsize::new(factor),
            )
            .unwrap();
            assert_eq!(payload.dimensions, window);
            match payload.data_variant {
                GdalDataGridVariant::AllValid { data } => {
                    assert_eq!(data, vec![expected; 64], "factor {factor}");
                }
                other => panic!("expected all-valid data, got {other:?}"),
            }
        }

        assert!(
            matches!(
                GdalHandling::load_tile_data_with_dataset_retry::<u16>(
                    &mut holder,
                    &params,
                    read_advise,
                    NonZeroUsize::new(8),
                ),
                Err(IpcProcessError::MissingOverviewLevel { factor, .. }) if factor.get() == 8
            ),
            "a missing level is an error, not a resampled read"
        );
    }
}

#[cfg(test)]
mod md_slice_tests {
    use super::*;
    use crate::test_data;

    /// Without its scale and offset, a packed array would be served as if its integers were the
    /// values, so an array that cannot be opened for them is an error.
    #[test]
    #[serial_test::serial]
    fn it_fails_if_the_scale_and_offset_cannot_be_read() {
        let dataset = GdalDataset::open_ex(
            test_data!("md/packed.nc"),
            DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_MULTIDIM_RASTER,
                ..DatasetOptions::default()
            },
        )
        .unwrap();

        assert_eq!(
            md_array_scale_offset(&dataset, None, "Band1").unwrap(),
            (Some(0.5), Some(10.0))
        );
        let error = md_array_scale_offset(&dataset, None, "no_such_array").unwrap_err();
        assert!(
            matches!(error, IpcProcessError::GdalError { .. }),
            "{error:?}"
        );
    }

    /// A Zarr array only declares its size, so a few bytes can state a coordinate array of 80 GB.
    #[test]
    #[serial_test::serial]
    fn it_rejects_a_huge_md_coordinate_array() {
        let dir = tempfile::tempdir().unwrap();
        let write = |path: &str, content: serde_json::Value| {
            let path = dir.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content.to_string()).unwrap();
        };
        write(".zgroup", serde_json::json!({"zarr_format": 2}));
        for name in ["lat", "data"] {
            write(
                &format!("{name}/.zarray"),
                serde_json::json!({
                    "zarr_format": 2,
                    "shape": [10_000_000_000_u64],
                    "chunks": [1000],
                    "dtype": "<f8",
                    "compressor": null,
                    "fill_value": 0.0,
                    "order": "C",
                    "filters": null,
                }),
            );
            write(
                &format!("{name}/.zattrs"),
                serde_json::json!({"_ARRAY_DIMENSIONS": ["lat"], "units": "degrees_north"}),
            );
        }
        let dataset = GdalDataset::open_ex(
            dir.path(),
            DatasetOptions {
                open_flags: GdalOpenFlags::GDAL_OF_MULTIDIM_RASTER,
                ..DatasetOptions::default()
            },
        )
        .unwrap();

        let error = with_md_array(&dataset, None, "data", md_array_info).unwrap_err();

        assert!(
            matches!(
                &error,
                IpcProcessError::TooManyMdCoordinates { dimension, size: 10_000_000_000, .. }
                    if dimension == "lat"
            ),
            "{error:?}"
        );
    }

    #[test]
    fn it_gathers_an_md_slice_without_z_role_as_the_whole_buffer() {
        let mapping = [MdAxisMapping::Y, MdAxisMapping::X];

        let slice = gather_md_slice((0..4).collect(), &[2, 2], &mapping, NonZeroUsize::MIN);

        assert_eq!(slice, vec![0, 1, 2, 3]);
    }

    #[test]
    fn it_gathers_an_md_slice_with_a_strided_x_axis() {
        let mapping = [MdAxisMapping::X, MdAxisMapping::Time, MdAxisMapping::Y];

        let slice = gather_md_slice((0..4).collect(), &[2, 1, 2], &mapping, NonZeroUsize::MIN);

        assert_eq!(slice, vec![0, 2, 1, 3]);
    }

    #[test]
    fn it_gathers_every_second_row_and_column_of_an_md_slice() {
        // a 3 x 5 [y, x] slice: rows 0 and 2, columns 0, 2 and 4
        let mapping = [MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X];

        let slice = gather_md_slice(
            (0..15).collect(),
            &[1, 3, 5],
            &mapping,
            NonZeroUsize::new(2).unwrap(),
        );

        assert_eq!(slice, vec![0, 2, 4, 10, 12, 14]);

        // the same slice in [x, y] order
        let mapping = [MdAxisMapping::X, MdAxisMapping::Y];
        let transposed = (0..15).map(|i| (i % 3) * 5 + i / 3).collect();

        let slice = gather_md_slice(transposed, &[5, 3], &mapping, NonZeroUsize::new(2).unwrap());

        assert_eq!(slice, vec![0, 2, 4, 10, 12, 14]);
    }

    /// A strided read in strips gives the pixels of one read of the whole window, for every axis
    /// order, and no read is larger than the budget.
    #[test]
    fn it_reads_a_strided_md_slice_in_strips() {
        use MdAxisMapping::{Fixed, Time, X, Y};

        const COLUMNS: usize = 9;
        // two rows of the window at most
        const MAX_BYTES: usize = 2 * COLUMNS * size_of::<u32>();

        let window = GdalReadWindow::new([3, 2].into(), [11, COLUMNS].into());
        for mapping in [
            vec![Time, Y, X],
            vec![X, Time, Y],
            vec![Y, X, Fixed { index: 1 }],
        ] {
            let (start, count) = md_read_window(&mapping, 4, window).unwrap();
            // an array whose values are the indices of its elements, in the array's own axis order
            let read = |start: Vec<u64>, count: Vec<usize>| {
                let mut data = Vec::new();
                for i in 0..count[0] {
                    for j in 0..count[1] {
                        for k in 0..count[2] {
                            data.push(
                                (start[0] as u32 + i as u32) * 10_000
                                    + (start[1] as u32 + j as u32) * 100
                                    + start[2] as u32
                                    + k as u32,
                            );
                        }
                    }
                }
                Ok::<_, IpcProcessError>(data)
            };
            let whole = read(start.clone(), count.clone()).unwrap();

            for step in 1..=5 {
                let step = NonZeroUsize::new(step).unwrap();
                let reads = std::cell::RefCell::new(Vec::new());
                let slice = read_md_slice(
                    |start, count| {
                        let data = read(start, count)?;
                        reads.borrow_mut().push(size_of_val(data.as_slice()));
                        Ok(data)
                    },
                    start.clone(),
                    &count,
                    &mapping,
                    step,
                    MAX_BYTES,
                )
                .unwrap();

                assert_eq!(
                    slice,
                    gather_md_slice(whole.clone(), &count, &mapping, step),
                    "{mapping:?} step {step}"
                );
                let reads = reads.into_inner();
                if step == NonZeroUsize::MIN {
                    assert_eq!(reads.len(), 1);
                } else {
                    assert!(reads.len() > 1);
                    assert!(reads.iter().all(|&bytes| bytes <= MAX_BYTES), "{reads:?}");
                }
            }
        }
    }

    #[test]
    fn it_skips_empty_md_group_segments() {
        assert_eq!(md_group_segments(None).count(), 0);
        assert_eq!(md_group_segments(Some("/")).count(), 0);
        assert_eq!(
            md_group_segments(Some("/atmos")).collect::<Vec<_>>(),
            ["atmos"]
        );
        assert_eq!(
            md_group_segments(Some("atmos/")).collect::<Vec<_>>(),
            ["atmos"]
        );
        assert_eq!(
            md_group_segments(Some("/a//b/")).collect::<Vec<_>>(),
            ["a", "b"]
        );
    }
}
