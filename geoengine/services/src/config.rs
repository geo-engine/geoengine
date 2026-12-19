use crate::datasets::upload::VolumeName;
use crate::error::{self, Result};
use crate::util::parsing::{deserialize_api_prefix, deserialize_base_url_option};
use config::{Config, ConfigError, Environment, File, Map, Source, Value, ValueKind};
use geoengine_datatypes::operations::image::RasterColorizer;
use geoengine_datatypes::primitives::{CacheTtlSeconds, MAX_CACHE_TTL_SECONDS, TimeInterval};
use geoengine_datatypes::raster::TileSize;
use geoengine_datatypes::util::test::TestDefault;
use geoengine_expression::ExpressionDependencies;
use geoengine_operators::cache::new_raster_cache::{
    BlockReadMode, DEFAULT_MIN_BLOCK_TTL_SECONDS, NewRasterCacheEnum,
};
use geoengine_operators::machine_learning::inference::InferenceConfig;
use geoengine_operators::processing::ExpressionCacheConfig;
use geoengine_operators::source::gdal_worker_process::WorkerRetryConfig;
use geoengine_operators::source::native_read::{
    self, ByteSourceConfig, Fetch, HeaderLimits, Jp2Decoder, Jp2Decoding, NativeFormat,
    NativeReaderConfig, PacePer, RasterStoreConfig, Retries,
};
use geoengine_operators::util::WarpMethods;
use geoengine_operators::util::raster_stream_to_geotiff::GdalCompressionNumThreads;
use serde::Deserialize;
use snafu::ResultExt;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Duration;
use url::Url;

static SETTINGS: LazyLock<RwLock<Config>> = LazyLock::new(init_settings);

/// Names the settings file that the server reads instead of `Settings.toml`, absolute or relative
/// to the settings directory, e.g. `GEOENGINE_SETTINGS_FILE=Settings-test.toml`.
///
/// It has a single underscore after the prefix, so it is not read as a setting itself, unlike
/// the `GEOENGINE__SECTION__KEY` overrides.
pub const SETTINGS_FILE_ENV_VAR: &str = "GEOENGINE_SETTINGS_FILE";

fn init_settings() -> RwLock<Config> {
    let mut settings = Config::builder();

    let dir: PathBuf = retrieve_settings_dir().expect("settings directory should exist");

    #[cfg(test)]
    let local_settings = dir.join("Settings-test.toml");

    #[cfg(not(test))]
    let local_settings = local_settings_file(&dir);

    let files: Vec<WorkerOptionNamesInLowerCase<File<_, _>>> =
        [dir.join("Settings-default.toml"), local_settings]
            .into_iter()
            .filter(|p| p.exists())
            .map(|p| WorkerOptionNamesInLowerCase(File::from(p)))
            .collect();

    settings = settings.add_source(files);

    // Override config with environment variables that start with `GEOENGINE__`,
    // e.g. `GEOENGINE__LOGGING__LOG_SPEC=debug`
    // Note: Since variables contain underscores, we need to use something different
    // for separating groups, for instance double underscores `__`
    settings = settings.add_source(Environment::with_prefix("geoengine").separator("__"));

    let config = settings
        .build()
        .expect("it should crash the program if this fails");
    RwLock::new(config)
}

/// A settings file whose GDAL options and environment variables of the workers
/// (`gdal_process_pool.worker.gdal_config_options` and `.environment`) are named in lower case.
///
/// GDAL ignores the case of an option's name, the settings do not; the workers get the names in
/// upper case. Environment variables always
/// arrive in lower case, while `Settings-default.toml` spells the options in upper case, so an
/// override by `GEOENGINE__GDAL_PROCESS_POOL__WORKER__GDAL_CONFIG_OPTIONS__CPL_VSIL_CURL_CHUNK_SIZE`
/// became a second option next to the default. With the names of the files in lower case too,
/// each option is one key, and the order of the settings decides as for any other key:
/// `Settings-default.toml`, then `Settings.toml`, then the environment.
#[derive(Debug, Clone)]
struct WorkerOptionNamesInLowerCase<S>(S);

impl<S: Source + Clone + Send + Sync + 'static> Source for WorkerOptionNamesInLowerCase<S> {
    fn clone_into_box(&self) -> Box<dyn Source + Send + Sync> {
        Box::new(self.clone())
    }

    fn collect(&self) -> std::result::Result<Map<String, Value>, ConfigError> {
        fn table<'a>(value: Option<&'a mut Value>, key: &str) -> Option<&'a mut Value> {
            match &mut value?.kind {
                ValueKind::Table(table) => table.get_mut(key),
                _ => None,
            }
        }

        let mut settings = self.0.collect()?;
        for options in ["gdal_config_options", "environment"] {
            let options = table(
                table(settings.get_mut("gdal_process_pool"), "worker"),
                options,
            );
            if let Some(ValueKind::Table(options)) = options.map(|options| &mut options.kind) {
                *options = std::mem::take(options)
                    .into_iter()
                    .map(|(name, value)| (name.to_ascii_lowercase(), value))
                    .collect();
            }
        }
        Ok(settings)
    }
}

/// test may run in subdirectory
#[cfg(test)]
fn retrieve_settings_dir() -> Result<PathBuf> {
    use crate::error::Error;

    const MAX_PARENT_DIRS: usize = 1;

    let mut settings_dir = std::env::current_dir().context(error::MissingWorkingDirectory)?;

    for _ in 0..=MAX_PARENT_DIRS {
        if settings_dir.join("Settings-default.toml").exists() {
            return Ok(settings_dir);
        }

        // go to parent directory
        if !settings_dir.pop() {
            break;
        }
    }

    Err(Error::MissingSettingsDirectory)
}

#[cfg(not(test))]
fn retrieve_settings_dir() -> Result<PathBuf> {
    std::env::current_dir().context(error::MissingWorkingDirectory)
}

/// The settings file that overrides `Settings-default.toml`: the one that
/// [`SETTINGS_FILE_ENV_VAR`] names, which must be a file, or else `Settings.toml`, if present.
#[cfg(not(test))]
fn local_settings_file(dir: &std::path::Path) -> PathBuf {
    let Some(file) = std::env::var_os(SETTINGS_FILE_ENV_VAR) else {
        return dir.join("Settings.toml");
    };

    let path = dir.join(file);
    assert!(
        path.is_file(),
        "the settings file {} that {SETTINGS_FILE_ENV_VAR} names should be a file",
        path.display()
    );
    path
}

#[cfg(test)]
pub fn set_config<T>(key: &str, value: T) -> Result<()>
where
    T: Into<config::Value>,
{
    let mut settings = SETTINGS
        .write()
        .map_err(|_error| error::Error::ConfigLockFailed)?;

    let builder = Config::builder()
        .add_source(settings.clone())
        .set_override(key, value)
        .context(error::Config)?;

    *settings = builder.build().context(error::Config)?;
    Ok(())
}

pub fn get_config<'a, T>(key: &str) -> Result<T>
where
    T: Deserialize<'a>,
{
    SETTINGS
        .read()
        .map_err(|_error| error::Error::ConfigLockFailed)?
        .get::<T>(key)
        .context(error::Config)
}

pub fn get_config_element<'a, T>() -> Result<T>
where
    T: ConfigElement + Deserialize<'a>,
{
    get_config(T::KEY)
}

pub trait ConfigElement {
    const KEY: &'static str;
}

#[derive(Debug, Deserialize)]
pub struct Web {
    pub bind_address: SocketAddr,
    #[serde(deserialize_with = "deserialize_base_url_option", default)]
    pub external_address: Option<url::Url>,
    /// The api prefix is the path relative to the `bind_adress` where the API is served.
    /// During parsing it is ensured that a slash is at the start and no slash is at the end.
    #[serde(deserialize_with = "deserialize_api_prefix")]
    pub api_prefix: String,
    pub version_api: bool,
    /// Worker threads of the runtime that serves HTTP requests, `0` for one per core
    pub workers: usize,
    /// Max. threads of the blocking pool of that runtime, e.g. for file uploads and GDAL calls of handlers
    pub max_blocking_threads: NonZeroUsize,
}

impl Web {
    /// The base address of the API of the server ending in a slash.
    /// Use this e.g. for generating links to API handlers by joining it with a relative path.
    pub fn api_url(&self) -> Result<Url> {
        Ok(self.external_address.clone().unwrap_or(Url::parse(&format!(
            "http://{}{}/",
            self.bind_address, self.api_prefix
        ))?))
    }
}

impl ConfigElement for Web {
    const KEY: &'static str = "web";
}

#[derive(Debug, Deserialize)]
pub struct Postgres {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub schema: String,
    pub user: String,
    pub password: String,
    pub clear_database_on_start: bool,
}

impl ConfigElement for Postgres {
    const KEY: &'static str = "postgres";
}

#[derive(Debug, Deserialize)]
pub struct ProjectService {
    pub list_limit: u32,
}

impl ConfigElement for ProjectService {
    const KEY: &'static str = "project_service";
}

#[derive(Debug, Deserialize)]
pub struct TilingSpecification {
    pub tile_shape_pixels_x: NonZeroUsize,
    pub tile_shape_pixels_y: NonZeroUsize,
}

impl From<TilingSpecification> for geoengine_datatypes::raster::TilingSpecification {
    fn from(ts: TilingSpecification) -> geoengine_datatypes::raster::TilingSpecification {
        geoengine_datatypes::raster::TilingSpecification {
            tile_size: TileSize::new_typed(ts.tile_shape_pixels_y, ts.tile_shape_pixels_x),
        }
    }
}

impl ConfigElement for TilingSpecification {
    const KEY: &'static str = "raster.tiling_specification";
}

#[derive(Debug, Deserialize)]
pub struct QueryContext {
    pub chunk_byte_size: usize,
    /// Threads of the Rayon pool for operators, `0` for one per core
    pub rayon_threads: usize,
    /// GDAL tile reads a `GdalSource` query keeps in flight
    pub gdal_source_read_ahead: NonZeroUsize,
    /// GDAL tile reads a `MultiBandGdalSource` query keeps in flight
    pub multi_band_gdal_source_read_ahead: NonZeroUsize,
    /// The most boxes a footprint keeps for one time step. Footprints with more boxes are merged.
    pub footprint_boxes_per_step_limit: usize,
    /// The most output tiles whose source an operator visits for a footprint query, see `Settings-default.toml`.
    pub footprint_tiles_limit: usize,
    /// Upper limit in MB for the memory that a `Warp` with the downsampling method `mode` keeps per
    /// output tile
    pub warp_mode_max_memory_per_tile_mb: NonZeroUsize,
    /// The largest error in input pixels of the approximate coordinate transformation of a raster
    /// reprojection, for a `Warp` without `approximationErrorThreshold`; `0` projects exactly
    pub reprojection_approximation_error_px: geoengine_datatypes::util::NonNegativeFiniteF64,
}

impl QueryContext {
    /// The upper limit in bytes for the memory that a `Warp` with the downsampling method `mode`
    /// keeps per output tile
    pub fn warp_mode_max_memory_per_tile(&self) -> usize {
        self.warp_mode_max_memory_per_tile_mb
            .get()
            .saturating_mul(1024 * 1024)
    }

    pub fn gdal_read_ahead(&self) -> geoengine_operators::engine::GdalReadAhead {
        geoengine_operators::engine::GdalReadAhead {
            gdal_source: self.gdal_source_read_ahead.get(),
            multi_band_gdal_source: self.multi_band_gdal_source_read_ahead.get(),
        }
    }
}

impl ConfigElement for QueryContext {
    const KEY: &'static str = "query_context";
}

/// The compiled libraries of expression operators
#[derive(Debug, Deserialize)]
pub struct Expression {
    /// Seconds a library stays in the cache without being requested
    pub library_idle_ttl_seconds: u64,
    /// Seconds between cleanup runs
    pub library_sweep_interval_seconds: NonZeroU64,
    /// Cache size for libraries in MB
    pub library_cache_size_in_mb: u64,
    /// Directory for the libraries
    pub workspace_path: PathBuf,
    /// Directory with the dependencies built with this binary, empty or missing for the build directory
    #[serde(default)]
    pub dependencies_path: Option<PathBuf>,
    /// Max. number of compilers running at the same time
    pub max_concurrent_compilations: NonZeroUsize,
}

impl ConfigElement for Expression {
    const KEY: &'static str = "expression";
}

impl From<Expression> for ExpressionCacheConfig {
    fn from(config: Expression) -> Self {
        Self {
            idle_ttl: Duration::from_secs(config.library_idle_ttl_seconds),
            sweep_interval: Duration::from_secs(config.library_sweep_interval_seconds.get()),
            max_cache_size_in_bytes: config.library_cache_size_in_mb.saturating_mul(1024 * 1024),
            max_concurrent_compilations: config.max_concurrent_compilations,
            workspace_path: config.workspace_path,
            dependencies_path: config
                .dependencies_path
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or_else(|| {
                    ExpressionDependencies::default_dependencies_dir().to_path_buf()
                }),
        }
    }
}

/// The Tokio runtime of the server, which runs the queries
#[derive(Debug, Deserialize)]
pub struct ProcessingRuntime {
    /// Worker threads, `0` for one per core
    pub worker_threads: usize,
    pub max_blocking_threads: NonZeroUsize,
}

impl ConfigElement for ProcessingRuntime {
    const KEY: &'static str = "processing_runtime";
}

#[derive(Debug, Deserialize)]
pub struct DatasetService {
    pub list_limit: u32,
    pub json_size_limit: usize,
    pub loading_info_part_steps: usize,
}

impl ConfigElement for DatasetService {
    const KEY: &'static str = "dataset_service";
}

#[derive(Debug, Deserialize)]
pub struct LayerService {
    pub list_limit: u32,
}

impl ConfigElement for LayerService {
    const KEY: &'static str = "layer_service";
}

#[derive(Debug, Deserialize)]
pub struct TaskManager {
    pub list_limit: u32,
    pub list_default_limit: u32,
}

impl ConfigElement for TaskManager {
    const KEY: &'static str = "task_manager";
}

#[derive(Debug, Deserialize)]
pub struct Upload {
    pub path: PathBuf,
}

impl ConfigElement for Upload {
    const KEY: &'static str = "upload";
}

#[derive(Debug, Deserialize)]
pub struct Logging {
    pub log_spec: String,
    pub log_to_file: bool,
    pub filename_prefix: String,
    pub log_directory: Option<String>,
}

impl ConfigElement for Logging {
    const KEY: &'static str = "logging";
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum OgcDefaultTime {
    #[serde(alias = "now")]
    Now,
    #[serde(alias = "value")]
    Value(TimeStartEnd),
}

impl OgcDefaultTime {
    ///  # Panics
    ///
    /// Panics if configuration is invalid
    /// # TODO: return result instead
    ///
    pub fn time_interval(&self) -> TimeInterval {
        match self {
            OgcDefaultTime::Now => geoengine_datatypes::primitives::TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::now(),
            )
            .expect("config error"),
            OgcDefaultTime::Value(value) => {
                geoengine_datatypes::primitives::TimeInterval::new(&value.start, &value.end)
                    .expect("config error")
            }
        }
    }
}

pub trait DefaultTime {
    fn default_time(&self) -> Option<TimeInterval>;
}

/// The default time of the config section `S`, else of [`Ogc`], else now.
///
/// # Panics
/// Panics if a configured default time is invalid.
pub fn default_time_from_config<S: ConfigElement + DefaultTime + for<'a> Deserialize<'a>>()
-> TimeInterval {
    get_config_element::<S>()
        .ok()
        .and_then(|section| section.default_time())
        .or_else(|| {
            get_config_element::<Ogc>()
                .ok()
                .and_then(|ogc| ogc.default_time.map(|time| time.time_interval()))
        })
        .unwrap_or_else(|| {
            TimeInterval::new_instant(geoengine_datatypes::primitives::TimeInstance::now())
                .expect("is a valid time interval")
        })
}

#[derive(Debug, Deserialize)]
pub struct TimeStartEnd {
    pub start: geoengine_datatypes::primitives::DateTime,
    pub end: geoengine_datatypes::primitives::DateTime,
}

#[derive(Debug, Deserialize)]
pub struct Ogc {
    pub default_time: Option<OgcDefaultTime>,
    pub tiles: Option<OgcApiTilesConfig>,
    pub cors: Option<CorsConfig>,
    /// How WMS `GetMap` and OGC API tiles resample rasters onto the requested grid
    #[serde(default)]
    pub map_resampling: MapResampling,
}

/// How rendered maps (WMS `GetMap`, OGC API tiles) resample rasters onto the requested grid.
/// WCS always uses nearest neighbor, as it returns data values.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum MapResampling {
    /// The methods for the colorizer: the most common class for a palette, the average and
    /// bilinear interpolation for gradients and RGB composites
    #[default]
    Symbology,
    /// Nearest neighbor, which is faster
    Nearest,
}

impl MapResampling {
    /// The methods for rendering with `colorizer`
    pub fn methods(self, colorizer: &RasterColorizer) -> WarpMethods {
        match self {
            Self::Symbology => WarpMethods::for_symbology(colorizer),
            Self::Nearest => WarpMethods::NEAREST,
        }
    }
}

impl ConfigElement for Ogc {
    const KEY: &'static str = "ogc";
}

#[derive(Debug, Deserialize)]
pub struct OgcApiTilesConfig {
    pub request_timeout_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[allow(
    clippy::struct_field_names,
    reason = "field names match the CORS nomenclature"
)]
pub struct CorsConfig {
    pub allow_origin: Option<String>,
    pub allow_headers: Vec<String>,
    pub allow_methods: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct Wcs {
    pub tile_limit: usize,
    pub default_time: Option<OgcDefaultTime>,
    pub request_timeout_seconds: Option<u64>,
}

impl ConfigElement for Wcs {
    const KEY: &'static str = "wcs";
}

impl DefaultTime for Wcs {
    fn default_time(&self) -> Option<TimeInterval> {
        self.default_time
            .as_ref()
            .map(OgcDefaultTime::time_interval)
    }
}

#[derive(Debug, Deserialize)]
pub struct Wfs {
    pub default_time: Option<OgcDefaultTime>,
    pub request_timeout_seconds: Option<u64>,
}

impl ConfigElement for Wfs {
    const KEY: &'static str = "wfs";
}

impl DefaultTime for Wfs {
    fn default_time(&self) -> Option<TimeInterval> {
        self.default_time
            .as_ref()
            .map(OgcDefaultTime::time_interval)
    }
}

#[derive(Debug, Deserialize)]
pub struct Wms {
    pub default_time: Option<OgcDefaultTime>,
    pub request_timeout_seconds: Option<u64>,
    pub max_image_width: u32,
    pub max_image_height: u32,
}

impl ConfigElement for Wms {
    const KEY: &'static str = "wms";
}

impl DefaultTime for Wms {
    fn default_time(&self) -> Option<TimeInterval> {
        self.default_time
            .as_ref()
            .map(OgcDefaultTime::time_interval)
    }
}

#[derive(Debug, Deserialize)]
pub struct Plots {
    pub request_timeout_seconds: Option<u64>,
}

impl ConfigElement for Plots {
    const KEY: &'static str = "plots";
}

#[derive(Debug, Deserialize)]
#[allow(clippy::struct_field_names)] // TODO: find better group name and remove postfix
pub struct DataProvider {
    pub dataset_defs_path: PathBuf,
    pub provider_defs_path: PathBuf,
    pub layer_defs_path: PathBuf,
    pub layer_collection_defs_path: PathBuf,
    /// Optional key material used to encrypt STAC passwords at rest.
    pub password_encryption_key: Option<String>,
}

impl ConfigElement for DataProvider {
    const KEY: &'static str = "dataprovider";
}

#[derive(Debug, Deserialize)]
pub struct Gdal {
    pub compression_num_threads: GdalCompressionNumThreads,
    pub compression_z_level: Option<u8>,
    pub compression_algorithm: Option<Box<str>>,
    pub allowed_drivers: HashSet<String>,
}

impl ConfigElement for Gdal {
    const KEY: &'static str = "gdal";
}

///  Controlls the global `GdalProcessPool`.
/// - `number_of_processes`: The total number of GDAL worker processes to spawn and maintain in the pool.
/// - `max_active_processes`: The maximum number of active (in-flight) requests allowed across all datasets at any given time.
/// - `max_dataset_processes`: The maximum number of active requests allowed concurrently for the same dataset, enforcing per-dataset concurrency limits.
/// - `worker`: Configuration passed to each GDAL worker process at spawn time.
#[derive(Debug, Deserialize)]
#[allow(clippy::struct_field_names)]
pub struct GdalProcessPool {
    pub number_of_processes: u64,
    pub max_active_processes: u64,
    pub max_dataset_processes: u64,
    #[serde(default)]
    pub worker: GdalProcessPoolWorkerConfig,
    pub throttling: GdalProcessPoolThrottling,
}

/// How rate limits of data sources that GDAL workers read from are handled.
#[serde_with::serde_as]
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct GdalProcessPoolThrottling {
    /// Without a new rate limit for this long after the last of the pauses that its rate limits
    /// announced ends, a processing graph is not reported as waiting for rate limited reads
    /// anymore. Whole seconds in the settings.
    #[serde(rename = "status_expiry_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub status_expiry: Duration,
}

impl GdalProcessPool {
    /// Rejects limits of 0, with which GDAL reads would never be dispatched. Limits above the
    /// number of processes are allowed: they just have no effect.
    ///
    /// No processes at all are allowed only if the native reader can read without them: through
    /// block reads, which need the new raster cache, and with a listed format.
    ///
    /// Without workers, JPEG 2000 with the decoder `openjpeg` needs an `OpenJPEG` the native
    /// reader decodes with.
    ///
    /// The native reader follows a dataset's GDAL config options and some of the workers', but no
    /// environment: the workers' options it does not follow and the environment variables of the
    /// workers and of the server, which the workers inherit, with which GDAL may read otherwise
    /// are named in a warning.
    pub fn validate(&self, cache: &Cache, native: &NativeRasterReader) -> Result<()> {
        #[cfg(feature = "openjpeg")]
        let openjpeg =
            || native_read::OpenJpeg::checked_version().map_err(|error| error.to_string());
        // without the feature, the reader decodes with j2k-native and needs no OpenJPEG
        #[cfg(not(feature = "openjpeg"))]
        let openjpeg = || Ok(String::new());
        self.validate_with(cache, native, openjpeg)?;
        if native.formats.is_empty() {
            return Ok(());
        }
        let server: Vec<(String, String)> = std::env::vars_os()
            .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
            .collect();
        let ignored = native_read::NativeRasterReader::ignored_server_settings;
        let options = ignored(self.worker.gdal_config_options.iter().flatten(), false);
        // the workers inherit the server's environment
        let variables = native_read::NativeRasterReader::ignored_server_settings(
            (self.worker.environment.iter().flatten()).chain(server.iter().map(|(k, v)| (k, v))),
            true,
        );
        if !options.is_empty() || !variables.is_empty() {
            // the names only: values may hold secrets
            tracing::warn!(
                ?options,
                ?variables,
                "the native raster reader ignores these GDAL config options of the GDAL workers and environment variables, with which GDAL may reach or read files otherwise than the native reader for datasets that do not state them; such options belong in the datasets' GDAL config options"
            );
        }
        Ok(())
    }

    /// [`Self::validate`] with the check of the system's `OpenJPEG`.
    fn validate_with(
        &self,
        cache: &Cache,
        native: &NativeRasterReader,
        openjpeg: impl FnOnce() -> std::result::Result<String, String>,
    ) -> Result<()> {
        let invalid = |reason: String| Err(crate::error::Error::InvalidConfig { reason });
        if self.max_active_processes == 0 || self.max_dataset_processes == 0 {
            return invalid(format!(
                "gdal_process_pool limits must be at least 1, got max_active_processes = {}, max_dataset_processes = {}",
                self.max_active_processes, self.max_dataset_processes
            ));
        }
        let block_reads = cache.enabled
            && cache.enable_new_raster_cache
            && cache.block_reads != BlockReadMode::Off;
        if self.number_of_processes == 0 && (!block_reads || native.formats.is_empty()) {
            return invalid(
                "gdal_process_pool.number_of_processes = 0 needs block reads ([cache] enabled, enable_new_raster_cache and block_reads other than \"off\") and a format in [raster.native_reader] formats"
                    .to_string(),
            );
        }
        if self.number_of_processes == 0
            && native.formats.contains(&NativeFormat::Jp2)
            && native.jp2.decoder == Jp2Decoder::OpenJpeg
            && let Err(error) = openjpeg()
        {
            return invalid(format!(
                "gdal_process_pool.number_of_processes = 0 with \"jp2\" in raster.native_reader.formats needs an OpenJPEG the native reader decodes with: {error}"
            ));
        }
        Ok(())
    }
}

/// Configuration for GDAL worker processes, passed from the main process at spawn time.
#[derive(Debug, Default, Deserialize)]
pub struct GdalProcessPoolWorkerConfig {
    #[serde(default)]
    pub gdal_config_options: Option<std::collections::HashMap<String, String>>,
    /// Environment variables of each worker process, set when it starts. Names are applied in
    /// upper case.
    #[serde(default)]
    pub environment: Option<std::collections::HashMap<String, String>>,
    #[serde(default)]
    pub logging: WorkerLoggingConfig,
    #[serde(default)]
    pub open_telemetry: OpenTelemetryConfig,
    #[serde(default)]
    pub retry: WorkerRetryConfig,
}

#[derive(Debug, Deserialize)]
pub struct WorkerLoggingConfig {
    pub log_spec: String,
    #[serde(default)]
    pub log_to_file: bool,
    #[serde(default = "default_worker_log_prefix")]
    pub filename_prefix: String,
    pub log_directory: Option<String>,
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
        }
    }
}

#[derive(Debug, Deserialize)]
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

impl ConfigElement for GdalProcessPool {
    const KEY: &'static str = "gdal_process_pool";
}

impl From<GdalProcessPoolWorkerConfig>
    for geoengine_operators::source::gdal_worker_process::WorkerConfig
{
    fn from(
        config: GdalProcessPoolWorkerConfig,
    ) -> geoengine_operators::source::gdal_worker_process::WorkerConfig {
        geoengine_operators::source::gdal_worker_process::WorkerConfig {
            // GDAL ignores the case; the settings name the options in lower case
            gdal_config_options: config.gdal_config_options.map(|options| {
                options
                    .into_iter()
                    .map(|(name, value)| (name.to_ascii_uppercase(), value))
                    .collect()
            }),
            // the settings name the variables in lower case, the environment is case-sensitive
            environment: config
                .environment
                .unwrap_or_default()
                .into_iter()
                .map(|(name, value)| (name.to_ascii_uppercase(), value))
                .collect(),
            logging: geoengine_operators::source::gdal_worker_process::WorkerLoggingConfig {
                log_spec: config.logging.log_spec,
                log_to_file: config.logging.log_to_file,
                filename_prefix: config.logging.filename_prefix,
                log_directory: config.logging.log_directory,
                worker_id: 0,
            },
            open_telemetry: geoengine_operators::source::gdal_worker_process::OpenTelemetryConfig {
                enabled: config.open_telemetry.enabled,
                endpoint: config.open_telemetry.endpoint,
            },
            retry: config.retry,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct Session {
    pub anonymous_access: bool,
}

impl ConfigElement for Session {
    const KEY: &'static str = "session";
}

#[derive(Debug, Deserialize)]
pub struct GFBio {
    #[serde(deserialize_with = "crate::util::parsing::deserialize_base_url")]
    pub basket_api_base_url: url::Url,
    pub group_abcd_units: bool,
}

impl ConfigElement for GFBio {
    const KEY: &'static str = "gfbio";
}

#[derive(Debug, Deserialize)]
pub struct Data {
    pub volumes: HashMap<VolumeName, PathBuf>,
}

impl ConfigElement for Data {
    const KEY: &'static str = "data";
}

#[derive(Debug, Deserialize)]
pub struct MachineLearning {
    pub storage_volume: VolumeName,
    pub model_path: PathBuf,
    pub list_limit: u32,
}

impl ConfigElement for MachineLearning {
    const KEY: &'static str = "machine_learning";
}

/// The inference worker that runs and checks all ONNX models.
/// No `Debug`, so that the key is never logged.
#[serde_with::serde_as]
#[derive(Deserialize)]
pub struct InferenceWorker {
    pub endpoint: String,
    /// The header that carries the API key
    pub auth_header: String,
    /// The value of `auth_header`, e.g. `Bearer <key>`; empty sends no header
    pub auth_value: String,
    /// Tiles of one query at the worker at the same time
    pub requests_per_query: NonZeroUsize,
    /// Timeout of one request, and how long a busy worker is asked again
    #[serde(rename = "request_timeout_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub request_timeout: Duration,
    /// Timeout of pushing a model to the worker
    #[serde(rename = "load_timeout_seconds")]
    #[serde_as(as = "serde_with::DurationSeconds<u64>")]
    pub load_timeout: Duration,
    /// The first pause before a busy worker is asked again
    #[serde(rename = "busy_retry_delay_ms")]
    #[serde_as(as = "serde_with::DurationMilliSeconds<u64>")]
    pub busy_retry_delay: Duration,
    /// Models the server remembers as pushed to the worker
    pub max_known_models: NonZeroU64,
}

impl InferenceWorker {
    /// Rejects durations of 0: no request could finish, or a busy worker would be asked again without a pause.
    pub fn validate(&self) -> Result<()> {
        if self.request_timeout.is_zero()
            || self.load_timeout.is_zero()
            || self.busy_retry_delay.is_zero()
        {
            return Err(crate::error::Error::InvalidConfig {
                reason: "inference_worker durations must be greater than 0: request_timeout_seconds, load_timeout_seconds, busy_retry_delay_ms".to_string(),
            });
        }
        Ok(())
    }
}

impl From<InferenceWorker> for InferenceConfig {
    fn from(config: InferenceWorker) -> Self {
        Self {
            endpoint: config.endpoint,
            authorization: (!config.auth_value.is_empty())
                .then_some((config.auth_header, config.auth_value)),
            requests_per_query: config.requests_per_query,
            request_timeout: config.request_timeout,
            load_timeout: config.load_timeout,
            busy_retry_delay: config.busy_retry_delay,
            max_known_models: config.max_known_models.get(),
        }
    }
}

impl ConfigElement for InferenceWorker {
    const KEY: &'static str = "inference_worker";
}

#[derive(Debug, Deserialize)]
pub struct User {
    pub registration: bool,
    pub admin_email: String,
    pub admin_password: String,
}

impl ConfigElement for User {
    const KEY: &'static str = "user";
}

#[derive(Debug, Deserialize)]
pub struct Quota {
    pub mode: QuotaTrackingMode,
    #[serde(default)]
    pub initial_credits: i64,
    pub increment_quota_buffer_size: usize,
    pub increment_quota_buffer_timeout_seconds: u64,
}

impl ConfigElement for Quota {
    const KEY: &'static str = "quota";
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum QuotaTrackingMode {
    Track,
    Check,
    Disabled,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Oidc {
    pub enabled: bool,
    pub issuer: Url,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub scopes: Vec<String>,
    pub token_encryption_password: Option<String>,
}

impl ConfigElement for Oidc {
    const KEY: &'static str = "oidc";
}

#[derive(Debug, Deserialize)]
pub struct OpenTelemetry {
    pub enabled: bool,
    pub endpoint: String,
}

impl ConfigElement for OpenTelemetry {
    const KEY: &'static str = "open_telemetry";
}

/// Reads remote rasters for block reads without the GDAL workers (`[raster.native_reader]`).
#[derive(Debug, Deserialize, Clone)]
pub struct NativeRasterReader {
    /// the formats of the remote files read without GDAL, e.g. `["tif"]`; empty: none
    pub formats: Vec<NativeFormat>,
    /// threads that decode blocks at the same time, over all reads; 0 is one per core
    pub decode_threads: usize,
    /// decoded blocks that several reads need, kept so that they are decoded once
    pub decoded_cache_mb: u64,
    /// how long a file the reader cannot read is read with GDAL before it is tried again
    pub fallback_ttl_seconds: u64,
    /// whether it also reads local files, which block reads send it with `block_reads = "on"`
    pub local_files: bool,
    /// files the reader turned down that it remembers
    pub remembered_files: NonZeroU64,
    pub cache: NativeReaderCache,
    pub requests: NativeReaderRequests,
    pub limits: NativeReaderLimits,
    pub cog: NativeReaderCog,
    pub jp2: NativeReaderJp2,
}

/// The cache of downloaded bytes (`[raster.native_reader.cache]`).
#[derive(Debug, Deserialize, Clone)]
pub struct NativeReaderCache {
    pub size_in_mb: u64,
    /// the unit of the cache and of sharing downloads
    pub chunk_kb: NonZeroU64,
    /// how long a file's version is trusted before it is checked again
    pub version_check_seconds: u64,
    /// how long a host and its store clients are kept after their last request, at least as long
    /// as a request may wait for its turns; with 0, every request would get a host of its own and
    /// no connection limit
    pub idle_host_seconds: NonZeroU64,
    /// memory for the headers of files, per format
    pub headers_in_mb: NonZeroU64,
}

/// The requests to the stores (`[raster.native_reader.requests]`).
#[derive(Debug, Deserialize, Clone)]
pub struct NativeReaderRequests {
    /// requests to one host at the same time, e.g. a provider's connection limit
    pub connections_per_host: NonZeroUsize,
    /// which requests to an endpoint a rate limit paces together
    pub pace_per: PaceRequestsPer,
    /// missing ranges closer than this are fetched with one request
    pub merge_gap_kb: u64,
    /// the most one request asks for
    pub max_size_in_mb: NonZeroU64,
    /// retries of a failed request
    pub retries: usize,
    /// the time after which a request is not retried any more
    pub retry_timeout_seconds: u64,
    /// how long a request that the host rate limits is sent again
    pub rate_limit_retry_seconds: u64,
    /// the first pause of a rate limited request
    pub rate_limit_pause_ms: u64,
}

/// Which requests to an endpoint a rate limit paces together (`requests.pace_per`).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PaceRequestsPer {
    /// those of one access key
    Credentials,
    /// those of all keys
    Endpoint,
}

/// What bounds the reader's memory (`[raster.native_reader.limits]`).
#[derive(Debug, Deserialize, Clone)]
#[allow(
    clippy::struct_field_names,
    reason = "every limit is a maximum, and the settings should say so"
)]
pub struct NativeReaderLimits {
    /// megabytes of all requests under way together; requests beyond it wait
    pub max_download_mb: NonZeroU64,
    /// the most one read may need of its files: each chunk it needs counts once, cached or not;
    /// read-ahead does not count
    pub max_read_mb: NonZeroU64,
    /// the most megabytes one read may decode to
    pub max_decoded_mb_per_read: NonZeroU64,
    /// the most blocks (tiles) one read may read
    pub max_tiles_per_read: NonZeroU64,
    /// the most pixels a block of a file may have
    pub max_block_pixels: NonZeroU64,
    /// the most values the tags of a TIFF's header may have together
    pub max_header_values: NonZeroU64,
}

/// How COGs are read (`[raster.native_reader.cog]`).
#[derive(Debug, Deserialize, Clone, Copy)]
pub struct NativeReaderCog {
    /// what an open fetches of a file's start, where its header is
    pub header_kb: NonZeroU64,
    /// the least a miss of a read downloads
    pub fetch_kb: NonZeroU64,
}

/// What the reads of a format fetch.
fn fetch(header_kb: NonZeroU64, fetch_kb: NonZeroU64) -> Fetch {
    Fetch {
        open_bytes: header_kb.get() * 1024,
        miss_bytes: fetch_kb.get() * 1024,
    }
}

/// How JPEG 2000 files are read (`[raster.native_reader.jp2]`).
#[derive(Debug, Deserialize, Clone)]
pub struct NativeReaderJp2 {
    // not a flattened struct shared with the COGs: serde's flatten does not take numbers from environment
    // variables, which are strings
    /// what an open fetches of a file's start, where its main header and tile index are
    pub header_kb: NonZeroU64,
    /// the least a miss of a read downloads
    pub fetch_kb: NonZeroU64,
    /// the decoder of the tiles
    pub decoder: Jp2Decoder,
    /// threads of one tile decode with `OpenJPEG`
    pub decode_threads: NonZeroU16,
    /// hosts whose files `OpenJPEG` decodes in the server; `*` is every remote host, `local` the
    /// local files
    pub trusted_hosts: Vec<String>,
}

impl ConfigElement for NativeRasterReader {
    const KEY: &'static str = "raster.native_reader";
}

impl NativeRasterReader {
    /// Rejects settings with which a listed format could not be read: a cache chunk larger than a
    /// request or than all downloads together, or a trusted host with a scheme. Without a listed
    /// format, nothing is checked. The settings that must be at least 1 are `NonZero*`, so a 0
    /// fails when they are read.
    pub fn validate(&self) -> Result<()> {
        if self.formats.is_empty() {
            return Ok(());
        }
        let invalid = |reason: String| {
            Err(crate::error::Error::InvalidConfig {
                reason: format!("raster.native_reader.{reason}"),
            })
        };
        // a host is compared without its scheme, so such an entry would never match
        let with_scheme = |host: &&String| host.contains("://") && !host.starts_with("s3://");
        if let Some(host) = self.jp2.trusted_hosts.iter().find(with_scheme) {
            return invalid(format!(
                "jp2.trusted_hosts: `{host}` must be a host without a scheme, `s3://bucket`, `*` or `local`"
            ));
        }
        let chunk_kb = self.cache.chunk_kb.get();
        for (name, mb) in [
            ("requests.max_size_in_mb", self.requests.max_size_in_mb),
            ("limits.max_download_mb", self.limits.max_download_mb),
        ] {
            if mb.get().saturating_mul(1024) < chunk_kb {
                return invalid(format!(
                    "{name} ({mb} MB) must hold a chunk of cache.chunk_kb ({chunk_kb} KB)"
                ));
            }
        }
        Ok(())
    }

    /// The reader, or `None` if no format is listed. It retries as the GDAL `worker`s do and
    /// follows some of their GDAL config options.
    pub fn reader(
        &self,
        worker: &GdalProcessPoolWorkerConfig,
    ) -> Option<Arc<native_read::NativeRasterReader>> {
        const MB: u64 = 1024 * 1024;
        if self.formats.is_empty() {
            return None;
        }
        let config = NativeReaderConfig {
            formats: self.formats.clone(),
            store: RasterStoreConfig {
                bytes: ByteSourceConfig {
                    chunk_size: self.cache.chunk_kb.get() * 1024,
                    merge_gap: self.requests.merge_gap_kb * 1024,
                    max_request_size: self.requests.max_size_in_mb.get() * MB,
                    cache_size: self.cache.size_in_mb * MB,
                    connections_per_host: self.requests.connections_per_host,
                    pace_per: match self.requests.pace_per {
                        PaceRequestsPer::Credentials => PacePer::Credentials,
                        PaceRequestsPer::Endpoint => PacePer::Endpoint,
                    },
                    max_bytes_in_flight: self.limits.max_download_mb.get() * MB,
                    max_bytes_per_read: self.limits.max_read_mb.get() * MB,
                    version_check: Duration::from_secs(self.cache.version_check_seconds),
                    // a host forgotten while its requests wait for their turns would meet the
                    // next reads unpaced, with a second connection limit
                    idle_host: Duration::from_secs(self.cache.idle_host_seconds.get().max(
                        self.requests.rate_limit_retry_seconds
                            + self.requests.retry_timeout_seconds,
                    )),
                    retries: Retries {
                        max: self.requests.retries,
                        timeout: Duration::from_secs(self.requests.retry_timeout_seconds),
                        rate_limit_timeout: Duration::from_secs(
                            self.requests.rate_limit_retry_seconds,
                        ),
                        rate_limit_pause: Duration::from_millis(self.requests.rate_limit_pause_ms),
                    },
                },
                cog: fetch(self.cog.header_kb, self.cog.fetch_kb),
                jp2: fetch(self.jp2.header_kb, self.jp2.fetch_kb),
                limits: HeaderLimits {
                    max_block_pixels: self.limits.max_block_pixels.get(),
                    max_decoded_bytes_per_read: self.limits.max_decoded_mb_per_read.get() * MB,
                    max_tiles_per_read: self.limits.max_tiles_per_read.get(),
                    max_header_values: self.limits.max_header_values.get(),
                },
                header_cache_bytes: self.cache.headers_in_mb.get() * MB,
                decode_threads: self.decode_threads,
                decoded_bytes: self.decoded_cache_mb * MB,
            },
            jp2_decoding: Jp2Decoding {
                decoder: self.jp2.decoder,
                threads: self.jp2.decode_threads,
                trusted_hosts: self.jp2.trusted_hosts.clone(),
            },
            fallback_ttl: Duration::from_secs(self.fallback_ttl_seconds),
            remembered_files: self.remembered_files.get(),
            local_files: self.local_files,
            // as the workers retry; each read takes the dataset's number of retries
            retry: worker.retry.backoff(),
        };
        let reader = native_read::NativeRasterReader::new(&config)
            .with_worker_options(worker.gdal_config_options.iter().flatten());
        Some(Arc::new(reader))
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct Cache {
    pub enabled: bool,
    pub size_in_mb: usize,
    pub landing_zone_ratio: f64,
    /// use the new raster cache implementation for raster data instead of the old cache
    #[allow(clippy::struct_field_names)]
    pub enable_new_raster_cache: bool,
    /// if `enable_new_raster_cache` is set, the fraction of `size_in_mb` reserved for the new
    /// raster cache; the remainder is used by the old cache (which then only holds vector data).
    /// Ignored if `enable_new_raster_cache` is `false`, in which case the old cache holds both
    /// vector and raster data and gets the full `size_in_mb`.
    pub raster_cache_size_ratio: f64,
    /// names of the raster operators whose tiles the new raster cache stores, `"*"` for all
    pub raster_operators: Vec<String>,
    /// Default cache lifetime for values without an explicit cache TTL.
    pub default_ttl_seconds: u32,
    /// With the new raster cache, which files GDAL sources read through cached file blocks
    pub block_reads: BlockReadMode,
    /// With block reads, the least time file blocks and headers stay cached
    pub min_block_ttl_seconds: u32,
    /// With block reads, the number of file headers kept; 0 is rejected when the settings are read
    pub header_cache_entries: NonZeroUsize,
}

impl Cache {
    /// Whether the new raster cache stores the tiles of the operator `name`.
    pub fn caches_raster_operator(&self, name: &str) -> bool {
        self.raster_operators
            .iter()
            .any(|operator| operator == "*" || operator == name)
    }

    pub fn shared_cache_size_in_mb(&self) -> usize {
        self.size_in_mb - self.new_raster_cache_size_in_mb()
    }

    pub fn new_raster_cache_size_in_bytes(&self) -> usize {
        self.new_raster_cache_size_in_mb() * 1024 * 1024
    }

    /// The new raster cache, if this config enables it.
    pub fn new_raster_cache(&self) -> Option<Arc<NewRasterCacheEnum>> {
        (self.enabled && self.enable_new_raster_cache).then(|| {
            Arc::new(
                NewRasterCacheEnum::new_lru(self.new_raster_cache_size_in_bytes())
                    .with_min_block_ttl(CacheTtlSeconds::new(self.min_block_ttl_seconds))
                    .with_block_read_mode(self.block_reads),
            )
        })
    }

    fn new_raster_cache_size_in_mb(&self) -> usize {
        if self.enable_new_raster_cache {
            (self.size_in_mb as f64 * self.raster_cache_size_ratio) as usize
        } else {
            0
        }
    }

    /// Whether the file blocks of data without a TTL stay cached longer than its tiles.
    fn blocks_outlive_default_ttl(&self) -> bool {
        self.enabled
            && self.enable_new_raster_cache
            && self.block_reads != BlockReadMode::Off
            && self.default_ttl_seconds < self.min_block_ttl_seconds
    }

    pub fn validate(&self) -> Result<()> {
        if self.default_ttl_seconds > MAX_CACHE_TTL_SECONDS {
            return Err(crate::error::Error::InvalidConfig {
                reason: format!(
                    "default_ttl_seconds must be at most {MAX_CACHE_TTL_SECONDS}, got {}",
                    self.default_ttl_seconds
                ),
            });
        }
        if self.min_block_ttl_seconds > MAX_CACHE_TTL_SECONDS {
            return Err(crate::error::Error::InvalidConfig {
                reason: format!(
                    "min_block_ttl_seconds must be at most {MAX_CACHE_TTL_SECONDS}, got {}",
                    self.min_block_ttl_seconds
                ),
            });
        }
        if self.blocks_outlive_default_ttl() {
            tracing::warn!(
                "[cache] default_ttl_seconds ({} s) is below min_block_ttl_seconds ({} s): the file blocks of data without its own TTL stay cached longer than its tiles, so changes to its files can take {} s to show",
                self.default_ttl_seconds,
                self.min_block_ttl_seconds,
                self.min_block_ttl_seconds,
            );
        }
        if !(0.0..=1.0).contains(&self.raster_cache_size_ratio) {
            return Err(crate::error::Error::InvalidConfig {
                reason: format!(
                    "raster_cache_size_ratio must be between 0 and 1, got {}",
                    self.raster_cache_size_ratio
                ),
            });
        }
        Ok(())
    }
}

impl TestDefault for Cache {
    fn test_default() -> Self {
        Self {
            enabled: false,
            size_in_mb: 1_000,       // 1 GB
            landing_zone_ratio: 0.1, // 10% of cache size
            enable_new_raster_cache: false,
            raster_cache_size_ratio: 0.5,
            raster_operators: vec!["*".to_string()],
            default_ttl_seconds: 0,
            block_reads: BlockReadMode::Auto,
            min_block_ttl_seconds: DEFAULT_MIN_BLOCK_TTL_SECONDS,
            header_cache_entries:
                geoengine_operators::source::level_source::DEFAULT_HEADER_CACHE_ENTRIES,
        }
    }
}

impl ConfigElement for Cache {
    const KEY: &'static str = "cache";
}

#[derive(Debug, Deserialize, Clone, Copy)]
pub struct StacCache {
    /// Maximum size of the STAC query cache in MB across all datasets.
    pub size_in_mb: usize,
    /// TTL in seconds for STAC query cache entries.
    pub ttl_secs: u64,
    /// Number of time steps of one part (chunk) of an answer, and of one footprint search per grid
    /// cell. The result is stored per step. Chunks start at the origin of the time axis, not at months.
    pub search_chunk_steps: std::num::NonZeroU32,
    /// Footprint queries needing more searches than this, for one chunk of time steps or for the
    /// cells of one time step that are not cached, are rejected as too large, see
    /// `Settings-default.toml`.
    pub max_footprint_searches: usize,
    /// Number of aggregations of a calendar kept, one per view box and chunk.
    pub max_aggregations: u64,
    /// TTL in seconds of the temporal extent of a collection, kept also without a query cache.
    pub collection_time_ttl_secs: u64,
    /// TTL in seconds of a failed request for the temporal extent of a collection.
    pub collection_time_failure_ttl_secs: u64,
}

impl TestDefault for StacCache {
    fn test_default() -> Self {
        Self {
            size_in_mb: 1_000, // 1 GB
            ttl_secs: 3_600,
            search_chunk_steps: std::num::NonZeroU32::new(30).expect("is not zero"),
            max_footprint_searches: 50,
            max_aggregations: 1_000,
            collection_time_ttl_secs: 3_600,
            collection_time_failure_ttl_secs: 60,
        }
    }
}

impl ConfigElement for StacCache {
    const KEY: &'static str = "stac_cache";
}

#[derive(Debug, Deserialize, Clone, Copy)]
pub struct ProviderCache {
    /// Maximum number of cached provider instances in the provider registry.
    pub max_entries: usize,
    /// Maximum idle time in seconds before a cached provider is evicted.
    pub max_idle_secs: u64,
}

impl ConfigElement for ProviderCache {
    const KEY: &'static str = "provider_cache";
}

/// The sizes of the [`crate::api::handlers::spatial_references::SpatialReferenceCache`]
#[derive(Clone, Copy, Debug, Deserialize)]
#[allow(clippy::struct_field_names)] // all are sizes
pub struct SpatialReferenceCache {
    /// Memory for the metadata that PROJ resolved for spatial references outside the static
    /// registry, about 370 bytes per spatial reference
    pub crs_metadata_size_in_mb: u64,
    /// Memory for the definitions (PROJJSON, PROJ string) that PROJ resolved, about 3 to 6 KB per
    /// spatial reference
    pub proj_definitions_size_in_mb: u64,
    /// Memory for the extents of data bounds in CRS84, about 340 bytes per bounds
    pub crs84_bounds_size_in_mb: u64,
}

impl ConfigElement for SpatialReferenceCache {
    const KEY: &'static str = "spatial_reference_cache";
}

#[derive(Clone, Debug, Deserialize)]
pub struct Wildlive {
    pub api_endpoint: Url,
    pub oidc: WildliveOidc,
    pub token_cache: WildliveTokenCache,
}

/// How long the `WildLIVE!` connector keeps the tokens and failed logins of sessions.
#[derive(Clone, Copy, Debug, Deserialize)]
#[allow(clippy::struct_field_names)] // the unit, as in the other durations of the config
pub struct WildliveTokenCache {
    /// Seconds until a failed or missing login of a session is tried again.
    pub anonymous_retry_secs: u64,
    /// Seconds before their expiry that access tokens are renewed, so that they are still valid
    /// when they reach the API.
    pub access_token_expiry_margin_secs: u64,
    /// Seconds that tokens whose refresh token does not expire (offline tokens) are kept without
    /// being refreshed, so that the entries of ended sessions are dropped.
    pub non_expiring_tokens_idle_secs: u64,
}

impl TestDefault for WildliveTokenCache {
    fn test_default() -> Self {
        Self {
            anonymous_retry_secs: 60,
            access_token_expiry_margin_secs: 30,
            non_expiring_tokens_idle_secs: 1_800,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct WildliveOidc {
    pub issuer: Url,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub broker_provider: String,
}

impl ConfigElement for Wildlive {
    const KEY: &'static str = "wildlive";
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_operators::source::native_read::NativeFormat;

    /// `Settings-default.toml` alone, without the overrides of `Settings-test.toml`
    fn default_settings() -> Config {
        Config::builder()
            .add_source(WorkerOptionNamesInLowerCase(File::from(
                retrieve_settings_dir()
                    .unwrap()
                    .join("Settings-default.toml"),
            )))
            .build()
            .unwrap()
    }

    #[test]
    fn it_rejects_inference_worker_durations_of_zero() {
        let worker = |busy_retry_delay_ms| {
            config::Config::builder()
                .add_source(config::File::from_str(
                    include_str!("../../Settings-default.toml"),
                    config::FileFormat::Toml,
                ))
                .set_override("inference_worker.busy_retry_delay_ms", busy_retry_delay_ms)
                .unwrap()
                .build()
                .unwrap()
                .get::<InferenceWorker>(InferenceWorker::KEY)
                .unwrap()
        };
        assert!(worker(50).validate().is_ok());
        assert!(worker(0).validate().is_err());
    }

    #[test]
    fn it_converts_the_default_expression_settings() {
        let config: Expression = default_settings().get(Expression::KEY).unwrap();

        let config = ExpressionCacheConfig::from(config);

        assert_eq!(config.max_cache_size_in_bytes, 1024 * 1024 * 1024);
        assert_eq!(config.workspace_path, PathBuf::from("expression_workspace"));
        assert_eq!(
            config.dependencies_path,
            ExpressionDependencies::default_dependencies_dir()
        );
    }

    #[test]
    fn it_resamples_maps_by_symbology_unless_configured_otherwise() {
        use geoengine_datatypes::operations::image::{Colorizer, RgbaColor};

        let config: Ogc = default_settings().get(Ogc::KEY).unwrap();
        assert_eq!(config.map_resampling, MapResampling::Symbology);

        let config = Config::builder()
            .add_source(default_settings())
            .set_override("ogc.map_resampling", "nearest")
            .unwrap()
            .build()
            .unwrap();
        let config: Ogc = config.get(Ogc::KEY).unwrap();
        assert_eq!(config.map_resampling, MapResampling::Nearest);

        let palette = RasterColorizer::SingleBand {
            band: 0,
            band_colorizer: Colorizer::palette(
                [(1.0.try_into().unwrap(), RgbaColor::white())].into(),
                RgbaColor::transparent(),
                RgbaColor::black(),
            )
            .unwrap(),
        };
        assert_eq!(
            MapResampling::Symbology.methods(&palette),
            WarpMethods::CLASSES
        );
        assert_eq!(
            MapResampling::Nearest.methods(&palette),
            WarpMethods::NEAREST
        );
    }

    #[test]
    fn it_rejects_an_expression_sweep_interval_of_zero() {
        let config = Config::builder()
            .add_source(default_settings())
            .set_override("expression.library_sweep_interval_seconds", 0)
            .unwrap()
            .build()
            .unwrap();

        assert!(config.get::<Expression>(Expression::KEY).is_err());
    }

    fn pool(
        number_of_processes: u64,
        max_active_processes: u64,
        max_dataset_processes: u64,
    ) -> GdalProcessPool {
        GdalProcessPool {
            number_of_processes,
            max_active_processes,
            max_dataset_processes,
            worker: GdalProcessPoolWorkerConfig::default(),
            throttling: GdalProcessPoolThrottling {
                status_expiry: Duration::from_secs(30),
            },
        }
    }

    /// Validates `pool` with the default cache and native reader settings.
    fn validate(pool: &GdalProcessPool) -> Result<()> {
        pool.validate(
            &Cache::test_default(),
            &get_config_element::<NativeRasterReader>().unwrap(),
        )
    }

    #[test]
    fn it_accepts_valid_pool_sizes() {
        assert!(validate(&pool(32, 16, 8)).is_ok());
        assert!(validate(&pool(2, 2, 2)).is_ok());
    }

    #[test]
    fn it_rejects_zero_pool_sizes() {
        assert!(validate(&pool(0, 0, 0)).is_err());
        assert!(validate(&pool(32, 0, 0)).is_err());
        assert!(validate(&pool(32, 16, 0)).is_err());
    }

    #[test]
    fn it_accepts_limits_above_the_number_of_processes() {
        assert!(validate(&pool(8, 16, 8)).is_ok());
        assert!(validate(&pool(32, 8, 16)).is_ok());
    }

    #[test]
    fn it_runs_without_workers_only_with_block_reads_and_the_native_reader() {
        let block_reads = Cache {
            enabled: true,
            enable_new_raster_cache: true,
            block_reads: BlockReadMode::Auto,
            ..Cache::test_default()
        };
        let mut native = get_config_element::<NativeRasterReader>().unwrap();
        native.formats = vec![NativeFormat::Tif];
        assert!(pool(0, 16, 8).validate(&block_reads, &native).is_ok());

        assert!(validate(&pool(0, 16, 8)).is_err(), "the defaults");
        let off = Cache {
            block_reads: BlockReadMode::Off,
            ..block_reads.clone()
        };
        assert!(pool(0, 16, 8).validate(&off, &native).is_err());
        native.formats.clear();
        assert!(pool(0, 16, 8).validate(&block_reads, &native).is_err());
    }

    /// The native reader takes none of the server's GDAL settings: worker GDAL config options
    /// and environment variables with which GDAL may read otherwise do not stop the start, they
    /// are named in a warning.
    #[test]
    fn it_starts_with_server_gdal_settings_the_native_reader_ignores() {
        let mut with_proxy = pool(2, 2, 2);
        with_proxy.worker.gdal_config_options = Some(
            [
                ("GDAL_HTTP_HEADERS".to_string(), "X: secret".to_string()),
                ("GDAL_HTTP_PROXY".to_string(), "secret:3128".to_string()),
            ]
            .into_iter()
            .collect(),
        );
        with_proxy.worker.environment = Some(
            [("aws_access_key_id".to_string(), "secret-key".to_string())]
                .into_iter()
                .collect(),
        );
        let mut native = get_config_element::<NativeRasterReader>().unwrap();
        native.formats = vec![NativeFormat::Tif];
        assert!(with_proxy.validate(&Cache::test_default(), &native).is_ok());
        let ignored = native_read::NativeRasterReader::ignored_server_settings;

        let default = get_config_element::<GdalProcessPool>().unwrap();
        assert!(default.validate(&Cache::test_default(), &native).is_ok());
        let worker = &default.worker;
        assert!(
            ignored(worker.gdal_config_options.iter().flatten(), false).is_empty()
                && ignored(worker.environment.iter().flatten(), true).is_empty(),
            "the default worker settings warn of nothing"
        );
    }

    /// The reader follows the workers' GDAL config options after the dataset's, as GDAL does,
    /// and never the environment: a remote file needs `GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR`,
    /// an S3 file also an endpoint and credentials.
    #[test]
    fn it_follows_the_worker_gdal_config_options_after_the_datasets() {
        use geoengine_operators::source::{
            FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
        };
        let mut native = get_config_element::<NativeRasterReader>().unwrap();
        native.formats = vec![NativeFormat::Tif];
        let options = |s3: bool| {
            let mut options = vec![("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")];
            if s3 {
                options.extend([
                    ("AWS_S3_ENDPOINT", "s3.example.com"),
                    ("AWS_ACCESS_KEY_ID", "key"),
                    ("AWS_SECRET_ACCESS_KEY", "secret"),
                ]);
            }
            options
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        };
        let params = |path: &str, gdal_config_options| GdalDatasetParameters {
            file_path: path.into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (0., 0.).into(),
                x_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(1.),
                y_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(-1.),
            },
            width: 1,
            height: 1,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options,
            allow_alphaband_as_mask: false,
            retry: None,
        };
        let readdir = |value: &str| {
            Some(vec![(
                "GDAL_DISABLE_READDIR_ON_OPEN".to_string(),
                value.to_string(),
            )])
        };
        for (path, s3) in [
            ("https://example.com/a.tif", false),
            ("/vsis3/bucket/a.tif", true),
        ] {
            let in_worker_options = GdalProcessPoolWorkerConfig {
                gdal_config_options: Some(options(s3).into_iter().collect()),
                ..GdalProcessPoolWorkerConfig::default()
            };
            let reader = native.reader(&in_worker_options).unwrap();
            assert!(reader.target(&params(path, None)).is_ok(), "{path}");
            assert!(
                reader.target(&params(path, readdir("NO"))).is_err(),
                "{path}: the dataset's value first"
            );

            let in_environment = GdalProcessPoolWorkerConfig {
                environment: Some(options(s3).into_iter().collect()),
                ..GdalProcessPoolWorkerConfig::default()
            };
            let reader = native.reader(&in_environment).unwrap();
            assert!(reader.target(&params(path, None)).is_err(), "{path}");
            assert!(
                reader.target(&params(path, Some(options(s3)))).is_ok(),
                "{path}: in the dataset's options"
            );
        }
    }

    /// Without workers, JPEG 2000 needs an `OpenJPEG` the native reader decodes with.
    #[test]
    fn it_does_not_start_without_workers_and_a_jpeg_2000_decoder() {
        let block_reads = Cache {
            enabled: true,
            enable_new_raster_cache: true,
            block_reads: BlockReadMode::Auto,
            ..Cache::test_default()
        };
        let mut native = get_config_element::<NativeRasterReader>().unwrap();
        native.formats = vec![NativeFormat::Tif, NativeFormat::Jp2];
        native.jp2.decoder = Jp2Decoder::OpenJpeg;
        let refused = || Err("OpenJPEG 2.1.0".to_string());
        let error = pool(0, 16, 8)
            .validate_with(&block_reads, &native, refused)
            .unwrap_err()
            .to_string();
        assert!(error.contains("2.1.0"), "{error}");
        let accepted = || Ok("2.5.4".to_string());
        assert!(
            pool(0, 16, 8)
                .validate_with(&block_reads, &native, accepted)
                .is_ok()
        );
        assert!(
            pool(2, 2, 2)
                .validate_with(&block_reads, &native, refused)
                .is_ok(),
            "workers"
        );
        native.jp2.decoder = Jp2Decoder::J2kNative;
        assert!(
            pool(0, 16, 8)
                .validate_with(&block_reads, &native, refused)
                .is_ok(),
            "j2k-native"
        );
        native.formats = vec![NativeFormat::Tif];
        assert!(
            pool(0, 16, 8)
                .validate_with(&block_reads, &native, refused)
                .is_ok()
        );
    }

    /// The native reader's settings from `Settings-default.toml` and the environment variables
    /// `GEOENGINE__RASTER__NATIVE_READER__{name}`.
    fn native_settings(
        variables: &[(&str, &str)],
    ) -> std::result::Result<NativeRasterReader, config::ConfigError> {
        let variables = variables
            .iter()
            .map(|(name, value)| {
                let name = format!("GEOENGINE__RASTER__NATIVE_READER__{name}");
                (name, (*value).to_string())
            })
            .collect();
        Config::builder()
            .add_source(default_settings())
            .add_source(
                Environment::with_prefix("geoengine")
                    .separator("__")
                    .source(Some(variables)),
            )
            .build()?
            .get(NativeRasterReader::KEY)
    }

    /// Every fetch size of the native reader can be set by an environment variable, which gives
    /// the number as a string.
    #[test]
    fn it_takes_the_native_fetch_sizes_from_environment_variables() {
        let reader = native_settings(&[
            ("JP2__FETCH_KB", "512"),
            ("JP2__HEADER_KB", "32"),
            ("COG__FETCH_KB", "256"),
        ])
        .unwrap();
        assert_eq!(
            (reader.jp2.fetch_kb.get(), reader.jp2.header_kb.get()),
            (512, 32)
        );
        assert_eq!(reader.cog.fetch_kb.get(), 256);
    }

    /// The native reader paces per credentials by default, per endpoint if set so.
    #[test]
    fn it_reads_how_the_native_reader_paces_rate_limited_requests() {
        let pace_per =
            |variables: &[(&str, &str)]| native_settings(variables).unwrap().requests.pace_per;
        assert_eq!(pace_per(&[]), PaceRequestsPer::Credentials);
        assert_eq!(
            pace_per(&[("REQUESTS__PACE_PER", "endpoint")]),
            PaceRequestsPer::Endpoint
        );
    }

    /// Built without `OpenJPEG`, the decoder `openjpeg` does not stop a server without workers: the
    /// native reader decodes with j2k-native.
    #[cfg(not(feature = "openjpeg"))]
    #[test]
    fn it_starts_without_workers_and_openjpeg_with_j2k_native() {
        let block_reads = Cache {
            enabled: true,
            enable_new_raster_cache: true,
            block_reads: BlockReadMode::Auto,
            ..Cache::test_default()
        };
        let mut native = get_config_element::<NativeRasterReader>().unwrap();
        native.formats = vec![NativeFormat::Jp2];
        native.jp2.decoder = Jp2Decoder::OpenJpeg;
        assert!(pool(0, 16, 8).validate(&block_reads, &native).is_ok());
    }

    #[test]
    fn it_reads_the_jpeg_2000_decoder() {
        let decoder =
            |value| native_settings(&[("JP2__DECODER", value)]).map(|reader| reader.jp2.decoder);
        assert_eq!(
            native_settings(&[]).unwrap().jp2.decoder,
            Jp2Decoder::J2kNative
        );
        assert_eq!(decoder("openjpeg").unwrap(), Jp2Decoder::OpenJpeg);
        assert!(decoder("grok").is_err());
    }

    /// The worker config from `Settings-default.toml`, a `Settings.toml` with `local`, and the
    /// environment variable `GEOENGINE__GDAL_PROCESS_POOL__WORKER__{variable}` set to `env`.
    fn worker_config(
        local: Option<&str>,
        variable: &str,
        env: Option<&str>,
    ) -> geoengine_operators::source::gdal_worker_process::WorkerConfig {
        let mut config = Config::builder().add_source(default_settings());
        if let Some(local) = local {
            config = config.add_source(WorkerOptionNamesInLowerCase(File::from_str(
                local,
                config::FileFormat::Toml,
            )));
        }
        let variable = format!("GEOENGINE__GDAL_PROCESS_POOL__WORKER__{variable}");
        let config = config
            .add_source(
                Environment::with_prefix("geoengine")
                    .separator("__")
                    .source(Some(
                        env.map(|env| (variable, env.to_string()))
                            .into_iter()
                            .collect(),
                    )),
            )
            .build()
            .unwrap();
        let pool: GdalProcessPool = config.get(GdalProcessPool::KEY).unwrap();
        pool.worker.into()
    }

    /// The chunk sizes the workers get from `Settings-default.toml`, a `Settings.toml` with
    /// `local` and the environment variable set to `env`.
    fn worker_chunk_sizes(local: Option<&str>, env: Option<&str>) -> Vec<(String, String)> {
        worker_config(local, "GDAL_CONFIG_OPTIONS__CPL_VSIL_CURL_CHUNK_SIZE", env)
            .gdal_config_options
            .unwrap()
            .into_iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("CPL_VSIL_CURL_CHUNK_SIZE"))
            .collect()
    }

    #[test]
    fn it_reads_the_worker_retry_limits() {
        let retry = |local: Option<&str>, env: Option<&str>| {
            worker_config(local, "RETRY__MAX_DURATION_SECONDS", env).retry
        };

        assert_eq!(retry(None, None), WorkerRetryConfig::default());
        assert_eq!(
            retry(None, None),
            WorkerRetryConfig {
                max_backoff: Duration::from_secs(8),
                max_duration: Duration::from_secs(180),
                rate_limit_wait_in_worker: Duration::from_secs(2),
            }
        );
        // a local file may set one limit and keeps the other; the environment wins
        let local = "[gdal_process_pool.worker.retry]\nmax_backoff_seconds = 2\n";
        assert_eq!(
            retry(Some(local), None),
            WorkerRetryConfig {
                max_backoff: Duration::from_secs(2),
                ..WorkerRetryConfig::default()
            }
        );
        assert_eq!(
            retry(Some(local), Some("20")),
            WorkerRetryConfig {
                max_backoff: Duration::from_secs(2),
                max_duration: Duration::from_secs(20),
                ..WorkerRetryConfig::default()
            }
        );
    }

    #[test]
    fn it_reads_the_status_expiry_of_rate_limits_in_seconds() {
        let expiry = |env: Option<&str>| {
            let config = Config::builder()
                .add_source(default_settings())
                .add_source(
                    Environment::with_prefix("geoengine")
                        .separator("__")
                        .source(Some(
                            env.map(|env| {
                                (
                                "GEOENGINE__GDAL_PROCESS_POOL__THROTTLING__STATUS_EXPIRY_SECONDS"
                                    .to_string(),
                                env.to_string(),
                            )
                            })
                            .into_iter()
                            .collect(),
                        )),
                )
                .build()
                .unwrap();
            let pool: GdalProcessPool = config.get(GdalProcessPool::KEY).unwrap();
            pool.throttling.status_expiry
        };

        assert_eq!(expiry(None), Duration::from_secs(30));
        assert_eq!(expiry(Some("5")), Duration::from_secs(5));
    }

    #[test]
    fn it_lets_the_order_of_the_settings_decide_a_worker_environment_variable() {
        let searches = |local: Option<&str>, env: Option<&str>| {
            worker_config(local, "ENVIRONMENT__OPJ_TILE_SEARCH", env)
                .environment
                .into_iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("OPJ_TILE_SEARCH"))
                .collect::<Vec<_>>()
        };
        let search = |value: &str| vec![("OPJ_TILE_SEARCH".to_string(), value.to_string())];
        let local =
            |name: &str| format!("[gdal_process_pool.worker.environment]\n{name} = \"YES\"\n");

        // the default leaves the search unset and sets one BLAS thread; a local table keeps those
        assert_eq!(searches(None, None), vec![]);
        for local in [None, Some(local("OPJ_TILE_SEARCH"))] {
            let mut environment =
                worker_config(local.as_deref(), "ENVIRONMENT__OPJ_TILE_SEARCH", None).environment;
            environment.retain(|(name, _)| name.ends_with("_NUM_THREADS"));
            environment.sort();
            assert_eq!(
                environment,
                [("OMP_NUM_THREADS", "1"), ("OPENBLAS_NUM_THREADS", "1")]
                    .map(|(name, value)| (name.to_string(), value.to_string()))
            );
        }
        assert_eq!(searches(None, Some("YES")), search("YES"));
        // a local file sets it in any spelling, as one upper-case name; the environment wins
        for name in ["OPJ_TILE_SEARCH", "opj_tile_search", "Opj_Tile_Search"] {
            assert_eq!(searches(Some(&local(name)), None), search("YES"), "{name}");
            assert_eq!(
                searches(Some(&local(name)), Some("NO")),
                search("NO"),
                "{name}"
            );
        }
    }

    #[test]
    fn it_lets_the_order_of_the_settings_decide_a_worker_gdal_option() {
        let chunk_size =
            |size: &str| vec![("CPL_VSIL_CURL_CHUNK_SIZE".to_string(), size.to_string())];
        let local = |name: &str| {
            format!("[gdal_process_pool.worker.gdal_config_options]\n{name} = \"262144\"\n")
        };

        assert_eq!(worker_chunk_sizes(None, None), chunk_size("1048576"));
        // the environment overrides the default file, which spells the name in upper case
        assert_eq!(worker_chunk_sizes(None, Some("65536")), chunk_size("65536"));
        // a local file overrides the default in any spelling, the environment overrides both
        for name in [
            "CPL_VSIL_CURL_CHUNK_SIZE",
            "cpl_vsil_curl_chunk_size",
            "Cpl_Vsil_Curl_Chunk_Size",
        ] {
            assert_eq!(
                worker_chunk_sizes(Some(&local(name)), None),
                chunk_size("262144"),
                "{name}"
            );
            assert_eq!(
                worker_chunk_sizes(Some(&local(name)), Some("65536")),
                chunk_size("65536"),
                "{name}"
            );
        }
    }

    fn default_element<T: ConfigElement + for<'a> Deserialize<'a>>() -> T {
        default_settings().get(T::KEY).unwrap()
    }

    fn rejects<T: ConfigElement + for<'a> Deserialize<'a>>(key: &str, value: i64) -> bool {
        Config::builder()
            .add_source(default_settings())
            .set_override(format!("{}.{key}", T::KEY), value)
            .unwrap()
            .build()
            .unwrap()
            .get::<T>(T::KEY)
            .is_err()
    }

    #[test]
    fn it_processing_runtime_defaults_are_the_tokio_defaults() {
        let config: ProcessingRuntime = default_element();
        // not set, so Tokio uses one per core
        assert_eq!(config.worker_threads, 0);
        assert_eq!(config.max_blocking_threads.get(), 512);

        assert!(rejects::<ProcessingRuntime>("max_blocking_threads", 0));
        assert!(!rejects::<ProcessingRuntime>("worker_threads", 0));
    }

    #[test]
    fn it_gdal_read_ahead_defaults_are_the_previous_values() {
        let config: QueryContext = default_element();
        assert_eq!(
            config.gdal_read_ahead(),
            geoengine_operators::engine::GdalReadAhead {
                gdal_source: 8,
                multi_band_gdal_source: 16,
            }
        );
        assert_eq!(
            config.gdal_read_ahead(),
            geoengine_operators::engine::GdalReadAhead::default()
        );

        assert!(rejects::<QueryContext>("gdal_source_read_ahead", 0));
        assert!(rejects::<QueryContext>(
            "multi_band_gdal_source_read_ahead",
            0
        ));
    }

    #[test]
    fn it_defaults_the_warp_mode_memory_to_the_operators_default() {
        let config: QueryContext = default_element();
        assert_eq!(
            config.warp_mode_max_memory_per_tile(),
            geoengine_operators::engine::DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE
        );
        assert!(rejects::<QueryContext>(
            "warp_mode_max_memory_per_tile_mb",
            0
        ));
    }

    #[test]
    fn it_defaults_the_reprojection_approximation_error_to_gdals_default() {
        let config: QueryContext = default_element();
        assert_eq!(
            config.reprojection_approximation_error_px.get(),
            0.125,
            "GDAL's default for `gdalwarp -et`"
        );
        assert!(rejects::<QueryContext>(
            "reprojection_approximation_error_px",
            -1
        ));
    }

    #[test]
    fn it_http_runtime_defaults_are_the_tokio_defaults() {
        let config: Web = default_element();
        assert_eq!(config.workers, 0);
        assert_eq!(config.max_blocking_threads.get(), 512);

        assert!(rejects::<Web>("max_blocking_threads", 0));
    }

    #[test]
    fn it_selects_the_raster_operators_to_cache_by_name() {
        let cache = |operators: &[&str]| Cache {
            raster_operators: operators.iter().map(ToString::to_string).collect(),
            ..Cache::test_default()
        };
        assert!(default_element::<Cache>().caches_raster_operator("Expression"));
        assert!(cache(&["Expression"]).caches_raster_operator("Expression"));
        assert!(!cache(&["Expression"]).caches_raster_operator("Reprojection"));
        assert!(!cache(&[]).caches_raster_operator("Expression"));
    }

    #[test]
    fn it_warns_when_blocks_outlive_the_default_ttl_only_with_block_reads() {
        let cache =
            |enabled, enable_new_raster_cache, default_ttl_seconds, min_block_ttl_seconds| Cache {
                enabled,
                enable_new_raster_cache,
                block_reads: BlockReadMode::Auto,
                default_ttl_seconds,
                min_block_ttl_seconds,
                header_cache_entries:
                    geoengine_operators::source::level_source::DEFAULT_HEADER_CACHE_ENTRIES,
                ..Cache::test_default()
            };
        assert!(cache(true, true, 0, 60).blocks_outlive_default_ttl());
        assert!(cache(true, true, 0, 60).validate().is_ok());
        assert!(!cache(true, true, 60, 60).blocks_outlive_default_ttl());
        assert!(!cache(true, true, 300, 60).blocks_outlive_default_ttl());
        assert!(!cache(true, true, 0, 0).blocks_outlive_default_ttl());
        assert!(!cache(true, false, 0, 60).blocks_outlive_default_ttl());
        assert!(!cache(false, true, 0, 60).blocks_outlive_default_ttl());
        assert!(
            !Cache {
                block_reads: BlockReadMode::Off,
                ..cache(true, true, 0, 60)
            }
            .blocks_outlive_default_ttl()
        );
        assert!(
            cache(true, true, 0, MAX_CACHE_TTL_SECONDS + 1)
                .validate()
                .is_err()
        );
        assert!(
            Cache {
                default_ttl_seconds: MAX_CACHE_TTL_SECONDS + 1,
                ..Cache::test_default()
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn it_rejects_native_reader_sizes_it_cannot_read_with() {
        let mut settings = get_config_element::<NativeRasterReader>().unwrap();
        assert!(settings.validate().is_ok(), "the default settings");
        settings.cache.chunk_kb = NonZeroU64::new(32 * 1024).unwrap();
        assert!(settings.validate().is_ok(), "off, so nothing is checked");

        settings.formats = vec![NativeFormat::Tif];
        assert!(
            settings.validate().is_err(),
            "a chunk larger than a request"
        );
        settings.cache.chunk_kb = NonZeroU64::new(64).unwrap();
        assert!(settings.validate().is_ok());

        for (host, valid) in [
            ("eodata.example:443", true),
            ("s3://bucket", true),
            ("*", true),
            ("https://eodata.example", false),
        ] {
            settings.jp2.trusted_hosts = vec![host.to_string()];
            assert_eq!(settings.validate().is_ok(), valid, "{host}");
        }
    }

    /// A 0 where at least 1 is needed stops the start. The `config` crate names the section, not
    /// the setting.
    #[test]
    fn it_rejects_a_native_reader_setting_of_zero_that_needs_at_least_one() {
        let error = native_settings(&[("LIMITS__MAX_READ_MB", "0")])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("expected a nonzero u64") && error.contains("raster.native_reader"),
            "{error}"
        );
    }

    #[test]
    fn it_builds_the_native_reader_only_with_formats() {
        let mut settings = get_config_element::<NativeRasterReader>().unwrap();
        assert!(settings.formats.is_empty(), "off by default");
        assert!(
            settings
                .reader(&GdalProcessPoolWorkerConfig::default())
                .is_none()
        );

        settings.formats = vec![NativeFormat::Tif];
        assert!(
            settings
                .reader(&GdalProcessPoolWorkerConfig::default())
                .is_some()
        );
    }

    #[test]
    fn it_gives_the_new_raster_cache_the_block_settings() {
        let cache = Cache {
            enabled: true,
            enable_new_raster_cache: true,
            min_block_ttl_seconds: 7,
            header_cache_entries:
                geoengine_operators::source::level_source::DEFAULT_HEADER_CACHE_ENTRIES,
            ..Cache::test_default()
        };
        let raster_cache = cache.new_raster_cache().unwrap();
        assert_eq!(raster_cache.min_block_ttl().seconds(), 7);
        assert_eq!(raster_cache.block_read_mode(), BlockReadMode::Auto);
        assert_eq!(
            Cache {
                block_reads: BlockReadMode::On,
                ..cache
            }
            .new_raster_cache()
            .unwrap()
            .block_read_mode(),
            BlockReadMode::On
        );
    }
}
