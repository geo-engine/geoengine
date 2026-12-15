//! What block reads ask of a raster file, whoever reads it: its header, and the pixels of a window
//! of one level at native size.
//!
//! The GDAL workers ([`crate::source::gdal_worker_process::GdalPoolReader`]) and the native reader
//! ([`crate::source::native_read::NativeRasterReader`]) both answer with the types of this
//! module and know nothing of each other; [`crate::source::gdal_read::LevelSources`] picks one
//! per file, when it reads the file's header: whoever read the header reads every unit of it
//! ([`HeaderReader`]).

use crate::source::gdal_worker_process::{GdalDatasetGeoTransform, GdalProcessPoolError};
use crate::source::grid_and_properties::GridAndProperties;
use crate::source::native_read::Target;
use crate::util::safe_lock_mutex;
use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use lru::LruCache;
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};

/// The pixels and properties of a window of a level; `None` if the file is missing and its
/// dataset counts that as no data.
pub type LevelRead<T> = Option<GridAndProperties<T, GridBoundingBox2D>>;

/// The cause of an error of a source, which the contract does not know: each source has its own.
/// Shared, because reads that wait for the same blocks get the same error.
pub type Cause = Arc<dyn std::error::Error + Send + Sync>;

/// Why a raster file was not read, whoever read it: the error of block reads and of the tiles
/// built from them.
#[derive(Debug, Clone, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum LevelReadError {
    #[snafu(display("{file} does not exist"))]
    NotFound { file: String },

    #[snafu(display(
        "Access to {file} was denied. The native raster reader uses only the credentials that \
         the GDAL config options of the dataset or of the workers state."
    ))]
    Denied { file: String },

    #[snafu(display("File {file} has no overview level {factor}, but its dataset declares it"))]
    MissingLevel { file: String, factor: NonZeroUsize },

    /// This source does not read the file; another may. Found when the header is read, the file
    /// is read by the other source; found by a read of the native reader later (a late refusal),
    /// the header is read again by the other source, which then reads the file.
    #[snafu(display("The source does not read {file}: {source}"))]
    NotRead { file: String, source: Cause },

    #[snafu(display("Reading {file} failed: {source}"))]
    Failed { file: String, source: Cause },

    /// An error of the GDAL workers, kept as it is.
    #[snafu(display("{source}"))]
    Workers { source: GdalProcessPoolError },
}

/// The data type, no-data value and levels of one band and the CRS and geo transform of a raster,
/// as read from its header.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct RasterInfo {
    pub data_type: RasterDataType,
    /// unreferenced if the file declares no CRS
    pub spatial_reference: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
    /// `None` if the file has no geo transform or one with a zero or non-finite pixel size
    pub geo_transform: Option<GdalDatasetGeoTransform>,
    #[serde(with = "crate::util::input::float_option_with_nan")]
    pub no_data_value: Option<f64>,
    /// level 0 is the full resolution, level `i` the overview `i - 1` in GDAL's order
    pub levels: Vec<RasterLevelLayout>,
}

impl RasterInfo {
    /// See [`level_of_factor`].
    pub fn level_of_factor(&self, factor: NonZeroUsize) -> Option<usize> {
        level_of_factor(&self.levels, factor)
    }

    /// The first of the power-of-two overview levels `2..=max_overview_level` the band lacks.
    /// `max_overview_level` 1 declares no overview.
    pub fn missing_overview_level(&self, max_overview_level: NonZeroU32) -> Option<NonZeroU32> {
        let two = NonZeroU32::MIN.saturating_add(1);
        let missing = largest_overview_level(&self.levels).checked_mul(two)?;
        (missing <= max_overview_level).then_some(missing)
    }
}

/// The index in `levels`, the full resolution first, of the level `factor` times coarser than the
/// full resolution. GDAL drivers size an overview `ceil(size / factor)` (`gdaladdo`, COG, JPEG2000
/// resolution levels), so its pixel `i` covers the full-resolution pixels
/// `[i * factor, (i + 1) * factor)`.
pub fn level_of_factor(levels: &[RasterLevelLayout], factor: NonZeroUsize) -> Option<usize> {
    let full = levels.first()?;
    if factor.get() == 1 {
        return Some(0);
    }
    let size = (
        full.size_x.div_ceil(factor.get()),
        full.size_y.div_ceil(factor.get()),
    );
    levels
        .iter()
        .skip(1)
        .position(|level| (level.size_x, level.size_y) == size)
        .map(|index| index + 1)
}

/// The largest power-of-two level `f` such that `levels` has all the overviews `2, 4, …, f`. 1 if
/// it has none.
pub fn largest_overview_level(levels: &[RasterLevelLayout]) -> NonZeroU32 {
    let two = NonZeroU32::MIN.saturating_add(1);
    std::iter::successors(Some(two), |level| level.checked_mul(two))
        .take_while(|level| {
            NonZeroUsize::new(level.get() as usize)
                .and_then(|factor| level_of_factor(levels, factor))
                .is_some()
        })
        .last()
        .unwrap_or(NonZeroU32::MIN)
}

/// Who read a file's header, and so reads every unit of the file while the header is cached: the
/// two sources may see other levels and blocks in one file, so a unit is read only by the source
/// whose header planned it.
#[derive(Clone, Debug)]
pub enum HeaderReader {
    /// the native reader, at the file as it reads it
    Native(Target),
    /// the GDAL workers
    Gdal,
}

impl HeaderReader {
    pub fn is_native(&self) -> bool {
        matches!(self, Self::Native(_))
    }
}

/// A file's header and who read it.
#[derive(Clone, Debug)]
pub struct ReadHeader {
    pub info: RasterInfo,
    pub reader: HeaderReader,
}

/// The size and the natural block size of one level of a band, in pixels.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct RasterLevelLayout {
    pub size_x: usize,
    pub size_y: usize,
    pub block_size_x: usize,
    pub block_size_y: usize,
}

/// Recently read headers by file, with who read them, so that a tile does not wait for a header
/// on every read. One per server.
pub struct HeaderCache(Mutex<LruCache<Arc<str>, (CacheHint, ReadHeader)>>);

/// Lets structs that hold the cache derive `Debug`, without listing its headers.
impl std::fmt::Debug for HeaderCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HeaderCache")
    }
}

/// The default of `[cache] header_cache_entries`, for mock contexts and tests.
pub const DEFAULT_HEADER_CACHE_ENTRIES: NonZeroUsize = NonZeroUsize::new(4096).expect("not zero");

impl Default for HeaderCache {
    fn default() -> Self {
        Self::new(DEFAULT_HEADER_CACHE_ENTRIES)
    }
}

impl HeaderCache {
    /// A cache of the headers of at most `entries` files.
    pub fn new(entries: NonZeroUsize) -> Self {
        Self(Mutex::new(LruCache::new(entries)))
    }

    /// The header of `file` if it is cached and still valid.
    pub fn get(&self, file: &str) -> Option<ReadHeader> {
        let mut infos = safe_lock_mutex(&self.0);
        let (cache_hint, header) = infos.get(file)?;
        cache_hint.may_cache().then(|| header.clone())
    }

    /// Returns whether no valid header of the file was cached before. Tiles that wait for the
    /// same header all put it, this is true for the first one.
    pub fn put(&self, file: Arc<str>, header: ReadHeader, cache_hint: CacheHint) -> bool {
        let mut infos = safe_lock_mutex(&self.0);
        let is_new = !infos
            .peek(&*file)
            .is_some_and(|(cache_hint, _)| cache_hint.may_cache());
        infos.put(file, (cache_hint, header));
        is_new
    }

    /// Caches `header`, which the GDAL workers read after a late refusal of the native reader,
    /// in place of the native header the refused read planned with. If a valid header of the
    /// workers is cached already, e.g. one that another refused read cached meanwhile, that one
    /// stays. Returns the header that is cached now, and whether this call put it.
    pub fn replace_native(
        &self,
        file: Arc<str>,
        header: ReadHeader,
        cache_hint: CacheHint,
    ) -> (ReadHeader, bool) {
        let mut infos = safe_lock_mutex(&self.0);
        if let Some(cached) = Self::valid_gdal_header(&infos, &file) {
            return (cached, false);
        }
        infos.put(file, (cache_hint, header.clone()));
        (header, true)
    }

    /// The valid header of the workers cached for `file`, if there is one.
    pub fn gdal_header(&self, file: &str) -> Option<ReadHeader> {
        Self::valid_gdal_header(&safe_lock_mutex(&self.0), file)
    }

    fn valid_gdal_header(
        infos: &LruCache<Arc<str>, (CacheHint, ReadHeader)>,
        file: &str,
    ) -> Option<ReadHeader> {
        let (cache_hint, cached) = infos.peek(file)?;
        (cache_hint.may_cache() && !cached.reader.is_native()).then(|| cached.clone())
    }

    /// Forgets every header.
    pub fn clear(&self) {
        safe_lock_mutex(&self.0).clear();
    }
}

impl LevelReadError {
    /// See [`LevelReadError::NotRead`].
    pub fn not_read(
        file: String,
        cause: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::NotRead {
            file,
            source: cause.into().into(),
        }
    }

    /// See [`LevelReadError::Failed`].
    pub fn failed(
        file: String,
        cause: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::Failed {
            file,
            source: cause.into().into(),
        }
    }
}

impl From<GdalProcessPoolError> for LevelReadError {
    fn from(source: GdalProcessPoolError) -> Self {
        Self::Workers { source }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_reports_only_the_first_valid_header_of_a_file_as_new() {
        let infos = HeaderCache::default();
        let info = ReadHeader {
            info: RasterInfo {
                data_type: geoengine_datatypes::raster::RasterDataType::U8,
                spatial_reference:
                    geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
                geo_transform: None,
                no_data_value: None,
                levels: vec![],
            },
            reader: HeaderReader::Gdal,
        };

        assert!(infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(!infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(infos.put("b".into(), info.clone(), CacheHint::seconds(60)));

        assert!(infos.put("expired".into(), info.clone(), CacheHint::no_cache()));
        assert!(infos.put("expired".into(), info, CacheHint::seconds(60)));
    }

    /// A read that meets a late refusal with the native header after another read of the file
    /// replaced it with the workers' header leaves that one, and reads with it.
    #[test]
    fn it_keeps_a_gdal_header_that_another_read_cached() {
        let headers = HeaderCache::default();
        let header = |no_data_value| ReadHeader {
            info: RasterInfo {
                data_type: geoengine_datatypes::raster::RasterDataType::U8,
                spatial_reference:
                    geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
                geo_transform: None,
                no_data_value: Some(no_data_value),
                levels: vec![],
            },
            reader: HeaderReader::Gdal,
        };
        let hint = CacheHint::seconds(60);
        // the native header: replaced
        let native = Target::for_tests("http://127.0.0.1:1/a.tif");
        headers.put(
            "a".into(),
            ReadHeader {
                reader: HeaderReader::Native(native),
                ..header(0.)
            },
            hint,
        );
        let no_data = |(header, put): (ReadHeader, bool)| (header.info.no_data_value, put);
        assert_eq!(
            no_data(headers.replace_native("a".into(), header(1.), hint)),
            (Some(1.), true)
        );
        // the workers' header another read cached: kept
        assert_eq!(
            no_data(headers.replace_native("a".into(), header(2.), hint)),
            (Some(1.), false)
        );
        assert_eq!(headers.get("a").unwrap().info.no_data_value, Some(1.));
        // an expired one: replaced
        headers.put("b".into(), header(1.), CacheHint::no_cache());
        assert_eq!(
            no_data(headers.replace_native("b".into(), header(2.), hint)),
            (Some(2.), true)
        );
    }
}
