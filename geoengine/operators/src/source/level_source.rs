//! What block reads ask of a raster file, whoever reads it: its header, and the pixels of a window
//! of one level at native size.
//!
//! [`LevelSource`] is the contract. The GDAL workers
//! ([`crate::source::gdal_worker_process::GdalPoolReader`]) and the native reader
//! ([`crate::source::native_read::NativeRasterReader`]) implement it and know nothing of each
//! other; [`crate::source::gdal_read::LevelSources`] picks one per file.

use crate::source::gdal_worker_process::{
    GdalDatasetGeoTransform, GdalDatasetParameters, GdalProcessPoolError,
};
use crate::source::grid_and_properties::GridAndProperties;
use crate::util::safe_lock_mutex;
use gdal::raster::GdalType;
use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel, RasterDataType};
use lru::LruCache;
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};

/// The pixels and properties of a window of a level; `None` if the file is missing and its
/// dataset counts that as no data.
pub type LevelRead<T> = Option<GridAndProperties<T, GridBoundingBox2D>>;

/// Reads headers and levels of raster files for block reads. The file is named by its dataset's
/// loading information.
///
/// Its methods return futures and it is not `#[async_trait]`, as `read_level` is generic over the
/// pixel type: the sources are called through their types, not through `dyn LevelSource`.
pub trait LevelSource {
    /// The file's header; `None` if the file is missing and its dataset counts that as no data.
    fn raster_info(
        &self,
        file: &GdalDatasetParameters,
    ) -> impl Future<Output = Result<Option<RasterInfo>, LevelReadError>> + Send;

    /// The pixels `window` of the level `factor` times coarser than the full resolution, at
    /// native size and without resampling. `window` is in the level's pixels, in stored row order.
    fn read_level<T: Pixel + GdalType + FromPrimitive>(
        &self,
        file: &GdalDatasetParameters,
        factor: NonZeroUsize,
        window: GridBoundingBox2D,
    ) -> impl Future<Output = Result<LevelRead<T>, LevelReadError>> + Send;
}

/// The cause of an error of a source, which the contract does not know: each source has its own.
pub type Cause = Box<dyn std::error::Error + Send + Sync>;

/// Why a [`LevelSource`] did not answer.
#[derive(Debug, Snafu)]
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

    /// This source does not read the file; another may.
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

/// The size and the natural block size of one level of a band, in pixels.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct RasterLevelLayout {
    pub size_x: usize,
    pub size_y: usize,
    pub block_size_x: usize,
    pub block_size_y: usize,
}

/// Recently read headers by file, whoever read them, so that a tile does not wait for a header
/// on every read. One per server.
pub struct HeaderCache(Mutex<LruCache<Arc<str>, (CacheHint, RasterInfo)>>);

impl Default for HeaderCache {
    fn default() -> Self {
        Self::new(crate::source::gdal_worker_process::DEFAULT_HEADER_CACHE_ENTRIES)
    }
}

impl HeaderCache {
    /// A cache of the headers of at most `entries` files.
    pub fn new(entries: NonZeroUsize) -> Self {
        Self(Mutex::new(LruCache::new(entries)))
    }

    /// The header of `file` if it is cached and still valid.
    pub fn get(&self, file: &str) -> Option<RasterInfo> {
        let mut infos = safe_lock_mutex(&self.0);
        let (cache_hint, info) = infos.get(file)?;
        cache_hint.may_cache().then(|| info.clone())
    }

    /// Returns whether no valid header of the file was cached before. Tiles that wait for the
    /// same header all put it, this is true for the first one.
    pub fn put(&self, file: Arc<str>, info: RasterInfo, cache_hint: CacheHint) -> bool {
        let mut infos = safe_lock_mutex(&self.0);
        let is_new = !infos
            .peek(&*file)
            .is_some_and(|(cache_hint, _)| cache_hint.may_cache());
        infos.put(file, (cache_hint, info));
        is_new
    }

    /// Forgets every header.
    pub fn clear(&self) {
        safe_lock_mutex(&self.0).clear();
    }
}

impl LevelReadError {
    /// See [`LevelReadError::NotRead`].
    pub fn not_read(file: String, cause: impl Into<Cause>) -> Self {
        Self::NotRead {
            file,
            source: cause.into(),
        }
    }

    /// See [`LevelReadError::Failed`].
    pub fn failed(file: String, cause: impl Into<Cause>) -> Self {
        Self::Failed {
            file,
            source: cause.into(),
        }
    }
}

/// Block reads report errors as the GDAL sources do, whoever read the file.
impl From<LevelReadError> for GdalProcessPoolError {
    fn from(error: LevelReadError) -> Self {
        use crate::source::gdal_worker_process::process_common::{
            IpcProcessError, IpcProcessGdalErrorKind,
        };
        let details = error.to_string();
        match error {
            LevelReadError::Workers { source } => source,
            LevelReadError::NotFound { .. } => IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::FileNotFound,
                details,
            }
            .into(),
            LevelReadError::Denied { .. } => IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::AccessDenied,
                details,
            }
            .into(),
            LevelReadError::MissingLevel { file, factor } => {
                IpcProcessError::MissingOverviewLevel { file, factor }.into()
            }
            LevelReadError::NotRead { .. } | LevelReadError::Failed { .. } => {
                IpcProcessError::IpcOther { msg: details }.into()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_reports_only_the_first_valid_header_of_a_file_as_new() {
        let infos = HeaderCache::default();
        let info = RasterInfo {
            data_type: geoengine_datatypes::raster::RasterDataType::U8,
            spatial_reference:
                geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
            geo_transform: None,
            no_data_value: None,
            levels: vec![],
        };

        assert!(infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(!infos.put("a".into(), info.clone(), CacheHint::seconds(60)));
        assert!(infos.put("b".into(), info.clone(), CacheHint::seconds(60)));

        assert!(infos.put("expired".into(), info.clone(), CacheHint::no_cache()));
        assert!(infos.put("expired".into(), info, CacheHint::seconds(60)));
    }
}
