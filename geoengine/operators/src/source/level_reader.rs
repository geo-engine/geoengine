//! What block reads ask of a raster file, whoever reads it: its header, and the pixels of a window
//! of one level at native size.
//!
//! A level reader reads any level of a raster file, the full resolution or an overview, one
//! window at a time. A level is named by its factor: factor 1 is the full resolution, factor `f`
//! the overview of `ceil(size / f)` pixels, whose pixel covers `f × f` pixels of the full
//! resolution ([`level_of_factor`]).
//!
//! The GDAL workers ([`crate::source::gdal_worker_process::GdalPoolReader`]) and the native reader
//! ([`crate::source::native_read::NativeRasterReader`]) both answer with the types of this
//! module and know nothing of each other; [`crate::source::gdal_read::LevelReaders`] picks one
//! per file, when it reads the file's header: whoever read the header reads every unit of it
//! ([`HeaderReader`]).

use crate::source::gdal_worker_process::{
    GdalDatasetGeoTransform, GdalDatasetParameters, GdalProcessPoolError,
};
use crate::source::grid_and_properties::GridAndProperties;
use crate::source::native_read::Target;
use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::raster::{GridBoundingBox2D, RasterDataType};
use geoengine_error::{Classification, ErrorLevel, classified_error};
use geoengine_raster_reader::Error as ReaderError;
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

/// The pixels and properties of a window of one level, at the level's own size; `None` if the
/// file is missing and its dataset counts that as no data.
pub type LevelRead<T> = Option<GridAndProperties<T, GridBoundingBox2D>>;

/// The cause of an error of a source, which the contract does not know: each source has its own.
/// Shared, because reads that wait for the same blocks get the same error.
pub type Cause = Arc<dyn std::error::Error + Send + Sync>;

/// Why a raster file was not read, whoever read it: the error of block reads and of the tiles
/// built from them.
///
/// None of them is the client's fault: as the errors of the GDAL workers, a file that is
/// missing, denied, refused or over a limit of the server is internal, and only a failing store
/// is external.
#[classified_error]
#[derive(Clone)]
pub enum LevelReadError {
    #[error(internal, "{file} does not exist")]
    NotFound { file: String },

    #[error(
        internal,
        "Access to {file} was denied. The native raster reader uses only the credentials that \
         the GDAL config options of the dataset or of the workers state."
    )]
    Denied { file: String },

    #[error(
        internal,
        "File {file} has no overview level {factor}, but its dataset declares it"
    )]
    MissingLevel { file: String, factor: NonZeroUsize },

    /// This source does not read the file; another may. Declined when the header is read, the
    /// file is read by the other source; declined by a read of the native reader later (a late
    /// refusal), the header is read again by the other source, which then reads the file. A read
    /// over a limit of one read is not declined: it is [`Self::Failed`].
    #[error(internal, "The source declined to read {file}: {source}")]
    Declined { file: String, source: Cause },

    #[error(with = failed_classification, "Reading {file} failed: {source}")]
    Failed { file: String, source: Cause },

    /// An error of the GDAL workers, kept as it is.
    #[error(wrapping, "{source}")]
    Workers { source: GdalProcessPoolError },
}

/// A failing store, after its retries, is external and may pass, as a GDAL read that timed out or
/// was rate limited; any other failure, e.g. a read over a limit of the server or a decode that
/// timed out, is internal, as a GDAL read that fails. The text names the file, so it is internal.
fn failed_classification(source: &Cause) -> ErrorLevel<'static> {
    match source.downcast_ref::<ReaderError>() {
        Some(ReaderError::Store { .. } | ReaderError::Transient { .. }) => {
            Classification::external().transient().internal_message()
        }
        _ => Classification::internal(),
    }
    .into()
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
    /// `max_overview_level` 1 declares no overview. Only powers of two are checked, because a
    /// dataset declares its levels that way and queries ask for no other. Overviews of other
    /// factors stay in `levels` and are read when they are the coarsest finer level.
    pub fn missing_power_of_two_overview_level(
        &self,
        max_overview_level: NonZeroU32,
    ) -> Option<NonZeroU32> {
        let two = NonZeroU32::MIN.saturating_add(1);
        let missing = largest_power_of_two_overview_level(&self.levels).checked_mul(two)?;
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
pub fn largest_power_of_two_overview_level(levels: &[RasterLevelLayout]) -> NonZeroU32 {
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
/// two readers may see other levels and blocks in one file, so a unit is read only by the reader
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
pub struct HeaderCache(moka::sync::Cache<Arc<str>, (CacheHint, ReadHeader)>);

/// Lets structs that hold the cache derive `Debug`, without listing its headers.
impl std::fmt::Debug for HeaderCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // moka counts without a lock; the count lags a little behind the latest puts
        write!(f, "HeaderCache({} entries)", self.0.entry_count())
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
        Self(
            moka::sync::Cache::builder()
                .max_capacity(entries.get() as u64)
                // moka's default keeps a new entry out of a full cache
                .eviction_policy(moka::policy::EvictionPolicy::lru())
                .build(),
        )
    }

    /// The header of `file` if it is cached and still valid.
    pub fn get(&self, file: &str) -> Option<ReadHeader> {
        let (cache_hint, header) = self.0.get(file)?;
        cache_hint.may_cache().then_some(header)
    }

    /// Returns whether no valid header of the file was cached before. Tiles that wait for the
    /// same header all put it; this is true for the first one, and may be true for a second one
    /// that puts at the same moment.
    pub fn put(&self, file: Arc<str>, header: ReadHeader, cache_hint: CacheHint) -> bool {
        let is_new = self.get(&file).is_none();
        self.0.insert(file, (cache_hint, header));
        is_new
    }

    /// The valid header of the workers cached for `file`, if there is one.
    pub fn gdal_header(&self, file: &str) -> Option<ReadHeader> {
        self.get(file).filter(|cached| !cached.reader.is_native())
    }

    /// Forgets every header.
    pub fn clear(&self) {
        self.0.invalidate_all();
    }
}

impl LevelReadError {
    /// See [`LevelReadError::Declined`].
    pub fn declined(
        file: &GdalDatasetParameters,
        cause: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::Declined {
            file: file.file_path.display().to_string(),
            source: cause.into().into(),
        }
    }

    /// See [`LevelReadError::Failed`].
    pub fn failed(
        file: &GdalDatasetParameters,
        cause: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::Failed {
            file: file.file_path.display().to_string(),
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
    use geoengine_error::{ClassifiedError, ErrorKind};

    #[test]
    fn it_blames_only_a_failing_store_on_the_outside_and_nothing_on_the_client() {
        let failed = |cause: ReaderError| LevelReadError::Failed {
            file: "a.tif".to_string(),
            source: Arc::new(cause),
        };
        let store = failed(ReaderError::Transient {
            location: "a.tif".to_string(),
            message: "cut off".to_string(),
        });
        assert_eq!(store.kind(), ErrorKind::External);
        assert!(store.is_transient());

        let over_limit = failed(ReaderError::LimitExceeded {
            what: "a read".to_string(),
        });
        let timed_out = failed(ReaderError::DecodeTimedOut {
            location: "a.tif".to_string(),
            max_time: std::time::Duration::from_secs(30),
        });
        for error in [over_limit, timed_out] {
            assert_eq!(error.kind(), ErrorKind::Internal);
            assert!(!error.is_transient());
        }
        let missing = LevelReadError::NotFound {
            file: "a.tif".to_string(),
        };
        assert_eq!(missing.kind(), ErrorKind::Internal);
    }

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
}
