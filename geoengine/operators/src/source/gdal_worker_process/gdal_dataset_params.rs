use crate::error::Error; // TODO: figure out more scoped errors!
use crate::util::Result; // TODO: use Result with more scoped errors.
use crate::util::input::float_option_with_nan;
use float_cmp::ApproxEq;
use geoengine_datatypes::{
    primitives::{Coordinate2D, DateTimeParseFormat, TimeInterval},
    raster::{
        GeoTransform, GridBoundingBox2D, GridShapeAccess, RasterPropertiesEntryType,
        RasterPropertiesKey, SpatialGridDefinition,
    },
    util::{NonZeroFiniteF64, test::TestDefault},
};
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::HashMap,
    hash::{Hash, Hasher},
    path::PathBuf,
    time::SystemTime,
};

use rustc_hash::FxHasher;

use super::process_common::GdalReadAdvise;

// Read identity policy set by services after validating the S3 destination.
const SHARE_S3_READS: &str = "GEOENGINE_SHARE_S3_READS";

/// Parameters for loading data using Gdal
#[derive(PartialEq, Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct GdalDatasetParameters {
    pub file_path: PathBuf,
    pub rasterband_channel: usize,
    pub geo_transform: GdalDatasetGeoTransform, // TODO: discuss if we need this at all
    pub width: usize,
    pub height: usize,
    pub file_not_found_handling: FileNotFoundHandling,
    #[serde(default)]
    #[serde(with = "float_option_with_nan")]
    pub no_data_value: Option<f64>,
    pub properties_mapping: Option<Vec<GdalMetadataMapping>>,
    // Dataset open option as strings, e.g. `vec!["UserPwd=geoengine:pwd".to_owned(), "HttpAuth=BASIC".to_owned()]`
    pub gdal_open_options: Option<Vec<String>>,
    // Configs as key, value pairs that will be set as thread local config options, e.g.
    // `vec!["AWS_REGION".to_owned(), "eu-central-1".to_owned()]` and unset afterwards
    // TODO: validate the config options: only allow specific keys and specific values
    pub gdal_config_options: Option<Vec<(String, String)>>,
    #[serde(default)]
    pub allow_alphaband_as_mask: bool,
    pub retry: Option<GdalRetryOptions>,
}

impl GdalDatasetParameters {
    pub fn dataset_bounds(&self) -> GridBoundingBox2D {
        GridBoundingBox2D::new_unchecked(
            [0, 0],
            [self.height as isize - 1, self.width as isize - 1],
        )
    }

    pub fn gdal_geo_transform(&self) -> GdalDatasetGeoTransform {
        self.geo_transform
    }

    /// Returns the `SpatialGridDefinition` of the Gdal dataset.
    ///
    /// Note: This allows upside down datasets (where `GeoTransform` `y_pixel_size` is positive)!
    pub fn spatial_grid_definition(&self) -> SpatialGridDefinition {
        SpatialGridDefinition::new(self.gdal_geo_transform().into(), self.dataset_bounds())
    }

    /// Returns the file path that should be passed to GDAL when opening the dataset.
    ///
    /// Remote HTTP(S) and S3 URLs are wrapped in the corresponding GDAL virtual file
    /// system handler (`/vsicurl/` for `http://`/`https://`, `/vsis3/` for `s3://`).
    /// Local file paths and already-prefixed paths (e.g. `/vsicurl_streaming/`) are
    /// returned unchanged.
    pub fn file_path_for_open(&self) -> PathBuf {
        let file_path_str = self.file_path.to_string_lossy();

        if let Some(s3_path) = file_path_str.strip_prefix("s3://") {
            PathBuf::from(format!("/vsis3/{s3_path}"))
        } else if file_path_str.starts_with("http://") || file_path_str.starts_with("https://") {
            PathBuf::from(format!("/vsicurl/{file_path_str}"))
        } else {
            self.file_path.clone()
        }
    }

    /// Returns whether the file path refers to a remote resource: an HTTP(S) or S3 URL, or a
    /// path through a remote GDAL virtual file system anywhere in it, as in
    /// `SENTINEL2_L2A:/vsis3/...` or `/vsizip//vsicurl/...`. Used to decide whether the VSI cache
    /// needs to be cleared on retry and which files `BlockReadMode::Auto` reads through blocks.
    pub fn is_remote(&self) -> bool {
        // the `_streaming` variants start with these names, too
        const REMOTE_FILE_SYSTEMS: [&str; 9] = [
            "/vsicurl",
            "/vsis3",
            "/vsigs",
            "/vsiaz",
            "/vsiadls",
            "/vsioss",
            "/vsiswift",
            "/vsiwebhdfs",
            "/vsihdfs",
        ];
        let file_path_str = self.file_path.to_string_lossy();
        file_path_str.starts_with("http://")
            || file_path_str.starts_with("https://")
            || file_path_str.starts_with("s3://")
            || REMOTE_FILE_SYSTEMS
                .iter()
                .any(|file_system| file_path_str.contains(file_system))
    }

    /// Returns the request-level GDAL config options supplied by the user.
    ///
    /// VSICURL process-global options that are frozen at first `/vsicurl/` use (cache size,
    /// chunk size, etc.) are intentionally not merged here; they are configured once per worker
    /// process at startup via the `[gdal_process_pool_worker]` section of the Geo Engine settings file.
    /// Restarting the worker process is required to change those values.
    ///
    /// Per-open options such as `GDAL_DISABLE_READDIR_ON_OPEN` or
    /// `CPL_VSIL_CURL_ALLOWED_EXTENSIONS` can be overridden per request here.
    pub fn gdal_config_options_for_request(&self) -> Option<Vec<(String, String)>> {
        let mut options = self.gdal_config_options.clone()?;
        options.retain(|(key, _)| key != SHARE_S3_READS);
        Some(options)
    }

    /// Permit callers with different AWS credentials to reuse reads of this S3 object.
    /// The original options still go to the worker for signing any upstream request.
    pub fn share_s3_reads(&mut self, provider_revision: uuid::Uuid) {
        let options = self.gdal_config_options.get_or_insert_with(Vec::new);
        options.retain(|(key, _)| key != SHARE_S3_READS);
        options.push((SHARE_S3_READS.to_owned(), provider_revision.to_string()));
    }

    pub(crate) fn read_identity(&self) -> Cow<'_, Self> {
        if self.file_path.to_string_lossy().starts_with("s3://")
            && self
                .gdal_config_options
                .as_ref()
                .is_some_and(|options| options.iter().any(|(key, _)| key == SHARE_S3_READS))
        {
            let mut identity = self.clone();
            if let Some(options) = &mut identity.gdal_config_options {
                options.retain(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" | "AWS_SESSION_TOKEN"
                    )
                });
            }
            Cow::Owned(identity)
        } else {
            Cow::Borrowed(self)
        }
    }

    pub fn max_retries(&self) -> Option<usize> {
        self.retry.map(|r| r.max_retries)
    }

    pub fn partial_hash<H: Hasher>(&self, state: &mut H) {
        // 1. Hash the file path
        self.file_path.hash(state);

        // 2. Hash gdal_open_options
        self.gdal_open_options.hash(state);

        // 3. Hash gdal_config_options
        self.read_identity().gdal_config_options.hash(state);
    }

    pub fn full_hash<H: Hasher>(&self, state: &mut H) {
        self.partial_hash(state);

        self.rasterband_channel.hash(state);
        self.width.hash(state);
        self.height.hash(state);
        //self.file_not_found_handling.hash(state); // TODO: is this required?
        self.allow_alphaband_as_mask.hash(state);

        // Hash f64 safely using bits
        if let Some(nd) = self.no_data_value {
            nd.to_bits().hash(state);
        }
    }

    /// Hash all fields that determine read identity, plus `read_advise`.
    pub fn read_id_hash<H: Hasher>(&self, state: &mut H, read_advise: &GdalReadAdvise) {
        self.full_hash(state);
        read_advise.hash(state);
    }

    /// Generate a unique read ID: content hash + nanosecond timestamp.
    ///
    /// # Panics
    /// Panics if `SystemTime::now()` is before the UNIX epoch.
    pub fn create_read_id(&self, read_advise: &GdalReadAdvise) -> String {
        let mut hasher = FxHasher::default();
        self.read_id_hash(&mut hasher, read_advise);
        let hash = hasher.finish();
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("SystemTime before UNIX_EPOCH")
            .as_nanos();
        format!("{hash:x}-{nanos}")
    }
}

#[derive(PartialEq, Serialize, Deserialize, Debug, Clone, Copy)]
#[serde(rename_all = "camelCase")]
pub struct GdalRetryOptions {
    pub max_retries: usize,
}

/// A user friendly representation of Gdal's geo transform. In contrast to [`GeoTransform`] this
/// geo transform allows pixel sizes of any sign and can thus also represent rasters where the origin is not located
/// in the upper left corner. The pixel sizes are always finite and non-zero. It should only be used for loading rasters with Gdal and not internally.
/// The GDAL pixel space is usually anchored at the "top-left" corner of the data spatial bounds. Therefore the raster data is stored with spatial coordinate y-values decreasing with the rasters rows. This is represented by a negative pixel size.
/// However, there are datasets where the data is stored "upside-down". If this is the case, the pixel size is positive.
#[derive(Copy, Clone, PartialEq, Debug, Serialize, Deserialize, FromSql, ToSql)]
#[serde(rename_all = "camelCase")]
pub struct GdalDatasetGeoTransform {
    pub origin_coordinate: Coordinate2D,
    pub x_pixel_size: NonZeroFiniteF64,
    pub y_pixel_size: NonZeroFiniteF64,
}

/// Default implementation for testing purposes where geo transform doesn't matter
impl TestDefault for GdalDatasetGeoTransform {
    fn test_default() -> Self {
        Self {
            origin_coordinate: (0.0, 0.0).into(),
            x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
            y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
        }
    }
}

impl ApproxEq for GdalDatasetGeoTransform {
    type Margin = float_cmp::F64Margin;

    fn approx_eq<M>(self, other: Self, margin: M) -> bool
    where
        M: Into<Self::Margin>,
    {
        let m = margin.into();
        self.origin_coordinate.approx_eq(other.origin_coordinate, m)
            && self.x_pixel_size.approx_eq(other.x_pixel_size, m)
            && self.y_pixel_size.approx_eq(other.y_pixel_size, m)
    }
}

/// Direct conversion from `GdalDatasetGeoTransform` to [`GeoTransform`] only works if origin is located in the upper left corner.
impl From<GdalDatasetGeoTransform> for GeoTransform {
    fn from(dataset_geo_transform: GdalDatasetGeoTransform) -> Self {
        GeoTransform::new_typed(
            dataset_geo_transform.origin_coordinate,
            dataset_geo_transform.x_pixel_size,
            dataset_geo_transform.y_pixel_size,
        )
    }
}

/// Fails if a pixel size is zero or not finite.
impl TryFrom<gdal::GeoTransform> for GdalDatasetGeoTransform {
    type Error = typed_floats::InvalidNumber;

    fn try_from(gdal_geo_transform: gdal::GeoTransform) -> Result<Self, Self::Error> {
        Ok(Self {
            origin_coordinate: (gdal_geo_transform[0], gdal_geo_transform[3]).into(),
            x_pixel_size: NonZeroFiniteF64::new(gdal_geo_transform[1])?,
            y_pixel_size: NonZeroFiniteF64::new(gdal_geo_transform[5])?,
        })
    }
}

impl GridShapeAccess for GdalDatasetParameters {
    type ShapeArray = [usize; 2];

    fn grid_shape_array(&self) -> Self::ShapeArray {
        [self.height, self.width]
    }
}

/// How to handle file not found errors
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, FromSql, ToSql)]
pub enum FileNotFoundHandling {
    NoData, // output tiles filled with nodata
    Error,  // return error tile
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, FromSql, ToSql)]
#[serde(rename_all = "camelCase")]
pub enum TimeReference {
    Start,
    End,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, FromSql, ToSql)]
#[serde(rename_all = "camelCase")]
pub struct GdalSourceTimePlaceholder {
    pub format: DateTimeParseFormat,
    pub reference: TimeReference,
}

impl GdalDatasetParameters {
    /// Placeholders are replaced by formatted time value.
    /// E.g. `%my_placeholder%` could be replaced by `2014-04-01` depending on the format and time input.
    pub fn replace_time_placeholders(
        &self,
        placeholders: &HashMap<String, GdalSourceTimePlaceholder>,
        time: TimeInterval,
    ) -> Result<Self> {
        let mut file_path: String = self.file_path.to_string_lossy().into();

        for (placeholder, time_placeholder) in placeholders {
            let time = match time_placeholder.reference {
                TimeReference::Start => time.start(),
                TimeReference::End => time.end(),
            };
            let time_string = time
                .as_date_time()
                .ok_or(Error::TimeInstanceNotDisplayable)?
                .format(&time_placeholder.format);

            // TODO: use more efficient algorithm for replacing multiple placeholders, e.g. aho-corasick
            file_path = file_path.replace(placeholder, &time_string);
        }

        Ok(Self {
            file_not_found_handling: self.file_not_found_handling,
            file_path: file_path.into(),
            properties_mapping: self.properties_mapping.clone(),
            gdal_open_options: self.gdal_open_options.clone(),
            gdal_config_options: self.gdal_config_options.clone(),
            ..*self
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, FromSql, ToSql)]
pub struct GdalMetadataMapping {
    pub source_key: RasterPropertiesKey,
    pub target_key: RasterPropertiesKey,
    pub target_type: RasterPropertiesEntryType,
}

impl GdalMetadataMapping {
    pub fn identity(
        key: RasterPropertiesKey,
        target_type: RasterPropertiesEntryType,
    ) -> GdalMetadataMapping {
        GdalMetadataMapping {
            source_key: key.clone(),
            target_key: key,
            target_type,
        }
    }
}
