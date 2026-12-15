use super::process_impl::cpl_debug_with_http_keys;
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
    /// The scope that the reads of an S3 object are shared in, see [`Self::share_s3_reads`].
    /// It is never serialized or deserialized, so that no definition from the API, the database
    /// or a file can choose one and join the reads of another account.
    #[serde(skip)]
    pub s3_read_scope: S3ReadScope,
}

/// The scope that the reads of an S3 object are shared in, see
/// [`GdalDatasetParameters::share_s3_reads`], which alone sets one. The default is none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct S3ReadScope(Option<uuid::Uuid>);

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

    /// The data source that rate limits the reads of this dataset together with those of other
    /// datasets, see [`RateLimitDomain`]; `None` for local files.
    ///
    /// Like the read identity, the domain of S3 reads shared within a scope leaves out the AWS
    /// credentials and includes the scope, see [`Self::share_s3_reads`]: all reads of an account
    /// pause together, whichever of its credentials they carry.
    pub fn rate_limit_domain(&self) -> Option<RateLimitDomain> {
        let path = self.file_path_for_open();
        let path = path.to_string_lossy();
        // the outermost remote file system, as in `SENTINEL2_L2A:/vsis3/...`
        let (start, file_system) = REMOTE_FILE_SYSTEM_PREFIXES
            .iter()
            .filter_map(|prefix| path.find(prefix).map(|start| (start, *prefix)))
            .min_by_key(|(start, _)| *start)?;
        let rest = &path[start + file_system.len()..];
        let root = if file_system.starts_with("/vsicurl") {
            let url = rest.split_once("://").map_or(rest, |(_scheme, url)| url);
            url.split(['/', '?']).next().unwrap_or_default()
        } else {
            rest.split('/').next().unwrap_or_default()
        };

        let identity = self.read_identity();
        let mut credentials: Vec<&(String, String)> = identity
            .gdal_config_options
            .iter()
            .flatten()
            .filter(|(key, _)| is_credential_option(key))
            .collect();
        credentials.sort();

        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        file_system
            .trim_end_matches('/')
            .trim_end_matches("_streaming")
            .hash(&mut hasher);
        root.to_ascii_lowercase().hash(&mut hasher);
        credentials.hash(&mut hasher);
        // the scope stands in for the credentials that the read identity leaves out
        if let Some(scope) = identity.s3_read_scope() {
            scope.hash(&mut hasher);
        }
        Some(RateLimitDomain(hasher.finish()))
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
    ///
    /// A `CPL_DEBUG` keeps the debug messages that the worker detects rate limits in, see
    /// [`cpl_debug_with_http_keys`].
    pub fn gdal_config_options_for_request(&self) -> Option<Vec<(String, String)>> {
        let mut options = self.gdal_config_options.clone()?;
        for (key, value) in &mut options {
            if key == "CPL_DEBUG" {
                *value = cpl_debug_with_http_keys(Some(value));
            }
        }
        Some(options)
    }

    /// Shares the reads of this S3 object among the parameters with the same `scope`, which the
    /// caller defines, e.g. one per upstream account. The AWS credentials are left out of the
    /// read identity, so concurrent reads, cached headers and cached blocks stay shared when the
    /// credentials of a scope are renewed. Parameters of different scopes never share them.
    ///
    /// The credentials still go to the worker for signing any upstream request. Concurrent reads
    /// share the request of the first caller, signed with its credentials. If it fails, each
    /// caller with other credentials reads once more with its own, still within the scope, so
    /// that a renewed grant resumes a read that failed under an expired one. `scope` is part of
    /// cache keys that may be logged, so it must not carry personal data or secrets.
    ///
    /// Only code sets the scope: it is not part of the serialized parameters, see
    /// [`Self::s3_read_scope`].
    pub fn share_s3_reads(&mut self, scope: uuid::Uuid) {
        self.s3_read_scope = S3ReadScope(Some(scope));
    }

    /// The scope set by [`Self::share_s3_reads`], if any.
    pub fn s3_read_scope(&self) -> Option<uuid::Uuid> {
        self.s3_read_scope.0
    }

    /// The parameters that identify a read: all of them, including the scope, except the AWS
    /// credentials of an S3 object whose reads are shared within a scope, see
    /// [`Self::share_s3_reads`].
    pub(crate) fn read_identity(&self) -> Cow<'_, Self> {
        if self.file_path.to_string_lossy().starts_with("s3://") && self.s3_read_scope.0.is_some() {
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

        // 4. Hash the scope of shared S3 reads, which stands in for the credentials
        if let Some(scope) = self.s3_read_scope() {
            scope.hash(state);
        }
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

/// A data source that rate limits the reads of all datasets it serves together: a remote file
/// system with its host (`/vsicurl/`) or bucket or container (`/vsis3/`, `/vsigs/`, `/vsiaz/`,
/// …), and the credentials and endpoint among the GDAL config options of a dataset, see
/// [`is_credential_option`]. Datasets of another user with own credentials thus get another
/// domain. For S3 reads shared within a scope, the scope takes the place of the AWS credentials,
/// so that the reads of an account share one domain across its sessions and renewed credentials,
/// see [`GdalDatasetParameters::share_s3_reads`].
///
/// It is a hash of these values, never the values themselves, so that secrets do not end up in
/// logs or in memory of the broker. Equal hashes of different data sources only make them wait
/// for each other's rate limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RateLimitDomain(pub(super) u64);

/// The GDAL virtual file systems that read over the network, in the form they take in a path.
const REMOTE_FILE_SYSTEM_PREFIXES: [&str; 15] = [
    "/vsicurl/",
    "/vsicurl_streaming/",
    "/vsis3/",
    "/vsis3_streaming/",
    "/vsigs/",
    "/vsigs_streaming/",
    "/vsiaz/",
    "/vsiaz_streaming/",
    "/vsiadls/",
    "/vsioss/",
    "/vsioss_streaming/",
    "/vsiswift/",
    "/vsiswift_streaming/",
    "/vsiwebhdfs/",
    "/vsihdfs/",
];

/// Whether a GDAL config option holds credentials or an endpoint of a remote file system, so
/// that datasets that differ in it are rate limited separately.
fn is_credential_option(key: &str) -> bool {
    const PREFIXES: [&str; 6] = ["AWS_", "GS_", "GOOGLE_", "AZURE_", "OSS_", "SWIFT_"];
    const KEYS: [&str; 5] = [
        "GDAL_HTTP_HEADERS",
        "GDAL_HTTP_HEADER_FILE",
        "GDAL_HTTP_AUTH",
        "GDAL_HTTP_USERPWD",
        "GDAL_HTTP_BEARER",
    ];
    PREFIXES.iter().any(|prefix| key.starts_with(prefix)) || KEYS.contains(&key)
}

#[cfg(test)]
mod rate_limit_domain_tests {
    use super::*;

    fn params(path: &str, options: &[(&str, &str)]) -> GdalDatasetParameters {
        GdalDatasetParameters {
            file_path: path.into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: Coordinate2D::new(0.0, 0.0),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
            },
            width: 1,
            height: 1,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: (!options.is_empty()).then(|| {
                options
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect()
            }),
            allow_alphaband_as_mask: false,
            retry: None,
            s3_read_scope: Default::default(),
        }
    }

    fn domain(path: &str, options: &[(&str, &str)]) -> Option<RateLimitDomain> {
        params(path, options).rate_limit_domain()
    }

    #[test]
    fn it_keeps_the_http_debug_messages_in_the_config_options_of_a_request() {
        let with_options = params(
            "/vsis3/bucket/a.tif",
            &[("CPL_DEBUG", "OFF"), ("GDAL_HTTP_MAX_RETRY", "3")],
        );

        assert_eq!(
            with_options.gdal_config_options_for_request(),
            Some(vec![
                (
                    "CPL_DEBUG".to_owned(),
                    "OFF,VSICURL,S3,GS,AZURE,ADLS,OSS,SWIFT,WEBHDFS".to_owned()
                ),
                ("GDAL_HTTP_MAX_RETRY".to_owned(), "3".to_owned()),
            ])
        );
        assert_eq!(
            params("/vsis3/bucket/a.tif", &[]).gdal_config_options_for_request(),
            None
        );
    }

    #[test]
    fn local_files_have_no_domain() {
        assert_eq!(domain("/data/ndvi.tif", &[]), None);
        assert_eq!(domain("/vsizip/data/ndvi.zip/ndvi.tif", &[]), None);
    }

    #[test]
    fn files_of_a_bucket_share_a_domain() {
        assert_eq!(
            domain("s3://bucket/a/one.tif", &[]),
            domain("/vsis3/bucket/b/two.tif", &[])
        );
        assert_eq!(
            domain("/vsis3/bucket/one.tif", &[]),
            domain("SENTINEL2_L2A:/vsis3_streaming/bucket/two.xml", &[])
        );
        assert_ne!(
            domain("/vsis3/bucket/one.tif", &[]),
            domain("/vsis3/other/one.tif", &[])
        );
        assert_ne!(
            domain("/vsis3/bucket/one.tif", &[]),
            domain("/vsigs/bucket/one.tif", &[])
        );
    }

    #[test]
    fn files_of_a_host_share_a_domain() {
        assert_eq!(
            domain("https://example.com/a/one.tif", &[]),
            domain(
                "/vsizip//vsicurl/https://EXAMPLE.com/b/two.zip/two.tif",
                &[]
            )
        );
        assert_ne!(
            domain("https://example.com/one.tif", &[]),
            domain("https://example.org/one.tif", &[])
        );
        assert!(domain("https://example.com/one.tif", &[]).is_some());
    }

    #[test]
    fn credentials_and_endpoints_separate_domains() {
        let key = [("AWS_ACCESS_KEY_ID", "a"), ("AWS_SECRET_ACCESS_KEY", "s")];
        let other_key = [("AWS_ACCESS_KEY_ID", "b"), ("AWS_SECRET_ACCESS_KEY", "s")];
        assert_ne!(
            domain("/vsis3/bucket/one.tif", &key),
            domain("/vsis3/bucket/one.tif", &other_key)
        );
        assert_ne!(
            domain(
                "/vsis3/bucket/one.tif",
                &[("AWS_S3_ENDPOINT", "minio:9000")]
            ),
            domain(
                "/vsis3/bucket/one.tif",
                &[("AWS_S3_ENDPOINT", "eodata:443")]
            )
        );
        // the order of the options does not matter
        assert_eq!(
            domain("/vsis3/bucket/one.tif", &key),
            domain(
                "/vsis3/bucket/two.tif",
                &[("AWS_SECRET_ACCESS_KEY", "s"), ("AWS_ACCESS_KEY_ID", "a")]
            )
        );
    }

    #[test]
    fn other_options_do_not_separate_domains() {
        assert_eq!(
            domain("/vsis3/bucket/one.tif", &[("GDAL_HTTP_MAX_RETRY", "3")]),
            domain(
                "/vsis3/bucket/two.tif",
                &[("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")]
            )
        );
    }
}
