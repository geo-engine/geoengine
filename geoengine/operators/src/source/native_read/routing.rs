//! Which files the native reader reads, and which it leaves to GDAL: by the file's place and
//! format and by the GDAL config options it follows, the dataset's and else the workers', as GDAL
//! takes them. No environment is read, except the proxy variables by the HTTP client.

use super::*;
use crate::source::gdal_worker_process::{GdalDatasetParameters, GdalMetadataMapping};
use crate::source::level_source::LevelReadError;
use geoengine_raster_reader::{Location, StoreOptions};

/// The open option with which GDAL takes a JPEG 2000 tile as a block, as this reader does.
pub const USE_TILE_AS_BLOCK: &str = "USE_TILE_AS_BLOCK=YES";

impl NativeFormat {
    /// Why the reader leaves the file of `params` at `location` to GDAL although it could reach
    /// it: by the rules of its format.
    pub(super) fn left_to_gdal(
        self,
        reader: &NativeRasterReader,
        params: &GdalDatasetParameters,
        location: &Location,
    ) -> Option<&'static str> {
        match self {
            Self::Tif => cog_left_to_gdal(params),
            Self::Jp2 => jp2_left_to_gdal(reader, params, location),
        }
    }
}

/// An open option the format does not accept may change what GDAL reads.
const OPEN_OPTIONS: &str = "open options";

/// A COG accepts no open option. Its header gives the items of `GDAL_METADATA` and
/// `AREA_OR_POINT`, not the TIFF tags and other domains GDAL reports.
pub(super) fn cog_left_to_gdal(params: &GdalDatasetParameters) -> Option<&'static str> {
    if params.gdal_open_options.iter().flatten().next().is_some() {
        return Some(OPEN_OPTIONS);
    }
    let serves = |mapping: &GdalMetadataMapping| {
        let key = &mapping.source_key;
        key.domain.as_deref().is_none_or(str::is_empty)
            && !key.key.to_ascii_uppercase().starts_with("TIFFTAG_")
    };
    let mut mappings = params.properties_mapping.iter().flatten();
    (!mappings.all(serves)).then_some(MAPPED_METADATA)
}

pub(super) fn jp2_left_to_gdal(
    reader: &NativeRasterReader,
    params: &GdalDatasetParameters,
    location: &Location,
) -> Option<&'static str> {
    let open_options = || params.gdal_open_options.iter().flatten();
    // the only open option it accepts: with it, GDAL reports the blocks and levels this reader reads
    if !open_options().all(|option| option.eq_ignore_ascii_case(USE_TILE_AS_BLOCK)) {
        return Some(OPEN_OPTIONS);
    }
    // without it, GDAL may list other blocks and levels than this reader's, and both share the
    // cache of headers
    if open_options().next().is_none() {
        return Some("JPEG 2000 without the open option USE_TILE_AS_BLOCK=YES");
    }
    // the header gives the georeference (from a GMLJP2 box) and an alpha band as mask, but no
    // metadata items to map
    if params.properties_mapping.iter().flatten().next().is_some() {
        return Some(MAPPED_METADATA);
    }
    (!reader.trusts(location)).then_some("a JPEG 2000 file of a host that is not trusted")
}

pub(super) const MAPPED_METADATA: &str = "mapped metadata it does not read";

impl NativeRasterReader {
    /// The value of the GDAL config option `name` for the file of `params`: the dataset's last
    /// one, or else the workers'.
    pub(super) fn option<'a>(
        &'a self,
        params: &'a GdalDatasetParameters,
        name: &str,
    ) -> Option<&'a str> {
        let of_dataset = params.gdal_config_options.iter().flatten().rev();
        of_dataset
            .chain(&self.worker_options)
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The location and format of the file of `params`, if this reader reads it: a remote file
    /// (or a local one, if it reads those) with a listed extension, the open options its format
    /// accepts, and config options it understands. Else why it leaves the file to GDAL.
    pub(super) fn target_or_reason(
        &self,
        params: &GdalDatasetParameters,
    ) -> Result<(Location, NativeFormat), LeftToGdal> {
        let other_file = |reason| LeftToGdal {
            reason,
            candidate: false,
        };
        let path = params
            .file_path
            .to_str()
            .ok_or(other_file("a path that is not UTF-8"))?;
        let url = if let Some(rest) = path.strip_prefix("/vsis3/") {
            // a key is taken as it is, and the URL's path is percent-decoded
            format!("s3://{}", rest.replace('%', "%25"))
        } else if let Some(rest) = path.strip_prefix("/vsicurl/") {
            rest.to_string()
        } else {
            path.to_string()
        };
        let remote =
            url.starts_with("s3://") || url.starts_with("http://") || url.starts_with("https://");
        // a plain absolute path; GDAL's other file systems (`/vsizip/`, ...) stay with GDAL
        let local = url.starts_with('/') && !url.starts_with("/vsi");
        if local && !self.local_files {
            return Err(other_file("a local file"));
        }
        if !remote && !local {
            return Err(other_file("not a remote or local file"));
        }
        let format = url
            .split(['?', '#'])
            .next()
            .and_then(|path| path.rsplit('/').next())
            .and_then(|name| name.rsplit_once('.'))
            .and_then(|(_, extension)| NativeFormat::of_extension(extension));
        let Some(format) = format.filter(|format| self.formats.contains(format)) else {
            return Err(other_file("not a listed format"));
        };

        // from here on, a file this reader is meant for
        let left = |reason| LeftToGdal {
            reason,
            candidate: true,
        };
        let mut options = S3Options::default();
        for (key, value) in &self.worker_options {
            options.apply(key, value);
        }
        for (key, value) in params.gdal_config_options.iter().flatten() {
            if !followed(key) && !harmless(key, value) {
                // an option that may change what or how GDAL reads, e.g. extra HTTP headers
                return Err(left("a GDAL config option it does not know"));
            }
            options.apply(key, value);
        }
        // GDAL would look for credentials in its environment, in files or at the machine's
        // metadata service. This reader uses only what the options say.
        if let Some(rest) = url.strip_prefix("s3://") {
            if !options.states_credentials() {
                return Err(left("S3 credentials that the options do not state"));
            }
            // GDAL follows AWS to a bucket's region, this reader does not
            if options.endpoint.is_none() && options.region().is_none() {
                return Err(left(
                    "an S3 bucket without a region or endpoint in the options",
                ));
            }
            // as a host name, a bucket with dots fails the TLS check; GDAL then asks by path
            let bucket = rest.split('/').next().unwrap_or_default();
            if options.virtual_hosting && bucket.contains('.') {
                return Err(left("an S3 bucket with dots in its name"));
            }
        }
        let mut location = Location::parse(&url, options.store_options())
            .map_err(|_| left("a URL it does not read, e.g. one with a query"))?;
        // GDAL reads files next to a raster as part of it, unless it takes the directory as empty
        let alone = self
            .option(params, READDIR_ON_OPEN)
            .is_some_and(|value| value.eq_ignore_ascii_case("EMPTY_DIR"));
        // a local file is always read alone: the workers' GDAL may take its directory as empty or
        // not, so one with files next to it is the workers' (`without_sidecars`)
        if alone || local {
            location = location.alone();
        } else {
            // looking for them costs requests per file, which this reader does not send
            return Err(left(
                "a remote file with files next to it that GDAL looks for; `GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR` reads it alone",
            ));
        }
        if let Some(reason) = format.left_to_gdal(self, params, &location) {
            return Err(left(reason));
        }
        Ok((location, format))
    }

    /// Whether JPEG 2000 files of the location's host are decoded in the server: all with a
    /// decoder that needs no trust. Local files are trusted only if `local` is listed, not by
    /// `*`: user uploads are local files too.
    pub(super) fn trusts(&self, location: &Location) -> bool {
        let Some(trusted_hosts) = &self.jp2_trusted_hosts else {
            return true;
        };
        let host = location.host().to_ascii_lowercase();
        // a local file has no host
        if host.is_empty() {
            return trusted_hosts.iter().any(|trusted| trusted == "local");
        }
        // a bucket is no host: one of a trusted host's name is not trusted with it
        let host = match host.split_once("://") {
            Some(("s3", _)) | None => host.as_str(),
            Some((_, host)) => host,
        };
        trusted_hosts
            .iter()
            .any(|trusted| trusted == "*" || trusted == host)
    }
}

/// The S3 settings among GDAL config options.
#[derive(Clone, Debug)]
pub(super) struct S3Options {
    pub(super) endpoint: Option<String>,
    pub(super) https: bool,
    pub(super) virtual_hosting: bool,
    pub(super) no_sign_request: bool,
    pub(super) region: Option<String>,
    pub(super) default_region: Option<String>,
    pub(super) access_key_id: Option<String>,
    pub(super) secret_access_key: Option<String>,
    pub(super) session_token: Option<String>,
}

impl Default for S3Options {
    /// GDAL's defaults.
    fn default() -> Self {
        Self {
            endpoint: None,
            https: true,
            virtual_hosting: true,
            no_sign_request: false,
            region: None,
            default_region: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
        }
    }
}

impl S3Options {
    /// Takes `key` if it is an S3 setting. Returns whether it was one. Names are compared
    /// ignoring case, as GDAL does.
    pub(super) fn apply(&mut self, key: &str, value: &str) -> bool {
        match key.to_ascii_uppercase().as_str() {
            "AWS_S3_ENDPOINT" => self.endpoint = Some(value.to_string()),
            "AWS_HTTPS" => self.https = cpl_test_bool(value),
            "AWS_VIRTUAL_HOSTING" => self.virtual_hosting = cpl_test_bool(value),
            "AWS_NO_SIGN_REQUEST" => self.no_sign_request = cpl_test_bool(value),
            "AWS_REGION" => self.region = Some(value.to_string()),
            "AWS_DEFAULT_REGION" => self.default_region = Some(value.to_string()),
            "AWS_ACCESS_KEY_ID" => self.access_key_id = Some(value.to_string()),
            "AWS_SECRET_ACCESS_KEY" => self.secret_access_key = Some(value.to_string()),
            "AWS_SESSION_TOKEN" => self.session_token = Some(value.to_string()),
            _ => return false,
        }
        true
    }

    /// Whether the options say how requests are signed: with keys, or not at all.
    pub(super) fn states_credentials(&self) -> bool {
        self.no_sign_request || (self.access_key_id.is_some() && self.secret_access_key.is_some())
    }

    /// The region requests are signed for: as in GDAL, `AWS_DEFAULT_REGION` before `AWS_REGION`.
    pub(super) fn region(&self) -> Option<&String> {
        let stated = |region: &&String| !region.is_empty();
        self.default_region
            .as_ref()
            .filter(stated)
            .or(self.region.as_ref())
    }

    pub(super) fn store_options(&self) -> StoreOptions {
        // as in GDAL, a scheme in the endpoint decides, and else `AWS_HTTPS`
        let endpoint = self.endpoint.as_ref().map(|host| {
            if host.contains("://") {
                host.clone()
            } else if self.https {
                format!("https://{host}")
            } else {
                format!("http://{host}")
            }
        });
        let http = match &endpoint {
            Some(endpoint) => endpoint.starts_with("http://"),
            None => !self.https,
        };
        StoreOptions {
            endpoint,
            region: self.region().cloned(),
            access_key_id: self.access_key_id.clone(),
            secret_access_key: self.secret_access_key.clone(),
            session_token: self.session_token.clone(),
            skip_signature: self.no_sign_request,
            virtual_hosted_style: self.virtual_hosting,
            allow_http: http,
        }
    }
}

/// The GDAL config option by which GDAL reads a TIFF with a negative Y pixel scale as south-up.
pub(super) const HONOUR_NEGATIVE_SCALE_Y: &str = "GTIFF_HONOUR_NEGATIVE_SCALEY";
/// The GDAL config option that says whether GDAL looks for files next to the one it opens.
pub(super) const READDIR_ON_OPEN: &str = "GDAL_DISABLE_READDIR_ON_OPEN";

/// Whether the reader follows the GDAL config option `key`: the dataset's value, or else the
/// workers'.
pub(super) fn followed(key: &str) -> bool {
    S3Options::default().apply(key, "")
        || [HONOUR_NEGATIVE_SCALE_Y, READDIR_ON_OPEN]
            .iter()
            .any(|name| key.eq_ignore_ascii_case(name))
}

/// GDAL's `CPLTestBool`: everything but these is true.
pub(super) fn cpl_test_bool(value: &str) -> bool {
    !["NO", "FALSE", "OFF", "0"]
        .iter()
        .any(|no| value.eq_ignore_ascii_case(no))
}

/// GDAL config options and environment variables that tune GDAL's I/O or the process but do not
/// change the bytes or pixels GDAL reads, so the native reader may ignore them.
pub(super) fn harmless(key: &str, value: &str) -> bool {
    let key = key.to_ascii_uppercase();
    let key = key.as_str();
    // the native reader never reads `.netrc`, so only turning it off is the same
    (key == "GDAL_HTTP_NETRC" && value.eq_ignore_ascii_case("NO"))
        || key.starts_with("CPL_VSIL_CURL_")
        || key.starts_with("OPJ_")
        // environment variables of the workers that are no GDAL config options
        || matches!(
            key,
            "LD_LIBRARY_PATH"
                | "OPENBLAS_NUM_THREADS"
                | "OMP_NUM_THREADS"
                | "RUST_LOG"
                | "TMPDIR"
                | "GDAL_DATA"
                | "PROJ_DATA"
                | "PROJ_LIB"
        )
        || key.starts_with("VSI_CACHE")
        || matches!(
            key,
            "GDAL_INGESTED_BYTES_AT_OPEN"
                | "GDAL_NUM_THREADS"
                | "GDAL_CACHEMAX"
                | "GDAL_PAM_ENABLED"
                | "GDAL_HTTP_MAX_CONNECTIONS"
                | "GDAL_HTTP_MAX_RETRY"
                | "GDAL_HTTP_RETRY_DELAY"
                | "GDAL_HTTP_TIMEOUT"
                | "GDAL_HTTP_CONNECTTIMEOUT"
                | "GDAL_HTTP_LOW_SPEED_LIMIT"
                | "GDAL_HTTP_LOW_SPEED_TIME"
                | "GDAL_HTTP_MULTIPLEX"
                | "GDAL_HTTP_VERSION"
                | "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES"
                | "CPL_VSIL_NETWORK_STATS_ENABLED"
                | "GDAL_HTTP_RETRY_CODES"
                | "CPL_DEBUG"
        )
}

/// The header as the workers report it.
/// GDAL may read files next to a local file as part of it (overviews, masks, nodata values, the
/// georeference), depending on whether the workers take its directory as empty. The reader reads
/// a local file alone, so one with such a file next to it is the workers'.
pub(super) async fn without_sidecars(
    params: &GdalDatasetParameters,
    location: &Location,
) -> Result<(), LevelReadError> {
    // shortcut: the names GDAL's GeoTIFF and JPEG 2000 drivers and its metadata files have, in
    // lower case; list the directory as GDAL does if files with other names turn up
    const AFTER_NAME: [&str; 7] = ["aux.xml", "wld", "ovr", "OVR", "msk", "MSK", "msk.ovr"];
    const FOR_EXTENSION: [&str; 10] = [
        "aux", "rrd", "tfw", "tifw", "wld", "j2w", "xml", "prj", "tab", "imd",
    ];
    // a local file has no host
    if !location.host().is_empty() {
        return Ok(());
    }
    let path = params.file_path.clone();
    let found = crate::util::spawn_blocking(move || {
        let after_name = AFTER_NAME.iter().map(|suffix| {
            let mut name = path.clone().into_os_string();
            name.push(".");
            name.push(suffix);
            std::path::PathBuf::from(name)
        });
        let for_extension = FOR_EXTENSION.iter().map(|e| path.with_extension(e));
        after_name
            .chain(for_extension)
            .any(|sidecar| sidecar.exists())
    })
    .await
    // a check that did not run found nothing out: the workers read the file
    .unwrap_or(true);
    if found {
        return Err(LevelReadError::not_read(
            file_name(params),
            "files next to it that GDAL reads with it",
        ));
    }
    Ok(())
}

/// Why the native reader leaves a file to GDAL.
pub(super) struct LeftToGdal {
    pub(super) reason: &'static str,
    /// whether it is a file of a listed format that it reaches, i.e. one the reader is meant for
    pub(super) candidate: bool,
}
