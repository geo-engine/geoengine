//! Which files the native reader reads, and which it leaves to GDAL: by the file's place and
//! format and by the GDAL config options it follows, the dataset's and else the workers', as GDAL
//! takes them. No environment is read, except the proxy variables by the HTTP client.

use super::*;
use crate::source::gdal_worker_process::{GdalDatasetParameters, GdalMetadataMapping};
use crate::source::level_reader::LevelReadError;
use geoengine_raster_reader::{Location, StoreOptions};

/// An open option of JPEG 2000 datasets that the reader accepts: it changes no block or level in
/// GDAL's `JP2OpenJPEG` driver, whose `preferPerBlockDeCompress` is true with `OpenJPEG`, so that it
/// decides how it decodes a block after reading the option.
pub const USE_TILE_AS_BLOCK: &str = "USE_TILE_AS_BLOCK=YES";

/// An open option the format does not accept may change what GDAL reads.
const OPEN_OPTIONS: &str = "open options";

/// The TIFF reader accepts no open option. Its header gives the items of `GDAL_METADATA` and
/// `AREA_OR_POINT`, not the TIFF tags and other domains GDAL reports.
pub(super) fn tiff_left_to_gdal(params: &GdalDatasetParameters) -> Option<&'static str> {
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

pub(super) fn jp2_left_to_gdal(params: &GdalDatasetParameters) -> Option<&'static str> {
    let mut open_options = params.gdal_open_options.iter().flatten();
    // the only open option it accepts, which changes nothing in GDAL's JP2OpenJPEG driver
    if !open_options.all(|option| option.eq_ignore_ascii_case(USE_TILE_AS_BLOCK)) {
        return Some(OPEN_OPTIONS);
    }
    // the header gives the georeference (from a GeoJP2 or GMLJP2 box) and an alpha band as
    // mask, but no metadata items to map
    params
        .properties_mapping
        .iter()
        .flatten()
        .next()
        .is_some()
        .then_some(MAPPED_METADATA)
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

    /// The location and format of the file of `params`, if this reader reads it. Else why it
    /// leaves the file to GDAL. The checks, in this order:
    ///
    /// 1. the file is remote, or local if the reader reads local files
    /// 2. its extension is one of a listed format
    /// 3. the reader knows every GDAL config option of the dataset
    /// 4. the options say how to reach an S3 bucket
    /// 5. GDAL would not look for files next to a remote file
    /// 6. the dataset asks for nothing the format's reader does not serve
    pub(super) fn target_or_reason(
        &self,
        params: &GdalDatasetParameters,
    ) -> Result<(Location, NativeFormat), &'static str> {
        // 1. Where the file lies
        let url = url_of(params)?;
        let remote =
            url.starts_with("s3://") || url.starts_with("http://") || url.starts_with("https://");
        // a plain absolute path; GDAL's other file systems (`/vsizip/`, ...) stay with GDAL
        let local = url.starts_with('/') && !url.starts_with("/vsi");
        if local && !self.local_files {
            return Err("a local file");
        }
        if !remote && !local {
            return Err("not a remote or local file");
        }

        // 2. Its format
        let format = format_of(&url)
            .filter(|format| self.formats.contains(format))
            .ok_or("not a listed format")?;

        // 3. The dataset's GDAL config options: one the reader does not know may change what or
        // how GDAL reads, e.g. extra HTTP headers
        for (key, value) in params.gdal_config_options.iter().flatten() {
            if !followed(key) && !harmless(key, value) {
                return Err("a GDAL config option it does not know");
            }
        }

        // 4. How to reach the store
        let store = self.store_options(params, &url)?;
        let mut location = Location::parse(&url, store)
            .map_err(|_| "a URL it does not read, e.g. one with a query")?;

        // 5. Sidecar files: GDAL reads files next to a raster as part of it, unless it takes
        // the directory as empty
        let ignore_sidecar_files = self
            .option(params, READDIR_ON_OPEN)
            .is_some_and(|value| value.eq_ignore_ascii_case("EMPTY_DIR"));
        if ignore_sidecar_files {
            location = location.without_sidecar_files();
        } else if remote {
            // looking for them costs requests per file, which this reader does not send
            return Err(
                "a remote file with files next to it that GDAL looks for; `GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR` reads it without them",
            );
        }

        // 6. What the format's reader does not serve: open options, mapped metadata
        let left_to_gdal = match format {
            NativeFormat::Tif => tiff_left_to_gdal(params),
            NativeFormat::Jp2 => jp2_left_to_gdal(params),
        };
        match left_to_gdal {
            Some(reason) => Err(reason),
            None => Ok((location, format)),
        }
    }

    /// The endpoint, region and credentials of the store of `url`, from the AWS options of the
    /// dataset and the workers, read as GDAL reads them. An error for an S3 bucket that the
    /// options do not say how to reach.
    fn store_options(
        &self,
        params: &GdalDatasetParameters,
        url: &str,
    ) -> Result<StoreOptions, &'static str> {
        let option = |name| self.option(params, name);
        let flag = |name, default| option(name).map_or(default, cpl_test_bool);
        let https = flag("AWS_HTTPS", true);
        // as in GDAL 3.9 or later, a scheme in the endpoint decides, and else `AWS_HTTPS`
        let endpoint = option("AWS_S3_ENDPOINT").map(|host| {
            if host.contains("://") {
                host.to_string()
            } else if https {
                format!("https://{host}")
            } else {
                format!("http://{host}")
            }
        });
        let bucket =
            (url.strip_prefix("s3://")).map(|rest| rest.split('/').next().unwrap_or_default());
        let store = StoreOptions {
            allow_http: endpoint
                .as_ref()
                .map_or(!https, |e| e.starts_with("http://")),
            endpoint,
            // as in GDAL, `AWS_DEFAULT_REGION` before `AWS_REGION`
            region: (option("AWS_DEFAULT_REGION").filter(|region| !region.is_empty()))
                .or(option("AWS_REGION"))
                .map(str::to_string),
            access_key_id: option("AWS_ACCESS_KEY_ID").map(str::to_string),
            secret_access_key: option("AWS_SECRET_ACCESS_KEY").map(str::to_string),
            session_token: option("AWS_SESSION_TOKEN").map(str::to_string),
            skip_signature: flag("AWS_NO_SIGN_REQUEST", false),
            // as a host name, a bucket with dots fails the TLS check, so GDAL asks by path then
            virtual_hosted_style: flag(
                "AWS_VIRTUAL_HOSTING",
                !bucket.is_some_and(|bucket| bucket.contains('.')),
            ),
        };
        if bucket.is_some() {
            // GDAL would look for credentials in its environment, in files or at the machine's
            // metadata service. This reader uses only what the options say.
            let keys = store.access_key_id.is_some() && store.secret_access_key.is_some();
            if !store.skip_signature && !keys {
                return Err("S3 credentials that the options do not state");
            }
            // GDAL follows AWS to a bucket's region, this reader does not
            if store.endpoint.is_none() && store.region.is_none() {
                return Err("an S3 bucket without a region or endpoint in the options");
            }
        }
        Ok(store)
    }
}

/// The path of the file of `params` as a URL or a plain path, without GDAL's `/vsis3/` and
/// `/vsicurl/` prefixes.
fn url_of(params: &GdalDatasetParameters) -> Result<String, &'static str> {
    let path = params
        .file_path
        .to_str()
        .ok_or("a path that is not UTF-8")?;
    Ok(if let Some(rest) = path.strip_prefix("/vsis3/") {
        // a key is taken as it is, and the URL's path is percent-decoded
        format!("s3://{}", rest.replace('%', "%25"))
    } else if let Some(rest) = path.strip_prefix("/vsicurl/") {
        rest.to_string()
    } else {
        path.to_string()
    })
}

/// The format that the extension of the file name in `url` stands for.
fn format_of(url: &str) -> Option<NativeFormat> {
    let path = url.split(['?', '#']).next()?;
    let name = path.rsplit('/').next()?;
    let (_, extension) = name.rsplit_once('.')?;
    NativeFormat::of_extension(extension)
}

/// The GDAL config option by which GDAL reads a TIFF with a negative Y pixel scale as south-up.
pub(super) const HONOUR_NEGATIVE_SCALE_Y: &str = "GTIFF_HONOUR_NEGATIVE_SCALEY";
/// The GDAL config option that says whether GDAL looks for files next to the one it opens.
pub(super) const READDIR_ON_OPEN: &str = "GDAL_DISABLE_READDIR_ON_OPEN";

/// Whether the reader follows the GDAL config option `key`: the dataset's value, or else the
/// workers'.
pub(super) fn followed(key: &str) -> bool {
    [
        HONOUR_NEGATIVE_SCALE_Y,
        READDIR_ON_OPEN,
        "AWS_S3_ENDPOINT",
        "AWS_HTTPS",
        "AWS_VIRTUAL_HOSTING",
        "AWS_NO_SIGN_REQUEST",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ]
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
        || key.starts_with("VSI_CACHE")
        || matches!(
            key,
            "GDAL_DATA"
                | "GDAL_INGESTED_BYTES_AT_OPEN"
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

/// GDAL reads the files next to a local file that it finds as part of it (gdalopeninfo.cpp). This
/// reader reads the overviews and masks of a TIFF (`.ovr`, `.msk`, `.msk.ovr`) and no others: a
/// local file with another one next to it is the workers'.
pub(super) async fn without_sidecars(
    params: &GdalDatasetParameters,
    target: &Target,
) -> Result<(), LevelReadError> {
    // shortcut: the names GDAL's GeoTIFF and JPEG 2000 drivers and its metadata files have; list
    // the directory as GDAL does if files with other names turn up
    const AFTER_NAME: [&str; 4] = ["aux.xml", "wld", "OVR", "MSK"];
    const READ_WITH_A_TIFF: [&str; 3] = ["ovr", "msk", "msk.ovr"];
    const FOR_EXTENSION: [&str; 10] = [
        "aux", "rrd", "tfw", "tifw", "wld", "j2w", "xml", "prj", "tab", "imd",
    ];
    if !target.location.reads_sidecar_files() {
        return Ok(());
    }
    // this reader reads them only with a TIFF
    let unread = if target.format == NativeFormat::Tif {
        &[][..]
    } else {
        &READ_WITH_A_TIFF[..]
    };
    let path = params.file_path.clone();
    let found = crate::util::spawn_blocking(move || {
        let after_name = AFTER_NAME.iter().chain(unread).map(|suffix| {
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
        return Err(LevelReadError::declined(
            params,
            "files next to it that GDAL reads with it",
        ));
    }
    Ok(())
}
