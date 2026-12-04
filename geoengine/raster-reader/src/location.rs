use crate::error::{
    InvalidLocationSnafu, InvalidPathSnafu, InvalidStoreSnafu, InvalidUrlSnafu, Result,
};
use dashmap::DashMap;
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use snafu::ResultExt;
use std::sync::Arc;
use std::time::Duration;

/// How to reach the stores of a dataset. Part of every cache key, so datasets with different
/// credentials never share bytes.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct StoreOptions {
    /// S3: an endpoint other than AWS, e.g. `https://eodata.dataspace.copernicus.eu`
    pub endpoint: Option<String>,
    /// the region requests are signed for
    pub region: Option<String>,
    /// the credentials; without them the store looks for the server's
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
    /// S3: requests without a signature, for public buckets
    pub skip_signature: bool,
    /// S3: `bucket.endpoint/key` instead of `endpoint/bucket/key`
    pub virtual_hosted_style: bool,
    /// allow `http://` endpoints
    pub allow_http: bool,
}

impl std::fmt::Debug for StoreOptions {
    /// Without the secrets.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreOptions")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id.as_ref().map(|_| "***"))
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "***"),
            )
            .field("session_token", &self.session_token.as_ref().map(|_| "***"))
            .field("skip_signature", &self.skip_signature)
            .field("virtual_hosted_style", &self.virtual_hosted_style)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

/// Which store a file is in.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum StoreKind {
    /// a web server, by `scheme://host[:port]`
    Http {
        base: String,
    },
    S3 {
        bucket: String,
    },
    Local,
}

/// A store and the options to reach it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct StoreKey {
    pub kind: StoreKind,
    pub options: StoreOptions,
}

/// A file in a store.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Location {
    pub(crate) store: Arc<StoreKey>,
    pub(crate) path: Path,
}

impl Location {
    /// The extension of the file's name, e.g. `tif`.
    pub fn extension(&self) -> Option<&str> {
        self.path.extension()
    }

    /// A location from `s3://bucket/key`, `http(s)://host/path`, `file:///path` or an absolute
    /// local path.
    ///
    /// # Errors
    /// Fails for other schemes and for URLs without a host or bucket.
    pub fn parse(location: &str, options: StoreOptions) -> Result<Self> {
        let invalid = |reason: &str| {
            InvalidLocationSnafu {
                location: location.to_string(),
                reason: reason.to_string(),
            }
            .build()
        };
        let path_context = InvalidPathSnafu { location };
        if location.starts_with('/') {
            let path = Path::from_absolute_path(location)
                .map_err(Arc::new)
                .context(path_context)?;
            return Ok(Self::new(StoreKind::Local, options, path));
        }
        let url = url::Url::parse(location).context(InvalidUrlSnafu { location })?;
        if url.query().is_some() || url.fragment().is_some() {
            // e.g. a signed URL: requests would need the query, which a location does not keep
            return Err(invalid("a query string or fragment"));
        }
        let host = url.host_str().unwrap_or_default();
        let path = Path::from_url_path(url.path())
            .map_err(Arc::new)
            .context(path_context)?;
        let kind = match url.scheme() {
            "file" => {
                let file = url
                    .to_file_path()
                    .map_err(|()| invalid("not a local path"))?;
                let path = Path::from_absolute_path(file)
                    .map_err(Arc::new)
                    .context(path_context)?;
                return Ok(Self::new(StoreKind::Local, options, path));
            }
            "s3" if !host.is_empty() => StoreKind::S3 {
                bucket: host.to_string(),
            },
            "http" | "https" if !host.is_empty() => StoreKind::Http {
                base: url[..url::Position::BeforePath].to_string(),
            },
            "s3" | "http" | "https" => return Err(invalid("no host or bucket")),
            _ => return Err(invalid("unsupported scheme")),
        };
        Ok(Self::new(kind, options, path))
    }

    fn new(kind: StoreKind, options: StoreOptions, path: Path) -> Self {
        Self {
            store: Arc::new(StoreKey { kind, options }),
            path,
        }
    }

    pub(crate) fn is_local(&self) -> bool {
        self.store.kind == StoreKind::Local
    }

    /// The host requests to this file go to, as `scheme://host[:port]`; `s3://bucket` for S3
    /// without an endpoint; empty for a local file.
    pub fn host(&self) -> String {
        match &self.store.kind {
            StoreKind::Http { base } => base.clone(),
            StoreKind::S3 { bucket } => self
                .store
                .options
                .endpoint
                .clone()
                .unwrap_or_else(|| format!("s3://{bucket}")),
            StoreKind::Local => String::new(),
        }
    }
}

impl std::fmt::Display for Location {
    /// Without options, so it can be logged.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.store.kind {
            StoreKind::Http { base } => write!(f, "{base}/{}", self.path),
            StoreKind::S3 { bucket } => write!(f, "s3://{bucket}/{}", self.path),
            StoreKind::Local => write!(f, "/{}", self.path),
        }
    }
}

/// Retries of failed requests, done by the stores themselves.
#[derive(Clone, Copy, Debug)]
pub struct Retries {
    /// how often a failed request is sent again
    pub max_retries: usize,
    /// the time after which a request is not retried any more
    pub timeout: Duration,
}

/// One store per store key, built on first use.
#[derive(Debug, Default)]
pub(crate) struct StoreRegistry {
    stores: DashMap<Arc<StoreKey>, Arc<dyn ObjectStore>>,
}

impl StoreRegistry {
    /// The store of `location`.
    ///
    /// # Errors
    /// Fails if the store cannot be built from its options.
    pub fn store(&self, location: &Location, retries: Retries) -> Result<Arc<dyn ObjectStore>> {
        if let Some(store) = self.stores.get(&location.store) {
            return Ok(store.clone());
        }
        let store = build_store(location, retries)?;
        // another caller may have built it meanwhile: keep the first
        Ok(self
            .stores
            .entry(location.store.clone())
            .or_insert(store)
            .clone())
    }
}

fn build_store(location: &Location, retries: Retries) -> Result<Arc<dyn ObjectStore>> {
    let options = &location.store.options;
    let retry = RetryConfig {
        max_retries: retries.max_retries,
        retry_timeout: retries.timeout,
        ..RetryConfig::default()
    };
    let client = ClientOptions::new().with_allow_http(options.allow_http);
    let built: Result<Arc<dyn ObjectStore>, object_store::Error> = match &location.store.kind {
        StoreKind::Local => Ok(Arc::new(object_store::local::LocalFileSystem::new())),
        // a plain `http://` URL says itself that it is to be read over HTTP
        StoreKind::Http { base } => object_store::http::HttpBuilder::new()
            .with_url(base.as_str())
            .with_client_options(
                client.with_allow_http(options.allow_http || base.starts_with("http://")),
            )
            .with_retry(retry)
            .build()
            .map(|store| Arc::new(store) as _),
        StoreKind::S3 { bucket } => {
            // the server's `AWS_*` environment first, as GDAL reads it, then the dataset's options
            let mut builder = object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(bucket.as_str())
                .with_allow_http(options.allow_http)
                .with_virtual_hosted_style_request(options.virtual_hosted_style)
                .with_skip_signature(options.skip_signature)
                .with_client_options(client)
                .with_retry(retry);
            if let Some(region) = &options.region {
                builder = builder.with_region(region.as_str());
            }
            if let Some(endpoint) = &options.endpoint {
                let endpoint = s3_endpoint(endpoint, bucket, options.virtual_hosted_style)
                    .map_err(|reason| {
                        InvalidLocationSnafu {
                            location: location.to_string(),
                            reason,
                        }
                        .build()
                    })?;
                builder = builder.with_endpoint(endpoint);
            }
            if let Some(key) = &options.access_key_id {
                builder = builder.with_access_key_id(key.as_str());
            }
            if let Some(secret) = &options.secret_access_key {
                builder = builder.with_secret_access_key(secret.as_str());
            }
            if let Some(token) = &options.session_token {
                builder = builder.with_token(token.as_str());
            }
            builder.build().map(|store| Arc::new(store) as _)
        }
    };
    built.map_err(Arc::new).context(InvalidStoreSnafu {
        location: location.to_string(),
    })
}

/// The endpoint as the store wants it: with virtual hosting it must name the bucket's host,
/// `scheme://bucket.host`, as GDAL builds it from `AWS_S3_ENDPOINT`.
fn s3_endpoint(endpoint: &str, bucket: &str, virtual_hosted: bool) -> Result<String, String> {
    if !virtual_hosted {
        return Ok(endpoint.to_string());
    }
    let mut url = url::Url::parse(endpoint).map_err(|e| e.to_string())?;
    let host = url.host_str().ok_or("an endpoint without a host")?;
    let host = format!("{bucket}.{host}");
    url.set_host(Some(&host)).map_err(|e| e.to_string())?;
    Ok(url.as_str().trim_end_matches('/').to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_names_the_bucket_in_a_virtual_hosted_endpoint() {
        assert_eq!(
            s3_endpoint("https://s3.example:9000", "data", true).as_deref(),
            Ok("https://data.s3.example:9000")
        );
        assert_eq!(
            s3_endpoint("http://s3.example", "data", false).as_deref(),
            Ok("http://s3.example")
        );
        assert!(s3_endpoint("s3.example", "data", true).is_err());
    }

    #[test]
    fn it_refuses_urls_with_a_query_string() {
        for url in [
            "https://host.example/a.tif?sig=abc",
            "https://host.example/a.tif#x",
        ] {
            let error = Location::parse(url, StoreOptions::default()).unwrap_err();
            assert!(
                matches!(error, crate::Error::InvalidLocation { .. }),
                "{error}"
            );
        }
    }

    #[test]
    fn it_parses_locations() {
        let http =
            Location::parse("http://127.0.0.1:8080/dir/a.tif", StoreOptions::default()).unwrap();
        assert_eq!(
            http.store.kind,
            StoreKind::Http {
                base: "http://127.0.0.1:8080".into()
            }
        );
        assert_eq!(http.path.as_ref(), "dir/a.tif");
        assert_eq!(http.to_string(), "http://127.0.0.1:8080/dir/a.tif");

        let s3 = Location::parse("s3://bucket/scene/B04.jp2", StoreOptions::default()).unwrap();
        assert_eq!(
            s3.store.kind,
            StoreKind::S3 {
                bucket: "bucket".into()
            }
        );
        assert_eq!(s3.path.as_ref(), "scene/B04.jp2");

        let local = Location::parse("/tmp/a.tif", StoreOptions::default()).unwrap();
        assert!(local.is_local());
        assert_eq!(local.to_string(), "/tmp/a.tif");

        assert!(Location::parse("ftp://host/a.tif", StoreOptions::default()).is_err());
        assert!(Location::parse("s3:///a.tif", StoreOptions::default()).is_err());
    }

    #[test]
    fn it_keeps_secrets_out_of_debug_output() {
        let options = StoreOptions {
            access_key_id: Some("AKIDEXAMPLE".into()),
            secret_access_key: Some("wJalrXUtnFEMI".into()),
            ..StoreOptions::default()
        };
        let printed = format!("{options:?}");
        assert!(!printed.contains("AKIDEXAMPLE") && !printed.contains("wJalrXUtnFEMI"));
    }

    #[test]
    fn it_tells_datasets_with_other_credentials_apart() {
        let with = |secret: &str| {
            Location::parse(
                "s3://bucket/a.tif",
                StoreOptions {
                    secret_access_key: Some(secret.into()),
                    ..StoreOptions::default()
                },
            )
            .unwrap()
        };
        assert_ne!(with("one"), with("two"));
        assert_eq!(with("one"), with("one"));
    }
}
