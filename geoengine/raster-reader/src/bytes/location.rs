//! Where a file is: its store, the options to reach it, and its path.

use crate::error::{InvalidLocationSnafu, InvalidPathSnafu, InvalidUrlSnafu, Result};
use object_store::path::Path;
use snafu::ResultExt;
use std::sync::Arc;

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
    /// read without the files next to it, see [`Location::alone`]
    alone: bool,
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
        // errors are logged, so they name the location without what may be secret
        let shown = without_secrets(location);
        let invalid = |reason: &str| {
            InvalidLocationSnafu {
                location: shown.clone(),
                reason: reason.to_string(),
            }
            .build()
        };
        let path_context = || InvalidPathSnafu {
            location: shown.clone(),
        };
        if location.starts_with('/') {
            let path = Path::from_absolute_path(location)
                .map_err(Arc::new)
                .context(path_context())?;
            return Ok(Self::new(StoreKind::Local, options, path));
        }
        let url = url::Url::parse(location).context(InvalidUrlSnafu {
            location: shown.clone(),
        })?;
        if url.query().is_some() || url.fragment().is_some() {
            // e.g. a signed URL: requests would need the query, which a location does not keep
            return Err(invalid("a query string or fragment"));
        }
        if !url.username().is_empty() || url.password().is_some() {
            // a location is logged, and it keeps the URL up to the path
            return Err(invalid("a user name or password"));
        }
        let host = url.host_str().unwrap_or_default();
        let path = Path::from_url_path(url.path())
            .map_err(Arc::new)
            .context(path_context())?;
        let kind = match url.scheme() {
            "file" => {
                let file = url
                    .to_file_path()
                    .map_err(|()| invalid("not a local path"))?;
                let path = Path::from_absolute_path(file)
                    .map_err(Arc::new)
                    .context(path_context())?;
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
            alone: false,
        }
    }

    /// The file, read without the files next to it that are part of the raster (the overviews
    /// and masks of a local TIFF), as GDAL reads it with `GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR`.
    #[must_use]
    pub fn alone(mut self) -> Self {
        self.alone = true;
        self
    }

    /// Whether the files next to this one are read as part of its raster: those of a local file,
    /// unless it is read [alone](Self::alone).
    pub fn with_neighbours(&self) -> bool {
        self.is_local() && !self.alone
    }

    /// The file whose name is this one's with `suffix` after it, in the same store.
    pub(crate) fn with_suffix(&self, suffix: &str) -> Option<Self> {
        let path = Path::parse(format!("{}{suffix}", self.path)).ok()?;
        Some(Self {
            store: self.store.clone(),
            path,
            alone: self.alone,
        })
    }

    pub(crate) fn is_local(&self) -> bool {
        self.store.kind == StoreKind::Local
    }

    /// Who requests to this file are made as: the access key id of its options, empty without one
    /// or for unsigned requests. Never the secret; not to be logged either, it names an account.
    pub(crate) fn credential_id(&self) -> &str {
        let options = &self.store.options;
        if options.skip_signature {
            return "";
        }
        options.access_key_id.as_deref().unwrap_or_default()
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

/// `location` without a query string, fragment, user name or password.
fn without_secrets(location: &str) -> String {
    let location = &location[..location.find(['?', '#']).unwrap_or(location.len())];
    if let Some((scheme, rest)) = location.split_once("://")
        && let Some(at) = rest[..rest.find('/').unwrap_or(rest.len())].rfind('@')
    {
        return format!("{scheme}://{}", &rest[at + 1..]);
    }
    location.to_string()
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_refuses_urls_with_a_query_string_or_a_password_and_does_not_repeat_them() {
        for url in [
            "https://host.example/a.tif?sig=secret",
            "https://host.example/a.tif#x",
            "https://user:secret@host.example/a.tif",
            "https://secret@host.example/a.tif",
            "ftp://user:secret@host.example/a.tif?sig=secret",
        ] {
            let error = Location::parse(url, StoreOptions::default()).unwrap_err();
            assert!(
                matches!(error, crate::Error::InvalidLocation { .. }),
                "{error}"
            );
            assert!(!error.to_string().contains("secret"), "{error}");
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
