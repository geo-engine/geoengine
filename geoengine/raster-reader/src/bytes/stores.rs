//! The `object_store` clients of the stores, one per store and options.

use super::location::{Location, StoreKey, StoreKind};
use crate::error::{InvalidLocationSnafu, InvalidStoreSnafu, Result};
use dashmap::DashMap;
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use snafu::ResultExt;
use std::sync::Arc;
use std::time::Duration;

/// Retries of failed requests, done by the stores themselves.
#[derive(Clone, Copy, Debug)]
pub struct Retries {
    /// how often a failed request is sent again
    pub max: usize,
    /// the time after which a request is not retried any more
    pub timeout: Duration,
    /// How long a request that the host rate limits (HTTP 429 or 503) is sent again, from its
    /// first attempt on. Rate limits do not count against `max`.
    pub rate_limit_timeout: Duration,
    /// The time between two requests to a host once it rate limits; each further rate limit
    /// doubles it, each answered request shortens it.
    pub rate_limit_pause: Duration,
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
        max_retries: retries.max,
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
            // only the options of the location: nothing of the server's `AWS_*` environment
            let mut builder = object_store::aws::AmazonS3Builder::new()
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
}
