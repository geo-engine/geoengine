//! The `object_store` clients of the stores, one per store and options.

use super::host::Host;
use super::location::{Location, StoreKey, StoreKind};
use crate::error::{InvalidLocationSnafu, InvalidStoreSnafu, Result};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService, ReqwestConnector,
};
use object_store::{ClientOptions, ObjectStore, RetryConfig};
use snafu::{ResultExt, ensure};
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

/// One store per store key, built on first use, with the host its answers reach; forgotten after
/// an idle time.
#[derive(Debug)]
pub(crate) struct StoreRegistry {
    stores: moka::sync::Cache<Arc<StoreKey>, StoreOfHost>,
}

/// A store and the host its answers reach.
type StoreOfHost = (Arc<dyn ObjectStore>, Arc<Host>);

impl StoreRegistry {
    /// Keeps a store until it was not asked for during `idle`.
    pub fn new(idle: Duration) -> Self {
        Self {
            stores: moka::sync::Cache::builder().time_to_idle(idle).build(),
        }
    }

    #[cfg(test)]
    pub fn known(&self) -> u64 {
        self.stores.run_pending_tasks();
        self.stores.entry_count()
    }

    /// The store of `location`, whose answers to rate limited requests reach `host`, the host of
    /// `location`.
    ///
    /// # Errors
    /// Fails if the store cannot be built from its options.
    pub fn store(
        &self,
        location: &Location,
        retries: Retries,
        host: &Arc<Host>,
    ) -> Result<Arc<dyn ObjectStore>> {
        // a host forgotten and made anew gets a store that tells it, not the old one
        if let Some((store, known)) = self.stores.get(&location.store)
            && Arc::ptr_eq(&known, host)
        {
            return Ok(store);
        }
        let store = build_store(location, retries, host)?;
        // of stores built at the same time, the last stays; each works
        self.stores
            .insert(location.store.clone(), (store.clone(), host.clone()));
        Ok(store)
    }
}

fn build_store(
    location: &Location,
    retries: Retries,
    host: &Arc<Host>,
) -> Result<Arc<dyn ObjectStore>> {
    let options = &location.store.options;
    let retry = RetryConfig {
        max_retries: retries.max,
        retry_timeout: retries.timeout,
        ..RetryConfig::default()
    };
    // A proxy of its own that no host goes through switches off reqwest's proxies from the
    // environment (`HTTP_PROXY`, ...): the reader reads no environment. `object_store` offers no
    // other way to turn them off.
    let client = ClientOptions::new()
        .with_allow_http(options.allow_http)
        .with_proxy_url("http://127.0.0.1:1")
        .with_proxy_excludes("*,0.0.0.0/0,::/0");
    let built: Result<Arc<dyn ObjectStore>, object_store::Error> = match &location.store.kind {
        StoreKind::Local => Ok(Arc::new(object_store::local::LocalFileSystem::new())),
        // a plain `http://` URL says itself that it is to be read over HTTP
        StoreKind::Http { base } => object_store::http::HttpBuilder::new()
            .with_url(base.as_str())
            .with_client_options(
                client.with_allow_http(options.allow_http || base.starts_with("http://")),
            )
            .with_http_connector(Told(host.clone()))
            .with_retry(retry)
            .build()
            .map(|store| Arc::new(store) as _),
        StoreKind::S3 { bucket } => {
            // only the options of the location: nothing of the server's `AWS_*` environment or
            // of the machine's role, which the builder would take without keys
            let has_keys = options.access_key_id.is_some() && options.secret_access_key.is_some();
            ensure!(
                options.skip_signature || has_keys,
                InvalidLocationSnafu {
                    location: location.to_string(),
                    reason: "S3 without keys and without unsigned requests".to_string(),
                }
            );
            let mut builder = object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(bucket.as_str())
                .with_allow_http(options.allow_http)
                .with_virtual_hosted_style_request(options.virtual_hosted_style)
                .with_skip_signature(options.skip_signature)
                .with_client_options(client)
                .with_http_connector(Told(host.clone()))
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

/// The HTTP client of `object_store`, which tells a [`Host`] what its rate limited answers say:
/// `object_store` keeps the headers to itself. While the host takes no requests, none is sent; the
/// store's own retries of a rate limit then cost no requests either.
#[derive(Debug)]
struct Told(Arc<Host>);

impl HttpConnector for Told {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(ToldClient {
            client: ReqwestConnector::default().connect(options)?,
            host: self.0.clone(),
        }))
    }
}

#[derive(Debug)]
struct ToldClient {
    client: HttpClient,
    host: Arc<Host>,
}

#[async_trait::async_trait]
impl HttpService for ToldClient {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if self.host.takes_no_requests() {
            // the answer the host would give, without asking it
            let mut answer = HttpResponse::new(bytes::Bytes::new().into());
            *answer.status_mut() = http::StatusCode::TOO_MANY_REQUESTS;
            return Ok(answer);
        }
        let answer = self.client.execute(request).await?;
        let status = answer.status().as_u16();
        if (status == 429 || status == 503)
            && let Some(wait) = stated_wait(answer.headers())
        {
            self.host.told_to_wait(wait);
        }
        Ok(answer)
    }
}

/// The time after which a rate limited host takes requests again, as its answer states it in
/// seconds: `Retry-After` (RFC 9110), or the reset of its quota (`RateLimit-Reset`, and
/// `x-ratelimit-reset` as CODE-DE sends it).
// shortcut: Retry-After as an HTTP date is not read, the host is then paced; read it when a host
// sends dates
fn stated_wait(headers: &object_store::HeaderMap) -> Option<Duration> {
    ["retry-after", "ratelimit-reset", "x-ratelimit-reset"]
        .into_iter()
        .find_map(|name| headers.get(name)?.to_str().ok()?.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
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

    /// A store tells its host what rate limited answers say: one whose host was forgotten and
    /// made anew is built again for the new host.
    #[test]
    fn it_builds_a_store_again_for_a_new_host() {
        use tokio::sync::Semaphore;
        let location = Location::parse(
            "http://127.0.0.1:1/a.bin",
            crate::bytes::StoreOptions {
                allow_http: true,
                ..Default::default()
            },
        )
        .unwrap();
        let retries = Retries {
            max: 0,
            timeout: Duration::from_secs(1),
            rate_limit_timeout: Duration::from_secs(1),
            rate_limit_pause: Duration::from_millis(1),
        };
        let host = || Arc::new(Host::new(Arc::new(Semaphore::new(1)), retries));
        let (one, two) = (host(), host());
        let stores = StoreRegistry::new(Duration::from_secs(60));
        let first = stores.store(&location, retries, &one).unwrap();
        assert!(Arc::ptr_eq(
            &first,
            &stores.store(&location, retries, &one).unwrap()
        ));
        let again = stores.store(&location, retries, &two).unwrap();
        assert!(!Arc::ptr_eq(&first, &again), "a store of the new host");
        assert!(Arc::ptr_eq(
            &again,
            &stores.store(&location, retries, &two).unwrap()
        ));
    }

    #[test]
    fn it_reads_the_wait_a_rate_limited_answer_states() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut headers = object_store::HeaderMap::new();
            for &(name, value) in pairs {
                headers.insert(name, object_store::HeaderValue::from_static(value));
            }
            headers
        };
        let wait = |pairs| stated_wait(&headers(pairs));
        // as CODE-DE answers
        assert_eq!(
            wait(&[
                ("x-ratelimit-limit", "5000, 5000;w=60"),
                ("x-ratelimit-remaining", "0"),
                ("x-ratelimit-reset", "4"),
            ]),
            Some(Duration::from_secs(4))
        );
        assert_eq!(
            wait(&[("retry-after", "2"), ("x-ratelimit-reset", "9")]),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            wait(&[("retry-after", "Wed, 21 Oct 2026 07:28:00 GMT")]),
            None
        );
        assert_eq!(wait(&[]), None);
    }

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
