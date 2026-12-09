use crate::{
    config::{DelegationSettings, Oidc, get_config_element},
    contexts::SessionId,
    error::{Error, Result},
};
use async_trait::async_trait;
use oauth2::AccessToken;
use serde::Deserialize;
use std::{collections::HashSet, sync::Arc};
use tracing::{debug, warn};
use url::Url;

use super::StacDataProviderDefinition;

/// Deployment policy resolved for one provider and the configured OIDC issuer.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq)]
pub(crate) struct DelegationPolicy {
    pub issuer: Url,
    pub stac_origin: Url,
    pub ted_credentials_url: Url,
    pub s3_endpoint: Url,
    pub s3_buckets: Vec<String>,
    pub duration_seconds: u32,
    #[serde(default = "crate::config::default_grant_renewal_margin_seconds")]
    pub renewal_margin_seconds: u32,
    #[serde(default)]
    pub roles: Vec<String>,
}

impl DelegationPolicy {
    pub fn from_provider(definition: &StacDataProviderDefinition) -> Result<Option<Self>> {
        let settings = get_config_element::<DelegationSettings>()?;
        if !settings.enabled() {
            return Ok(None);
        }
        Self::resolve(&settings, definition, get_config_element::<Oidc>()?.issuer)
    }

    fn resolve(
        settings: &DelegationSettings,
        definition: &StacDataProviderDefinition,
        issuer: Url,
    ) -> Result<Option<Self>> {
        let ted = &settings.ted;
        let ted_credentials_url = ted.credentials_url.as_ref().ok_or_else(invalid_config)?;
        let mut pairs = HashSet::new();
        if !is_trusted_https(&issuer)
            || !is_trusted_https(ted_credentials_url)
            || ted_credentials_url.path() != "/api/v1/credentials"
            || ted.requested_grant_duration_seconds == 0
            || ted.grant_renewal_margin_seconds >= ted.requested_grant_duration_seconds
            || ted.roles.iter().any(|role| role.trim().is_empty())
            || settings.stac.destinations.iter().any(|destination| {
                !is_https_origin(&destination.stac_origin)
                    || !is_https_origin(&destination.s3_endpoint)
                    || !pairs.insert((&destination.stac_origin, &destination.s3_endpoint))
                    || destination.s3_buckets.is_empty()
                    || destination.s3_buckets.iter().any(|bucket| {
                        bucket.is_empty()
                            || !bucket.bytes().all(|c| {
                                c.is_ascii_lowercase()
                                    || c.is_ascii_digit()
                                    || matches!(c, b'.' | b'-')
                            })
                            || matches!(bucket.as_str(), "." | "..")
                    })
            })
        {
            return Err(invalid_config());
        }

        let (Ok(catalog), Some(config)) = (Url::parse(&definition.api_url), &definition.s3_config)
        else {
            return Ok(None);
        };
        let Some(endpoint) = parse_s3_endpoint(&config.endpoint) else {
            return Ok(None);
        };
        let Some(destination) = settings.stac.destinations.iter().find(|destination| {
            catalog.origin() == destination.stac_origin.origin()
                && endpoint == destination.s3_endpoint
        }) else {
            return Ok(None);
        };

        if !is_trusted_https(&catalog)
            || definition.collection_name.is_empty()
            || matches!(definition.collection_name.as_str(), "." | "..")
            || definition
                .collection_name
                .contains(['/', '\\', '?', '#', '%'])
            || definition.collection_name.chars().any(char::is_control)
            || [&config.access_key, &config.secret_key]
                .into_iter()
                .any(|key| {
                    key.as_ref().is_none_or(|key| {
                        key.trim().is_empty() || key.chars().any(char::is_control)
                    })
                })
        {
            return Err(invalid_config());
        }

        Ok(Some(Self {
            issuer,
            stac_origin: destination.stac_origin.clone(),
            ted_credentials_url: ted_credentials_url.clone(),
            s3_endpoint: destination.s3_endpoint.clone(),
            s3_buckets: destination.s3_buckets.clone(),
            duration_seconds: ted.requested_grant_duration_seconds,
            renewal_margin_seconds: ted.grant_renewal_margin_seconds,
            roles: ted.roles.clone(),
        }))
    }

    pub fn permits_stac_url(&self, url: &Url) -> bool {
        url.username().is_empty()
            && url.password().is_none()
            && url.origin() == self.stac_origin.origin()
    }

    pub fn permits_s3_href(&self, href: &str) -> bool {
        let Some((bucket, key)) = href
            .strip_prefix("s3://")
            .and_then(|path| path.split_once('/'))
        else {
            return false;
        };
        self.s3_buckets.iter().any(|allowed| allowed == bucket)
            && !key.is_empty()
            && !key.contains(['?', '#', '\\', '%'])
            && !key.chars().any(char::is_control)
            && !key.split('/').any(|part| matches!(part, "." | ".."))
    }
}

// GDAL also supports endpoints configured as a host and optional port.
pub(super) fn parse_s3_endpoint(endpoint: &str) -> Option<Url> {
    let candidate = if endpoint.contains("://") {
        Url::parse(endpoint).ok()?
    } else {
        Url::parse(&format!("https://{endpoint}")).ok()?
    };
    is_https_origin(&candidate).then_some(candidate)
}

fn is_trusted_https(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

fn is_https_origin(url: &Url) -> bool {
    is_trusted_https(url) && url.path() == "/"
}

fn invalid_config() -> Error {
    Error::InvalidStacDelegationConfig
}

/// Server-side lookup bound to a single validated Geo Engine session.
#[async_trait]
pub(crate) trait SessionAccess: Send + Sync + std::fmt::Debug {
    fn session_id(&self) -> SessionId;
    async fn login_origin(&self, issuer: &Url) -> Result<LoginOrigin>;
    async fn validate(&self) -> Result<()>;
    async fn token(&self, rejected: Option<&AccessToken>) -> Result<AccessToken>;
}

pub(crate) enum LoginOrigin {
    Anonymous,
    Oidc { subject: String },
    Unavailable,
}

#[derive(Clone)]
pub(crate) struct ProviderAccess {
    pub policy: Arc<DelegationPolicy>,
    pub mode: AccessMode,
}

#[derive(Clone)]
pub(crate) enum AccessMode {
    Service,
    Anonymous(Arc<dyn SessionAccess>),
    Oidc {
        session: Arc<dyn SessionAccess>,
        subject: String,
    },
    Unavailable,
}

impl std::fmt::Debug for ProviderAccess {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProviderAccess")
            .finish_non_exhaustive()
    }
}

impl ProviderAccess {
    pub async fn bind(&mut self, session: Arc<dyn SessionAccess>) -> Result<()> {
        self.mode = match session.login_origin(&self.policy.issuer).await? {
            LoginOrigin::Anonymous => AccessMode::Anonymous(session),
            LoginOrigin::Oidc { subject } => AccessMode::Oidc { session, subject },
            LoginOrigin::Unavailable => AccessMode::Unavailable,
        };
        Ok(())
    }

    pub fn scope(&self) -> uuid::Uuid {
        match &self.mode {
            AccessMode::Anonymous(session) | AccessMode::Oidc { session, .. } => {
                session_scope(session.session_id())
            }
            AccessMode::Service => uuid::Uuid::nil(),
            AccessMode::Unavailable => uuid::Uuid::max(),
        }
    }

    pub fn permits_asset(&self, href: &str) -> bool {
        if href.starts_with("s3://") {
            return self.policy.permits_s3_href(href);
        }
        Url::parse(href).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
    }
}

pub(crate) fn session_scope(session: SessionId) -> uuid::Uuid {
    use crate::util::Identifier;
    uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, session.uuid().as_bytes())
}

/// Storage credentials and cache namespace for one provider and request.
#[derive(Debug)]
pub(super) struct FileAccess {
    pub access: ProviderAccess,
    pub static_s3: Option<super::StacProviderS3Config>,
    pub grants: super::ted::TedGrants,
    pub grant_revision: Arc<super::GrantRevision>,
    pub client: reqwest::Client,
}

impl FileAccess {
    fn check_file(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> Result<(), Error> {
        if !self.grant_revision.is_current() {
            debug!("delegated read refused: the provider definition changed");
            return Err(Error::StacDelegationUnavailable);
        }
        if matches!(self.access.mode, AccessMode::Unavailable) {
            debug!(
                "delegated read refused: the session is no OIDC login of the configured issuer and not anonymous"
            );
            return Err(Error::StacDelegationUnavailable);
        }
        // the path is not logged, since a URL may carry a signature
        if !params
            .file_path
            .to_str()
            .is_some_and(|href| self.access.permits_asset(href))
        {
            warn!(
                buckets = ?self.access.policy.s3_buckets,
                "delegated read refused: the asset is outside the approved buckets or not a plain URL"
            );
            return Err(Error::StacDelegationUnavailable);
        }
        Ok(())
    }

    pub(super) async fn prepare_reads<'a>(
        &self,
        parameters: impl Iterator<
            Item = &'a mut geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
        > + Send,
    ) -> Result<()> {
        let mut credentials = None;
        for params in parameters {
            if self.needs_s3_credentials(params)? {
                let current = match &mut credentials {
                    Some(current) => current,
                    None => credentials.insert(self.s3_credentials().await?),
                };
                params.share_s3_reads(self.grant_revision.id);
                current.clone().apply_to(params);
            }
        }
        Ok(())
    }

    fn needs_s3_credentials(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> Result<bool> {
        self.check_file(params)?;
        if !params.file_path.to_string_lossy().starts_with("s3://") {
            return Ok(false);
        }
        let endpoint_matches = params.gdal_config_options.as_ref().is_some_and(|options| {
            let mut endpoints = options.iter().filter(|(key, _)| key == "AWS_S3_ENDPOINT");
            endpoints.next().is_some_and(|(_, value)| {
                parse_s3_endpoint(value).is_some_and(|url| url == self.access.policy.s3_endpoint)
            }) && endpoints.next().is_none()
        });
        if !endpoint_matches {
            warn!(
                approved = %self.access.policy.s3_endpoint,
                "delegated read refused: the provider's S3 endpoint is not the approved one"
            );
            return Err(Error::StacDelegationUnavailable);
        }

        Ok(true)
    }

    async fn s3_credentials(&self) -> Result<S3ReadCredentials> {
        match &self.access.mode {
            AccessMode::Oidc { session, .. } => {
                return self
                    .grants
                    .credentials(
                        &self.client,
                        &self.access.policy,
                        session.as_ref(),
                        &self.grant_revision,
                    )
                    .await;
            }
            AccessMode::Anonymous(session) => {
                session.validate().await.map_err(|_| {
                    debug!("delegated read refused: the anonymous session is no longer valid");
                    Error::StacDelegationUnavailable
                })?;
            }
            AccessMode::Unavailable => return Err(Error::StacDelegationUnavailable),
            AccessMode::Service => {}
        }
        let keys = self
            .static_s3
            .as_ref()
            .and_then(|config| Some((config.access_key.clone()?, config.secret_key.clone()?)))
            .ok_or_else(|| {
                warn!("S3 read refused: the provider has no S3 keys for anonymous reads");
                Error::StacDelegationUnavailable
            })?;
        Ok(S3ReadCredentials {
            access_key: keys.0,
            secret_key: keys.1,
            session_token: String::new(),
        })
    }
}

#[derive(Clone)]
pub(super) struct S3ReadCredentials {
    pub access_key: String,
    pub secret_key: String,
    pub session_token: String,
}

impl S3ReadCredentials {
    /// Applies credentials and options for a validated HTTPS STAC storage endpoint.
    fn apply_to(
        self,
        params: &mut geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) {
        let options = params.gdal_config_options.get_or_insert_with(Vec::new);
        options.retain(|(key, _)| {
            !matches!(
                key.as_str(),
                "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" | "AWS_SESSION_TOKEN"
            )
        });
        options.extend([
            ("AWS_ACCESS_KEY_ID".into(), self.access_key),
            ("AWS_SECRET_ACCESS_KEY".into(), self.secret_key),
            ("AWS_SESSION_TOKEN".into(), self.session_token),
            ("CPL_CURL_VERBOSE".into(), "NO".into()),
            ("CPL_VSIL_CURL_USE_S3_REDIRECT".into(), "NO".into()),
            (
                "CPL_VSIL_CURL_AUTHORIZATION_HEADER_ALLOWED_IF_REDIRECT".into(),
                "NO".into(),
            ),
            ("AWS_NO_SIGN_REQUEST".into(), "NO".into()),
            ("AWS_HTTPS".into(), "YES".into()),
        ]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasets::external::stac::StacProviderS3Config;

    fn settings() -> DelegationSettings {
        serde_json::from_value(serde_json::json!({
            "ted": {
                "credentials_url": "https://ted.example/api/v1/credentials"
            },
            "stac": {
                "destinations": [
                    {
                        "stac_origin": "https://catalog.example",
                        "s3_endpoint": "https://storage.example",
                        "s3_buckets": ["eodata"]
                    },
                    {
                        "stac_origin": "https://other-catalog.example",
                        "s3_endpoint": "https://other-storage.example",
                        "s3_buckets": ["other"]
                    }
                ]
            }
        }))
        .unwrap()
    }

    fn provider() -> StacDataProviderDefinition {
        let mut provider: StacDataProviderDefinition =
            serde_json::from_str::<crate::api::model::services::StacDataProviderDefinition>(
                include_str!("../../../../../test_data/provider_defs_api/stac_sentinel2.json"),
            )
            .unwrap()
            .into();
        provider.api_url = "https://catalog.example/stac/v1".to_owned();
        provider.s3_config = Some(StacProviderS3Config {
            endpoint: "storage.example".to_owned(),
            access_key: Some("anonymous-access-key".to_owned()),
            secret_key: Some("anonymous-secret-key".to_owned()),
        });
        provider
    }

    #[test]
    fn resolves_existing_provider_urls_with_the_configured_issuer() {
        let issuer = Url::parse("https://identity.example/realms/eodata").unwrap();
        let policy = DelegationPolicy::resolve(&settings(), &provider(), issuer.clone())
            .unwrap()
            .unwrap();

        assert_eq!(policy.issuer, issuer);
        assert_eq!(policy.duration_seconds, 3600);
        assert_eq!(policy.renewal_margin_seconds, 300);
        assert_eq!(policy.roles, [] as [String; 0]);
        assert!(policy.permits_s3_href("s3://eodata/file.tif"));
        assert!(!policy.permits_s3_href("s3://other/file.tif"));
    }

    #[test]
    fn it_requires_a_renewal_margin_below_the_grant_lifetime() {
        let issuer = Url::parse("https://identity.example/realms/eodata").unwrap();
        let mut settings = settings();
        settings.ted.requested_grant_duration_seconds = 900;
        settings.ted.grant_renewal_margin_seconds = 60;
        let policy = DelegationPolicy::resolve(&settings, &provider(), issuer.clone())
            .unwrap()
            .unwrap();
        assert_eq!(policy.renewal_margin_seconds, 60);

        settings.ted.grant_renewal_margin_seconds = 900;
        assert!(DelegationPolicy::resolve(&settings, &provider(), issuer).is_err());
    }

    #[test]
    fn a_pair_requires_both_urls_from_the_same_destination_entry() {
        let settings = settings();
        let issuer = Url::parse("https://identity.example/realms/eodata").unwrap();
        let mut provider = provider();
        provider.s3_config.as_mut().unwrap().endpoint = "https://other-storage.example".to_owned();

        assert!(
            DelegationPolicy::resolve(&settings, &provider, issuer.clone())
                .unwrap()
                .is_none()
        );

        provider.api_url = "https://other-catalog.example".to_owned();
        let policy = DelegationPolicy::resolve(&settings, &provider, issuer.clone())
            .unwrap()
            .unwrap();
        assert!(policy.permits_s3_href("s3://other/file.tif"));
        assert!(!policy.permits_s3_href("s3://eodata/file.tif"));

        provider.s3_config = None;
        assert!(
            DelegationPolicy::resolve(&settings, &provider, issuer)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn rejects_multiple_entries_for_the_same_pair() {
        let mut settings = settings();
        let [first, second] = settings.stac.destinations.as_mut_slice() else {
            unreachable!();
        };
        second.stac_origin = first.stac_origin.clone();
        second.s3_endpoint = first.s3_endpoint.clone();
        let issuer = Url::parse("https://identity.example/realms/eodata").unwrap();

        assert!(matches!(
            DelegationPolicy::resolve(&settings, &provider(), issuer),
            Err(Error::InvalidStacDelegationConfig)
        ));
    }
}
