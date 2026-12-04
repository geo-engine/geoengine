use crate::{
    config::{ConfigElement, get_config_element},
    contexts::SessionId,
    error::{Error, Result},
};
use async_trait::async_trait;
use geoengine_datatypes::primitives::{CacheDependency, CacheProvenance, CacheRequirement};
use oauth2::AccessToken;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};
use url::Url;

use super::StacDataProviderDefinition;

#[derive(Debug, Deserialize)]
pub(crate) struct DelegationSettings {
    #[serde(default)]
    profiles: HashMap<String, DelegationProfile>,
}

impl ConfigElement for DelegationSettings {
    const KEY: &'static str = "stac_delegation";
}

/// Administrator-owned destinations for one upstream grant.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq)]
pub(crate) struct DelegationProfile {
    pub issuer: Url,
    pub stac_origin: Url,
    pub ted_credentials_url: Url,
    pub s3_endpoint: Url,
    pub s3_buckets: Vec<String>,
    pub duration_seconds: u32,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    file_policies: BTreeMap<String, FilePolicy>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, Hash, PartialEq)]
struct FilePolicy {
    role: Option<String>,
}

impl DelegationProfile {
    pub fn from_provider(definition: &StacDataProviderDefinition) -> Result<Option<Self>> {
        let Some(name) = &definition.delegation_profile else {
            if definition.collection_role.is_some() {
                return Err(invalid_config());
            }
            return Ok(None);
        };
        let settings = get_config_element::<DelegationSettings>()?;
        let profile = settings.profiles.get(name).ok_or_else(invalid_config)?;
        let catalog = Url::parse(&definition.api_url).map_err(|_| invalid_config())?;
        let endpoint = definition
            .s3_config
            .as_ref()
            .and_then(|config| parse_s3_endpoint(&config.endpoint));
        if !is_trusted_https(&profile.issuer)
            || !is_https_origin(&profile.stac_origin)
            || !is_https_origin(&profile.s3_endpoint)
            || !is_trusted_https(&profile.ted_credentials_url)
            || profile.ted_credentials_url.path() != "/api/v1/credentials"
            || !is_trusted_https(&catalog)
            || catalog.origin() != profile.stac_origin.origin()
            || definition.collection_name.is_empty()
            || matches!(definition.collection_name.as_str(), "." | "..")
            || definition
                .collection_name
                .contains(['/', '\\', '?', '#', '%'])
            || definition.collection_name.chars().any(char::is_control)
            || endpoint.as_ref() != Some(&profile.s3_endpoint)
            || definition.s3_config.as_ref().is_none_or(|config| {
                [&config.access_key, &config.secret_key]
                    .into_iter()
                    .any(|key| {
                        key.as_ref().is_none_or(|key| {
                            key.trim().is_empty() || key.chars().any(char::is_control)
                        })
                    })
            })
            || profile.duration_seconds == 0
            || profile.roles.iter().any(|role| role.trim().is_empty())
            || profile.file_policies.iter().any(|(href, policy)| {
                !profile.permits_s3_href(href)
                    || policy
                        .role
                        .as_ref()
                        .is_some_and(|role| role.trim().is_empty())
            })
            || profile.s3_buckets.is_empty()
            || profile.s3_buckets.iter().any(|bucket| {
                bucket.is_empty()
                    || !bucket.bytes().all(|c| {
                        c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'.' | b'-')
                    })
                    || matches!(bucket.as_str(), "." | "..")
            })
            || definition
                .collection_role
                .as_ref()
                .is_some_and(|role| role.trim().is_empty())
        {
            return Err(invalid_config());
        }
        Ok(Some(profile.clone()))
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
    Error::InvalidStacDelegationProfile
}

/// Server-side lookup bound to a single validated Geo Engine session.
#[async_trait]
pub(crate) trait SessionAccess: Send + Sync + std::fmt::Debug {
    fn session_id(&self) -> SessionId;
    async fn login_origin(&self, issuer: &Url) -> Result<LoginOrigin>;
    async fn validate(&self) -> Result<()>;
    async fn token(&self, rejected: Option<&AccessToken>) -> Result<AccessToken>;

    fn cache_access(&self) -> &dyn geoengine_operators::cache::access::CacheAccess {
        &geoengine_operators::cache::access::PermissiveCacheAccess
    }
}

pub(crate) enum LoginOrigin {
    Anonymous,
    Oidc { subject: String },
    Unavailable,
}

#[derive(Clone)]
pub(crate) struct ProviderAccess {
    pub profile: Arc<DelegationProfile>,
    pub mode: AccessMode,
    pub collection: CacheDependency,
}

#[derive(Clone)]
pub(crate) enum AccessMode {
    Service,
    Anonymous(Arc<dyn SessionAccess>),
    Oidc {
        session: Arc<dyn SessionAccess>,
        subject: String,
    },
    Unavailable(Option<Arc<dyn SessionAccess>>),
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
        self.mode = match session.login_origin(&self.profile.issuer).await? {
            LoginOrigin::Anonymous => AccessMode::Anonymous(session),
            LoginOrigin::Oidc { subject } => AccessMode::Oidc { session, subject },
            LoginOrigin::Unavailable => AccessMode::Unavailable(Some(session)),
        };
        Ok(())
    }

    pub fn cache_decision(
        &self,
        provenance: &CacheProvenance,
    ) -> geoengine_operators::cache::access::CacheAccessDecision {
        use geoengine_operators::cache::access::{CacheAccess, PermissiveCacheAccess};
        match &self.mode {
            AccessMode::Oidc { session, .. }
            | AccessMode::Anonymous(session)
            | AccessMode::Unavailable(Some(session)) => session.cache_access().evaluate(provenance),
            AccessMode::Service | AccessMode::Unavailable(None) => {
                PermissiveCacheAccess.evaluate(provenance)
            }
        }
    }

    pub fn collection_provenance(&self) -> CacheProvenance {
        let mut provenance = CacheProvenance::default();
        provenance.add(self.collection);
        provenance
    }

    pub fn collection_dependency(
        profile: &DelegationProfile,
        definition: &StacDataProviderDefinition,
        namespace: uuid::Uuid,
    ) -> CacheDependency {
        CacheDependency {
            resource: uuid::Uuid::new_v5(&namespace, definition.collection_name.as_bytes()),
            requirement: definition
                .collection_role
                .as_deref()
                .map_or(CacheRequirement::Unrestricted, |role| {
                    CacheRequirement::Role(role_id(&profile.issuer, role))
                }),
        }
    }

    pub fn file_dependency(&self, href: &str) -> CacheDependency {
        let requirement =
            self.profile
                .file_policies
                .get(href)
                .map_or(CacheRequirement::Unknown, |policy| {
                    policy
                        .role
                        .as_deref()
                        .map_or(CacheRequirement::Unrestricted, |role| {
                            CacheRequirement::Role(role_id(&self.profile.issuer, role))
                        })
                });
        CacheDependency {
            resource: uuid::Uuid::new_v5(&self.collection.resource, href.as_bytes()),
            requirement,
        }
    }

    pub fn scope(&self) -> uuid::Uuid {
        use crate::util::Identifier;
        match &self.mode {
            AccessMode::Anonymous(session) | AccessMode::Oidc { session, .. } => {
                uuid::Uuid::new_v5(
                    &uuid::Uuid::NAMESPACE_OID,
                    session.session_id().uuid().as_bytes(),
                )
            }
            AccessMode::Service => uuid::Uuid::nil(),
            AccessMode::Unavailable(_) => uuid::Uuid::max(),
        }
    }

    pub fn permits_asset(&self, href: &str) -> bool {
        if href.starts_with("s3://") {
            return self.profile.permits_s3_href(href);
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

fn role_id(issuer: &Url, role: &str) -> uuid::Uuid {
    let namespace = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, issuer.as_str().as_bytes());
    uuid::Uuid::new_v5(&namespace, role.as_bytes())
}

/// Storage credentials and cache namespace for one provider and request.
#[derive(Debug)]
pub(super) struct FileAccess {
    pub access: ProviderAccess,
    pub namespace: uuid::Uuid,
    pub static_s3: Option<super::StacProviderS3Config>,
    pub grants: super::ted::TedGrants,
    pub grant_revision: Arc<super::GrantRevision>,
    pub client: reqwest::Client,
}

#[async_trait]
impl geoengine_operators::source::gdal_worker_process::GdalReadAccess for FileAccess {
    fn content_namespace(&self) -> uuid::Uuid {
        self.namespace
    }

    fn read_scope(&self) -> uuid::Uuid {
        self.access.scope()
    }

    fn file_provenance(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> CacheProvenance {
        let mut provenance = self.access.collection_provenance();
        if let Some(href) = params.file_path.to_str() {
            provenance.add(self.access.file_dependency(href));
        } else {
            provenance.merge(&CacheProvenance::unknown());
        }
        provenance
    }

    fn cache_decision(
        &self,
        provenance: &CacheProvenance,
    ) -> geoengine_operators::cache::access::CacheAccessDecision {
        use geoengine_operators::cache::access::CacheAccessDecision;
        if self.grant_revision.is_current() {
            self.access.cache_decision(provenance)
        } else {
            CacheAccessDecision::Deny
        }
    }

    fn check_file(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> Result<(), geoengine_operators::source::gdal_worker_process::GdalProcessPoolError> {
        if self.cache_decision(&self.file_provenance(params))
            == geoengine_operators::cache::access::CacheAccessDecision::Deny
            || !params
                .file_path
                .to_str()
                .is_some_and(|href| self.access.permits_asset(href))
        {
            return Err(geoengine_operators::source::gdal_worker_process::GdalProcessPoolError::S3AccessUnavailable);
        }
        Ok(())
    }

    async fn credentials(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
        expired_generation: Option<uuid::Uuid>,
    ) -> Result<
        Option<geoengine_operators::source::gdal_worker_process::S3ReadCredentials>,
        geoengine_operators::source::gdal_worker_process::GdalProcessPoolError,
    > {
        use geoengine_operators::source::gdal_worker_process::{
            GdalProcessPoolError, S3ReadCredentials,
        };
        self.check_file(params)?;
        if !params.file_path.to_string_lossy().starts_with("s3://") {
            return Ok(None);
        }
        let endpoint_matches = params.gdal_config_options.as_ref().is_some_and(|options| {
            let mut endpoints = options.iter().filter(|(key, _)| key == "AWS_S3_ENDPOINT");
            endpoints.next().is_some_and(|(_, value)| {
                parse_s3_endpoint(value).is_some_and(|url| url == self.access.profile.s3_endpoint)
            }) && endpoints.next().is_none()
        });
        if !endpoint_matches {
            return Err(GdalProcessPoolError::S3AccessUnavailable);
        }

        match &self.access.mode {
            AccessMode::Oidc { session, .. } => {
                return self
                    .grants
                    .credentials(
                        &self.client,
                        &self.access.profile,
                        session.as_ref(),
                        expired_generation,
                        &self.grant_revision,
                    )
                    .await
                    .map(Some);
            }
            AccessMode::Anonymous(session) => {
                session
                    .validate()
                    .await
                    .map_err(|_| GdalProcessPoolError::S3AccessUnavailable)?;
            }
            AccessMode::Unavailable(_) => return Err(GdalProcessPoolError::S3AccessUnavailable),
            AccessMode::Service => {}
        }
        let keys = self
            .static_s3
            .as_ref()
            .and_then(|config| Some((config.access_key.clone()?, config.secret_key.clone()?)))
            .ok_or(GdalProcessPoolError::S3AccessUnavailable)?;
        Ok(Some(S3ReadCredentials {
            endpoint: self.access.profile.s3_endpoint.to_string(),
            access_key: keys.0,
            secret_key: keys.1,
            session_token: None,
            expiration: None,
            generation: self.namespace,
        }))
    }
}
