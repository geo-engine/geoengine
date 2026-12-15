use crate::{
    config::{DelegationSettings, Oidc, get_config_element},
    contexts::SessionId,
    error::{Error, Result},
};
use async_trait::async_trait;
use oauth2::AccessToken;
use serde::Deserialize;
use std::sync::Arc;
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

    /// The policy of `definition` under `settings`, which [`validate_configured_settings`] has
    /// checked at startup, if the provider's catalog and S3 endpoint match a destination.
    fn resolve(
        settings: &DelegationSettings,
        definition: &StacDataProviderDefinition,
        issuer: Url,
    ) -> Result<Option<Self>> {
        let ted = &settings.ted;
        let ted_credentials_url = ted.credentials_url.as_ref().ok_or_else(invalid_config)?;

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

        if !is_trusted_https(&catalog) {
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

/// Checks the `[auth_delegation]` settings and the `[oidc].issuer` they use. The server calls it
/// once at startup, so that an invalid configuration stops it instead of failing the requests to
/// STAC providers. Nothing is checked while delegation is disabled.
pub(crate) fn validate_configured_settings() -> Result<()> {
    let settings = get_config_element::<DelegationSettings>()?;
    if !settings.enabled() {
        return Ok(());
    }
    validate_settings(&settings, &get_config_element::<Oidc>()?.issuer)
}

/// Checks enabled delegation `settings` with the OIDC `issuer`, naming the first invalid setting.
fn validate_settings(settings: &DelegationSettings, issuer: &Url) -> Result<()> {
    const TRUSTED_HTTPS: &str =
        "must be an HTTPS URL with a host and without credentials, query or fragment";
    const HTTPS_ORIGIN: &str =
        "must be an HTTPS origin without path, credentials, query or fragment";

    fn invalid(setting: impl Into<String>, reason: &'static str) -> Result<()> {
        Err(Error::InvalidAuthDelegationSetting {
            setting: setting.into(),
            reason,
        })
    }

    if !is_trusted_https(issuer) {
        return invalid("oidc.issuer", TRUSTED_HTTPS);
    }
    let ted = &settings.ted;
    match &ted.credentials_url {
        None => {
            return invalid(
                "auth_delegation.ted.credentials_url",
                "is required when STAC destinations are configured",
            );
        }
        Some(url) if !is_trusted_https(url) => {
            return invalid("auth_delegation.ted.credentials_url", TRUSTED_HTTPS);
        }
        Some(_) => {}
    }
    if ted.requested_grant_duration_seconds == 0 {
        return invalid(
            "auth_delegation.ted.requested_grant_duration_seconds",
            "must be greater than 0",
        );
    }
    if ted.grant_renewal_margin_seconds >= ted.requested_grant_duration_seconds {
        return invalid(
            "auth_delegation.ted.grant_renewal_margin_seconds",
            "must be less than `auth_delegation.ted.requested_grant_duration_seconds`",
        );
    }
    for (index, destination) in settings.stac.destinations.iter().enumerate() {
        let setting = |name: &str| format!("auth_delegation.stac.destinations[{index}].{name}");
        if !is_https_origin(&destination.stac_origin) {
            return invalid(setting("stac_origin"), HTTPS_ORIGIN);
        }
        if !is_https_origin(&destination.s3_endpoint) {
            return invalid(setting("s3_endpoint"), HTTPS_ORIGIN);
        }
        if destination.s3_buckets.is_empty() {
            return invalid(setting("s3_buckets"), "must list at least one bucket");
        }
    }
    Ok(())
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

    /// The upstream account whose credentials sign the STAC requests of this access and whose
    /// rate limit they share, like the coordinator's channels: a delegated login is its issuer and
    /// subject, which stay the same across its sessions. Anonymous and service access use the
    /// provider's credentials and share one account. `Unavailable` makes no requests and gets an
    /// account of its own.
    ///
    /// It is a hash, so that the subject does not appear in cache keys or logs.
    pub fn upstream_account(&self) -> uuid::Uuid {
        match &self.mode {
            AccessMode::Oidc { subject, .. } => self.oidc_account(subject),
            AccessMode::Service | AccessMode::Anonymous(_) => uuid::Uuid::nil(),
            AccessMode::Unavailable => uuid::Uuid::max(),
        }
    }

    /// The hash of the issuer and `subject` that identifies a delegated login's upstream account.
    fn oidc_account(&self, subject: &str) -> uuid::Uuid {
        uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("oidc\n{}\n{subject}", self.policy.issuer).as_bytes(),
        )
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

/// Storage credentials and cache namespace for one provider and request.
#[derive(Debug)]
pub(super) struct FileAccess {
    pub access: ProviderAccess,
    pub static_s3: Option<super::StacProviderS3Config>,
    pub grants: super::ted::TedGrants,
    pub client: reqwest::Client,
}

impl FileAccess {
    fn check_file(
        &self,
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> Result<(), Error> {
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
                if let Some(scope) = self.s3_read_scope() {
                    params.share_s3_reads(scope);
                }
                current.clone().apply_to(params);
            }
        }
        Ok(())
    }

    /// The scope that the GDAL pool shares S3 reads, headers and blocks in: the upstream account
    /// whose credentials sign the reads, so that one account's rate limit neither delays nor
    /// notifies other accounts. A delegated account is its issuer and subject, which stay the same
    /// across sessions and grant renewals.
    ///
    /// Anonymous and service reads use the provider's static keys, which identify their reads, so
    /// they get no scope: they share reads with the same keys and stay apart from other keys.
    /// `Unavailable` gets no credentials, so it never reads.
    fn s3_read_scope(&self) -> Option<uuid::Uuid> {
        match &self.access.mode {
            AccessMode::Oidc { subject, .. } => Some(self.access.oidc_account(subject)),
            AccessMode::Service | AccessMode::Anonymous(_) | AccessMode::Unavailable => None,
        }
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
                    .credentials(&self.client, &self.access.policy, session.as_ref())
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
        validate_settings(&settings, &issuer).unwrap();
        let policy = DelegationPolicy::resolve(&settings, &provider(), issuer.clone())
            .unwrap()
            .unwrap();
        assert_eq!(policy.renewal_margin_seconds, 60);

        settings.ted.grant_renewal_margin_seconds = 900;
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.ted.grant_renewal_margin_seconds"
        );
    }

    /// The setting that [`validate_settings`] names as invalid.
    fn invalid_setting(settings: &DelegationSettings, issuer: &Url) -> String {
        match validate_settings(settings, issuer) {
            Err(Error::InvalidAuthDelegationSetting { setting, .. }) => setting,
            other => panic!("the settings should be invalid, got {other:?}"),
        }
    }

    #[test]
    fn it_names_the_invalid_setting() {
        let issuer = Url::parse("https://identity.example/realms/eodata").unwrap();
        validate_settings(&settings(), &issuer).unwrap();

        assert_eq!(
            invalid_setting(&settings(), &Url::parse("http://identity.example").unwrap()),
            "oidc.issuer"
        );

        let mut settings = self::settings();
        settings.ted.credentials_url = None;
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.ted.credentials_url"
        );
        settings.ted.credentials_url = Some(Url::parse("https://ted.example/?key=1").unwrap());
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.ted.credentials_url"
        );

        let mut settings = self::settings();
        settings.ted.requested_grant_duration_seconds = 0;
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.ted.requested_grant_duration_seconds"
        );

        let mut settings = self::settings();
        settings.stac.destinations[1].stac_origin =
            Url::parse("https://other-catalog.example/stac").unwrap();
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.stac.destinations[1].stac_origin"
        );

        let mut settings = self::settings();
        settings.stac.destinations[0].s3_endpoint = Url::parse("http://storage.example").unwrap();
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.stac.destinations[0].s3_endpoint"
        );

        let mut settings = self::settings();
        settings.stac.destinations[1].s3_buckets.clear();
        assert_eq!(
            invalid_setting(&settings, &issuer),
            "auth_delegation.stac.destinations[1].s3_buckets"
        );
    }

    #[test]
    fn it_reports_the_setting_in_the_error_message() {
        let mut settings = settings();
        settings.ted.requested_grant_duration_seconds = 0;
        let error = validate_settings(
            &settings,
            &Url::parse("https://identity.example/realms/eodata").unwrap(),
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "Invalid auth delegation setting `auth_delegation.ted.requested_grant_duration_seconds`: it must be greater than 0"
        );
    }

    #[test]
    fn it_validates_nothing_while_delegation_is_disabled() {
        // the test settings configure no destinations and an `oidc.issuer` without HTTPS
        assert!(
            !get_config_element::<DelegationSettings>()
                .unwrap()
                .enabled()
        );
        assert!(!is_trusted_https(
            &get_config_element::<Oidc>().unwrap().issuer
        ));

        validate_configured_settings().unwrap();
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

    #[derive(Debug)]
    struct TestSession {
        id: SessionId,
        token: &'static str,
    }

    #[async_trait]
    impl SessionAccess for TestSession {
        fn session_id(&self) -> SessionId {
            self.id
        }

        async fn login_origin(&self, _issuer: &Url) -> Result<LoginOrigin> {
            Ok(LoginOrigin::Anonymous)
        }

        async fn validate(&self) -> Result<()> {
            Ok(())
        }

        async fn token(&self, _rejected: Option<&AccessToken>) -> Result<AccessToken> {
            Ok(AccessToken::new(self.token.to_owned()))
        }
    }

    fn session(id: u128, token: &'static str) -> Arc<dyn SessionAccess> {
        Arc::new(TestSession {
            id: SessionId::from_u128(id),
            token,
        })
    }

    fn oidc(subject: &str, session: Arc<dyn SessionAccess>) -> AccessMode {
        AccessMode::Oidc {
            session,
            subject: subject.to_owned(),
        }
    }

    /// The parameters of the delegated file `s3://data/file.tif` after `prepare_reads` with
    /// `mode`.
    async fn prepared_read(
        server: &httptest::Server,
        grants: &super::super::ted::TedGrants,
        mode: AccessMode,
    ) -> geoengine_operators::source::gdal_worker_process::GdalDatasetParameters {
        prepared_read_with_keys(server, grants, mode, provider().s3_config).await
    }

    /// Like [`prepared_read`] for a provider with the S3 configuration `static_s3`.
    async fn prepared_read_with_keys(
        server: &httptest::Server,
        grants: &super::super::ted::TedGrants,
        mode: AccessMode,
        static_s3: Option<StacProviderS3Config>,
    ) -> geoengine_operators::source::gdal_worker_process::GdalDatasetParameters {
        use geoengine_datatypes::{primitives::Coordinate2D, util::NonZeroFiniteF64};
        use geoengine_operators::source::gdal_worker_process::{
            FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
        };

        let policy: DelegationPolicy = serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example/realm",
            "stac_origin": "https://catalog.example/",
            "ted_credentials_url": server.url_str("/api/v1/credentials"),
            "s3_endpoint": "https://storage.example/",
            "s3_buckets": ["data"],
            "duration_seconds": 3600,
        }))
        .unwrap();
        let access = FileAccess {
            access: ProviderAccess {
                policy: Arc::new(policy),
                mode,
            },
            static_s3,
            grants: grants.clone(),
            client: reqwest::Client::new(),
        };
        let mut params = GdalDatasetParameters {
            file_path: "s3://data/file.tif".into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: Coordinate2D::new(0., 0.),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
            },
            width: 1,
            height: 1,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: Some(vec![(
                "AWS_S3_ENDPOINT".to_owned(),
                "storage.example".to_owned(),
            )]),
            allow_alphaband_as_mask: false,
            retry: None,
            s3_read_scope: Default::default(),
        };
        access
            .prepare_reads(std::iter::once(&mut params))
            .await
            .unwrap();
        params
    }

    fn option<'a>(
        params: &'a geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
        key: &str,
    ) -> &'a str {
        params
            .gdal_config_options
            .iter()
            .flatten()
            .find_map(|(k, value)| (k == key).then_some(value.as_str()))
            .unwrap()
    }

    fn routing_hash(
        params: &geoengine_operators::source::gdal_worker_process::GdalDatasetParameters,
    ) -> u64 {
        use std::hash::Hasher;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        params.partial_hash(&mut hasher);
        hasher.finish()
    }

    #[tokio::test]
    async fn it_shares_delegated_s3_reads_per_upstream_account() {
        use geoengine_operators::source::gdal_read::file_id;
        use httptest::{Expectation, all_of, matchers::request, responders::json_encoded};

        let server = httptest::Server::run();
        for (bearer, access_key) in [
            ("alice-1", "alice-access-1"),
            ("alice-2", "alice-access-2"),
            ("bob", "bob-access"),
        ] {
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("POST", "/api/v1/credentials"),
                    request::headers(httptest::matchers::contains((
                        "authorization",
                        format!("Bearer {bearer}")
                    ))),
                ])
                .respond_with(json_encoded(serde_json::json!({
                    "access_key_id": access_key,
                    "secret_access_key": "secret",
                    "session_token": "token",
                    "expiration": chrono::Utc::now() + chrono::TimeDelta::hours(1),
                }))),
            );
        }
        let grants = super::super::ted::TedGrants::default();

        let alice = prepared_read(&server, &grants, oidc("alice", session(1, "alice-1"))).await;
        // another login of the same account gets its own credentials
        let alice_again =
            prepared_read(&server, &grants, oidc("alice", session(2, "alice-2"))).await;
        let bob = prepared_read(&server, &grants, oidc("bob", session(3, "bob"))).await;
        let anonymous =
            prepared_read(&server, &grants, AccessMode::Anonymous(session(4, ""))).await;
        let anonymous_again =
            prepared_read(&server, &grants, AccessMode::Anonymous(session(5, ""))).await;
        let service = prepared_read(&server, &grants, AccessMode::Service).await;
        let other_keys = prepared_read_with_keys(
            &server,
            &grants,
            AccessMode::Anonymous(session(6, "")),
            Some(StacProviderS3Config {
                endpoint: "storage.example".to_owned(),
                access_key: Some("other-access-key".to_owned()),
                secret_key: Some("other-secret-key".to_owned()),
            }),
        )
        .await;

        assert_eq!(option(&alice, "AWS_ACCESS_KEY_ID"), "alice-access-1");
        assert_eq!(option(&alice_again, "AWS_ACCESS_KEY_ID"), "alice-access-2");
        assert_eq!(option(&bob, "AWS_ACCESS_KEY_ID"), "bob-access");
        assert_eq!(
            option(&anonymous, "AWS_ACCESS_KEY_ID"),
            "anonymous-access-key"
        );

        // the same account shares reads, headers and blocks despite other credentials
        assert_eq!(file_id(&alice), file_id(&alice_again));
        assert_eq!(routing_hash(&alice), routing_hash(&alice_again));
        // and its reads pause together after a rate limit
        assert_eq!(alice.rate_limit_domain(), alice_again.rate_limit_domain());
        // anonymous visitors and the service share the provider's keys and their reads
        assert_eq!(file_id(&anonymous), file_id(&anonymous_again));
        assert_eq!(file_id(&anonymous), file_id(&service));
        assert_eq!(routing_hash(&anonymous), routing_hash(&anonymous_again));

        // other accounts and other provider keys read on their own
        for (a, b) in [
            (&alice, &bob),
            (&alice, &anonymous),
            (&bob, &anonymous),
            (&anonymous, &other_keys),
        ] {
            assert_ne!(file_id(a), file_id(b));
            assert_ne!(routing_hash(a), routing_hash(b));
            assert_ne!(a.rate_limit_domain(), b.rate_limit_domain());
        }

        // neither the subject nor delegated credentials appear in the cache key
        for params in [&alice, &bob] {
            let key = file_id(params);
            for forbidden in ["alice", "bob", "access", "secret", "token"] {
                assert!(
                    !key.contains(forbidden),
                    "the cache key must not contain subjects or credentials"
                );
            }
        }
    }

    #[tokio::test]
    async fn providers_with_the_same_policy_share_the_grant_of_a_session() {
        use httptest::{Expectation, all_of, matchers::request, responders::json_encoded};

        let server = httptest::Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/api/v1/credentials"),
                request::headers(httptest::matchers::contains((
                    "authorization",
                    "Bearer alice"
                ))),
            ])
            .times(1)
            .respond_with(json_encoded(serde_json::json!({
                "access_key_id": "alice-access",
                "secret_access_key": "secret",
                "session_token": "token",
                "expiration": chrono::Utc::now() + chrono::TimeDelta::hours(1),
            }))),
        );
        let grants = super::super::ted::TedGrants::default();
        let alice = session(1, "alice");

        // each read builds the policy anew, like two providers of the same destination
        let first = prepared_read(&server, &grants, oidc("alice", alice.clone())).await;
        let second = prepared_read(&server, &grants, oidc("alice", alice)).await;

        assert_eq!(option(&first, "AWS_ACCESS_KEY_ID"), "alice-access");
        assert_eq!(option(&second, "AWS_ACCESS_KEY_ID"), "alice-access");
    }

    #[test]
    fn it_shares_the_upstream_account_of_stac_searches_across_sessions() {
        let policy: Arc<DelegationPolicy> = Arc::new(
            serde_json::from_value(serde_json::json!({
                "issuer": "https://issuer.example/realm",
                "stac_origin": "https://catalog.example/",
                "ted_credentials_url": "https://ted.example/api/v1/credentials",
                "s3_endpoint": "https://storage.example/",
                "s3_buckets": ["data"],
                "duration_seconds": 3600,
            }))
            .unwrap(),
        );
        let account = |mode| {
            ProviderAccess {
                policy: policy.clone(),
                mode,
            }
            .upstream_account()
        };

        let alice = account(oidc("alice", session(1, "alice-1")));
        let bob = account(oidc("bob", session(3, "bob")));
        let anonymous = account(AccessMode::Anonymous(session(4, "")));

        // another login of the same account, another anonymous visitor and the service
        assert_eq!(alice, account(oidc("alice", session(2, "alice-2"))));
        assert_eq!(anonymous, account(AccessMode::Anonymous(session(5, ""))));
        assert_eq!(anonymous, account(AccessMode::Service));

        let unavailable = account(AccessMode::Unavailable);
        for (a, b) in [
            (alice, bob),
            (alice, anonymous),
            (bob, anonymous),
            (unavailable, anonymous),
            (unavailable, alice),
        ] {
            assert_ne!(a, b);
        }
    }
}
