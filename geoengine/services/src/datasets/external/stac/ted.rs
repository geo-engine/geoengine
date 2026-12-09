use super::delegation::{DelegationPolicy, S3ReadCredentials, SessionAccess};
use crate::contexts::SessionId;
use crate::error::Error;
use chrono::{DateTime, TimeDelta, Utc};
use geoengine_datatypes::dataset::DataProviderId;
use moka::future::Cache;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tracing::{debug, warn};
use uuid::Uuid;

type GrantKey = (SessionId, Arc<DelegationPolicy>, Arc<GrantRevision>);
type CompletedGrantKey = (GrantKey, Uuid);

struct GrantSlot {
    id: Uuid,
    retry_after: Mutex<Option<Instant>>,
}

struct IssuanceFailure {
    delay: Duration,
}

impl IssuanceFailure {
    fn terminal() -> Self {
        Self {
            delay: Duration::from_secs(1),
        }
    }
}

/// The error that TED answers with, e.g. `{"code":"DAT-TED-010","message":"token audience is not
/// accepted"}`. It names no credentials, so it is logged to tell why delegated reads fail.
#[derive(Debug, Default, Deserialize)]
struct TedRejection {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

impl TedRejection {
    async fn from_response(response: reqwest::Response) -> Self {
        let mut rejection = response.json::<Self>().await.unwrap_or_default();
        for text in [&mut rejection.code, &mut rejection.message] {
            *text = text.chars().filter(|c| !c.is_control()).take(200).collect();
        }
        rejection
    }
}

#[derive(Clone)]
pub(super) struct TedGrants {
    slots: Cache<GrantKey, Arc<GrantSlot>>,
    grants: Cache<CompletedGrantKey, Arc<Grant>>,
    provider_revisions: Arc<std::sync::Mutex<HashMap<DataProviderId, Weak<GrantRevision>>>>,
}

impl std::fmt::Debug for TedGrants {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TedGrants").finish_non_exhaustive()
    }
}

impl Default for TedGrants {
    fn default() -> Self {
        Self {
            slots: Cache::builder()
                .max_capacity(2048)
                .time_to_idle(Duration::from_mins(10))
                .support_invalidation_closures()
                .build(),
            grants: Cache::builder()
                .max_capacity(2048)
                .time_to_idle(Duration::from_mins(10))
                .expire_after(GrantExpiry)
                .support_invalidation_closures()
                .build(),
            provider_revisions: Arc::default(),
        }
    }
}

struct Grant {
    credentials: S3ReadCredentials,
    expires_at: DateTime<Utc>,
}

struct GrantExpiry;

impl moka::Expiry<CompletedGrantKey, Arc<Grant>> for GrantExpiry {
    fn expire_after_create(
        &self,
        _: &CompletedGrantKey,
        grant: &Arc<Grant>,
        _: Instant,
    ) -> Option<Duration> {
        Some((grant.expires_at - Utc::now()).to_std().unwrap_or_default())
    }

    fn expire_after_update(
        &self,
        key: &CompletedGrantKey,
        grant: &Arc<Grant>,
        updated: Instant,
        _: Option<Duration>,
    ) -> Option<Duration> {
        self.expire_after_create(key, grant, updated)
    }
}

#[derive(Deserialize)]
struct TedResponse {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: DateTime<Utc>,
}

/// Captured before loading a provider definition and shared by every session bound to it.
#[derive(Debug)]
pub(crate) struct GrantRevision {
    pub(super) id: Uuid,
    revoked: AtomicBool,
}

impl PartialEq for GrantRevision {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for GrantRevision {}

impl Hash for GrantRevision {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl GrantRevision {
    pub(super) fn is_current(&self) -> bool {
        !self.revoked.load(Ordering::Acquire)
    }
}

impl TedGrants {
    pub fn invalidate_session(&self, session: SessionId) {
        let _ = self
            .slots
            .invalidate_entries_if(move |(id, _, _), _| *id == session);
        let _ = self
            .grants
            .invalidate_entries_if(move |((id, _, _), _), _| *id == session);
    }

    pub fn provider_revision(&self, id: DataProviderId) -> Arc<GrantRevision> {
        let mut revisions = self.provider_revisions.lock().expect("TED revisions lock");
        if let Some(revision) = revisions.get(&id).and_then(Weak::upgrade) {
            return revision;
        }

        // Connectors, exports and cached grants keep their revisions alive.
        revisions.retain(|_, revision| revision.strong_count() > 0);
        let revision = Arc::new(GrantRevision {
            id: Uuid::new_v4(),
            revoked: AtomicBool::new(false),
        });
        revisions.insert(id, Arc::downgrade(&revision));
        revision
    }

    pub fn invalidate_provider(&self, id: DataProviderId) {
        let revision = {
            let mut revisions = self.provider_revisions.lock().expect("TED revisions lock");
            let Some(revision) = revisions
                .remove(&id)
                .and_then(|revision| revision.upgrade())
            else {
                return;
            };
            revision.revoked.store(true, Ordering::Release);
            revision.id
        };
        let _ = self
            .slots
            .invalidate_entries_if(move |(_, _, scope), _| scope.id == revision);
        let _ = self
            .grants
            .invalidate_entries_if(move |((_, _, scope), _), _| scope.id == revision);
    }

    pub async fn credentials(
        &self,
        client: &Client,
        policy: &Arc<DelegationPolicy>,
        session: &dyn SessionAccess,
        revision: &Arc<GrantRevision>,
    ) -> Result<S3ReadCredentials, Error> {
        let unavailable = Error::StacDelegationUnavailable;
        if !revision.is_current() {
            return Err(unavailable);
        }
        let key = (session.session_id(), policy.clone(), revision.clone());
        let slot = self
            .slots
            .get_with(key.clone(), async {
                Arc::new(GrantSlot {
                    id: Uuid::new_v4(),
                    retry_after: Mutex::default(),
                })
            })
            .await;
        let completed_key = (key.clone(), slot.id);
        let mut retry_after = slot.retry_after.lock().await;

        session
            .validate()
            .await
            .map_err(|_| Error::StacDelegationUnavailable)?;
        if !self
            .slots
            .get(&key)
            .await
            .is_some_and(|active| Arc::ptr_eq(&active, &slot))
            || !revision.is_current()
        {
            return Err(unavailable);
        }
        if let Some(grant) = self.grants.get(&completed_key).await
            && grant.valid_for_read(policy)
        {
            return revision
                .is_current()
                .then(|| grant.credentials.clone())
                .ok_or(unavailable);
        }
        if retry_after.is_some_and(|until| Instant::now() < until) {
            debug!("TED grant not requested: waiting after a failed issuance");
            return Err(unavailable);
        }

        let issued = match Self::issue(client, policy, session).await {
            Ok(issued) => Arc::new(issued),
            Err(error) => {
                *retry_after = Instant::now().checked_add(error.delay);
                self.grants.invalidate(&completed_key).await;
                return Err(unavailable);
            }
        };
        // A removed slot cannot publish into the current session or policy.
        if !self
            .slots
            .get(&key)
            .await
            .is_some_and(|active| Arc::ptr_eq(&active, &slot))
            || session.validate().await.is_err()
            || !issued.valid_for_read(policy)
            || !revision.is_current()
        {
            return Err(unavailable);
        }
        self.grants
            .insert(completed_key.clone(), issued.clone())
            .await;
        if session.validate().await.is_err()
            || !self
                .slots
                .get(&key)
                .await
                .is_some_and(|active| Arc::ptr_eq(&active, &slot))
            || !revision.is_current()
            || !issued.valid_for_read(policy)
        {
            self.grants.invalidate(&completed_key).await;
            return Err(unavailable);
        }
        *retry_after = None;
        Ok(issued.credentials.clone())
    }

    async fn issue(
        client: &Client,
        policy: &DelegationPolicy,
        session: &dyn SessionAccess,
    ) -> Result<Grant, IssuanceFailure> {
        let mut body = serde_json::json!({ "duration_seconds": policy.duration_seconds });
        if !policy.roles.is_empty() {
            body["roles"] = serde_json::json!(policy.roles);
        }
        let mut rejected = None;
        let mut refreshed = false;
        for attempt in 0..3 {
            let token = session.token(rejected.as_ref()).await.map_err(|_| {
                warn!("TED grant not requested: the session has no valid access token");
                IssuanceFailure::terminal()
            })?;
            rejected = None;
            let response = client
                .post(policy.ted_credentials_url.clone())
                .bearer_auth(token.secret())
                .json(&body)
                .send()
                .await;
            let delay = match response {
                Ok(response) if response.status().is_success() => {
                    let result: TedResponse = response.json().await.map_err(|_| {
                        warn!("TED grant not issued: the answer is not a grant");
                        IssuanceFailure::terminal()
                    })?;
                    return Grant::from_response(result, policy).map_err(|_| {
                        warn!("TED grant not issued: the grant is incomplete or expires too soon");
                        IssuanceFailure::terminal()
                    });
                }
                Ok(response) if response.status() == StatusCode::UNAUTHORIZED && !refreshed => {
                    refreshed = true;
                    rejected = Some(token);
                    continue;
                }
                Ok(response) if response.status() == StatusCode::TOO_MANY_REQUESTS => {
                    retry_after(response.headers()).unwrap_or(Duration::from_secs(1))
                }
                Ok(response) if response.status().is_server_error() => {
                    Duration::from_millis(250 << attempt)
                }
                Err(error) if error.is_timeout() || error.is_connect() => {
                    Duration::from_millis(250 << attempt)
                }
                Ok(response) => {
                    let status = response.status().as_u16();
                    let rejection = TedRejection::from_response(response).await;
                    warn!(
                        status,
                        code = rejection.code,
                        message = rejection.message,
                        "TED refused to issue a grant"
                    );
                    return Err(IssuanceFailure::terminal());
                }
                Err(error) => {
                    warn!(error = %error.without_url(), "TED grant not issued: the request failed");
                    return Err(IssuanceFailure::terminal());
                }
            };
            if attempt == 2 || delay > Duration::from_secs(10) {
                warn!(
                    retry_in_secs = delay.as_secs(),
                    "TED grant not issued: TED is unavailable or limits the requests"
                );
                return Err(IssuanceFailure { delay });
            }
            tokio::time::sleep(delay).await;
        }
        Err(IssuanceFailure::terminal())
    }
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let retry_at = DateTime::parse_from_rfc2822(value).ok()?;
    Some(
        (retry_at.with_timezone(&Utc) - Utc::now())
            .to_std()
            .unwrap_or_default(),
    )
}

impl Grant {
    /// Whether the grant can still be used for a read, or should be renewed first.
    fn valid_for_read(&self, policy: &DelegationPolicy) -> bool {
        Self::has_read_validity(self.expires_at, policy)
    }

    fn has_read_validity(expires_at: DateTime<Utc>, policy: &DelegationPolicy) -> bool {
        expires_at - Utc::now() >= TimeDelta::seconds(policy.renewal_margin_seconds.into())
    }

    fn from_response(value: TedResponse, policy: &DelegationPolicy) -> Result<Self, Error> {
        if !Self::has_read_validity(value.expiration, policy)
            || [
                &value.access_key_id,
                &value.secret_access_key,
                &value.session_token,
            ]
            .into_iter()
            .any(|secret| secret.trim().is_empty() || secret.chars().any(char::is_control))
        {
            return Err(Error::StacDelegationUnavailable);
        }
        Ok(Self {
            expires_at: value.expiration,
            credentials: S3ReadCredentials {
                access_key: value.access_key_id,
                secret_key: value.secret_access_key,
                session_token: value.session_token,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        datasets::external::stac::delegation::LoginOrigin, error::Result as ServiceResult,
    };
    use async_trait::async_trait;
    use httptest::{Expectation, Server, all_of, matchers::request, responders::json_encoded};
    use oauth2::AccessToken;
    use url::Url;

    #[derive(Debug)]
    struct MockSession {
        id: SessionId,
        token: &'static str,
        renewed: Option<&'static str>,
        refreshes: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl SessionAccess for MockSession {
        fn session_id(&self) -> SessionId {
            self.id
        }

        async fn login_origin(&self, _issuer: &Url) -> ServiceResult<LoginOrigin> {
            Ok(LoginOrigin::Oidc {
                subject: "subject".to_owned(),
            })
        }

        async fn validate(&self) -> ServiceResult<()> {
            Ok(())
        }

        async fn token(&self, rejected: Option<&AccessToken>) -> ServiceResult<AccessToken> {
            use std::sync::atomic::Ordering;
            if rejected.is_some() {
                self.refreshes.fetch_add(1, Ordering::SeqCst);
            }
            let value = if self.refreshes.load(Ordering::SeqCst) == 0 {
                self.token
            } else {
                self.renewed.unwrap_or(self.token)
            };
            Ok(AccessToken::new(value.to_owned()))
        }
    }

    fn test_policy(server: &Server) -> Arc<DelegationPolicy> {
        let policy: DelegationPolicy = serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example/realm",
            "stac_origin": "https://catalog.example/",
            "ted_credentials_url": server.url_str("/api/v1/credentials"),
            "s3_endpoint": "https://storage.example/",
            "s3_buckets": ["data"],
            "duration_seconds": 3600,
        }))
        .unwrap();
        Arc::new(policy)
    }

    fn test_grant_response(access_key: &str) -> httptest::responders::ResponseBuilder<String> {
        json_encoded(serde_json::json!({
            "access_key_id": access_key,
            "secret_access_key": "test-key",
            "session_token": "test-session-token",
            "expiration": Utc::now() + TimeDelta::hours(1),
        }))
    }

    #[tokio::test]
    async fn it_reads_the_error_of_a_ted_rejection_for_the_log() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/rejected")).respond_with(
                httptest::responders::status_code(401).body(
                    serde_json::json!({
                        "code": "DAT-TED-010",
                        "message": format!("token audience\nis not accepted{}", "!".repeat(300)),
                    })
                    .to_string(),
                ),
            ),
        );
        server.expect(
            Expectation::matching(request::method_path("POST", "/not-json"))
                .respond_with(httptest::responders::status_code(403).body("<html>denied</html>")),
        );
        let client = Client::new();

        let response = client
            .post(server.url_str("/rejected"))
            .send()
            .await
            .unwrap();
        let rejection = TedRejection::from_response(response).await;
        assert_eq!(rejection.code, "DAT-TED-010");
        // a log line cannot be split or flooded by the answer
        assert!(
            rejection
                .message
                .starts_with("token audienceis not accepted!")
        );
        assert_eq!(rejection.message.chars().count(), 200);

        let response = client
            .post(server.url_str("/not-json"))
            .send()
            .await
            .unwrap();
        let rejection = TedRejection::from_response(response).await;
        assert!(rejection.code.is_empty() && rejection.message.is_empty());
    }

    #[tokio::test]
    async fn it_issues_once_per_session_and_renews_a_grant_before_it_expires() {
        let server = Server::run();
        for (bearer, keys) in [
            ("session-a", &["access-a", "access-a-renewed"][..]),
            ("session-b", &["access-b"][..]),
        ] {
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("POST", "/api/v1/credentials"),
                    request::headers(httptest::matchers::contains((
                        "authorization",
                        format!("Bearer {bearer}")
                    ))),
                    request::body(httptest::matchers::json_decoded(httptest::matchers::eq(
                        serde_json::json!({"duration_seconds": 3600})
                    ))),
                ])
                .times(keys.len())
                .respond_with(httptest::responders::cycle(
                    keys.iter()
                        .copied()
                        .map(|key| {
                            Box::new(test_grant_response(key))
                                as Box<dyn httptest::responders::Responder>
                        })
                        .collect(),
                )),
            );
        }
        let policy = test_policy(&server);
        let grants = TedGrants::default();
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let a = MockSession {
            id: SessionId::from_u128(1),
            token: "session-a",
            renewed: None,
            refreshes: Default::default(),
        };
        let b = MockSession {
            id: SessionId::from_u128(2),
            token: "session-b",
            renewed: None,
            refreshes: Default::default(),
        };
        let provider_a = DataProviderId::from_u128(1);
        let revision = grants.provider_revision(provider_a);
        let requests = (0..100).map(|_| grants.credentials(&client, &policy, &a, &revision));
        let issued = futures::future::try_join_all(requests).await.unwrap();
        assert!(issued.iter().all(|grant| grant.access_key == "access-a"));
        let b_grant = grants
            .credentials(&client, &policy, &b, &revision)
            .await
            .unwrap();
        assert_eq!(b_grant.access_key, "access-b");
        // Age the cached grant without waiting on the wall clock.
        let key = (a.session_id(), policy.clone(), revision.clone());
        let slot = grants.slots.get(&key).await.unwrap();
        grants
            .grants
            .insert(
                (key, slot.id),
                Arc::new(Grant {
                    credentials: issued[0].clone(),
                    // less than the default renewal margin of five minutes
                    expires_at: Utc::now() + TimeDelta::minutes(4),
                }),
            )
            .await;

        let requests = (0..100).map(|_| grants.credentials(&client, &policy, &a, &revision));
        let renewed = futures::future::try_join_all(requests).await.unwrap();
        assert!(
            renewed
                .iter()
                .all(|grant| grant.access_key == "access-a-renewed")
        );
    }

    #[tokio::test]
    async fn it_revokes_an_in_flight_grant_without_revoking_other_providers() {
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/api/v1/credentials"),
                request::headers(httptest::matchers::contains((
                    "authorization",
                    "Bearer session-b",
                ))),
            ])
            .times(1)
            .respond_with(test_grant_response("unrelated-access")),
        );
        let request_arrived = Arc::new(tokio::sync::Notify::new());
        let (release, wait_for_release) = std::sync::mpsc::channel();
        let wait_for_release = Arc::new(std::sync::Mutex::new(wait_for_release));
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/api/v1/credentials"),
                request::headers(httptest::matchers::contains((
                    "authorization",
                    "Bearer session-race",
                ))),
            ])
            .times(1)
            .respond_with({
                let request_arrived = request_arrived.clone();
                move || {
                    request_arrived.notify_one();
                    wait_for_release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                    test_grant_response("racing-access")
                }
            }),
        );
        let policy = test_policy(&server);
        let grants = TedGrants::default();
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let b = MockSession {
            id: SessionId::from_u128(2),
            token: "session-b",
            renewed: None,
            refreshes: Default::default(),
        };
        let provider_a = DataProviderId::from_u128(1);
        let provider_b = DataProviderId::from_u128(2);
        let revision = grants.provider_revision(provider_a);
        let other_revision = grants.provider_revision(provider_b);
        let other_grant = grants
            .credentials(&client, &policy, &b, &other_revision)
            .await
            .unwrap();
        let racing = MockSession {
            id: SessionId::from_u128(3),
            token: "session-race",
            renewed: None,
            refreshes: Default::default(),
        };
        let issuance = grants.credentials(&client, &policy, &racing, &revision);
        tokio::pin!(issuance);
        tokio::select! {
            arrived = tokio::time::timeout(Duration::from_secs(5), request_arrived.notified()) => {
                arrived.unwrap();
            }
            _ = &mut issuance => panic!("the TED response must still be held"),
        }
        grants.invalidate_provider(provider_a);
        release.send(()).unwrap();
        assert!(issuance.await.is_err());
        // The cached grant keeps the unrelated revision alive across connector eviction.
        let other_id = other_revision.id;
        drop(other_revision);
        let other_revision = grants.provider_revision(provider_b);
        assert_eq!(other_revision.id, other_id);
        assert!(other_revision.is_current());
        assert_eq!(
            grants
                .credentials(&client, &policy, &b, &other_revision)
                .await
                .unwrap()
                .access_key,
            other_grant.access_key
        );
        assert!(
            grants
                .credentials(&client, &policy, &racing, &revision)
                .await
                .is_err()
        );
        let revision = grants.provider_revision(provider_a);
        assert!(revision.is_current());
    }

    #[tokio::test]
    async fn it_refreshes_a_rejected_stac_token_once_and_rejects_other_origins() {
        use super::super::{
            StacRequestRegistry,
            coordinator::StacClient,
            delegation::{AccessMode, ProviderAccess},
        };
        use crate::util::retry::RetryPolicy;
        use httptest::{matchers::contains, responders::status_code};

        let server = Server::run();
        for (bearer, response) in [("expired", 401), ("renewed", 200)] {
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("GET", "/items"),
                    request::headers(contains(("authorization", format!("Bearer {bearer}")))),
                ])
                .times(1)
                .respond_with(status_code(response).body("{}")),
            );
        }
        let policy: DelegationPolicy = serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example/realm",
            "stac_origin": server.url_str("/"),
            "ted_credentials_url": "https://ted.example/api/v1/credentials",
            "s3_endpoint": "https://storage.example/",
            "s3_buckets": ["data"],
            "duration_seconds": 3600,
        }))
        .unwrap();
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let mut client =
            StacClient::new(http, &server.url_str("/"), StacRequestRegistry::new()).unwrap();
        let session = Arc::new(MockSession {
            id: SessionId::from_u128(1),
            token: "expired",
            renewed: Some("renewed"),
            refreshes: Default::default(),
        });
        client.access = Some(ProviderAccess {
            policy: Arc::new(policy),
            mode: AccessMode::Oidc {
                session: session.clone(),
                subject: "subject".to_owned(),
            },
        });
        client
            .execute_json::<serde_json::Value>(
                client.get(server.url_str("/items")),
                &RetryPolicy::new(),
                geoengine_operators::source::gdal_worker_process::noop_read_status_listener()
                    .as_ref(),
            )
            .await
            .unwrap();
        assert_eq!(
            session.refreshes.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert!(
            client
                .execute_json::<serde_json::Value>(
                    client.get("https://another-catalog.invalid/items"),
                    &RetryPolicy::new(),
                    geoengine_operators::source::gdal_worker_process::noop_read_status_listener()
                        .as_ref(),
                )
                .await
                .is_err()
        );
    }

    fn policy_with_margin(renewal_margin_seconds: Option<u32>) -> DelegationPolicy {
        let mut policy = serde_json::json!({
            "issuer": "https://issuer.example/realm",
            "stac_origin": "https://catalog.example/",
            "ted_credentials_url": "https://ted.example/api/v1/credentials",
            "s3_endpoint": "https://storage.example/",
            "s3_buckets": ["data"],
            "duration_seconds": 3600,
        });
        if let Some(margin) = renewal_margin_seconds {
            policy["renewal_margin_seconds"] = margin.into();
        }
        serde_json::from_value(policy).unwrap()
    }

    #[test]
    fn it_rejects_near_expiry_or_incomplete_ted_grants() {
        let response = |expiration, session_token: &str| TedResponse {
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            session_token: session_token.to_owned(),
            expiration,
        };
        let policy = policy_with_margin(None);
        assert_eq!(policy.renewal_margin_seconds, 300);
        assert!(
            Grant::from_response(
                response(Utc::now() + TimeDelta::minutes(4), "token"),
                &policy
            )
            .is_err()
        );
        assert!(
            Grant::from_response(
                response(Utc::now() + TimeDelta::minutes(10), "token"),
                &policy
            )
            .is_ok()
        );
        assert!(
            Grant::from_response(response(Utc::now() + TimeDelta::minutes(10), ""), &policy)
                .is_err()
        );
    }

    #[test]
    fn it_renews_ted_grants_with_the_configured_margin() {
        let policy = policy_with_margin(Some(30));
        let grant = |remaining| Grant {
            credentials: S3ReadCredentials {
                access_key: "key".to_owned(),
                secret_key: "secret".to_owned(),
                session_token: "token".to_owned(),
            },
            expires_at: Utc::now() + remaining,
        };

        assert!(grant(TimeDelta::minutes(1)).valid_for_read(&policy));
        assert!(!grant(TimeDelta::seconds(15)).valid_for_read(&policy));
        assert!(!grant(TimeDelta::minutes(1)).valid_for_read(&policy_with_margin(None)));
    }
}
