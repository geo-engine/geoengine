use super::delegation::{DelegationPolicy, S3ReadCredentials, SessionAccess};
use crate::contexts::SessionId;
use crate::error::Error;
use chrono::{DateTime, TimeDelta, Utc};
use moka::{future::Cache, policy::EvictionPolicy};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use std::{
    collections::VecDeque,
    sync::{Arc, PoisonError},
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
use tracing::{debug, warn};

type GrantKey = (SessionId, Arc<DelegationPolicy>);

/// Coalesces the issuances of one grant and holds the backoff after a failed one.
#[derive(Default)]
struct GrantSlot {
    retry_after: Mutex<Option<Instant>>,
}

/// How many (session, policy) pairs the slot and the grant cache each hold.
const GRANT_CACHE_CAPACITY: u64 = 2048;

/// How many ended sessions are remembered to stop their in-flight issuances.
const ENDED_SESSIONS_CAPACITY: usize = 4096;

/// The sessions that ended, so that an issuance that was in flight cannot publish or return a
/// grant for one. Being evicted from the caches does not end a session.
#[derive(Default)]
struct EndedSessions {
    /// How many sessions have ended so far.
    count: u64,
    /// The most recently ended sessions, newest last.
    recent: VecDeque<SessionId>,
}

impl EndedSessions {
    fn end(&mut self, session: SessionId) {
        self.count += 1;
        if self.recent.len() == ENDED_SESSIONS_CAPACITY {
            self.recent.pop_front();
        }
        self.recent.push_back(session);
    }

    /// Whether `session` has ended, given that `count` sessions had ended when its read started.
    /// If more sessions ended since then than are remembered, it may have been among them.
    fn has_ended(&self, session: SessionId, count: u64) -> bool {
        usize::try_from(self.count - count).map_or(true, |since| since > self.recent.len())
            || self.recent.contains(&session)
    }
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
    grants: Cache<GrantKey, Arc<Grant>>,
    ended: Arc<std::sync::Mutex<EndedSessions>>,
}

impl std::fmt::Debug for TedGrants {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TedGrants").finish_non_exhaustive()
    }
}

impl Default for TedGrants {
    fn default() -> Self {
        Self::with_capacity(GRANT_CACHE_CAPACITY)
    }
}

struct Grant {
    credentials: S3ReadCredentials,
    expires_at: DateTime<Utc>,
}

struct GrantExpiry;

impl moka::Expiry<GrantKey, Arc<Grant>> for GrantExpiry {
    fn expire_after_create(
        &self,
        _: &GrantKey,
        grant: &Arc<Grant>,
        _: Instant,
    ) -> Option<Duration> {
        Some((grant.expires_at - Utc::now()).to_std().unwrap_or_default())
    }

    fn expire_after_update(
        &self,
        key: &GrantKey,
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

impl TedGrants {
    /// Least recently used entries are evicted once the caches are full; unlike moka's default
    /// admission policy, LRU never drops the fresh entry of a session that has just started
    /// reading. Eviction only costs another TED exchange, it never fails a read.
    fn with_capacity(capacity: u64) -> Self {
        Self {
            slots: Cache::builder()
                .max_capacity(capacity)
                .eviction_policy(EvictionPolicy::lru())
                .time_to_idle(Duration::from_mins(10))
                .support_invalidation_closures()
                .build(),
            grants: Cache::builder()
                .max_capacity(capacity)
                .eviction_policy(EvictionPolicy::lru())
                .time_to_idle(Duration::from_mins(10))
                .expire_after(GrantExpiry)
                .support_invalidation_closures()
                .build(),
            ended: Arc::default(),
        }
    }

    fn ended_sessions(&self) -> std::sync::MutexGuard<'_, EndedSessions> {
        self.ended.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn invalidate_session(&self, session: SessionId) {
        // Recorded before the grants are dropped, so that a grant that an in-flight issuance
        // publishes afterwards is retracted by it.
        self.ended_sessions().end(session);
        let _ = self
            .slots
            .invalidate_entries_if(move |(id, _), _| *id == session);
        let _ = self
            .grants
            .invalidate_entries_if(move |(id, _), _| *id == session);
    }

    pub async fn credentials(
        &self,
        client: &Client,
        policy: &Arc<DelegationPolicy>,
        session: &dyn SessionAccess,
    ) -> Result<S3ReadCredentials, Error> {
        let unavailable = Error::StacDelegationUnavailable;
        let key = (session.session_id(), policy.clone());
        let ended_before = self.ended_sessions().count;
        let has_ended = || self.ended_sessions().has_ended(key.0, ended_before);
        let slot = self
            .slots
            .get_with(key.clone(), async { Arc::default() })
            .await;
        let mut retry_after = slot.retry_after.lock().await;

        session
            .validate()
            .await
            .map_err(|_| Error::StacDelegationUnavailable)?;
        let cached = self.grants.get(&key).await;
        // A grant read after the session ended may have been published by an in-flight issuance.
        if has_ended() {
            return Err(unavailable);
        }
        if let Some(grant) = cached
            && grant.valid_for_read(policy)
        {
            return Ok(grant.credentials.clone());
        }
        if retry_after.is_some_and(|until| Instant::now() < until) {
            debug!("TED grant not requested: waiting after a failed issuance");
            return Err(unavailable);
        }

        let issued = match Self::issue(client, policy, session).await {
            Ok(issued) => Arc::new(issued),
            Err(error) => {
                *retry_after = Instant::now().checked_add(error.delay);
                return Err(unavailable);
            }
        };
        // A session that ended during the issuance cannot publish into the cache.
        if has_ended() || session.validate().await.is_err() || !issued.valid_for_read(policy) {
            return Err(unavailable);
        }
        self.grants.insert(key.clone(), issued.clone()).await;
        if session.validate().await.is_err() || has_ended() || !issued.valid_for_read(policy) {
            self.grants.invalidate(&key).await;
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
        let requests = (0..100).map(|_| grants.credentials(&client, &policy, &a));
        let issued = futures::future::try_join_all(requests).await.unwrap();
        assert!(issued.iter().all(|grant| grant.access_key == "access-a"));
        let b_grant = grants.credentials(&client, &policy, &b).await.unwrap();
        assert_eq!(b_grant.access_key, "access-b");
        // Age the cached grant without waiting on the wall clock.
        grants
            .grants
            .insert(
                (a.session_id(), policy.clone()),
                Arc::new(Grant {
                    credentials: issued[0].clone(),
                    // less than the default renewal margin of five minutes
                    expires_at: Utc::now() + TimeDelta::minutes(4),
                }),
            )
            .await;

        let requests = (0..100).map(|_| grants.credentials(&client, &policy, &a));
        let renewed = futures::future::try_join_all(requests).await.unwrap();
        assert!(
            renewed
                .iter()
                .all(|grant| grant.access_key == "access-a-renewed")
        );
    }

    #[tokio::test]
    async fn it_drops_an_in_flight_grant_of_an_ended_session_without_dropping_other_sessions() {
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
        let other_grant = grants.credentials(&client, &policy, &b).await.unwrap();
        let racing = MockSession {
            id: SessionId::from_u128(3),
            token: "session-race",
            renewed: None,
            refreshes: Default::default(),
        };
        let issuance = grants.credentials(&client, &policy, &racing);
        tokio::pin!(issuance);
        tokio::select! {
            arrived = tokio::time::timeout(Duration::from_secs(5), request_arrived.notified()) => {
                arrived.unwrap();
            }
            _ = &mut issuance => panic!("the TED response must still be held"),
        }
        grants.invalidate_session(racing.session_id());
        release.send(()).unwrap();
        assert!(issuance.await.is_err());
        // the grant of the other session stays cached
        assert_eq!(
            grants
                .credentials(&client, &policy, &b)
                .await
                .unwrap()
                .access_key,
            other_grant.access_key
        );
    }

    #[tokio::test]
    async fn it_issues_once_for_a_new_session_when_the_caches_are_full() {
        const CAPACITY: u64 = 64;
        let server = Server::run();
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/api/v1/credentials"),
                request::headers(httptest::matchers::contains((
                    "authorization",
                    "Bearer session-full",
                ))),
            ])
            .times(..)
            .respond_with(test_grant_response("full-access")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/api/v1/credentials"),
                request::headers(httptest::matchers::contains((
                    "authorization",
                    "Bearer session-new",
                ))),
            ])
            .times(1)
            .respond_with(test_grant_response("new-access")),
        );
        let policy = test_policy(&server);
        let grants = TedGrants::with_capacity(CAPACITY);
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let full_sessions: Vec<_> = (0..2 * CAPACITY)
            .map(|i| MockSession {
                id: SessionId::from_u128(100 + u128::from(i)),
                token: "session-full",
                renewed: None,
                refreshes: Default::default(),
            })
            .collect();
        // frequently used sessions beyond the capacity
        for _ in 0..5 {
            for session in &full_sessions {
                grants.credentials(&client, &policy, session).await.unwrap();
            }
        }
        grants.slots.run_pending_tasks().await;
        grants.grants.run_pending_tasks().await;
        assert_eq!(grants.slots.entry_count(), CAPACITY);
        assert_eq!(grants.grants.entry_count(), CAPACITY);

        let new = MockSession {
            id: SessionId::from_u128(1),
            token: "session-new",
            renewed: None,
            refreshes: Default::default(),
        };
        let key = (new.session_id(), policy.clone());
        let read = || async {
            let credentials = grants.credentials(&client, &policy, &new).await;
            // the maintenance of a full cache runs while other reads are in flight
            grants.slots.run_pending_tasks().await;
            grants.grants.run_pending_tasks().await;
            credentials
        };
        assert_eq!(read().await.unwrap().access_key, "new-access");
        // the maintenance of a full cache does not drop the fresh slot and grant
        assert!(grants.slots.contains_key(&key));
        assert!(grants.grants.contains_key(&key));

        let issued = futures::future::try_join_all((0..100).map(|_| read()))
            .await
            .unwrap();
        assert!(issued.iter().all(|grant| grant.access_key == "new-access"));
        // the other sessions only lose their cache entries, not their reads
        for session in &full_sessions {
            grants.credentials(&client, &policy, session).await.unwrap();
        }
    }

    #[test]
    fn it_treats_sessions_as_ended_when_it_lost_track_of_logouts() {
        let mut ended = EndedSessions::default();
        let (active, other) = (SessionId::from_u128(1), SessionId::from_u128(2));
        ended.end(other);
        let started = ended.count;
        assert!(!ended.has_ended(active, started));
        assert!(ended.has_ended(other, started));
        for _ in 0..ENDED_SESSIONS_CAPACITY {
            ended.end(other);
        }
        assert!(!ended.has_ended(active, started));
        ended.end(other);
        // the logout of `active` may have been forgotten
        assert!(ended.has_ended(active, started));
        assert!(!ended.has_ended(active, ended.count));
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
