use super::auth::TokenResponse;
use crate::config;
use crate::contexts::SessionId;
use moka::future::Cache;
use moka::ops::compute::Op;
use moka::{Entry, Expiry};
use oauth2::{AccessToken, RefreshToken};
use std::future::Future;
use std::time::{Duration, Instant};

/// How a request queries the `WildLIVE!` API.
#[derive(Debug, Clone)]
pub enum WildliveRequestAuth {
    /// Without a token: the portal returns what it shows to the public.
    Anonymous {
        /// Why the login of the user could not be used. `None` if there is no login to use.
        reason: Option<AnonymousReason>,
    },
    /// With the refresh token stored in the connector definition, shared by all its users.
    Connector {
        access_token: AccessToken,
        user: String,
    },
    /// With the `WildLIVE!` login of the user of the session.
    User {
        access_token: AccessToken,
        user: String,
    },
}

impl WildliveRequestAuth {
    pub fn access_token(&self) -> Option<&AccessToken> {
        match self {
            Self::Anonymous { .. } => None,
            Self::Connector { access_token, .. } | Self::User { access_token, .. } => {
                Some(access_token)
            }
        }
    }

    pub fn scope(&self) -> WildliveAuthScope {
        match self {
            Self::Anonymous { .. } => WildliveAuthScope::anonymous(),
            Self::Connector { user, .. } => WildliveAuthScope::connector(user),
            Self::User { user, .. } => WildliveAuthScope::user(user),
        }
    }

    /// Tells the user whose data they see, shown as the description of the projects collection.
    pub fn status_description(&self) -> String {
        match self {
            Self::Anonymous { reason: None } => "Anonymous access to the WildLIVE! portal. \
                 Log in with your WildLIVE! account to see the data you have access to."
                .to_string(),
            Self::Anonymous {
                reason: Some(reason),
            } => format!(
                "Anonymous access to the WildLIVE! portal, \
                 because your WildLIVE! login could not be used ({reason}). \
                 Please log out and log in again."
            ),
            Self::Connector { user, .. } => {
                format!("Access to the WildLIVE! portal as {user}, configured in the connector.")
            }
            Self::User { user, .. } => format!("Access to the WildLIVE! portal as {user}."),
        }
    }
}

/// Why a request falls back to anonymous access although the user is logged in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnonymousReason {
    /// The tokens of the login session could not be read or refreshed.
    LoginUnavailable,
    /// The identity provider did not hand out the `WildLIVE!` tokens of the user, e.g. because
    /// the user did not log in through the `WildLIVE!` portal or that login expired.
    BrokerFailed,
    /// The `WildLIVE!` tokens do not name the user.
    MissingUserName,
}

impl std::fmt::Display for AnonymousReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::LoginUnavailable => "the login session could not be refreshed",
            Self::BrokerFailed => "no valid WildLIVE! login was found for your account",
            Self::MissingUserName => "the WildLIVE! login does not name a user",
        })
    }
}

/// The part of the cached `WildLIVE!` API results a request may see.
///
/// The portal returns different data depending on who asks, so cached results must only be
/// served to requests with the same scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WildliveAuthScope(String);

impl WildliveAuthScope {
    pub fn anonymous() -> Self {
        Self(String::new())
    }

    fn connector(user: &str) -> Self {
        Self(format!("connector:{user}"))
    }

    fn user(user: &str) -> Self {
        Self(format!("user:{user}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenCacheKey {
    /// The tokens of the refresh token stored in the connector definition.
    Connector,
    Session(SessionId),
}

/// `WildLIVE!` tokens per session, so that not every request has to go to the identity provider.
///
/// Requests for the same key wait for each other, so that only one of them asks the identity
/// provider, e.g. when a map with several layers opens.
#[derive(Debug)]
pub struct WildliveTokenCache {
    entries: Cache<TokenCacheKey, CacheEntry>,
    /// Access tokens are renewed this long before they expire, so they are still valid when they
    /// reach the API.
    access_token_expiry_margin: Duration,
}

impl WildliveTokenCache {
    pub fn new(config: &config::WildliveTokenCache) -> Self {
        Self {
            entries: Cache::builder()
                .expire_after(CacheEntryExpiry {
                    anonymous_retry_interval: Duration::from_secs(config.anonymous_retry_secs),
                    non_expiring_tokens_idle_timeout: Duration::from_secs(
                        config.non_expiring_tokens_idle_secs,
                    ),
                })
                .build(),
            access_token_expiry_margin: Duration::from_secs(config.access_token_expiry_margin_secs),
        }
    }
}

/// What a request resolves to, kept until it is of no use anymore.
#[derive(Debug, Clone)]
pub enum CacheEntry {
    /// The tokens of the user of a session.
    Session {
        access_token: AccessToken,
        access_token_valid_until: Instant,
        refresh_token: RefreshToken,
        /// `None` if the refresh token does not expire.
        refresh_token_lifetime: Option<Duration>,
        user: String,
    },
    /// The access token of the refresh token in the connector definition.
    ///
    /// The refresh token that comes with it is not kept: the next refresh uses the one of the
    /// definition again, which is the one that is still there after a restart.
    Connector {
        access_token: AccessToken,
        access_token_valid_until: Instant,
        user: String,
    },
    Anonymous {
        reason: Option<AnonymousReason>,
    },
}

impl CacheEntry {
    pub fn session_tokens(tokens: &TokenResponse, user: String) -> Self {
        Self::Session {
            access_token: tokens.access_token.clone(),
            access_token_valid_until: access_token_valid_until(tokens),
            refresh_token: tokens.refresh_token.clone(),
            // the identity provider answers offline tokens, which do not expire, with 0
            refresh_token_lifetime: (tokens.refresh_expires_in > 0)
                .then(|| Duration::from_secs(tokens.refresh_expires_in)),
            user,
        }
    }

    pub fn connector_tokens(tokens: &TokenResponse, user: String) -> Self {
        Self::Connector {
            access_token: tokens.access_token.clone(),
            access_token_valid_until: access_token_valid_until(tokens),
            user,
        }
    }

    pub fn anonymous(reason: Option<AnonymousReason>) -> Self {
        Self::Anonymous { reason }
    }

    /// Whether requests can use the entry as it is, without asking the identity provider.
    fn is_usable(&self, now: Instant, access_token_expiry_margin: Duration) -> bool {
        match self {
            Self::Session {
                access_token_valid_until,
                ..
            }
            | Self::Connector {
                access_token_valid_until,
                ..
            } => *access_token_valid_until > now + access_token_expiry_margin,
            Self::Anonymous { .. } => true,
        }
    }

    fn into_refresh_token(self) -> Option<RefreshToken> {
        match self {
            Self::Session { refresh_token, .. } => Some(refresh_token),
            Self::Connector { .. } | Self::Anonymous { .. } => None,
        }
    }

    fn request_auth(self) -> WildliveRequestAuth {
        match self {
            Self::Session {
                access_token, user, ..
            } => WildliveRequestAuth::User { access_token, user },
            Self::Connector {
                access_token, user, ..
            } => WildliveRequestAuth::Connector { access_token, user },
            Self::Anonymous { reason } => WildliveRequestAuth::Anonymous { reason },
        }
    }
}

fn access_token_valid_until(tokens: &TokenResponse) -> Instant {
    Instant::now() + Duration::from_secs(tokens.expires_in)
}

/// Drops tokens once their refresh token expired, the access token of the connector once it
/// expired, and failed logins once they may be tried again.
/// Sessions end without notice, so this also drops the entries of ended sessions: tokens whose
/// refresh token does not expire once they were not refreshed for a while.
struct CacheEntryExpiry {
    /// How long a failed or missing login is remembered before it is tried again.
    anonymous_retry_interval: Duration,
    /// How long tokens whose refresh token does not expire (offline tokens) are kept without
    /// being refreshed.
    non_expiring_tokens_idle_timeout: Duration,
}

impl Expiry<TokenCacheKey, CacheEntry> for CacheEntryExpiry {
    fn expire_after_create(
        &self,
        _key: &TokenCacheKey,
        value: &CacheEntry,
        _created_at: Instant,
    ) -> Option<Duration> {
        Some(match value {
            CacheEntry::Session {
                refresh_token_lifetime,
                ..
            } => refresh_token_lifetime.unwrap_or(self.non_expiring_tokens_idle_timeout),
            CacheEntry::Connector {
                access_token_valid_until,
                ..
            } => access_token_valid_until.saturating_duration_since(Instant::now()),
            CacheEntry::Anonymous { .. } => self.anonymous_retry_interval,
        })
    }

    fn expire_after_update(
        &self,
        key: &TokenCacheKey,
        value: &CacheEntry,
        updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        self.expire_after_create(key, value, updated_at)
    }
}

impl WildliveTokenCache {
    /// Returns how requests of the key query the `WildLIVE!` API.
    ///
    /// If there is no usable entry, `resolve` determines it, given the refresh token of the
    /// previous entry if there is one. Concurrent calls for the same key wait for each other, so
    /// `resolve` runs only once and the others use its result. An error is not cached.
    pub async fn get_or_resolve<F, Fut, E>(
        &self,
        key: TokenCacheKey,
        resolve: F,
    ) -> Result<WildliveRequestAuth, E>
    where
        F: FnOnce(Option<RefreshToken>) -> Fut,
        Fut: Future<Output = Result<CacheEntry, E>>,
        E: Send + Sync + 'static,
    {
        let access_token_expiry_margin = self.access_token_expiry_margin;
        let result = self
            .entries
            .entry(key)
            .and_try_compute_with(|entry| async move {
                match entry.map(Entry::into_value) {
                    Some(entry) if entry.is_usable(Instant::now(), access_token_expiry_margin) => {
                        Ok(Op::Nop)
                    }
                    entry => resolve(entry.and_then(CacheEntry::into_refresh_token))
                        .await
                        .map(Op::Put),
                }
            })
            .await?;

        Ok(result
            .into_entry()
            .expect("the entry is either kept or put")
            .into_value()
            .request_auth())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::util::test::TestDefault;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn tokens(expires_in: u64, refresh_expires_in: u64) -> TokenResponse {
        TokenResponse {
            user: Some("alice".to_string()),
            access_token: AccessToken::new("access".to_string()),
            expires_in,
            refresh_token: RefreshToken::new("refresh".to_string()),
            refresh_expires_in,
        }
    }

    #[test]
    fn it_keeps_scopes_apart() {
        let anonymous = WildliveRequestAuth::Anonymous { reason: None };
        let user = WildliveRequestAuth::User {
            access_token: AccessToken::new("token".to_string()),
            user: "alice".to_string(),
        };
        let connector = WildliveRequestAuth::Connector {
            access_token: AccessToken::new("token".to_string()),
            user: "alice".to_string(),
        };

        assert_eq!(anonymous.scope(), WildliveAuthScope::anonymous());
        assert_eq!(user.scope().as_str(), "user:alice");
        assert_eq!(connector.scope().as_str(), "connector:alice");
        assert!(anonymous.access_token().is_none());
        assert_eq!(user.access_token().unwrap().secret(), "token");
    }

    fn token_cache() -> WildliveTokenCache {
        WildliveTokenCache::new(&config::WildliveTokenCache::test_default())
    }

    /// Resolves the key with the given entry and records the refresh token `resolve` got.
    async fn resolve(
        cache: &WildliveTokenCache,
        key: TokenCacheKey,
        entry: CacheEntry,
    ) -> (WildliveRequestAuth, Option<Option<String>>) {
        let mut given_refresh_token = None;
        let auth = cache
            .get_or_resolve(key, async |refresh_token: Option<RefreshToken>| {
                given_refresh_token = Some(refresh_token.map(|token| token.secret().clone()));
                Ok::<_, Infallible>(entry)
            })
            .await
            .unwrap();
        (auth, given_refresh_token)
    }

    #[tokio::test]
    async fn it_caches_tokens_per_key() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));
        let other_session = TokenCacheKey::Session(SessionId::from_u128(2));

        let (auth, resolved) = resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(300, 1800), "alice".to_string()),
        )
        .await;
        assert!(matches!(auth, WildliveRequestAuth::User { user, .. } if user == "alice"));
        assert_eq!(resolved, Some(None));

        // cached, so not resolved again
        let (auth, resolved) = resolve(&cache, session, CacheEntry::anonymous(None)).await;
        assert!(matches!(auth, WildliveRequestAuth::User { user, .. } if user == "alice"));
        assert_eq!(resolved, None);

        let (auth, resolved) = resolve(&cache, other_session, CacheEntry::anonymous(None)).await;
        assert!(matches!(
            auth,
            WildliveRequestAuth::Anonymous { reason: None }
        ));
        assert_eq!(resolved, Some(None));
    }

    #[tokio::test]
    async fn it_refreshes_tokens_that_expire_soon() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        // expires within the margin
        resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(10, 1800), "alice".to_string()),
        )
        .await;

        let (_, resolved) = resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(300, 1800), "alice".to_string()),
        )
        .await;
        assert_eq!(resolved, Some(Some("refresh".to_string())));
    }

    #[tokio::test]
    async fn it_forgets_expired_refresh_tokens() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(0, 1), "alice".to_string()),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(1100)).await;

        let (_, resolved) = resolve(&cache, session, CacheEntry::anonymous(None)).await;
        assert_eq!(resolved, Some(None));
    }

    #[tokio::test]
    async fn it_keeps_refresh_tokens_that_do_not_expire() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        // offline tokens
        resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(0, 0), "alice".to_string()),
        )
        .await;

        let (_, resolved) = resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(300, 0), "alice".to_string()),
        )
        .await;
        assert_eq!(resolved, Some(Some("refresh".to_string())));

        let (auth, resolved) = resolve(&cache, session, CacheEntry::anonymous(None)).await;
        assert!(matches!(auth, WildliveRequestAuth::User { .. }));
        assert_eq!(resolved, None);
    }

    #[tokio::test]
    async fn it_remembers_failed_logins() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        resolve(
            &cache,
            session,
            CacheEntry::anonymous(Some(AnonymousReason::BrokerFailed)),
        )
        .await;

        let (auth, resolved) = resolve(
            &cache,
            session,
            CacheEntry::session_tokens(&tokens(300, 1800), "alice".to_string()),
        )
        .await;
        assert!(matches!(
            auth,
            WildliveRequestAuth::Anonymous {
                reason: Some(AnonymousReason::BrokerFailed)
            }
        ));
        assert_eq!(resolved, None);
    }

    #[tokio::test]
    async fn it_refreshes_the_connector_with_the_refresh_token_of_the_definition() {
        let cache = token_cache();

        // expires within the margin
        let (auth, _) = resolve(
            &cache,
            TokenCacheKey::Connector,
            CacheEntry::connector_tokens(&tokens(10, 1800), "alice".to_string()),
        )
        .await;
        assert!(matches!(auth, WildliveRequestAuth::Connector { user, .. } if user == "alice"));

        // no cached refresh token, so the one of the definition is used
        let (_, resolved) = resolve(
            &cache,
            TokenCacheKey::Connector,
            CacheEntry::connector_tokens(&tokens(300, 1800), "alice".to_string()),
        )
        .await;
        assert_eq!(resolved, Some(None));
    }

    #[tokio::test]
    async fn it_does_not_cache_errors() {
        let cache = token_cache();

        let result = cache
            .get_or_resolve(TokenCacheKey::Connector, async |_| Err("unreachable"))
            .await;
        assert!(result.is_err());

        let (_, resolved) = resolve(
            &cache,
            TokenCacheKey::Connector,
            CacheEntry::connector_tokens(&tokens(300, 1800), "alice".to_string()),
        )
        .await;
        assert_eq!(resolved, Some(None));
    }

    #[tokio::test]
    async fn it_resolves_concurrent_requests_once() {
        let cache = token_cache();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));
        let resolutions = AtomicUsize::new(0);

        let request = || {
            cache.get_or_resolve(session, async |_| {
                resolutions.fetch_add(1, Ordering::SeqCst);
                // the other requests arrive while the identity provider answers
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok::<_, Infallible>(CacheEntry::session_tokens(
                    &tokens(300, 1800),
                    "alice".to_string(),
                ))
            })
        };

        let results = futures::future::join_all((0..4).map(|_| request())).await;

        assert_eq!(resolutions.load(Ordering::SeqCst), 1);
        for result in results {
            assert!(matches!(result, Ok(WildliveRequestAuth::User { .. })));
        }
    }
}
