use super::auth::TokenResponse;
use crate::contexts::SessionId;
use oauth2::{AccessToken, RefreshToken};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How long a failed or missing login is remembered before it is tried again.
const ANONYMOUS_RETRY_INTERVAL: Duration = Duration::from_mins(1);

/// Access tokens are renewed this long before they expire, so they are still valid when they
/// reach the API.
const ACCESS_TOKEN_EXPIRY_MARGIN: Duration = Duration::from_secs(30);

/// How a request queries the `WildLIVE!` API.
#[derive(Debug, Clone)]
pub enum WildliveRequestAuth {
    /// Without a token: the portal returns data in reduced resolution.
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
            Self::Anonymous { reason: None } => {
                "Anonymous access to the WildLIVE! portal: data is shown in reduced resolution. \
                 Log in with your WildLIVE! account to see the data you have access to."
                    .to_string()
            }
            Self::Anonymous {
                reason: Some(reason),
            } => format!(
                "Anonymous access to the WildLIVE! portal: data is shown in reduced resolution, \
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
#[derive(Debug, Default)]
pub struct WildliveTokenCache {
    entries: Mutex<HashMap<TokenCacheKey, CacheEntry>>,
}

#[derive(Debug, Clone)]
enum CacheEntry {
    Tokens {
        access_token: AccessToken,
        access_token_valid_until: Instant,
        refresh_token: RefreshToken,
        refresh_token_valid_until: Instant,
        user: String,
    },
    Anonymous {
        reason: Option<AnonymousReason>,
        until: Instant,
    },
}

impl CacheEntry {
    fn is_outdated(&self, now: Instant) -> bool {
        match self {
            Self::Tokens {
                refresh_token_valid_until,
                ..
            } => *refresh_token_valid_until <= now,
            Self::Anonymous { until, .. } => *until <= now,
        }
    }
}

/// What the cache knows about a key.
#[derive(Debug)]
pub enum CachedTokens {
    Valid {
        access_token: AccessToken,
        user: String,
    },
    Anonymous {
        reason: Option<AnonymousReason>,
    },
    /// The access token expired, but the refresh token may still be valid.
    Refreshable {
        refresh_token: RefreshToken,
    },
    Missing,
}

impl WildliveTokenCache {
    pub fn get(&self, key: TokenCacheKey) -> CachedTokens {
        let now = Instant::now();
        let entries = self.entries.lock().expect("lock should not be poisoned");

        match entries.get(&key) {
            Some(entry) if entry.is_outdated(now) => CachedTokens::Missing,
            Some(CacheEntry::Tokens {
                access_token,
                access_token_valid_until,
                user,
                ..
            }) if *access_token_valid_until > now + ACCESS_TOKEN_EXPIRY_MARGIN => {
                CachedTokens::Valid {
                    access_token: access_token.clone(),
                    user: user.clone(),
                }
            }
            Some(CacheEntry::Tokens { refresh_token, .. }) => CachedTokens::Refreshable {
                refresh_token: refresh_token.clone(),
            },
            Some(CacheEntry::Anonymous { reason, .. }) => {
                CachedTokens::Anonymous { reason: *reason }
            }
            None => CachedTokens::Missing,
        }
    }

    pub fn insert_tokens(&self, key: TokenCacheKey, tokens: &TokenResponse, user: String) {
        let now = Instant::now();
        self.insert(
            key,
            CacheEntry::Tokens {
                access_token: tokens.access_token.clone(),
                access_token_valid_until: now + Duration::from_secs(tokens.expires_in),
                refresh_token: tokens.refresh_token.clone(),
                refresh_token_valid_until: now + Duration::from_secs(tokens.refresh_expires_in),
                user,
            },
        );
    }

    pub fn insert_anonymous(&self, key: TokenCacheKey, reason: Option<AnonymousReason>) {
        self.insert(
            key,
            CacheEntry::Anonymous {
                reason,
                until: Instant::now() + ANONYMOUS_RETRY_INTERVAL,
            },
        );
    }

    fn insert(&self, key: TokenCacheKey, entry: CacheEntry) {
        let now = Instant::now();
        let mut entries = self.entries.lock().expect("lock should not be poisoned");

        // sessions end without notice, so drop their entries once they are of no use anymore
        entries.retain(|_, entry| !entry.is_outdated(now));

        entries.insert(key, entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn it_caches_tokens_per_key() {
        let cache = WildliveTokenCache::default();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));
        let other_session = TokenCacheKey::Session(SessionId::from_u128(2));

        cache.insert_tokens(session, &tokens(300, 1800), "alice".to_string());

        assert!(matches!(
            cache.get(session),
            CachedTokens::Valid { user, .. } if user == "alice"
        ));
        assert!(matches!(cache.get(other_session), CachedTokens::Missing));
        assert!(matches!(
            cache.get(TokenCacheKey::Connector),
            CachedTokens::Missing
        ));
    }

    #[test]
    fn it_refreshes_tokens_that_expire_soon() {
        let cache = WildliveTokenCache::default();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        // expires within the margin
        cache.insert_tokens(session, &tokens(10, 1800), "alice".to_string());

        assert!(matches!(
            cache.get(session),
            CachedTokens::Refreshable { refresh_token } if refresh_token.secret() == "refresh"
        ));
    }

    #[test]
    fn it_forgets_expired_refresh_tokens() {
        let cache = WildliveTokenCache::default();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        cache.insert_tokens(session, &tokens(0, 0), "alice".to_string());
        assert!(matches!(cache.get(session), CachedTokens::Missing));

        // and drops it on the next insert
        cache.insert_anonymous(TokenCacheKey::Connector, None);
        assert_eq!(cache.entries.lock().unwrap().len(), 1);
    }

    #[test]
    fn it_remembers_failed_logins() {
        let cache = WildliveTokenCache::default();
        let session = TokenCacheKey::Session(SessionId::from_u128(1));

        cache.insert_anonymous(session, Some(AnonymousReason::BrokerFailed));

        assert!(matches!(
            cache.get(session),
            CachedTokens::Anonymous {
                reason: Some(AnonymousReason::BrokerFailed)
            }
        ));
    }
}
