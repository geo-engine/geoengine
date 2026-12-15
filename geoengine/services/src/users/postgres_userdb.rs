use crate::{
    api::handlers::users::UsageSummaryGranularity,
    contexts::{ApplicationContext, PostgresContext, PostgresDb, SessionId},
    error::{self, Error, Result},
    permissions::{Role, RoleDescription, RoleId, TxPermissionDb},
    projects::{ProjectId, STRectangle},
    quota::{ComputationId, ComputationQuota, DataUsage, DataUsageSummary, OperatorQuota},
    users::{
        SessionTokenStore, StoredOidcTokens, User, UserCredentials, UserDb, UserId, UserInfo,
        UserRegistration, UserSession,
        oidc::{FlatMaybeEncryptedOidcTokens, OidcManager, OidcTokens, UserClaims},
        userdb::{
            Bb8RoleDbError, CannotRevokeRoleThatIsNotAssignedRoleDbError, PermissionDbRoleDbError,
            PostgresRoleDbError, RoleDb, RoleDbError, RoleIdDoesNotExistRoleDbError, UserAuth,
        },
    },
    util::{Identifier, encryption::MaybeEncryptedBytes, postgres::PostgresErrorExt},
};
use async_trait::async_trait;
use bb8_postgres::{
    PostgresConnectionManager, bb8::Pool, tokio_postgres::Socket,
    tokio_postgres::tls::MakeTlsConnect, tokio_postgres::tls::TlsConnect,
};
use geoengine_operators::meta::quota::ComputationUnit;
use oauth2::AccessToken;
use pwhash::bcrypt;
use snafu::{ResultExt, ensure};
use tokio_postgres::Transaction;
use uuid::Uuid;

#[async_trait]
impl<Tls> UserAuth for PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // TODO: clean up expired sessions?

    async fn register_user(&self, user: UserRegistration) -> Result<UserId> {
        let mut conn = self.pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        let user = User::from(user);

        let stmt = tx
            .prepare("INSERT INTO roles (id, name) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user.id, &user.email])
            .await
            .map_unique_violation("roles", "name", || error::Error::Duplicate {
                reason: "E-mail already exists".to_string(),
            })?;

        let stmt = tx
            .prepare(
                "INSERT INTO users (id, email, password_hash, real_name, quota_available, active) VALUES ($1, $2, $3, $4, $5, $6);",
            )
            .await?;

        let quota_available =
            crate::config::get_config_element::<crate::config::Quota>()?.initial_credits;

        tx.execute(
            &stmt,
            &[
                &user.id,
                &user.email,
                &user.password_hash,
                &user.real_name,
                &quota_available,
                &user.active,
            ],
        )
        .await?;

        let stmt = tx
            .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user.id, &user.id]).await?;

        let stmt = tx
            .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user.id, &Role::registered_user_role_id()])
            .await?;

        tx.commit().await?;

        Ok(user.id)
    }

    async fn create_anonymous_session(&self) -> Result<UserSession> {
        let mut conn = self.pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        let user_id = UserId::new();

        let stmt = tx
            .prepare("INSERT INTO roles (id, name) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user_id, &format!("anonymous_user_{user_id}")])
            .await?;

        let quota_available =
            crate::config::get_config_element::<crate::config::Quota>()?.initial_credits;

        let stmt = tx
            .prepare("INSERT INTO users (id, quota_available, active) VALUES ($1, $2, TRUE);")
            .await?;

        tx.execute(&stmt, &[&user_id, &quota_available]).await?;

        let stmt = tx
            .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user_id, &user_id]).await?;

        let stmt = tx
            .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
            .await?;
        tx.execute(&stmt, &[&user_id, &Role::anonymous_role_id()])
            .await?;

        // Normal mode, a new session ID is generated for each anonymous session
        let session_id = SessionId::new();

        // TODO: load from config
        let session_duration = chrono::Duration::days(30);
        let row = tx
            .query_one(
                "
                INSERT INTO 
                    sessions (id, user_id, created, valid_until) 
                VALUES 
                    ($1, $2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP + make_interval(secs:=$3))
                RETURNING 
                    created, valid_until;
                ",
                &[
                    &session_id,
                    &user_id,
                    &(session_duration.num_seconds() as f64),
                ],
            )
            .await?;

        tx.commit().await?;

        Ok(UserSession {
            id: session_id,
            user: UserInfo {
                id: user_id,
                email: None,
                real_name: None,
            },
            created: row.get(0),
            valid_until: row.get(1),
            project: None,
            view: None,
            roles: vec![user_id.into(), Role::anonymous_role_id()],
        })
    }

    async fn login(&self, user_credentials: UserCredentials) -> Result<UserSession> {
        let mut conn = self.pool.get().await?;

        let tx = conn.build_transaction().start().await?;

        let stmt = tx
            .prepare("SELECT id, password_hash, email, real_name FROM users WHERE email = $1;")
            .await?;

        let row = tx
            .query_one(&stmt, &[&user_credentials.email])
            .await
            .map_err(|_error| error::Error::LoginFailed)?;

        let user_id = UserId(row.get(0));
        let password_hash = row.get(1);
        let email = row.get(2);
        let real_name = row.get(3);

        if bcrypt::verify(user_credentials.password, password_hash) {
            let session_id = SessionId::new();

            // TODO: load from config
            let session_duration = chrono::Duration::days(30);

            let row = tx
                .query_one(
                    "
                    INSERT INTO 
                        sessions (id, user_id, created, valid_until) 
                    VALUES 
                        ($1, $2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP + make_interval(secs:=$3))
                    RETURNING 
                        created, valid_until;
                    ",
                    &[
                        &session_id,
                        &user_id,
                        &(session_duration.num_seconds() as f64),
                    ],
                )
                .await?;

            let stmt = tx
                .prepare("SELECT role_id FROM user_roles WHERE user_id = $1;")
                .await?;

            let rows = tx
                .query(&stmt, &[&user_id])
                .await
                .map_err(|_error| error::Error::LoginFailed)?;

            tx.commit().await?;

            let roles = rows.into_iter().map(|row| row.get(0)).collect();

            Ok(UserSession {
                id: session_id,
                user: UserInfo {
                    id: user_id,
                    email,
                    real_name,
                },
                created: row.get(0),
                valid_until: row.get(1),
                project: None,
                view: None,
                roles,
            })
        } else {
            Err(error::Error::LoginFailed)
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn login_external(
        &self,
        user: UserClaims,
        oidc_tokens: OidcTokens,
    ) -> Result<UserSession> {
        let mut conn = self.pool.get().await?;
        let tx = conn.build_transaction().start().await?;

        let stmt = tx
            .prepare("SELECT id, external_id, email, real_name FROM external_users WHERE external_id = $1;")
            .await?;

        let row = tx
            .query_opt(&stmt, &[&user.external_id.to_string()])
            .await
            .map_err(|_error| error::Error::LoginFailed)?;

        let user_id = match row {
            Some(row) => UserId(row.get(0)),
            None => {
                let user_id = UserId::new();

                let stmt = tx
                    .prepare("INSERT INTO roles (id, name) VALUES ($1, $2);")
                    .await?;
                tx.execute(&stmt, &[&user_id, &user.email]).await?;

                let quota_available =
                    crate::config::get_config_element::<crate::config::Quota>()?.initial_credits;

                //TODO: A user might be able to login without external login using this (internal) id. Would be a problem with anonymous users as well.
                let stmt = tx
                    .prepare(
                        "INSERT INTO users (id, quota_available, active) VALUES ($1, $2, TRUE);",
                    )
                    .await?;
                tx.execute(&stmt, &[&user_id, &quota_available]).await?;

                let stmt = tx
                    .prepare(
                        "INSERT INTO external_users (id, external_id, email, real_name, active) VALUES ($1, $2, $3, $4, $5);",
                    )
                    .await?;

                tx.execute(
                    &stmt,
                    &[
                        &user_id,
                        &user.external_id.to_string(),
                        &user.email,
                        &user.real_name,
                        &true,
                    ],
                )
                .await?;

                let stmt = tx
                    .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
                    .await?;
                tx.execute(&stmt, &[&user_id, &user_id]).await?;

                let stmt = tx
                    .prepare("INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2);")
                    .await?;
                tx.execute(&stmt, &[&user_id, &Role::registered_user_role_id()])
                    .await?;

                user_id
            }
        };

        let session_id = SessionId::new();

        let row = tx
            .query_one(
                "
                INSERT INTO 
                    sessions (id, user_id, created, valid_until) 
                VALUES 
                    ($1, $2, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP + make_interval(secs:=$3))
                RETURNING 
                    created, valid_until;
                ",
                &[
                    &session_id,
                    &user_id,
                    &(oidc_tokens.expires_in.num_seconds() as f64),
                ],
            )
            .await?;

        self.store_oidc_session_tokens(session_id, oidc_tokens, &tx)
            .await?;

        let stmt = tx
            .prepare("SELECT role_id FROM user_roles WHERE user_id = $1;")
            .await?;

        let rows = tx
            .query(&stmt, &[&user_id])
            .await
            .map_err(|_error| error::Error::LoginFailed)?;

        let roles = rows.into_iter().map(|row| row.get(0)).collect();

        tx.commit().await?;

        Ok(UserSession {
            id: session_id,
            user: UserInfo {
                id: user_id,
                email: Some(user.email.clone()),
                real_name: Some(user.real_name.clone()),
            },
            created: row.get(0),
            valid_until: row.get(1),
            project: None,
            view: None,
            roles,
        })
    }

    async fn user_session_by_id(&self, session: SessionId) -> Result<UserSession> {
        let mut conn = self.pool.get().await?;

        let stmt = conn
            .prepare(
                "
            SELECT 
                u.id,   
                COALESCE(u.email, eu.email) AS email,
                COALESCE(u.real_name, eu.real_name) AS real_name,
                s.created, 
                s.valid_until, 
                s.project_id,
                s.view,
                clock_timestamp() < s.valid_until AS valid_session
            FROM
                sessions s
                    JOIN users u ON (s.user_id = u.id)
                    LEFT JOIN external_users eu ON (u.id = eu.id)
                    LEFT JOIN oidc_session_tokens t ON (s.id = t.session_id)
            WHERE s.id = $1
                AND (eu.id IS NULL OR t.session_id IS NOT NULL)
                AND (clock_timestamp() < s.valid_until OR t.refresh_token IS NOT NULL);",
            )
            .await?;

        let row = conn
            .query_one(&stmt, &[&session])
            .await
            .map_err(|_error| error::Error::InvalidSession)?;

        let valid_session: bool = row.get(7);

        let valid_until = if valid_session {
            row.get(4)
        } else {
            tracing::debug!("Session expired, trying to extend");
            drop(conn);
            let (_, expiration) = self
                .resolve_session_token(session, false, None)
                .await
                .map_err(|_| Error::InvalidSession)?;
            conn = self.pool.get().await?;
            expiration
        };

        let mut session = UserSession {
            id: session,
            user: UserInfo {
                id: row.get(0),
                email: row.get(1),
                real_name: row.get(2),
            },
            created: row.get(3),
            valid_until,
            project: row.get::<usize, Option<Uuid>>(5).map(ProjectId),
            view: row.get(6),
            roles: vec![],
        };

        let stmt = conn
            .prepare(
                "
            SELECT role_id FROM user_roles WHERE user_id = $1;
            ",
            )
            .await?;

        let rows = conn.query(&stmt, &[&session.user.id]).await?;

        session.roles = rows.into_iter().map(|row| row.get(0)).collect();

        Ok(session)
    }
}

#[async_trait]
impl<Tls> SessionTokenStore for PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn store_oidc_session_tokens(
        &self,
        session: SessionId,
        oidc_tokens: OidcTokens,
        tx: &Transaction<'_>,
    ) -> Result<StoredOidcTokens> {
        let flat_tokens: FlatMaybeEncryptedOidcTokens = self
            .oidc_manager()
            .maybe_encrypt_tokens(&oidc_tokens)?
            .into();

        let stmt = tx
            .prepare(
                "
                INSERT INTO oidc_session_tokens
                    (session_id, access_token, access_token_encryption_nonce, access_token_valid_until, refresh_token, refresh_token_encryption_nonce)
                VALUES
                    ($1, $2, $3, CURRENT_TIMESTAMP + make_interval(secs:=$4), $5, $6)
                RETURNING
                    access_token_valid_until;
                ;"
            )
            .await?;

        let db_valid_until = tx
            .query_one(
                &stmt,
                &[
                    &session,
                    &flat_tokens.access_token_value,
                    &flat_tokens.access_token_nonce,
                    &(oidc_tokens.expires_in.num_seconds() as f64),
                    &flat_tokens.refresh_token_value,
                    &flat_tokens.refresh_token_nonce,
                ],
            )
            .await?
            .get(0);

        Ok(StoredOidcTokens {
            oidc_tokens,
            db_valid_until,
        })
    }

    async fn get_access_token(&self, session: SessionId) -> Result<AccessToken> {
        self.access_token_for_dispatch(session, None).await
    }
}

impl<Tls> PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    pub(crate) async fn access_token_for_dispatch(
        &self,
        session: SessionId,
        rejected: Option<&AccessToken>,
    ) -> Result<AccessToken> {
        self.resolve_session_token(session, true, rejected)
            .await
            .map(|(token, _)| token)
    }

    async fn resolve_session_token(
        &self,
        session: SessionId,
        use_margin: bool,
        rejected: Option<&AccessToken>,
    ) -> Result<(AccessToken, geoengine_datatypes::primitives::DateTime)> {
        resolve_session_token(
            &self.pool,
            self.oidc_manager(),
            session,
            use_margin,
            rejected,
        )
        .await
    }
}

/// Returns the identity provider's access token of the session and when it expires, refreshing
/// it if necessary and extending the session accordingly.
async fn resolve_session_token<Tls>(
    pool: &Pool<PostgresConnectionManager<Tls>>,
    oidc_manager: &OidcManager,
    session: SessionId,
    use_margin: bool,
    rejected: Option<&AccessToken>,
) -> Result<(AccessToken, geoengine_datatypes::primitives::DateTime)>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    match stored_session_token(pool, oidc_manager, session, use_margin, rejected).await? {
        StoredSessionToken::Usable(token, expiration) => Ok((token, expiration)),
        StoredSessionToken::Missing => Err(Error::InvalidSession),
        StoredSessionToken::NeedsRefresh => {
            refresh_session_token(pool, oidc_manager, session, use_margin, rejected).await
        }
    }
}

enum StoredSessionToken {
    /// The session has no identity provider tokens or does not exist.
    Missing,
    Usable(AccessToken, geoengine_datatypes::primitives::DateTime),
    NeedsRefresh,
}

/// Reads the session's access token with one short query and without locking the session, so
/// that callers with a valid token neither wait for each other nor for a refresh in progress.
async fn stored_session_token<Tls>(
    pool: &Pool<PostgresConnectionManager<Tls>>,
    manager: &OidcManager,
    session: SessionId,
    use_margin: bool,
    rejected: Option<&AccessToken>,
) -> Result<StoredSessionToken>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let row = pool
        .get()
        .await?
        .query_opt(
            SESSION_TOKEN_QUERY,
            &[&session, &ACCESS_TOKEN_REFRESH_MARGIN_SECONDS],
        )
        .await?;
    let Some(row) = row else {
        return Ok(StoredSessionToken::Missing);
    };
    Ok(
        match usable_session_token(manager, &row, use_margin, rejected)? {
            Some((token, expiration)) => StoredSessionToken::Usable(token, expiration),
            None => StoredSessionToken::NeedsRefresh,
        },
    )
}

/// Refreshes the session's access token unless a concurrent caller, possibly on another
/// replica, already did.
async fn refresh_session_token<Tls>(
    pool: &Pool<PostgresConnectionManager<Tls>>,
    oidc_manager: &OidcManager,
    session: SessionId,
    use_margin: bool,
    rejected: Option<&AccessToken>,
) -> Result<(AccessToken, geoengine_datatypes::primitives::DateTime)>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let pool = pool.clone();
    let manager = oidc_manager.clone();
    let rejected = rejected.cloned();
    // Once the issuer rotates a refresh token, persist it even if the request
    // that needed credentials was cancelled while waiting for the response.
    tokio::spawn(async move {
        // Callers of this process wait here without a connection; the row lock
        // below only guards against other replicas.
        let _refresh = manager.lock_session_refresh(session).await;
        let mut conn = pool.get().await?;
        let tx = conn.transaction().await?;
        let result =
            resolve_oidc_session_token(&manager, session, &tx, use_margin, rejected.as_ref())
                .await?;
        tx.commit().await?;
        Ok(result)
    })
    .await
    .map_err(|_| Error::InvalidSession)?
}

/// Seconds before expiry from which an access token is refreshed if it has a refresh token, so
/// that it does not expire while it is used, e.g. during a credential exchange. Identity
/// providers issue tokens that live much longer; a shorter-lived token is refreshed on every use.
const ACCESS_TOKEN_REFRESH_MARGIN_SECONDS: f64 = 5.;

/// Selects the tokens of session `$1` with the refresh margin `$2` in seconds.
const SESSION_TOKEN_QUERY: &str = "
        SELECT access_token, access_token_encryption_nonce, access_token_valid_until,
               refresh_token, refresh_token_encryption_nonce,
               clock_timestamp() < access_token_valid_until,
               clock_timestamp() < access_token_valid_until - make_interval(secs := $2)
        FROM oidc_session_tokens
        WHERE session_id = $1
        ";

/// Returns the access token of a [`SESSION_TOKEN_QUERY`] row and when it expires if it can be
/// used without a refresh.
fn usable_session_token(
    manager: &OidcManager,
    row: &tokio_postgres::Row,
    use_margin: bool,
    rejected: Option<&AccessToken>,
) -> Result<Option<(AccessToken, geoengine_datatypes::primitives::DateTime)>> {
    let access = manager.maybe_decrypt_access_token(MaybeEncryptedBytes {
        value: row.get(0),
        nonce: row.get(1),
    })?;
    let has_refresh_token = row.get::<_, Option<&[u8]>>(3).is_some();
    let valid: bool = row.get(5);
    let valid_with_margin: bool = row.get(6);
    let was_rejected = rejected.is_some_and(|token| token.secret() == access.secret());

    Ok(
        (valid && !was_rejected && (!use_margin || valid_with_margin || !has_refresh_token))
            .then(|| (access, row.get(2))),
    )
}

async fn resolve_oidc_session_token(
    manager: &OidcManager,
    session: SessionId,
    tx: &Transaction<'_>,
    use_margin: bool,
    rejected: Option<&AccessToken>,
) -> Result<(AccessToken, geoengine_datatypes::primitives::DateTime)> {
    // Lock in the same order as cascading session deletion. While waiting,
    // another replica may already have renewed this token.
    tx.query_opt(
        "SELECT id FROM sessions WHERE id = $1 FOR UPDATE",
        &[&session],
    )
    .await?
    .ok_or(Error::InvalidSession)?;
    let row = tx
        .query_opt(
            SESSION_TOKEN_QUERY,
            &[&session, &ACCESS_TOKEN_REFRESH_MARGIN_SECONDS],
        )
        .await?
        .ok_or(Error::InvalidSession)?;

    if let Some(token) = usable_session_token(manager, &row, use_margin, rejected)? {
        return Ok(token);
    }

    let refresh_token = manager.maybe_decrypt_refresh_token(MaybeEncryptedBytes {
        value: row
            .get::<_, Option<Vec<u8>>>(3)
            .ok_or(Error::InvalidSession)?,
        nonce: row.get(4),
    })?;
    let oidc_tokens = manager
        .get_client()
        .await?
        .refresh_access_token(refresh_token)
        .await?;
    let flat: FlatMaybeEncryptedOidcTokens = manager.maybe_encrypt_tokens(&oidc_tokens)?.into();
    let expiration = tx
        .query_one(
            "
        UPDATE oidc_session_tokens
        SET access_token = $2,
            access_token_encryption_nonce = $3,
            access_token_valid_until = clock_timestamp() + make_interval(secs := $4),
            refresh_token = COALESCE($5, refresh_token),
            refresh_token_encryption_nonce = CASE
                WHEN $5 IS NULL THEN refresh_token_encryption_nonce ELSE $6 END
        WHERE session_id = $1
        RETURNING access_token_valid_until
        ",
            &[
                &session,
                &flat.access_token_value,
                &flat.access_token_nonce,
                &(oidc_tokens.expires_in.num_milliseconds() as f64 / 1000.),
                &flat.refresh_token_value,
                &flat.refresh_token_nonce,
            ],
        )
        .await?
        .get::<_, geoengine_datatypes::primitives::DateTime>(0);
    tx.execute(
        "UPDATE sessions SET valid_until = $2 WHERE id = $1",
        &[&session, &expiration],
    )
    .await?;
    Ok((oidc_tokens.access, expiration))
}

/// Returns the identity provider's access token of the session, refreshing it if it expired.
///
/// Returns `None` if the session was not created by an OIDC login, e.g. anonymous sessions.
pub(crate) async fn oidc_access_token_of_session<Tls>(
    pool: &Pool<PostgresConnectionManager<Tls>>,
    oidc_manager: &OidcManager,
    session: SessionId,
) -> Result<Option<AccessToken>>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    match stored_session_token(pool, oidc_manager, session, false, None).await? {
        StoredSessionToken::Missing => Ok(None),
        StoredSessionToken::Usable(access_token, _) => Ok(Some(access_token)),
        StoredSessionToken::NeedsRefresh => {
            refresh_session_token(pool, oidc_manager, session, false, None)
                .await
                .map(|(access_token, _)| Some(access_token))
        }
    }
}

#[async_trait]
impl<Tls> UserDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    // TODO: clean up expired sessions?

    async fn logout(&self) -> Result<()> {
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("DELETE FROM sessions WHERE id = $1;") // TODO: only invalidate session?
            .await?;

        conn.execute(&stmt, &[&self.session.id])
            .await
            .map_err(|_error| error::Error::LogoutFailed)?;
        self.stac_request_registry
            .invalidate_session_grants(self.session.id);
        Ok(())
    }

    async fn set_session_project(&self, project: ProjectId) -> Result<()> {
        // TODO: check permission

        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("UPDATE sessions SET project_id = $1 WHERE id = $2;")
            .await?;

        conn.execute(&stmt, &[&project, &self.session.id]).await?;

        Ok(())
    }

    async fn set_session_view(&self, view: STRectangle) -> Result<()> {
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("UPDATE sessions SET view = $1 WHERE id = $2;")
            .await?;

        conn.execute(&stmt, &[&view, &self.session.id]).await?;

        Ok(())
    }

    async fn increment_quota_used(&self, user: &UserId, quota_used: u64) -> Result<()> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare(
                "
            UPDATE users SET 
                quota_available = quota_available - $1, 
                quota_used = quota_used + $1
            WHERE id = $2;",
            )
            .await?;

        conn.execute(&stmt, &[&(quota_used as i64), &user]).await?;

        Ok(())
    }

    async fn bulk_increment_quota_used<I: IntoIterator<Item = (UserId, u64)> + Send>(
        &self,
        quota_used_updates: I,
    ) -> Result<()> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        let conn = self.conn_pool.get().await?;

        // collect the user ids and quotas into separate vectors to pass them as parameters to the query
        let (users, quotas): (Vec<UserId>, Vec<i64>) = quota_used_updates
            .into_iter()
            .map(|(user, quota)| (user, quota as i64))
            .unzip();

        let query = "
            UPDATE users
            SET quota_available = quota_available - quota_changes.quota, 
                quota_used = quota_used + quota_changes.quota
            FROM 
                (SELECT * FROM UNNEST($1::uuid[], $2::bigint[]) AS t(id, quota)) AS quota_changes
            WHERE users.id = quota_changes.id;
        ";

        conn.execute(query, &[&users, &quotas]).await?;

        Ok(())
    }

    async fn quota_used(&self) -> Result<u64> {
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("SELECT quota_used FROM users WHERE id = $1;")
            .await?;

        let row = conn
            .query_one(&stmt, &[&self.session.user.id])
            .await
            .map_err(|_error| error::Error::InvalidSession)?;

        Ok(row.get::<usize, i64>(0) as u64)
    }

    async fn quota_used_by_user(&self, user: &UserId) -> Result<u64> {
        ensure!(
            self.session.user.id == *user || self.session.is_admin(),
            error::PermissionDenied
        );

        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("SELECT quota_used FROM users WHERE id = $1;")
            .await?;

        let row = conn
            .query_one(&stmt, &[&user])
            .await
            .map_err(|_error| error::Error::InvalidSession)?;

        Ok(row.get::<usize, i64>(0) as u64)
    }

    async fn quota_available(&self) -> Result<i64> {
        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("SELECT quota_available FROM users WHERE id = $1;")
            .await?;

        let row = conn
            .query_one(&stmt, &[&self.session.user.id])
            .await
            .map_err(|_error| error::Error::InvalidSession)?;

        Ok(row.get::<usize, i64>(0))
    }

    async fn quota_available_by_user(&self, user: &UserId) -> Result<i64> {
        ensure!(
            self.session.user.id == *user || self.session.is_admin(),
            error::PermissionDenied
        );

        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare("SELECT quota_available FROM users WHERE id = $1;")
            .await?;

        let row = conn
            .query_one(&stmt, &[&user])
            .await
            .map_err(|_error| error::Error::InvalidSession)?;

        Ok(row.get::<usize, i64>(0))
    }

    async fn log_quota_used<I: IntoIterator<Item = ComputationUnit> + Send>(
        &self,
        log: I,
    ) -> Result<()> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        let conn = self.conn_pool.get().await?;

        // collect the log into separate vectors to pass them as parameters to the query
        let mut users = Vec::new();
        let mut processing_graphs = Vec::new();
        let mut computations = Vec::new();
        let mut operators_names = Vec::new();
        let mut operator_paths = Vec::new();
        let mut datas = Vec::new();

        for unit in log {
            users.push(unit.user);
            processing_graphs.push(unit.processing_graph);
            computations.push(unit.computation);
            operators_names.push(unit.operator_name);
            operator_paths.push(unit.operator_path.to_string());
            datas.push(unit.data);
        }

        let query = "
            INSERT INTO quota_log (user_id, processing_graph_id, computation_id, operator_name, operator_path, data)
                (SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::text[], $6::text[]))
        ";

        conn.execute(
            query,
            &[
                &users,
                &processing_graphs,
                &computations,
                &operators_names,
                &operator_paths,
                &datas,
            ],
        )
        .await?;

        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    async fn quota_used_by_computations(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<ComputationQuota>> {
        let limit = limit.min(10); // TODO: use list limit from config

        let conn = self.conn_pool.get().await?;

        let rows = conn
            .query(
                "
            SELECT
                computation_id,
                processing_graph_id,
                MIN(timestamp) AS timestamp,
                COUNT(*) AS count
            FROM
                quota_log
            WHERE
                user_id = $1
            GROUP BY
                computation_id,
                processing_graph_id
            ORDER BY 
                MIN(TIMESTAMP) DESC
            OFFSET $2
            LIMIT $3;",
                &[&self.session.user.id, &(offset as i64), &(limit as i64)],
            )
            .await?;

        Ok(rows
            .iter()
            .map(|row| ComputationQuota {
                computation_id: row.get(0),
                processing_graph_id: row.get(1),
                timestamp: row.get(2),
                count: row.get::<_, i64>(3) as u64,
            })
            .collect())
    }

    async fn quota_used_by_computation(
        &self,
        computation_id: ComputationId,
    ) -> Result<Vec<OperatorQuota>> {
        let conn = self.conn_pool.get().await?;

        let rows = conn
            .query(
                "
            SELECT
                operator_name,
                operator_path,
                COUNT(*) AS count
            FROM
                quota_log
            WHERE
                user_id = $1 AND
                computation_id = $2
            GROUP BY
                operator_name, operator_path
            ORDER BY 
            operator_name DESC;",
                &[&self.session.user.id, &computation_id],
            )
            .await?;

        Ok(rows
            .iter()
            .map(|row| OperatorQuota {
                operator_name: row.get(0),
                operator_path: row.get(1),
                count: row.get::<_, i64>(2) as u64,
            })
            .collect())
    }

    async fn quota_used_on_data(&self, offset: u64, limit: u64) -> Result<Vec<DataUsage>> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        let conn = self.conn_pool.get().await?;

        let rows = conn
            .query(
                "
            SELECT
                user_id,
                computation_id,
                data,
                MIN(timestamp) AS timestamp,
                COUNT(*) AS count
            FROM
                quota_log
            WHERE 
                data IS NOT NULL
            GROUP BY
               user_id,
               computation_id,
               processing_graph_id,
               data
            ORDER BY
                MIN(timestamp) DESC, user_id ASC, computation_id ASC, processing_graph_id ASC, data ASC
            OFFSET
                $1
            LIMIT
                $2;",
                &[&(offset as i64), &(limit as i64)],
            )
            .await?;

        Ok(rows
            .iter()
            .map(|row| DataUsage {
                user_id: row.get(0),
                computation_id: row.get(1),
                data: row.get(2),
                timestamp: row.get(3),
                count: row.get::<_, i64>(4) as u64,
            })
            .collect())
    }

    async fn quota_used_on_data_summary(
        &self,
        dataset: Option<String>,
        granularity: UsageSummaryGranularity,
        offset: u64,
        limit: u64,
    ) -> Result<Vec<DataUsageSummary>> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        // TODO: check if user is Owner of dataset

        let conn = self.conn_pool.get().await?;

        let trunc = match granularity {
            UsageSummaryGranularity::Minutes => "minute",
            UsageSummaryGranularity::Hours => "hour",
            UsageSummaryGranularity::Days => "day",
            UsageSummaryGranularity::Months => "month",
            UsageSummaryGranularity::Years => "year",
        };

        let rows = if let Some(dataset) = dataset {
            conn.query(
                &format!(
                    "
            SELECT
                date_trunc('{trunc}', timestamp) AS trunc,
                data
                COUNT(*) AS count
            FROM
                quota_log
            WHERE 
                data = $3
            GROUP BY
                trunc, data
            ORDER BY
                trunc DESC, data ASC
            OFFSET
                $1
            LIMIT 
                $2;",
                ),
                &[&(offset as i64), &(limit as i64), &dataset],
            )
            .await?
        } else {
            conn.query(
                &format!(
                    "
            SELECT
                date_trunc('{trunc}', timestamp) AS trunc,
                data,
                COUNT(*) AS count
            FROM
                quota_log
            WHERE 
                data IS NOT NULL
            GROUP BY
                trunc, data
            ORDER BY
                trunc DESC, data ASC
            OFFSET
                $1
            LIMIT 
                $2;",
                ),
                &[&(offset as i64), &(limit as i64)],
            )
            .await?
        };

        Ok(rows
            .iter()
            .map(|row| DataUsageSummary {
                timestamp: row.get(0),
                data: row.get(1),
                count: row.get::<_, i64>(2) as u64,
            })
            .collect())
    }

    async fn update_quota_available_by_user(
        &self,
        user: &UserId,
        new_available_quota: i64,
    ) -> Result<()> {
        ensure!(self.session.is_admin(), error::PermissionDenied);

        let conn = self.conn_pool.get().await?;
        let stmt = conn
            .prepare(
                "
            UPDATE users SET 
                quota_available = $1
            WHERE id = $2;",
            )
            .await?;

        conn.execute(&stmt, &[&(new_available_quota), &user])
            .await?;

        Ok(())
    }
}

#[async_trait]
impl<Tls> RoleDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    async fn add_role(&self, role_name: &str) -> Result<RoleId, RoleDbError> {
        let mut conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let tx = conn
            .build_transaction()
            .start()
            .await
            .context(PostgresRoleDbError)?;

        self.ensure_admin_in_tx(&tx)
            .await
            .context(PermissionDbRoleDbError)?;

        let id = RoleId::new();

        let res = tx
            .execute(
                "INSERT INTO roles (id, name) VALUES ($1, $2);",
                &[&id, &role_name],
            )
            .await;

        if let Err(err) = res
            && err.code() == Some(&tokio_postgres::error::SqlState::UNIQUE_VIOLATION)
        {
            return Err(RoleDbError::RoleAlreadyExists {
                role_name: role_name.to_string(),
            });
        }

        tx.commit().await.context(PostgresRoleDbError)?;

        Ok(id)
    }

    async fn load_role_by_name(&self, role_name: &str) -> Result<RoleId, RoleDbError> {
        let conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let row = conn
            .query_opt("SELECT id FROM roles WHERE name = $1;", &[&role_name])
            .await
            .context(PostgresRoleDbError)?
            .ok_or(RoleDbError::RoleNameDoesNotExist {
                role_name: role_name.to_string(),
            })?;

        Ok(RoleId(row.get(0)))
    }

    async fn remove_role(&self, role_id: &RoleId) -> Result<(), RoleDbError> {
        let mut conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let tx = conn
            .build_transaction()
            .start()
            .await
            .context(PostgresRoleDbError)?;

        self.ensure_admin_in_tx(&tx)
            .await
            .context(PermissionDbRoleDbError)?;

        let deleted = tx
            .execute("DELETE FROM roles WHERE id = $1;", &[&role_id])
            .await
            .context(PostgresRoleDbError)?;

        tx.commit().await.context(PostgresRoleDbError)?;

        ensure!(
            deleted > 0,
            RoleIdDoesNotExistRoleDbError { role_id: *role_id }
        );

        Ok(())
    }

    async fn assign_role(&self, role_id: &RoleId, user_id: &UserId) -> Result<(), RoleDbError> {
        let mut conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let tx = conn
            .build_transaction()
            .start()
            .await
            .context(PostgresRoleDbError)?;

        self.ensure_admin_in_tx(&tx)
            .await
            .context(PermissionDbRoleDbError)?;

        tx.execute(
            "INSERT INTO user_roles (user_id, role_id) VALUES ($1, $2) ON CONFLICT DO NOTHING;",
            &[&user_id, &role_id],
        )
        .await
        .context(PostgresRoleDbError)?;

        tx.commit().await.context(PostgresRoleDbError)?;

        Ok(())
    }

    async fn revoke_role(&self, role_id: &RoleId, user_id: &UserId) -> Result<(), RoleDbError> {
        let mut conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let tx = conn
            .build_transaction()
            .start()
            .await
            .context(PostgresRoleDbError)?;

        self.ensure_admin_in_tx(&tx)
            .await
            .context(PermissionDbRoleDbError)?;

        let deleted = tx
            .execute(
                "DELETE FROM user_roles WHERE user_id= $1 AND role_id = $2;",
                &[&user_id, &role_id],
            )
            .await
            .context(PostgresRoleDbError)?;

        tx.commit().await.context(PostgresRoleDbError)?;

        ensure!(
            deleted > 0,
            CannotRevokeRoleThatIsNotAssignedRoleDbError { role_id: *role_id }
        );

        Ok(())
    }

    async fn get_role_descriptions(
        &self,
        user_id: &UserId,
    ) -> Result<Vec<RoleDescription>, RoleDbError> {
        let conn = self.conn_pool.get().await.context(Bb8RoleDbError)?;

        let stmt = conn
            .prepare(
                "SELECT roles.id, roles.name \
                FROM roles JOIN user_roles ON (roles.id=user_roles.role_id) \
                WHERE user_roles.user_id=$1 \
                ORDER BY roles.name;",
            )
            .await
            .context(PostgresRoleDbError)?;

        let results = conn
            .query(&stmt, &[&user_id])
            .await
            .context(PostgresRoleDbError)?;

        let mut result_vec = Vec::new();

        for result in results {
            let id = result.get(0);
            let name = result.get(1);
            let individual = UserId(id) == *user_id;
            result_vec.push(RoleDescription {
                role: Role {
                    id: RoleId(id),
                    name,
                },
                individual,
            });
        }

        Ok(result_vec)
    }
}

/// A server-side capability to resolve credentials for a validated session.
pub(crate) struct StacSessionAccess<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    pub(crate) context: PostgresContext<Tls>,
    pub(crate) id: SessionId,
}

impl<Tls> std::fmt::Debug for StacSessionAccess<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StacSessionAccess")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<Tls> crate::datasets::external::stac::delegation::SessionAccess for StacSessionAccess<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn session_id(&self) -> SessionId {
        self.id
    }

    async fn login_origin(
        &self,
        issuer: &url::Url,
    ) -> Result<crate::datasets::external::stac::delegation::LoginOrigin> {
        use crate::datasets::external::stac::delegation::LoginOrigin;
        let conn = self.context.pool.get().await?;
        let row = conn
            .query_opt(
                "
            SELECT eu.id IS NOT NULL, eu.external_id, t.session_id IS NOT NULL,
                   u.email IS NULL AND u.password_hash IS NULL AND t.session_id IS NULL
            FROM sessions AS s
            JOIN users AS u ON s.user_id = u.id
            LEFT JOIN external_users AS eu ON u.id = eu.id
            LEFT JOIN oidc_session_tokens AS t ON s.id = t.session_id
            WHERE s.id = $1
            ",
                &[&self.id],
            )
            .await?
            .ok_or(Error::InvalidSession)?;
        let external: bool = row.get(0);
        let subject: Option<String> = row.get(1);
        let has_tokens: bool = row.get(2);
        let anonymous: bool = row.get(3);
        if external {
            if has_tokens
                && self.context.oidc_manager().issuer() == Some(issuer)
                && let Some(subject) = subject
            {
                return Ok(LoginOrigin::Oidc { subject });
            }
        } else if anonymous {
            return Ok(LoginOrigin::Anonymous);
        }
        Ok(LoginOrigin::Unavailable)
    }

    async fn validate(&self) -> Result<()> {
        self.context.user_session_by_id(self.id).await.map(|_| ())
    }

    async fn token(&self, rejected: Option<&AccessToken>) -> Result<AccessToken> {
        self.context
            .access_token_for_dispatch(self.id, rejected)
            .await
    }
}
