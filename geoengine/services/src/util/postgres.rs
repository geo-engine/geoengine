use deadpool_postgres::{Manager, ManagerConfig, Object, Pool, RecyclingMethod, Runtime, Timeouts};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio_postgres::{
    Config, Socket,
    tls::{MakeTlsConnect, TlsConnect},
};

pub(crate) const POOL_MAX_SIZE: usize = 10;

/// Builds a connection pool without connecting to the database yet.
pub(crate) fn create_pool<Tls>(config: Config, tls: Tls, max_size: usize) -> Pool
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send + Sync,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    const TIMEOUT: Duration = Duration::from_secs(30);

    let manager_config = ManagerConfig {
        recycling_method: RecyclingMethod::Fast,
    };

    Pool::builder(Manager::from_config(config, tls, manager_config))
        .max_size(max_size)
        .runtime(Runtime::Tokio1)
        .timeouts(Timeouts {
            wait: Some(TIMEOUT),
            create: Some(TIMEOUT),
            recycle: None,
        })
        .build()
        .expect("building a pool should only fail for timeouts without a runtime")
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DatabaseConnectionConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub schema: String,
    pub user: String,
    pub password: String,
}

impl DatabaseConnectionConfig {
    pub fn pg_config(&self) -> Config {
        let mut config = Config::new();
        config
            .user(&self.user)
            .password(&self.password)
            .host(&self.host)
            .dbname(&self.database)
            .port(self.port)
            .options(format!("-c search_path={}", self.schema));
        config
    }

    pub fn ogr_pg_config(&self) -> String {
        format!(
            "PG:host={} port={} dbname={} user={} password={} active_schema={}",
            self.host, self.port, self.database, self.user, self.password, self.schema
        )
    }
}

impl From<crate::config::Postgres> for DatabaseConnectionConfig {
    fn from(config: crate::config::Postgres) -> Self {
        Self {
            host: config.host,
            port: config.port,
            database: config.database,
            schema: config.schema,
            user: config.user,
            password: config.password,
        }
    }
}

/// test `FromSql`/`ToSql` for a type and its postgres type
///
/// # Panics
///
/// Panics if the type cannot be converted to/from postgres
///
pub async fn assert_sql_type<T>(conn: &Object, sql_type: &str, checks: impl IntoIterator<Item = T>)
where
    T: PartialEq + postgres_types::FromSqlOwned + postgres_types::ToSql + Sync,
{
    const UNQUOTED: [&str; 3] = ["double precision", "int", "point[]"];

    // don't quote built-in types
    let quote = if UNQUOTED.contains(&sql_type) || sql_type.contains('[') {
        ""
    } else {
        "\""
    };

    for value in checks {
        let stmt = conn
            .prepare(&format!("SELECT $1::{quote}{sql_type}{quote}"))
            .await
            .expect("it should panic since this is an assertion");
        let result: T = conn
            .query_one(&stmt, &[&value])
            .await
            .expect("it should panic since this is an assertion")
            .get(0);

        assert_eq!(value, result);
    }
}

/// Checks whether the given error presents a unique constraint violation on the given column
pub fn postgres_error_is_unique_violation(
    err: &tokio_postgres::Error,
    table_name: &str,
    column_name: &str,
) -> bool {
    postgres_error_violates_constraint(
        err,
        &tokio_postgres::error::SqlState::UNIQUE_VIOLATION,
        &format!("{table_name}_{column_name}_key"),
    )
}

/// Checks whether the given error presents a foreign key violation on the given column,
/// i.e., the row that the column refers to does not exist
pub fn postgres_error_is_foreign_key_violation(
    err: &tokio_postgres::Error,
    table_name: &str,
    column_name: &str,
) -> bool {
    postgres_error_violates_constraint(
        err,
        &tokio_postgres::error::SqlState::FOREIGN_KEY_VIOLATION,
        &format!("{table_name}_{column_name}_fkey"),
    )
}

fn postgres_error_violates_constraint(
    err: &tokio_postgres::Error,
    state: &tokio_postgres::error::SqlState,
    constraint_name: &str,
) -> bool {
    if err.code() != Some(state) {
        return false;
    }

    err.as_db_error()
        .and_then(tokio_postgres::error::DbError::constraint)
        == Some(constraint_name)
}

pub trait PostgresErrorExt<T, E> {
    /// Maps a postgres unique violation that matches a specific table and column to a custom error.
    /// Otherwise it returns the original error.
    fn map_unique_violation(
        self,
        table_name: &str,
        column_name: &str,
        map_unique_violation: impl FnOnce() -> E,
    ) -> Result<T, E>;

    /// Maps a postgres foreign key violation that matches a specific table and column to a custom error.
    /// Otherwise it returns the original error.
    fn map_foreign_key_violation(
        self,
        table_name: &str,
        column_name: &str,
        map_foreign_key_violation: impl FnOnce() -> E,
    ) -> Result<T, E>;
}

impl<T, E> PostgresErrorExt<T, E> for Result<T, tokio_postgres::Error>
where
    E: From<tokio_postgres::Error>,
{
    fn map_unique_violation(
        self,
        table_name: &str,
        column_name: &str,
        map_unique_violation: impl FnOnce() -> E,
    ) -> Result<T, E> {
        let postgres_error = match self {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };

        if postgres_error_is_unique_violation(&postgres_error, table_name, column_name) {
            Err(map_unique_violation())
        } else {
            Err(postgres_error.into())
        }
    }

    fn map_foreign_key_violation(
        self,
        table_name: &str,
        column_name: &str,
        map_foreign_key_violation: impl FnOnce() -> E,
    ) -> Result<T, E> {
        let postgres_error = match self {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };

        if postgres_error_is_foreign_key_violation(&postgres_error, table_name, column_name) {
            Err(map_foreign_key_violation())
        } else {
            Err(postgres_error.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Postgres, get_config_element};
    use tokio_postgres::NoTls;

    #[tokio::test]
    async fn it_keeps_a_prepared_statement_for_the_next_checkout() {
        let config = DatabaseConnectionConfig::from(get_config_element::<Postgres>().unwrap());
        let pool = create_pool(config.pg_config(), NoTls, 1);

        for _ in 0..2 {
            let conn = pool.get().await.unwrap();
            let statement = conn.prepare_cached("SELECT 1").await.unwrap();
            conn.query_one(&statement, &[]).await.unwrap();
            assert_eq!(conn.statement_cache.size(), 1);
        }
    }
}
