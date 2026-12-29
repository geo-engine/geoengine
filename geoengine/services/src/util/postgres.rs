use bb8_postgres::{PostgresConnectionManager, bb8::PooledConnection};
use geoengine_error::{Classification, ErrorLevel, Transience, classified_error};
use serde::{Deserialize, Serialize};
use snafu::{ErrorCompat, IntoError};
use tokio_postgres::Config;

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
pub async fn assert_sql_type<T>(
    conn: &PooledConnection<'_, PostgresConnectionManager<tokio_postgres::NoTls>>,
    sql_type: &str,
    checks: impl IntoIterator<Item = T>,
) where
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

/// Starts a read-only transaction that reads one consistent snapshot of the database.
pub async fn readonly_transaction(
    client: &mut tokio_postgres::Client,
) -> Result<tokio_postgres::Transaction<'_>, tokio_postgres::Error> {
    client
        .build_transaction()
        .read_only(true)
        .deferrable(true) // get snapshot isolation
        .start()
        .await
}

/// Starts a write transaction that checks the constraints only at its end, to speed up insertions.
pub async fn deferred_write_transaction(
    client: &mut tokio_postgres::Client,
) -> Result<tokio_postgres::Transaction<'_>, tokio_postgres::Error> {
    let transaction = client.transaction().await?;

    transaction
        .batch_execute("SET CONSTRAINTS ALL DEFERRED")
        .await?;

    Ok(transaction)
}

pub trait PostgresErrorExt<T> {
    /// Maps a postgres unique violation that matches a specific table and column to an error of
    /// the action, e.g. a name that already exists. Otherwise it returns the database error.
    fn map_unique_violation<E>(
        self,
        table_name: &str,
        column_name: &str,
        map_unique_violation: impl FnOnce() -> E,
    ) -> DbResult<T, E>;

    /// Maps a postgres foreign key violation that matches a specific table and column to an error
    /// of the action, e.g. an id that does not exist. Otherwise it returns the database error.
    fn map_foreign_key_violation<E>(
        self,
        table_name: &str,
        column_name: &str,
        map_foreign_key_violation: impl FnOnce() -> E,
    ) -> DbResult<T, E>;
}

impl<T> PostgresErrorExt<T> for Result<T, tokio_postgres::Error> {
    fn map_unique_violation<E>(
        self,
        table_name: &str,
        column_name: &str,
        map_unique_violation: impl FnOnce() -> E,
    ) -> DbResult<T, E> {
        let postgres_error = match self {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };

        if postgres_error_is_unique_violation(&postgres_error, table_name, column_name) {
            Err(DbActionError::Domain(map_unique_violation()))
        } else {
            Err(postgres_error.into())
        }
    }

    fn map_foreign_key_violation<E>(
        self,
        table_name: &str,
        column_name: &str,
        map_foreign_key_violation: impl FnOnce() -> E,
    ) -> DbResult<T, E> {
        let postgres_error = match self {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };

        if postgres_error_is_foreign_key_violation(&postgres_error, table_name, column_name) {
            Err(DbActionError::Domain(map_foreign_key_violation()))
        } else {
            Err(postgres_error.into())
        }
    }
}

/// A failure of the database itself while a database action runs: no connection from the pool,
/// or a statement, transaction or connection that failed.
///
/// The db functions of a module never return it directly: each wraps it once in a variant of its
/// own error that names the action and its ids, see [`DbResultExt::db_context`].
#[classified_error(module = db_error, strict)]
pub enum DbError {
    #[error(with = bb8_classification, "Cannot get a connection from the database pool")]
    Pool {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
    /// A statement, transaction or connection failed. Transparent, since the error of Postgres
    /// says what failed and the action that wraps it says what was done.
    #[error(internal, transience = postgres_transience, transparent)]
    Postgres { source: tokio_postgres::Error },
}

/// The classification of a failure to get a database connection from the pool: only a timeout of
/// the pool is transient.
fn bb8_classification(
    source: &bb8_postgres::bb8::RunError<tokio_postgres::Error>,
) -> ErrorLevel<'static> {
    match source {
        bb8_postgres::bb8::RunError::User(_) => Classification::internal().into(),
        bb8_postgres::bb8::RunError::TimedOut => Classification::internal().transient().into(),
    }
}

/// Whether retrying a database operation may succeed: after the connection to the database was
/// lost.
fn postgres_transience(error: &tokio_postgres::Error) -> Transience {
    if error.is_closed() {
        Transience::Transient
    } else {
        Transience::Permanent
    }
}

/// The error of the body of a database action: a failure of the database, or an error of the
/// module that the action passes on unchanged (not found, permission denied, invalid input …).
///
/// `?` converts database errors and the module's own errors into it, so that the body of a db
/// function needs no context per statement. [`DbResultExt::db_context`] then names the action once.
#[derive(Debug)]
pub enum DbActionError<E> {
    Db(DbError),
    Domain(E),
}

/// The result of the body of a database action, see [`DbActionError`].
///
/// Helpers that take a connection or transaction and are called by several actions return it,
/// so that the calling action names the action for a failure of the database.
pub type DbResult<T, E> = Result<T, DbActionError<E>>;

/// Marks the error of a module whose db functions use [`DbResult`], so that `?` passes it on
/// unchanged, or converted into the error of the action, e.g. a module error into the error of
/// the crate.
pub trait DbDomainError {}

impl DbDomainError for geoengine_datatypes::error::Error {}

impl DbDomainError for geoengine_operators::error::Error {}

impl<E> From<tokio_postgres::Error> for DbActionError<E> {
    fn from(source: tokio_postgres::Error) -> Self {
        Self::Db(DbError::Postgres { source })
    }
}

impl<E> From<bb8_postgres::bb8::RunError<tokio_postgres::Error>> for DbActionError<E> {
    fn from(source: bb8_postgres::bb8::RunError<tokio_postgres::Error>) -> Self {
        Self::Db(DbError::Pool { source })
    }
}

impl<E, M> From<M> for DbActionError<E>
where
    M: DbDomainError + Into<E>,
{
    fn from(error: M) -> Self {
        Self::Domain(error.into())
    }
}

/// The types `T` and `E` of the return type `Result<T, E>` of a `#[db_action]` function, also if
/// it is written as an alias such as `crate::error::Result<T>`.
pub trait DbActionOutput {
    type Ok;
    type Err;
}

impl<T, E> DbActionOutput for Result<T, E> {
    type Ok = T;
    type Err = E;
}

/// Gives the body of a `#[db_action]` function with the return type `R` the type
/// [`DbResult`], so that the compiler knows the target of each `?` in it before it checks the
/// body.
///
/// `R` is only named by the macro, which passes the return type as written (also an alias).
/// An async block does not coerce its result, so a `Box<S>` for the `Box<dyn Trait>` of `T` must be
/// cast in the body.
#[expect(
    clippy::extra_unused_type_parameters,
    reason = "`R` carries the return type from which `T` and `E` are taken"
)]
pub fn db_action_body<R, T, E, F>(body: F) -> F
where
    R: DbActionOutput<Ok = T, Err = E>,
    F: Future<Output = DbResult<T, E>>,
{
    body
}

pub trait DbResultExt<T, E> {
    /// Wraps a failure of the database in the error that names the action, e.g.
    /// `.db_context(ListProjects { user })`, and passes the module's own errors on unchanged.
    ///
    /// The variant of the action may belong to a module error that converts into `E`, e.g. a
    /// variant of `LayerDbError` in a function that returns `crate::error::Error`.
    fn db_context<C, M>(self, context: C) -> Result<T, E>
    where
        C: IntoError<M, Source = DbError>,
        M: std::error::Error + ErrorCompat + Into<E>;

    /// Like [`DbResultExt::db_context`], for a context whose fields must be built, e.g. cloned.
    fn with_db_context<C, M>(self, context: impl FnOnce() -> C) -> Result<T, E>
    where
        C: IntoError<M, Source = DbError>,
        M: std::error::Error + ErrorCompat + Into<E>;

    /// Wraps the module error of a helper, e.g. of a permission check, in an error of the calling
    /// action, and leaves a failure of the database to the context of the calling action.
    fn domain_context<C, M, E2>(self, context: C) -> DbResult<T, E2>
    where
        C: IntoError<M, Source = E>,
        M: std::error::Error + ErrorCompat + Into<E2>;

    /// Maps the module error of a helper with `f`, e.g. into the error of a foreign trait, and
    /// leaves a failure of the database to the context of the calling action.
    fn map_domain<E2>(self, f: impl FnOnce(E) -> E2) -> DbResult<T, E2>;
}

impl<T, E> DbResultExt<T, E> for DbResult<T, E> {
    fn db_context<C, M>(self, context: C) -> Result<T, E>
    where
        C: IntoError<M, Source = DbError>,
        M: std::error::Error + ErrorCompat + Into<E>,
    {
        self.map_err(|error| match error {
            DbActionError::Db(source) => context.into_error(source).into(),
            DbActionError::Domain(error) => error,
        })
    }

    fn with_db_context<C, M>(self, context: impl FnOnce() -> C) -> Result<T, E>
    where
        C: IntoError<M, Source = DbError>,
        M: std::error::Error + ErrorCompat + Into<E>,
    {
        self.map_err(|error| match error {
            DbActionError::Db(source) => context().into_error(source).into(),
            DbActionError::Domain(error) => error,
        })
    }

    fn domain_context<C, M, E2>(self, context: C) -> DbResult<T, E2>
    where
        C: IntoError<M, Source = E>,
        M: std::error::Error + ErrorCompat + Into<E2>,
    {
        self.map_err(|error| match error {
            DbActionError::Db(source) => DbActionError::Db(source),
            DbActionError::Domain(error) => DbActionError::Domain(context.into_error(error).into()),
        })
    }

    fn map_domain<E2>(self, f: impl FnOnce(E) -> E2) -> DbResult<T, E2> {
        self.map_err(|error| match error {
            DbActionError::Db(source) => DbActionError::Db(source),
            DbActionError::Domain(error) => DbActionError::Domain(f(error)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use geoengine_error::ClassifiedError;
    use geoengine_error::{ErrorKind, ErrorReport};
    use geoengine_macros::db_action;
    use snafu::ensure;

    #[classified_error]
    enum ThingError {
        #[error(not_found, "Thing {id} does not exist or is not accessible")]
        ThingNotFound { id: u32 },
        #[error(wrapping, "Cannot load thing {id} of {owner}")]
        LoadThing {
            id: u32,
            owner: String,
            source: DbError,
        },
    }

    impl DbDomainError for ThingError {}

    /// What the body of the test actions does.
    #[derive(Clone, Copy)]
    enum Outcome {
        Found,
        NotFound,
        PoolTimeout,
    }

    async fn run(id: u32, outcome: Outcome) -> DbResult<u32, ThingError> {
        // an await point, across which the future of the action must stay `Send`
        tokio::task::yield_now().await;

        match outcome {
            Outcome::Found => Ok(id),
            Outcome::NotFound => Err(ThingError::ThingNotFound { id }.into()),
            Outcome::PoolTimeout => Err(bb8_postgres::bb8::RunError::TimedOut.into()),
        }
    }

    struct Things {
        owner: String,
    }

    /// A trait with native `async fn` whose futures must be `Send`.
    trait NativeThingDb {
        fn load_thing(
            &self,
            id: u32,
            outcome: Outcome,
        ) -> impl Future<Output = Result<u32, ThingError>> + Send;
    }

    impl NativeThingDb for Things {
        #[db_action(with = || LoadThing { id, owner: self.owner.clone() })]
        async fn load_thing(&self, id: u32, outcome: Outcome) -> Result<u32, ThingError> {
            ensure!(id > 0, ThingNotFound { id });
            let id = run(id, outcome).await?;
            Ok(id)
        }
    }

    #[async_trait]
    trait AsyncTraitThingDb {
        async fn load_thing(&self, id: u32, outcome: Outcome) -> Result<u32, ThingError>;
    }

    #[async_trait]
    impl AsyncTraitThingDb for Things {
        /// Doc comments and lint attributes stay on the method.
        #[allow(clippy::too_many_lines)]
        #[db_action(LoadThing { id, owner: self.owner.clone() })]
        async fn load_thing(&self, id: u32, outcome: Outcome) -> Result<u32, ThingError> {
            ensure!(id > 0, ThingNotFound { id });
            let id = run(id, outcome).await?;
            Ok(id)
        }
    }

    fn assert_send<F: Future + Send>(future: F) -> F {
        future
    }

    async fn check_load_thing<F>(load_thing: impl Fn(u32, Outcome) -> F)
    where
        F: Future<Output = Result<u32, ThingError>> + Send,
    {
        assert_eq!(
            assert_send(load_thing(1, Outcome::Found))
                .await
                .expect("the thing should exist"),
            1
        );

        let not_found = load_thing(0, Outcome::Found)
            .await
            .expect_err("thing 0 should not exist");
        assert!(matches!(not_found, ThingError::ThingNotFound { id: 0 }));

        let not_found = load_thing(2, Outcome::NotFound)
            .await
            .expect_err("the thing should not exist");
        assert!(matches!(not_found, ThingError::ThingNotFound { id: 2 }));

        let db_failure = load_thing(3, Outcome::PoolTimeout)
            .await
            .expect_err("the pool should have timed out");
        assert_eq!(
            ErrorReport::new(&db_failure).to_string(),
            indoc::indoc! {"
                Cannot load thing 3 of alice
                  1: Cannot get a connection from the database pool
                  2: Timed out in bb8"}
        );
        assert_eq!(db_failure.kind(), ErrorKind::Internal);
    }

    #[tokio::test]
    async fn it_names_the_db_action_in_a_native_async_trait_method() {
        let things = Things {
            owner: "alice".to_string(),
        };
        check_load_thing(|id, outcome| NativeThingDb::load_thing(&things, id, outcome)).await;
    }

    #[tokio::test]
    async fn it_names_the_db_action_in_an_async_trait_method() {
        let things = Things {
            owner: "alice".to_string(),
        };
        check_load_thing(|id, outcome| AsyncTraitThingDb::load_thing(&things, id, outcome)).await;
    }
}
