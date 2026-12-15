use crate::error::{Error, Result, UnexpectedDatabaseVersionDuringMigration};
use crate::util::postgres::{DbError, DbResult};
use async_trait::async_trait;
use bb8_postgres::{PostgresConnectionManager, bb8::PooledConnection};
use geoengine_error::ClassifiedError;
use geoengine_macros::db_action;
use snafu::{Snafu, ensure};
use tokio_postgres::{
    Socket, Transaction,
    error::SqlState,
    tls::{MakeTlsConnect, TlsConnect},
};
use tracing::info;

pub type DatabaseVersion = String;

/// Errors of setting up and migrating the database.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)), module(setup_error))]
#[classify(strict)]
pub enum DatabaseSetupError {
    #[snafu(display("Cannot connect to the database"))]
    #[classify(wrapping)]
    ConnectToDatabase { source: DbError },
    #[snafu(display("Cannot set up the database {address}"))]
    #[classify(wrapping)]
    SetUpDatabase {
        address: DatabaseAddress,
        source: DbError,
    },
    #[snafu(display("Cannot determine the version of the database"))]
    #[classify(wrapping)]
    DetermineDatabaseVersion { source: DbError },
    #[snafu(display("Cannot create the database schema of version '{version}'"))]
    #[classify(wrapping)]
    CreateSchema {
        version: DatabaseVersion,
        source: DbError,
    },
    #[snafu(display("Cannot apply the migration '{version}'"))]
    #[classify(wrapping)]
    ApplyMigration {
        version: DatabaseVersion,
        source: DbError,
    },
}

/// Where the database of the server is: host, port, database and schema, without credentials,
/// so that errors and logs can name it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseAddress {
    host: String,
    port: u16,
    database: String,
    schema: String,
}

impl From<&tokio_postgres::Config> for DatabaseAddress {
    fn from(config: &tokio_postgres::Config) -> Self {
        let host = match config.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(host)) => host.clone(),
            Some(tokio_postgres::config::Host::Unix(path)) => path.display().to_string(),
            None => "localhost".to_owned(),
        };
        // the schema is set as the search path in the options, see `DatabaseConnectionConfig`
        let schema = config
            .get_options()
            .and_then(|options| options.split_once("search_path="))
            .and_then(|(_, search_path)| search_path.split_whitespace().next())
            .unwrap_or("public");
        Self {
            host,
            port: config.get_ports().first().copied().unwrap_or(5432),
            database: config.get_dbname().unwrap_or_default().to_owned(),
            schema: schema.to_owned(),
        }
    }
}

impl std::fmt::Display for DatabaseAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            host,
            port,
            database,
            schema,
        } = self;
        write!(f, "'{database}' (schema '{schema}') at {host}:{port}")
    }
}

/// The logic for migrating the database from one version to another.
#[async_trait]
pub trait Migration: Send + Sync {
    /// The previous version of the database. `None` if this is the first migration.
    /// The database must be in this version in order for the migration to be applied.
    fn prev_version(&self) -> Option<DatabaseVersion>;

    /// The new version of the database after applying this migration.
    fn version(&self) -> DatabaseVersion;

    /// Apply the migration to the database.
    ///
    /// Note: The migration shall not update the version and not commit the transaction. This is done by the migration framework.
    async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error>;
}

/// The current version of the database. `None` if the database is empty.
#[db_action(setup_error::DetermineDatabaseVersion)]
async fn determine_current_database_version<Tls>(
    conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
) -> Result<Option<DatabaseVersion>>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let stmt = match conn
        .prepare("SELECT database_version from geoengine;")
        .await
    {
        Ok(stmt) => stmt,
        Err(e) => {
            if let Some(code) = e.code()
                && *code == SqlState::UNDEFINED_TABLE
            {
                return Ok(None);
            }
            return Err(e.into());
        }
    };

    let row = conn.query_one(&stmt, &[]).await?;

    Ok(Some(row.get(0)))
}

#[derive(Debug, PartialEq)]
pub enum MigrationResult {
    CreatedDatabase,
    MigratedDatabase,
    AlreadyUpToDate,
}

/// Initialize the database.
/// If the database is empty, the [`migration_if_uninitialized`] is applied.
/// Otherwise, the [`migrations`] are applied.
pub async fn initialize_database<Tls>(
    connection: &mut PooledConnection<'_, PostgresConnectionManager<Tls>>,
    migration_if_uninitialized: Box<dyn Migration>,
    migrations: &[Box<dyn Migration>],
) -> Result<MigrationResult>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    if determine_current_database_version(connection)
        .await?
        .is_none()
    {
        create_database_schema(connection, migration_if_uninitialized).await?;

        Ok(MigrationResult::CreatedDatabase)
    } else {
        migrate_database(connection, migrations).await
    }
}

/// Create the database schema.
#[db_action(setup_error::CreateSchema { version: create_schema.version() })]
async fn create_database_schema<Tls>(
    connection: &mut PooledConnection<'_, PostgresConnectionManager<Tls>>,
    create_schema: Box<dyn Migration>,
) -> Result<()>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let tx = connection.build_transaction().start().await?;

    create_schema.migrate(&tx).await?;

    tx.commit().await?;

    info!("Version" = %create_schema.version(), "Created schema.");

    Ok(())
}

/// Migrate the database to the latest version. If the database is empty, the initial migration is applied.
///
/// # Panics
///
/// Panics if there is an error in the migration logic.
///
pub async fn migrate_database<Tls>(
    connection: &mut PooledConnection<'_, PostgresConnectionManager<Tls>>,
    migrations: &[Box<dyn Migration>],
) -> Result<MigrationResult>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let pre_migration_version = determine_current_database_version(connection).await?;
    info!("Current database version: {pre_migration_version:?}");

    // start with the first migration after the current version
    let applicable_migrations = migrations
        .iter()
        .skip_while(|m| m.prev_version() != pre_migration_version);

    let mut current_version = pre_migration_version.clone();

    for migration in applicable_migrations {
        ensure!(
            migration.prev_version() == current_version,
            UnexpectedDatabaseVersionDuringMigration {
                expected: migration.prev_version().unwrap_or_default(),
                found: current_version.unwrap_or_default()
            }
        );

        info!("Applying migration: {}", migration.version());

        apply_migration(connection, migration.as_ref()).await?;

        current_version = Some(migration.version());
    }

    let current_version = determine_current_database_version(connection)
        .await?
        .expect("after migration, there should be a current version.");

    let latest_version = migrations
        .last()
        .expect("there should be at least one migration, namely the inital migration.")
        .version();

    ensure!(
        current_version == latest_version,
        UnexpectedDatabaseVersionDuringMigration {
            expected: latest_version,
            found: current_version
        }
    );

    Ok(match pre_migration_version {
        None => MigrationResult::CreatedDatabase,
        Some(v) if v == latest_version => MigrationResult::AlreadyUpToDate,
        _ => MigrationResult::MigratedDatabase,
    })
}

/// Applies the migration and sets the database to its version in one transaction.
#[db_action(setup_error::ApplyMigration { version: migration.version() })]
async fn apply_migration<Tls>(
    connection: &mut PooledConnection<'_, PostgresConnectionManager<Tls>>,
    migration: &dyn Migration,
) -> Result<()>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    let tx = connection.build_transaction().start().await?;

    migration.migrate(&tx).await?;

    tx.execute(
        "UPDATE geoengine SET database_version = $1",
        &[&migration.version()],
    )
    .await?;

    tx.commit().await?;

    Ok(())
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::{
        config::get_config_element,
        contexts::PostgresDb,
        contexts::{
            SessionId,
            migrations::{CurrentSchemaMigration, all_migrations},
        },
        permissions::RoleId,
        processing_graphs::{
            processing_graph::ProcessingGraphId, registry::ProcessingGraphRegistry,
        },
        projects::{ProjectDb, ProjectListOptions},
        users::{UserId, UserInfo, UserSession},
        util::postgres::DatabaseConnectionConfig,
    };
    use bb8_postgres::{PostgresConnectionManager, bb8::Pool};
    use geoengine_datatypes::{primitives::DateTime, test_data};
    use std::sync::Arc;
    use tokio_postgres::NoTls;

    #[test]
    fn it_names_the_database_without_credentials() {
        let config = DatabaseConnectionConfig {
            host: "db.example.com".to_owned(),
            port: 5433,
            database: "geoengine".to_owned(),
            schema: "tenant".to_owned(),
            user: "secret-user".to_owned(),
            password: "secret-password".to_owned(),
        }
        .pg_config();

        let address = DatabaseAddress::from(&config).to_string();

        assert_eq!(
            address,
            "'geoengine' (schema 'tenant') at db.example.com:5433"
        );
        assert!(!address.contains("secret"));
    }

    pub async fn create_migration_0015_snapshot<Tls>(
        connection: &mut PooledConnection<'_, PostgresConnectionManager<Tls>>,
    ) -> Result<(), tokio_postgres::Error>
    where
        Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
        <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
        <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
        <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
    {
        connection
            .batch_execute(include_str!("migration_0015_snapshot.sql"))
            .await?;

        Ok(())
    }

    #[tokio::test]
    #[serial_test::parallel]
    async fn it_migrates() -> Result<(), Box<dyn std::error::Error>> {
        struct TestMigration;

        #[async_trait]
        impl Migration for TestMigration {
            fn prev_version(&self) -> Option<DatabaseVersion> {
                Some("0015_log_quota".to_string())
            }

            fn version(&self) -> DatabaseVersion {
                "0016_mock".to_string()
            }

            async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error> {
                tx.batch_execute(
                    "
                CREATE TABLE mock (id INT);
                INSERT INTO mock (id) VALUES (0), (1);
                ",
                )
                .await?;

                Ok(())
            }
        }

        struct FollowUpMigration;

        #[async_trait]
        impl Migration for FollowUpMigration {
            fn prev_version(&self) -> Option<DatabaseVersion> {
                Some(TestMigration.version())
            }

            fn version(&self) -> DatabaseVersion {
                "0017_follow_up".to_string()
            }

            async fn migrate(&self, tx: &Transaction<'_>) -> DbResult<(), Error> {
                tx.batch_execute("ALTER TABLE mock ADD COLUMN foo text DEFAULT 'placeholder';")
                    .await?;

                Ok(())
            }
        }

        let migrations: Vec<Box<dyn Migration>> =
            vec![Box::new(TestMigration), Box::new(FollowUpMigration)];

        let postgres_config = get_config_element::<crate::config::Postgres>()?;
        let db_config = DatabaseConnectionConfig::from(postgres_config);
        let pg_mgr = PostgresConnectionManager::new(db_config.pg_config(), NoTls);

        let pool = Pool::builder().build(pg_mgr).await?;

        let mut conn = pool.get().await?;

        create_migration_0015_snapshot(&mut conn).await?;

        migrate_database(&mut conn, &migrations).await?;

        let stmt = conn.prepare("SELECT * FROM mock;").await?;

        let rows = conn.query(&stmt, &[]).await?;

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get::<_, i32>(0), 0);
        assert_eq!(rows[0].get::<_, String>(1), "placeholder".to_string());
        assert_eq!(rows[1].get::<_, i32>(0), 1);
        assert_eq!(rows[1].get::<_, String>(1), "placeholder".to_string());

        Ok(())
    }

    #[tokio::test]
    #[serial_test::parallel]
    async fn it_performs_all_migrations() -> Result<(), Box<dyn std::error::Error>> {
        let postgres_config = get_config_element::<crate::config::Postgres>()?;
        let db_config = DatabaseConnectionConfig::from(postgres_config);
        let pg_mgr = PostgresConnectionManager::new(db_config.pg_config(), NoTls);

        let pool = Pool::builder().build(pg_mgr).await?;

        let mut conn = pool.get().await?;

        create_migration_0015_snapshot(&mut conn).await?;

        migrate_database(&mut conn, &all_migrations()).await?;

        Ok(())
    }

    #[tokio::test]
    #[serial_test::parallel]
    async fn it_uses_the_current_schema_if_the_database_is_empty()
    -> Result<(), Box<dyn std::error::Error>> {
        let postgres_config = get_config_element::<crate::config::Postgres>()?;
        let db_config = DatabaseConnectionConfig::from(postgres_config);
        let pg_mgr = PostgresConnectionManager::new(db_config.pg_config(), NoTls);

        let pool = Pool::builder().build(pg_mgr).await?;

        let mut conn = pool.get().await?;

        initialize_database(
            &mut conn,
            Box::new(CurrentSchemaMigration),
            &all_migrations(),
        )
        .await?;

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    #[serial_test::parallel]
    async fn it_migrates_data() -> Result<(), Box<dyn std::error::Error>> {
        // This test creates the initial schema and fills it with test data.
        // Then, it migrates the database to the newest version.
        // Finally, it tries to load the test data again via the Db implementations.

        let postgres_config = get_config_element::<crate::config::Postgres>()?;
        let db_config = DatabaseConnectionConfig::from(postgres_config);
        let pg_mgr = PostgresConnectionManager::new(db_config.pg_config(), NoTls);

        let pool = Pool::builder().max_size(1).build(pg_mgr).await?;

        let mut conn = pool.get().await?;

        // initial schema
        create_migration_0015_snapshot(&mut conn).await?;

        // insert test data on initial schema
        let test_data_sql =
            std::fs::read_to_string(test_data!("migrations/test_data.sql")).unwrap();
        conn.batch_execute(&test_data_sql).await?;

        // migrate to latest schema
        migrate_database(&mut conn, &all_migrations()).await?;

        // drop the connection because the pool is limited to one connection, s.t. we can reuse the temporary schema
        drop(conn);

        // create `PostgresDb` on migrated database and test methods
        let db = PostgresDb::new(
            pool.clone(),
            UserSession {
                id: SessionId::from_u128(0xe11c7674_7ca5_4e07_840c_260835d3fc8d),
                user: UserInfo {
                    id: UserId::from_u128(0xb589a590_9c0c_4b55_9aa2_d178a5f42a78),
                    email: Some("foobar@example.org".to_string()),
                    real_name: Some("Foo Bar".to_string()),
                },
                created: DateTime::new_utc(2023, 1, 1, 0, 0, 0),
                valid_until: DateTime::new_utc(9999, 1, 1, 0, 0, 0),
                project: None,
                view: None,
                roles: vec![RoleId::from_u128(0xb589a590_9c0c_4b55_9aa2_d178a5f42a78)],
            },
            Arc::new(crate::layers::provider_registry::DataConnectorRegistry::default()),
            crate::datasets::external::stac::StacRequestRegistry::new(),
            crate::util::tests::gdal_process_pool_without_workers(),
            crate::users::OidcManager::default(),
        );

        let projects = db
            .list_projects(ProjectListOptions {
                order: crate::projects::OrderBy::NameAsc,
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap();

        assert_ne!(projects, [] as [_; 0]);

        db.load_processing_graph(&ProcessingGraphId::from_u128(
            0x38ddfc17_016e_4910_8adf_b1af36a8590c,
        ))
        .await
        .unwrap();

        // TODO: test more methods and more Dbs

        Ok(())
    }
}
