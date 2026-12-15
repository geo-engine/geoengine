use assert_cmd::cargo_bin;
use geoengine_services::config::{Postgres, SETTINGS_FILE_ENV_VAR};
use geoengine_services::test_data;
use std::process::{ChildStderr, Command, Stdio};

/// The test settings instead of a local `Settings.toml`, which could change how the server starts.
const TEST_SETTINGS_FILE: &str = "Settings-test.toml";

struct DroppingServer {
    process: std::process::Child,
}

impl Drop for DroppingServer {
    fn drop(&mut self) {
        self.process.kill().unwrap();
    }
}

impl DroppingServer {
    fn new(schema_name: &str) -> Self {
        let process = Command::new(cargo_bin!("geoengine-server"))
            .env(SETTINGS_FILE_ENV_VAR, TEST_SETTINGS_FILE)
            .env("GEOENGINE__POSTGRES__SCHEMA", schema_name)
            // the startup check only reads a limited number of lines
            .env("GEOENGINE__LOGGING__LOG_SPEC", "info")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        Self { process }
    }

    fn stderr(&mut self) -> ChildStderr {
        self.process.stderr.take().expect("failed to read stderr")
    }
}

/// The Postgres settings the server gets, read like the server does with [`TEST_SETTINGS_FILE`].
///
/// `get_config_element` cannot do this: the services library is not built with `cfg(test)` for
/// integration tests, so it reads `Settings.toml`.
fn postgres_test_settings() -> Postgres {
    config::Config::builder()
        .add_source(config::File::with_name("Settings-default.toml"))
        .add_source(config::File::with_name(TEST_SETTINGS_FILE))
        .add_source(config::Environment::with_prefix("geoengine").separator("__"))
        .build()
        .and_then(|settings| settings.get("postgres"))
        .expect("the Postgres test settings should be valid")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn it_starts_without_warnings_and_accepts_connections() {
    const SCHEMA_NAME: &str = "it_starts_without_warnings_and_accepts_connections";

    fn run_server_and_check_warnings() {
        let mut server = DroppingServer::new(SCHEMA_NAME);

        // read log output and check for warnings
        let startup_result = Command::new(cargo_bin!("geoengine-cli"))
            .args([
                "check-successful-startup",
                "--max-lines",
                "200",
                "--fail-on-warnings",
            ])
            .stdin(Stdio::from(server.stderr()))
            .output()
            .unwrap();

        assert!(
            startup_result.status.success(),
            "failed to check startup: {startup_result:?}",
        );

        // once log outputs stop, perform a test request
        let heartbeat_result = Command::new(cargo_bin!("geoengine-cli"))
            .args(["heartbeat", "--server-url", "http://127.0.0.1:3030/api"])
            .output()
            .unwrap();

        assert!(
            heartbeat_result.status.success(),
            "server is not alive: {heartbeat_result:?}",
        );
    }

    // change cwd s.t. the config file can be found
    std::env::set_current_dir(test_data!("..")).expect("failed to set current directory");

    // create a fresh schema for this test
    let config = postgres_test_settings();
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host={host} port={port} user={user} password={password} dbname={database}",
            host = config.host,
            user = config.user,
            port = config.port,
            password = config.password,
            database = config.database
        ),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();

    // The connection object performs the actual communication with the database,
    // so spawn it off to run on its own.
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });

    client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {SCHEMA_NAME} CASCADE; CREATE SCHEMA {SCHEMA_NAME}",
        ))
        .await
        .unwrap();

    let result = std::panic::catch_unwind(move || {
        // run server 1st time -> initialization
        run_server_and_check_warnings();

        // run server 2nd time on initialized schema
        run_server_and_check_warnings();
    });

    client
        .batch_execute(&format!("DROP SCHEMA {SCHEMA_NAME} CASCADE;"))
        .await
        .unwrap();

    if let Err(error) = result {
        std::panic::resume_unwind(error);
    }
}

#[test]
fn it_refuses_to_start_with_invalid_auth_delegation_settings() {
    let output = Command::new(cargo_bin!("geoengine-server"))
        .current_dir(test_data!(".."))
        .env(
            SETTINGS_FILE_ENV_VAR,
            test_data!("settings/invalid_auth_delegation.toml"),
        )
        .env("GEOENGINE__LOGGING__LOG_SPEC", "info")
        // if the server got past the check, it would neither reach a database nor take a used port
        .env("GEOENGINE__POSTGRES__PORT", "1")
        .env("GEOENGINE__WEB__BIND_ADDRESS", "127.0.0.1:0")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        stderr.contains(
            "Server stopped with error: Invalid auth delegation setting \
             `auth_delegation.ted.grant_renewal_margin_seconds`"
        ),
        "the server should stop and name the invalid setting: {stderr}"
    );
}
