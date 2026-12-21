#![allow(clippy::print_stderr, clippy::print_stdout)] // okay in CLI

use crate::api::apidoc::api_specs;
use clap::Parser;
use geoengine_operators::util::spawn_blocking;

/// Checks if the Geo Engine server is alive
#[derive(Debug, Parser)]
pub struct OpenAPIGenerate;

/// Outputs OpenAPI JSON to `STDOUT`
pub async fn output_openapi_json(_params: OpenAPIGenerate) -> Result<(), anyhow::Error> {
    spawn_blocking(write_openapi_json).await?
}

fn write_openapi_json() -> Result<(), anyhow::Error> {
    let mut spec = api_specs().openapi;

    // make server a wildcard
    spec.servers = Some(vec![
        utoipa::openapi::ServerBuilder::new()
            .url("{server}/api")
            .parameter(
                "server",
                utoipa::openapi::ServerVariableBuilder::new()
                    .default_value("https://geoengine.io")
                    .build(),
            )
            .build(),
    ]);

    println!("{}", serde_json::to_string_pretty(&spec)?);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::test_util::{cargo_bin_str, workspace_dir};
    use std::process::{Command, Stdio};

    #[test]
    fn it_generates_json() {
        let cli_result = Command::new(cargo_bin_str("geoengine-cli"))
            .arg("openapi")
            .current_dir(workspace_dir())
            .stdout(Stdio::piped())
            .output()
            .unwrap();

        assert!(
            cli_result.status.success(),
            "failed to run CLI: {cli_result:?}",
        );

        let _openapi_spec: serde_json::Value = serde_json::from_slice(&cli_result.stdout).unwrap();
    }

    #[tokio::test]
    async fn it_runs_successfully() {
        output_openapi_json(OpenAPIGenerate).await.unwrap();
    }
}
