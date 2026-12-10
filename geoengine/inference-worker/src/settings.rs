//! The settings of the worker: `Settings-default.toml` of this crate, then `Settings-inference-worker.toml` in
//! the working directory, then environment variables `INFERENCE_WORKER__<SECTION>__<KEY>`.

use crate::Config;
use config::{Environment, File, FileFormat};
use serde::Deserialize;
use std::{num::NonZeroUsize, time::Duration};

#[derive(Deserialize)]
pub struct Settings {
    pub web: Web,
    pub onnx: Onnx,
    pub logging: Logging,
    pub open_telemetry: OpenTelemetry,
}

/// See `Settings-default.toml` for the meaning of the fields.
#[derive(Deserialize)]
pub struct Web {
    pub bind_address: String,
    pub api_key: String,
    pub http_workers: usize,
    pub max_in_flight: NonZeroUsize,
    pub queue_timeout_ms: u64,
    pub max_model_mb: usize,
    pub max_infer_mb: usize,
}

#[derive(Deserialize)]
pub struct Onnx {
    pub intra_threads: usize,
    pub sessions_per_model: NonZeroUsize,
    pub max_models: u64,
}

#[derive(Deserialize)]
pub struct Logging {
    pub log_spec: String,
    pub log_to_file: bool,
    pub filename_prefix: String,
    pub log_directory: Option<String>,
}

#[derive(Deserialize)]
pub struct OpenTelemetry {
    pub enabled: bool,
    pub endpoint: String,
}

impl Settings {
    pub fn load() -> Result<Self, config::ConfigError> {
        config::Config::builder()
            .add_source(File::from_str(
                include_str!("../Settings-default.toml"),
                FileFormat::Toml,
            ))
            // not `Settings.toml`: started in the server's directory, the worker would read the server's settings
            .add_source(File::with_name("Settings-inference-worker").required(false))
            .add_source(Environment::with_prefix("inference_worker").separator("__"))
            .build()?
            .try_deserialize()
    }

    /// The limits of the worker. Fails without an API key.
    pub fn config(&self) -> Result<Config, String> {
        if self.web.api_key.is_empty() {
            return Err(
                "`web.api_key` must be set (INFERENCE_WORKER__WEB__API_KEY), the worker does not run without one"
                    .to_string(),
            );
        }

        Ok(Config {
            api_key: self.web.api_key.clone(),
            intra_threads: self.onnx.intra_threads,
            sessions_per_model: self.onnx.sessions_per_model.get(),
            max_models: self.onnx.max_models,
            max_in_flight: self.web.max_in_flight.get(),
            queue_timeout: Duration::from_millis(self.web.queue_timeout_ms),
            max_model_bytes: self.web.max_model_mb * 1024 * 1024,
            max_infer_bytes: self.web.max_infer_mb * 1024 * 1024,
            http_workers: self.web.http_workers,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_loads_the_defaults_and_requires_an_api_key() {
        let mut settings = Settings::load().unwrap();
        assert_eq!(settings.web.bind_address, "127.0.0.1:8000");
        assert!(settings.config().is_err());

        settings.web.api_key = "key".to_string();
        let config = settings.config().unwrap();
        assert_eq!(config.sessions_per_model, 4);
        assert_eq!(config.max_infer_bytes, 256 * 1024 * 1024);
    }

    #[test]
    fn it_rejects_zero_sessions_per_model() {
        let settings = config::Config::builder()
            .add_source(File::from_str(
                include_str!("../Settings-default.toml"),
                FileFormat::Toml,
            ))
            .set_override("onnx.sessions_per_model", 0)
            .unwrap()
            .build()
            .unwrap()
            .try_deserialize::<Settings>();
        assert!(settings.is_err());
    }
}
