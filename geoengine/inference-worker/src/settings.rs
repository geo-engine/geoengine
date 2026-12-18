//! The settings of the worker: `Settings-default.toml` of this crate, then `Settings-inference-worker.toml` in
//! the working directory, then environment variables `INFERENCE_WORKER__<SECTION>__<KEY>`.

use crate::Config;
use config::{Environment, File, FileFormat};
use serde::Deserialize;
use serde_with::{DurationMilliSeconds, serde_as};
use std::{
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};

#[derive(Deserialize)]
pub struct Settings {
    pub web: Web,
    pub onnx: Onnx,
    pub logging: Logging,
    pub open_telemetry: OpenTelemetry,
}

/// See `Settings-default.toml` for the meaning of the fields.
#[serde_as]
#[derive(Deserialize)]
pub struct Web {
    pub bind_address: String,
    pub api_key: String,
    pub http_workers: usize,
    pub max_in_flight: NonZeroUsize,
    #[serde(rename = "queue_timeout_ms")]
    #[serde_as(as = "DurationMilliSeconds<u64>")]
    pub queue_timeout: Duration,
    pub max_model_mb: NonZeroUsize,
    pub max_infer_mb: NonZeroUsize,
}

#[derive(Deserialize)]
pub struct Onnx {
    pub intra_threads: usize,
    pub sessions_per_model: NonZeroUsize,
    pub rows_per_run: NonZeroUsize,
    pub max_models_mb: NonZeroU64,
    pub parallel_loads: NonZeroUsize,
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

    /// The settings in tests: `Settings-default.toml`, then `Settings-test.toml` of this crate, nothing else.
    ///
    /// # Panics
    ///
    /// If the files do not parse.
    #[cfg(any(test, feature = "test-util"))]
    pub fn test() -> Self {
        config::Config::builder()
            .add_source(File::from_str(
                include_str!("../Settings-default.toml"),
                FileFormat::Toml,
            ))
            .add_source(File::from_str(
                include_str!("../Settings-test.toml"),
                FileFormat::Toml,
            ))
            .build()
            .and_then(config::Config::try_deserialize)
            .expect("the test settings should parse")
    }

    /// The limits of the worker. Fails without an API key or with a queue timeout of 0.
    pub fn config(&self) -> Result<Config, String> {
        if self.web.queue_timeout.is_zero() {
            return Err("`web.queue_timeout_ms` must be greater than 0".to_string());
        }
        if self.web.api_key.is_empty() {
            return Err(
                "`web.api_key` must be set (INFERENCE_WORKER__WEB__API_KEY), the worker does not run without one"
                    .to_string(),
            );
        }

        // respects the CPUs a container may use; ONNX Runtime's own default counts the host's cores
        let cpus = || std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let or_cpus = |threads: usize| if threads == 0 { cpus() } else { threads };

        Ok(Config {
            api_key: self.web.api_key.clone(),
            intra_threads: or_cpus(self.onnx.intra_threads),
            sessions_per_model: self.onnx.sessions_per_model.get(),
            rows_per_run: self.onnx.rows_per_run.get(),
            max_models_mb: self.onnx.max_models_mb.get(),
            parallel_loads: self.onnx.parallel_loads.get(),
            max_in_flight: self.web.max_in_flight.get(),
            queue_timeout: self.web.queue_timeout,
            max_model_bytes: self.web.max_model_mb.get() * 1024 * 1024,
            max_infer_bytes: self.web.max_infer_mb.get() * 1024 * 1024,
            http_workers: or_cpus(self.web.http_workers),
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
        assert_eq!(config.queue_timeout, Duration::from_secs(30));
        let cpus = std::thread::available_parallelism().unwrap().get();
        assert_eq!((config.intra_threads, config.http_workers), (cpus, cpus));

        settings.web.queue_timeout = Duration::ZERO;
        assert!(settings.config().is_err());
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
