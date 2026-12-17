use geoengine_datatypes::error::ErrorReport;
use geoengine_services::{
    config::{self, ConfigElement, get_config_element},
    error::Result,
};
use snafu::{ResultExt, Snafu};
use std::{
    num::NonZeroUsize,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tracing::Subscriber;
use tracing_appender::{
    non_blocking::WorkerGuard,
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::{
    EnvFilter, Layer,
    field::RecordFields,
    fmt::{
        FormatFields,
        format::{DefaultFields, Writer},
    },
    layer::Filter,
    prelude::*,
    registry::LookupSpan,
};

/// How long the shutdown waits for blocking tasks, so a hanging one cannot keep the process alive
const RUNTIME_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Errors that end the server process.
#[derive(Debug, Snafu)]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
enum ServerError {
    /// The config of a runtime could not be read, before logging is set up.
    #[snafu(display("Could not read the config section `[{section}]`"))]
    ReadRuntimeConfig {
        section: &'static str,
        source: geoengine_services::error::Error,
    },
    /// Logging could not be set up.
    #[snafu(display("Could not set up logging"))]
    SetUpLogging { source: LoggingError },
    /// The server could not start, once logging is set up.
    #[snafu(display("The server could not start"))]
    Start {
        source: geoengine_services::error::Error,
    },
}

/// Errors of setting up logging.
#[derive(Debug, Snafu)]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
enum LoggingError {
    /// A section of the config could not be read.
    #[snafu(display("Could not read the config section `[{section}]`"))]
    ReadConfig {
        section: &'static str,
        source: geoengine_services::error::Error,
    },
    /// The log spec is no valid filter.
    #[snafu(display("Invalid log spec `{log_spec}`"))]
    LogSpec {
        log_spec: String,
        source: tracing_subscriber::filter::ParseError,
    },
    /// The appender for the log files could not be created.
    #[snafu(display(
        "Could not create log files with prefix `{filename_prefix}` in directory `{log_directory}`"
    ))]
    LogFile {
        filename_prefix: String,
        log_directory: String,
        source: tracing_appender::rolling::InitError,
    },
    /// The exporter for OpenTelemetry could not be created.
    #[snafu(display("Could not create the OpenTelemetry exporter for endpoint `{endpoint}`"))]
    OpenTelemetryExporter {
        endpoint: String,
        source: opentelemetry_otlp::ExporterBuildError,
    },
}

impl ServerError {
    /// Whether the error was already logged, because it occurred once logging was set up.
    fn is_logged(&self) -> bool {
        match self {
            Self::ReadRuntimeConfig { .. } | Self::SetUpLogging { .. } => false,
            Self::Start { .. } => true,
        }
    }
}

/// Keeps the non-blocking log writers alive. Dropping them flushes the remaining log lines.
struct LogGuards {
    _console: WorkerGuard,
    _file: Option<WorkerGuard>,
}

/// Sets up logging as the global tracing subscriber. Runs inside the processing runtime, since
/// the OpenTelemetry exporter needs one.
fn set_up_logging() -> Result<LogGuards, ServerError> {
    reroute_gdal_logging();
    let logging_config: config::Logging = get_config_element()
        .context(ReadConfig {
            section: config::Logging::KEY,
        })
        .context(SetUpLogging)?;

    // get a new tracing subscriber registry to add all log and tracing layers to
    let registry = tracing_subscriber::Registry::default();

    // create a filter for the log message level in console output
    let console_filter = log_filter(&logging_config.log_spec).context(SetUpLogging)?;

    // create a log layer for output to the console and add it to the registry
    let (console_layer, console_guard) = console_layer_with_filter(console_filter);
    let registry = registry.with(console_layer);

    // create a filter for the log message level in file output. Since the console_filter is not copy or clone, we have to create a new one. TODO: allow a different log level for file output.
    let file_filter = log_filter(&logging_config.log_spec).context(SetUpLogging)?;

    // create a log layer for output to a file and add it to the registry
    let (file_layer, writer_drop_guard) = if logging_config.log_to_file {
        let (file_layer, writer_drop_guard) = file_layer_with_filter(
            &logging_config.filename_prefix,
            logging_config.log_directory.as_deref(),
            file_filter,
        )
        .context(SetUpLogging)?;
        (Some(file_layer), Some(writer_drop_guard))
    } else {
        (None, None)
    };
    let registry = registry.with(file_layer);

    // create a telemetry layer for output to opentelemetry and add it to the registry
    let open_telemetry_config: geoengine_services::config::OpenTelemetry = get_config_element()
        .context(ReadConfig {
            section: geoengine_services::config::OpenTelemetry::KEY,
        })
        .context(SetUpLogging)?;
    let opentelemetry_layer = if open_telemetry_config.enabled {
        Some(
            open_telemetry_layer(&open_telemetry_config, &logging_config.log_spec)
                .context(SetUpLogging)?,
        )
    } else {
        None
    };
    let registry = registry.with(opentelemetry_layer);

    // initialize the registry as the global tracing subscriber
    registry.init();

    Ok(LogGuards {
        _console: console_guard,
        _file: writer_drop_guard,
    })
}

/// Starts the server, which serves requests on `http_runtime`, and logs how it stopped.
async fn start_server(http_runtime: tokio::runtime::Handle) -> Result<(), ServerError> {
    let result = run_server(http_runtime).await.context(Start);
    match &result {
        Ok(()) => tracing::info!("Server stopped successfully"),
        Err(error) => tracing::error!("{}", ErrorReport::new(error)),
    }
    result
}

/// Starts the server once logging is set up.
async fn run_server(http_runtime: tokio::runtime::Handle) -> Result<()> {
    let runtime_config: config::ProcessingRuntime = get_config_element()?;
    tracing::info!(
        worker_threads = tokio::runtime::Handle::current().metrics().num_workers(),
        max_blocking_threads = runtime_config.max_blocking_threads.get(),
        "Processing runtime"
    );

    #[cfg(feature = "runtime-metrics")]
    spawn_runtime_metrics_logger();

    let server_info = geoengine_services::util::server::ServerInfo {
        build_date: env!("VERGEN_BUILD_DATE"),
        commit_hash: option_env!("VERGEN_GIT_SHA").unwrap_or("unknown"), // 'unknown' if not built in a git repository
        version: env!("CARGO_PKG_VERSION"),
        features: env!("VERGEN_CARGO_FEATURES"),
    };

    geoengine_services::server::start_server(None, server_info, http_runtime).await
}

/// Parses the `log_spec` into a filter.
fn log_filter(log_spec: &str) -> Result<EnvFilter, LoggingError> {
    EnvFilter::try_new(log_spec).context(LogSpec { log_spec })
}

fn open_telemetry_layer<S>(
    open_telemetry_config: &geoengine_services::config::OpenTelemetry,
    log_spec: &str,
) -> Result<impl Layer<S>, LoggingError>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::trace::Sampler;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    let endpoint = open_telemetry_config.endpoint.clone();

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint.clone())
        .build()
        .context(OpenTelemetryExporter { endpoint })?;
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(Sampler::AlwaysOn)
        .with_resource(
            opentelemetry_sdk::Resource::builder_empty()
                .with_attribute(opentelemetry::KeyValue::new("service.name", "Geo Engine"))
                .build(),
        )
        .build();

    let tracer = provider.tracer("Geo Engine");
    let opentelemetry_filter = log_filter(log_spec)?;

    let opentelemetry = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(opentelemetry_filter);
    Ok(opentelemetry)
}

fn console_layer_with_filter<S, F: Filter<S> + 'static>(
    filter: F,
) -> (impl Layer<S> + use<S, F>, WorkerGuard)
where
    S: Subscriber,
    for<'a> S: LookupSpan<'a>,
{
    // we use the non-blocking wrapper around stderr so that we don't block the worker on logging. The guard is dropped at the end of main to flush any remaining logs.
    let (non_blocking_writer, guard) = tracing_appender::non_blocking(std::io::stderr());
    let layer = tracing_subscriber::fmt::layer()
        .pretty()
        .with_file(false)
        .with_target(true)
        .with_ansi(true)
        .with_writer(non_blocking_writer)
        .with_filter(filter);
    (layer, guard)
}

// we use a custom formatter because there are still format flags within spans even when `with_ansi` is false due to bug: https://github.com/tokio-rs/tracing/issues/1817
struct FileFormatterWorkaround(DefaultFields);

impl<'writer> FormatFields<'writer> for FileFormatterWorkaround {
    fn format_fields<R: RecordFields>(
        &self,
        writer: Writer<'writer>,
        fields: R,
    ) -> core::fmt::Result {
        self.0.format_fields(writer, fields)
    }
}

fn file_layer_with_filter<S, F: Filter<S> + 'static>(
    filename_prefix: &str,
    log_directory: Option<&str>,
    filter: F,
) -> Result<(impl Layer<S> + use<S, F>, WorkerGuard), LoggingError>
where
    S: Subscriber,
    for<'a> S: LookupSpan<'a>,
{
    let log_directory = log_directory.unwrap_or("./");
    let file_appender = RollingFileAppender::builder()
        .max_log_files(7)
        .filename_prefix(filename_prefix)
        .filename_suffix("log")
        .rotation(Rotation::DAILY)
        .build(log_directory)
        .context(LogFile {
            filename_prefix,
            log_directory,
        })?;

    let (non_blocking_writer, guard) = tracing_appender::non_blocking(file_appender);

    let layer = tracing_subscriber::fmt::layer()
        .with_file(false)
        .with_target(true)
        // we use a custom formatter because there are still format flags within spans even when `with_ansi` is false due to bug: https://github.com/tokio-rs/tracing/issues/1817
        .fmt_fields(FileFormatterWorkaround(DefaultFields::default()))
        .with_ansi(false)
        .with_writer(non_blocking_writer)
        .with_filter(filter);
    Ok((layer, guard))
}

/// Logs the metrics of the current Tokio runtime every second at target `runtime_metrics`.
/// Polls, local queue depths and blocking pool metrics need `RUSTFLAGS="--cfg tokio_unstable"`.
#[cfg(feature = "runtime-metrics")]
fn spawn_runtime_metrics_logger() {
    let monitor = tokio_metrics::RuntimeMonitor::new(&tokio::runtime::Handle::current());
    tokio::spawn(async move {
        for m in monitor.intervals() {
            #[cfg(not(tokio_unstable))]
            tracing::info!(
                target: "runtime_metrics",
                workers = m.workers_count,
                busy_ratio = m.busy_ratio(),
                live_tasks = m.live_tasks_count,
                global_queue_depth = m.global_queue_depth,
                parks = m.total_park_count,
            );
            #[cfg(tokio_unstable)]
            tracing::info!(
                target: "runtime_metrics",
                workers = m.workers_count,
                busy_ratio = m.busy_ratio(),
                live_tasks = m.live_tasks_count,
                global_queue_depth = m.global_queue_depth,
                parks = m.total_park_count,
                polls = m.total_polls_count,
                mean_poll_us = m.mean_poll_duration.as_micros(),
                steals = m.total_steal_count,
                local_queue_depth = m.total_local_queue_depth,
                max_local_queue_depth = m.max_local_queue_depth,
                blocking_threads = m.blocking_threads_count,
                idle_blocking_threads = m.idle_blocking_threads_count,
                blocking_queue_depth = m.blocking_queue_depth,
            );
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
}

/// We install a GDAL error handler that logs all messages with our log macros.
fn reroute_gdal_logging() {
    gdal::config::set_error_handler(|error_type, error_num, error_msg| {
        const LOG_TARGET: &str = "GDAL";
        match error_type {
            gdal::errors::CplErrType::None => {
                // should never log anything
                tracing::info!(target: LOG_TARGET, "GDAL None {error_num}: {error_msg}");
            }
            gdal::errors::CplErrType::Debug => {
                tracing::debug!(target: LOG_TARGET, "GDAL Debug {error_num}: {error_msg}");
            }
            gdal::errors::CplErrType::Warning => {
                tracing::warn!(target: LOG_TARGET, "GDAL Warning {error_num}: {error_msg}");
            }
            gdal::errors::CplErrType::Failure => {
                tracing::error!(target: LOG_TARGET, "GDAL Failure {error_num}: {error_msg}");
            }
            gdal::errors::CplErrType::Fatal => {
                tracing::error!(target: LOG_TARGET, "GDAL Fatal {error_num}: {error_msg}");
            }
        }
    });
}

/// The sizes and thread names of a runtime.
struct RuntimeSpec {
    /// Worker threads are named `{thread_prefix}-w-N`, blocking threads `{thread_prefix}-b-N`.
    thread_prefix: &'static str,
    /// `0` for Tokio's default (one per core)
    worker_threads: usize,
    max_blocking_threads: NonZeroUsize,
}

impl RuntimeSpec {
    fn processing(config: &config::ProcessingRuntime) -> Self {
        Self {
            thread_prefix: "ge-tokio",
            worker_threads: config.worker_threads,
            max_blocking_threads: config.max_blocking_threads,
        }
    }

    fn http(config: &config::Web) -> Self {
        Self {
            thread_prefix: "ge-http",
            worker_threads: config.workers,
            max_blocking_threads: config.max_blocking_threads,
        }
    }
}

/// Builds the same runtime as `#[tokio::main]` with the sizes and thread names of `spec`.
fn build_runtime(spec: &RuntimeSpec) -> tokio::runtime::Runtime {
    // the builder spawns all worker threads inside `build()`, so names generated before it returns belong to workers
    let building = Arc::new(AtomicBool::new(true));
    let next_index = Arc::new(AtomicUsize::new(0));

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if spec.worker_threads > 0 {
        builder.worker_threads(spec.worker_threads);
    }
    let thread_prefix = spec.thread_prefix;
    let runtime = builder
        .enable_all()
        .max_blocking_threads(spec.max_blocking_threads.get())
        .thread_name_fn({
            let building = building.clone();
            let next_index = next_index.clone();
            move || {
                let index = next_index.fetch_add(1, Ordering::Relaxed);
                if building.load(Ordering::Relaxed) {
                    format!("{thread_prefix}-w-{index}")
                } else {
                    format!("{thread_prefix}-b-{index}")
                }
            }
        })
        .build()
        .expect("the Tokio runtime must be buildable");
    building.store(false, Ordering::Relaxed);

    debug_assert_eq!(
        next_index.load(Ordering::Relaxed),
        runtime.metrics().num_workers()
    );

    runtime
}

fn main() -> ExitCode {
    // read before the runtimes start, since their sizes are fixed at build time
    let runtime_configs = get_config_element::<config::ProcessingRuntime>()
        .context(ReadRuntimeConfig {
            section: config::ProcessingRuntime::KEY,
        })
        .and_then(|processing| {
            let web = get_config_element::<config::Web>().context(ReadRuntimeConfig {
                section: config::Web::KEY,
            })?;
            Ok((processing, web))
        });
    let (processing_config, web_config) = match runtime_configs {
        Ok(configs) => configs,
        Err(error) => return exit_with_error(&error),
    };
    let processing_runtime = build_runtime(&RuntimeSpec::processing(&processing_config));
    let http_runtime = build_runtime(&RuntimeSpec::http(&web_config));

    // queries run on the processing runtime, requests are served on the HTTP runtime
    let (result, log_guards) = match processing_runtime.block_on(async { set_up_logging() }) {
        Ok(log_guards) => (
            processing_runtime.block_on(start_server(http_runtime.handle().clone())),
            Some(log_guards),
        ),
        Err(error) => (Err(error), None),
    };

    // `start_server` returns once the server has stopped; a hanging blocking task must not keep the process alive
    // one deadline for both runtimes, so a stop does not take twice as long
    let deadline = std::time::Instant::now() + RUNTIME_SHUTDOWN_TIMEOUT;
    http_runtime.shutdown_timeout(deadline.saturating_duration_since(std::time::Instant::now()));
    processing_runtime
        .shutdown_timeout(deadline.saturating_duration_since(std::time::Instant::now()));
    // after the runtimes, which may still log, e.g. queries of connections they drop
    drop(log_guards);

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => exit_with_error(&error),
    }
}

/// Prints the report of `error` to stderr unless it was already logged, and returns a failure
/// exit code.
#[allow(
    clippy::print_stderr,
    reason = "logging is not set up yet, so this is the only way to report the error"
)]
fn exit_with_error(error: &ServerError) -> ExitCode {
    if !error.is_logged() {
        eprintln!("{}", ErrorReport::new(error));
    }
    ExitCode::FAILURE
}
