use geoengine_inference_worker::{
    State, create_environment, runtime, serve,
    settings::{Logging, OpenTelemetry, Settings},
};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_appender::{
    non_blocking::WorkerGuard,
    rolling::{RollingFileAppender, Rotation},
};
use tracing_subscriber::{
    EnvFilter,
    fmt::{
        FormatFields,
        format::{DefaultFields, FmtSpan, Writer},
    },
    layer::{Layer, SubscriberExt},
    util::SubscriberInitExt,
};

fn main() -> std::io::Result<()> {
    let settings = Settings::load().map_err(std::io::Error::other)?;
    let config = settings.config().map_err(std::io::Error::other)?;

    // the guards flush the logs when `main` ends
    let (provider, _stderr_guard, _file_guard) =
        init_subscriber(&settings.logging, &settings.open_telemetry)?;

    let environment = create_environment(config.intra_threads).map_err(std::io::Error::other)?;
    let result = runtime(&config)?.block_on(async {
        let (server, address) =
            serve(State::new(config, environment), &settings.web.bind_address).await?;
        tracing::info!(%address, "inference worker listens");
        // open requests finish before the worker ends
        server.with_graceful_shutdown(shutdown_signal()).await
    });

    if let Some(provider) = provider
        && let Err(error) = provider.shutdown()
    {
        tracing::error!("Failed to flush OpenTelemetry provider: {error}");
    }
    result
}

/// Ctrl-C, or `SIGTERM` from e.g. `docker stop`
async fn shutdown_signal() {
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::warn!("Cannot listen for SIGTERM: {error}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        () = terminate => {},
    }
    tracing::info!("inference worker stops");
}

/// Logs to stderr and, if enabled, to a daily log file and to OpenTelemetry, all filtered by `log_spec`,
/// as the server and the GDAL workers do.
fn init_subscriber(
    logging: &Logging,
    open_telemetry: &OpenTelemetry,
) -> std::io::Result<(Option<SdkTracerProvider>, WorkerGuard, Option<WorkerGuard>)> {
    let filter = || EnvFilter::try_new(&logging.log_spec).map_err(std::io::Error::other);

    // non-blocking, so that logging does not block the requests
    let (stderr_writer, stderr_guard) = tracing_appender::non_blocking(std::io::stderr());
    let stderr_layer = tracing_subscriber::fmt::layer()
        // spans are logged when they end, with the time they took
        .with_span_events(FmtSpan::CLOSE)
        .with_writer(stderr_writer)
        .with_filter(filter()?);

    let (file_layer, file_guard) = if logging.log_to_file {
        let file_appender = RollingFileAppender::builder()
            .max_log_files(7)
            .filename_prefix(&logging.filename_prefix)
            .filename_suffix("log")
            .rotation(Rotation::DAILY)
            .build(logging.log_directory.as_deref().unwrap_or("./"))
            .map_err(std::io::Error::other)?;
        let (file_writer, guard) = tracing_appender::non_blocking(file_appender);
        let layer = tracing_subscriber::fmt::layer()
            .with_span_events(FmtSpan::CLOSE)
            .with_ansi(false)
            .fmt_fields(FileFormatterWorkaround(DefaultFields::default()))
            .with_writer(file_writer)
            .with_filter(filter()?);
        (Some(layer), Some(guard))
    } else {
        (None, None)
    };

    let (open_telemetry_layer, provider) = if open_telemetry.enabled {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(open_telemetry.endpoint.clone())
            .build()
            .map_err(std::io::Error::other)?;
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(
                opentelemetry_sdk::Resource::builder_empty()
                    .with_attribute(opentelemetry::KeyValue::new(
                        "service.name",
                        "Geo Engine Inference Worker",
                    ))
                    .build(),
            )
            .build();
        let layer = tracing_opentelemetry::layer()
            .with_tracer(provider.tracer("inference-worker"))
            .with_filter(filter()?);
        (Some(layer), Some(provider))
    } else {
        (None, None)
    };

    tracing_subscriber::registry()
        .with(stderr_layer)
        .with(file_layer)
        .with(open_telemetry_layer)
        .init();
    Ok((provider, stderr_guard, file_guard))
}

// A custom formatter, because spans keep format flags in files even with `with_ansi(false)`:
// https://github.com/tokio-rs/tracing/issues/1817
struct FileFormatterWorkaround(DefaultFields);

impl<'writer> FormatFields<'writer> for FileFormatterWorkaround {
    fn format_fields<R: tracing_subscriber::field::RecordFields>(
        &self,
        writer: Writer<'writer>,
        fields: R,
    ) -> core::fmt::Result {
        self.0.format_fields(writer, fields)
    }
}
