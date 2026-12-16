use crate::{
    api::{
        handlers::{ogc::error::OgcApiError, projects::ProjectHandlerError},
        model::responses::{
            ErrorResponse,
            datasets::errors::{
                AddDatasetTilesError, CreateDatasetError, GetDatasetError, UpdateDatasetError,
            },
        },
    },
    config::get_config_element,
    error::Result,
    machine_learning::error::MachineLearningError,
};
use actix_http::{
    Extensions, HttpMessage, StatusCode,
    body::{BoxBody, EitherBody, MessageBody},
    header::{HeaderName, HeaderValue},
    uri::PathAndQuery,
};
use actix_web::{
    HttpRequest, HttpResponse,
    dev::{ServiceFactory, ServiceRequest, ServiceResponse},
    error::{InternalError, JsonPayloadError, QueryPayloadError},
    http, middleware, web,
};
use futures::future::BoxFuture;
use geoengine_datatypes::{error::ErrorReport, primitives::CacheHint};
use std::{any::Any, fmt::Write, num::NonZeroUsize, time::Duration};
use tracing::{Span, debug, info};
use tracing_actix_web::{RequestId, RootSpanBuilder};
use url::Url;
use utoipa::{ToSchema, openapi::OpenApi};

/// Custom root span for web requests that paste a request id to all logs.
pub struct CustomRootSpanBuilder;

impl RootSpanBuilder for CustomRootSpanBuilder {
    fn on_request_start(request: &ServiceRequest) -> Span {
        // TODO: rethink this error handling
        let request_id = request
            .extensions()
            .get::<RequestId>()
            .copied()
            .expect("it should not run without the `RequestId` extension");

        let span = tracing::info_span!("Request", request_id = %request_id);

        // Emit HTTP request at the beginng of the span.
        {
            let _entered = span.enter();

            let head = request.head();
            let http_method = head.method.as_str();

            let http_route: std::borrow::Cow<'static, str> = request
                .match_pattern()
                .map_or_else(|| "default".into(), Into::into);

            let http_target = request
                .uri()
                .path_and_query()
                .map_or("", PathAndQuery::as_str);

            tracing::info!(
                target: "HTTP request",
                method = %http_method,
                route = %http_route,
                target = %http_target,
            );
        }

        span
    }

    fn on_request_end<B>(_span: Span, outcome: &Result<ServiceResponse<B>, actix_web::Error>) {
        match outcome {
            Ok(response) => {
                if let Some(error) = response.response().error() {
                    let request_id = response.request().extensions().get::<RequestId>().copied();
                    log_request_error(error, response.status(), request_id);
                }
            }
            // there is no request to read the id from, but the request span still carries it
            Err(error) => log_request_error(error, error.as_response_error().status_code(), None),
        }
    }
}

/// Logs a failed request with its status and the full cause chain of its error:
/// server errors at `ERROR` and all other statuses at `WARN` level.
///
/// The `request_id` is a field of the event itself, since the request span may be disabled
/// at the event's level.
/// The report is only built if the event is enabled.
fn log_request_error(error: &actix_web::Error, status: StatusCode, request_id: Option<RequestId>) {
    let status_code = status.as_u16();
    let request_id = request_id.map(tracing::field::display);
    if status.is_server_error() {
        tracing::error!(
            status = status_code,
            request_id,
            "Request failed: {}",
            request_error_report(error)
        );
    } else {
        // TODO: log client errors at `DEBUG` once errors are classified, because today many
        // server-side faults are still reported as `400 Bad Request`
        tracing::warn!(
            status = status_code,
            request_id,
            "Request failed: {}",
            request_error_report(error)
        );
    }
}

/// Creates the report of a request error.
///
/// An [`actix_web::Error`] hides the cause chain of its inner error, because
/// [`actix_web::ResponseError`] is no [`std::error::Error`].
/// So this downcasts it to our error types that implement [`actix_web::ResponseError`],
/// and falls back to the display text of the [`actix_web::Error`] for all others.
fn request_error_report(error: &actix_web::Error) -> ErrorReport {
    fn report_of<E>(error: &actix_web::Error) -> Option<ErrorReport>
    where
        E: actix_web::ResponseError + std::error::Error + 'static,
    {
        error.as_error::<E>().map(|error| ErrorReport::new(error))
    }

    report_of::<crate::error::Error>(error)
        .or_else(|| report_of::<OgcApiError>(error))
        .or_else(|| report_of::<ProjectHandlerError>(error))
        .or_else(|| report_of::<MachineLearningError>(error))
        .or_else(|| report_of::<CreateDatasetError>(error))
        .or_else(|| report_of::<GetDatasetError>(error))
        .or_else(|| report_of::<UpdateDatasetError>(error))
        .or_else(|| report_of::<AddDatasetTilesError>(error))
        .unwrap_or_else(|| ErrorReport::new(error))
}

/// Calculate maximum number of blocking threads **per worker** for `workers` workers, `0` for
/// actix' default.
///
/// By default set to 512 / workers.
///
/// TODO: use blocking threads globally instead of per worker.
///
pub(crate) fn calculate_max_blocking_threads_per_worker(workers: usize) -> usize {
    const MIN_BLOCKING_THREADS_PER_WORKER: usize = 32;

    // Taken from `actix_server::ServerBuilder`.
    // By default, server uses number of available logical CPU as thread count.
    let number_of_workers = if workers > 0 {
        workers
    } else {
        std::thread::available_parallelism().map_or(1, NonZeroUsize::get)
    };

    // Taken from `actix_server::ServerWorkerConfig`.
    let max_blocking_threads = std::cmp::max(512 / number_of_workers, 1);

    std::cmp::max(max_blocking_threads, MIN_BLOCKING_THREADS_PER_WORKER)
}

pub(crate) fn configure_extractors(cfg: &mut web::ServiceConfig) {
    cfg.app_data(
        web::JsonConfig::default().error_handler(|err, _req| handle_json_payload_error(err)),
    );
    cfg.app_data(web::QueryConfig::default().error_handler(|err, _req| {
        match err {
            QueryPayloadError::Deserialize(err) => ErrorResponse {
                error: "UnableToParseQueryString".to_string(),
                message: format!("Unable to parse query string: {err}"),
            }
            .into(),
            _ => {
                debug!("Unknown QueryPayloadError variant");
                ErrorResponse {
                    error: "UnknownError".to_string(),
                    message: "Unknown Error".to_string(),
                }
                .into()
            }
        }
    }));
}

pub fn handle_json_payload_error(err: actix_web::error::JsonPayloadError) -> actix_web::Error {
    match err {
        JsonPayloadError::ContentType => InternalError::from_response(
            err,
            HttpResponse::UnsupportedMediaType().json(ErrorResponse {
                error: "UnsupportedMediaType".to_string(),
                message: "Unsupported content type header.".to_string(),
            }),
        )
        .into(),
        JsonPayloadError::Overflow { limit } => InternalError::from_response(
            err,
            HttpResponse::PayloadTooLarge().json(ErrorResponse {
                error: "Overflow".to_string(),
                message: format!("JSON payload has exceeded limit ({limit} bytes)."),
            }),
        )
        .into(),
        JsonPayloadError::OverflowKnownLength { length, limit } => InternalError::from_response(
            err,
            HttpResponse::PayloadTooLarge().json(ErrorResponse {
                error: "Overflow".to_string(),
                message: format!(
                    "JSON payload ({length} bytes) is larger than allowed (limit: {limit} bytes)."
                ),
            }),
        )
        .into(),
        JsonPayloadError::Payload(err) => ErrorResponse {
            error: "Payload".to_string(),
            message: err.to_string(),
        }
        .into(),
        JsonPayloadError::Deserialize(err) => ErrorResponse {
            error: "BodyDeserializeError".to_string(),
            message: format!("Error in user input: {err}"),
        }
        .into(),
        JsonPayloadError::Serialize(err) => ErrorResponse {
            error: "BodySerializeError".to_string(),
            message: err.to_string(),
        }
        .into(),
        _ => {
            debug!("Unknown JsonPayloadError variant");
            ErrorResponse {
                error: "UnknownError".to_string(),
                message: "Unknown Error".to_string(),
            }
            .into()
        }
    }
}

// passed in by the binary, so build info changing on every commit does not recompile this library
#[derive(Debug, Clone, Copy, serde::Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub build_date: &'static str,
    pub commit_hash: &'static str,
    pub version: &'static str,
    pub features: &'static str,
}

/// Shows information about the server software version.
#[utoipa::path(
    tag = "General",
    get,
    path = "/info",
    responses(
        (status = 200, description = "Server software information", body = ServerInfo,
            example = json!({
                "buildDate": "2022-09-29",
                "commitHash": "555dc6d84d3682c37490a145d53c5097d0b81b27",
                "version": "0.7.0",
                "features": "default"
              }))
    )
)]
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn server_info_handler(
    server_info: web::Data<ServerInfo>,
) -> impl actix_web::Responder {
    web::Json(**server_info)
}

/// Server availablity check.
#[utoipa::path(
    tag = "General",
    get,
    path = "/available",
    responses(
        (status = 204, description = "Server availablity check")
    )
)]
#[allow(clippy::unused_async)] // the function signature of request handlers requires it
pub(crate) async fn available_handler() -> impl actix_web::Responder {
    HttpResponse::Ok().status(StatusCode::NO_CONTENT).finish()
}

#[allow(clippy::unnecessary_wraps)]
pub(crate) fn render_404(
    mut response: ServiceResponse,
) -> actix_web::Result<middleware::ErrorHandlerResponse<BoxBody>> {
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::header::HeaderValue::from_static("application/json"),
    );

    let response_json_string = serde_json::to_string(&ErrorResponse {
        error: "NotFound".to_string(),
        message: "Not Found".to_string(),
    })
    .expect("Serialization of fixed ErrorResponse must not fail");

    let response = response.map_body(|_, _| EitherBody::new(response_json_string.boxed()));

    Ok(middleware::ErrorHandlerResponse::Response(response))
}

#[allow(clippy::unnecessary_wraps)]
pub(crate) fn render_405(
    mut response: ServiceResponse,
) -> actix_web::Result<middleware::ErrorHandlerResponse<BoxBody>> {
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::header::HeaderValue::from_static("application/json"),
    );

    let response_json_string = serde_json::to_string(&ErrorResponse {
        error: "MethodNotAllowed".to_string(),
        message: "HTTP method not allowed.".to_string(),
    })
    .expect("Serialization of fixed ErrorResponse must not fail");

    let response = response.map_body(|_, _| EitherBody::new(response_json_string.boxed()));

    Ok(middleware::ErrorHandlerResponse::Response(response))
}

// this is a workaround to be able to serve swagger UI and the openapi.json behind a proxy (/api)
// TODO: remove this when utoipa allows configuring the paths to serve the openapi.json and to include it in the swagger UI separately
pub fn serve_openapi_json<
    T: ServiceFactory<ServiceRequest, Config = (), Error = actix_web::Error, InitError = ()>,
>(
    app: actix_web::Scope<T>,
    api_urls: &mut Vec<(utoipa_swagger_ui::Url, OpenApi)>,
    name: &'static str,
    ui_url: &'static str,
    serve_url: &str,
    openapi: OpenApi,
) -> actix_web::Scope<T> {
    api_urls.push((utoipa_swagger_ui::Url::new(name, ui_url), openapi.clone()));
    app.route(
        serve_url,
        web::get().to(move || {
            let openapi = openapi.clone();
            async move { web::Json(openapi) }
        }),
    )
}

pub(crate) fn log_server_info(version: &ServerInfo) -> Result<()> {
    fn enabled_disabled(enabled: bool) -> &'static str {
        if enabled { "enabled" } else { "disabled" }
    }

    let cache_config: crate::config::Cache = get_config_element()?;
    let oidc_config: crate::config::Oidc = get_config_element()?;
    let open_telemetry: crate::config::OpenTelemetry = get_config_element()?;
    let postgres_config: crate::config::Postgres = get_config_element()?;
    let quota_config: crate::config::Quota = get_config_element()?;
    let session_config: crate::config::Session = get_config_element()?;
    let user_config: crate::config::User = get_config_element()?;
    let web_config: crate::config::Web = get_config_element()?;

    let external_address = web_config.api_url()?;
    let local_address = Url::parse(&format!(
        "http://{}{}",
        web_config.bind_address, web_config.api_prefix
    ))?;
    let swagger_url = external_address.join("swagger-ui/")?;

    let mut cache_enabled = enabled_disabled(cache_config.enabled).to_string();
    if cache_config.enabled {
        let _ = write!(cache_enabled, " ({} MB)", cache_config.size_in_mb);
    }

    info!(
        "Version" = %version.version,
        "Commit" = %version.commit_hash,
        "Build Date" = %version.build_date,
        "Build Features" = Some(version.features).filter(|s| !s.trim().is_empty()),
        "Local Address" = %local_address,
        "External Address" = %external_address,
        "Swagger URL" = %swagger_url,
        "Clear DB on Start" = postgres_config.clear_database_on_start,
        "Anonymous Access" = enabled_disabled(session_config.anonymous_access),
        "User Registration" = enabled_disabled(user_config.registration),
        "OIDC" = enabled_disabled(oidc_config.enabled),
        "OpenTelemetry Tracing" = enabled_disabled(open_telemetry.enabled),
        "OpenTelemetry Tracing Endpoint" = open_telemetry.enabled.then_some(open_telemetry.endpoint.as_str()),
        "Cache" = enabled_disabled(cache_config.enabled),
        "Cache Size" = cache_config.enabled.then(|| format!("{} MB", cache_config.size_in_mb)),
        "Quota Tracking" = ?quota_config.mode,
        "Server starting with configuration",
    );

    Ok(())
}

#[allow(clippy::unused_async)]
// async is required for the request handler signature
pub async fn not_implemented_handler() -> HttpResponse {
    HttpResponse::NotImplemented().finish()
}

#[cfg(target_os = "linux")]
pub struct SocketFd {
    pub fd: std::os::unix::prelude::RawFd,
    /// Set to `false` when the fd number is re-used by a new connection; see [`connection_closed`].
    pub still_open: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

/// Peeks at a socket without ever waiting for data. The fd can be recycled for a blocking socket
/// before the per-connection reuse flag is observed, so this probe must remain nonblocking.
#[cfg(target_os = "linux")]
fn peek_socket(fd: std::os::unix::prelude::RawFd, data: &mut [u8; 1]) -> nix::Result<usize> {
    nix::sys::socket::recv(
        fd,
        data,
        nix::sys::socket::MsgFlags::MSG_PEEK | nix::sys::socket::MsgFlags::MSG_DONTWAIT,
    )
}

/// Global registry of socket fds that are currently held by connections, mapped to a flag
/// that is set to `false` as soon as the fd number is claimed by a new connection. See
/// [`connection_closed`] for the rationale.
///
/// All monitors of the same connection share one flag (stored in its connection data), since
/// HTTP/1.1 keep-alive multiplexes many requests over a single connection. Entries are only
/// overwritten when the fd number is re-used, so the map stays bounded by the fd limit.
#[cfg(target_os = "linux")]
static MONITORED_FDS: std::sync::LazyLock<
    dashmap::DashMap<std::os::unix::prelude::RawFd, std::sync::Arc<std::sync::atomic::AtomicBool>>,
> = std::sync::LazyLock::new(dashmap::DashMap::new);

/// attach the connection's socket file descriptor and its "still open" flag to the connection data
#[cfg(target_os = "linux")]
pub fn connection_init(connection: &dyn Any, data: &mut Extensions) {
    use actix_rt::net::TcpStream;
    use std::num::NonZeroI32;
    use std::os::unix::prelude::{AsRawFd, RawFd};

    if let Some(sock) = connection.downcast_ref::<TcpStream>() {
        let fd = sock.as_raw_fd();
        if let Ok(fd) = NonZeroI32::try_from(fd) {
            let fd = RawFd::from(fd);

            // Register the connection under its fd. If a previous, now-closed connection is
            // still registered under this fd number, the kernel re-used it for the new
            // connection. Invalidate the old flag so its monitors report the close
            // immediately instead of polling the fd of an unrelated, live connection forever
            // (which would delay cancellation).
            let still_open = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            if let Some(previous) = MONITORED_FDS.insert(fd, still_open.clone()) {
                // the fd is re-used: the old connection is definitely gone
                previous.store(false, std::sync::atomic::Ordering::SeqCst);
            }

            data.insert(SocketFd { fd, still_open });
        }
    }
}

/// start a new task that monitors the request's socket file descriptor and tries to detect when the connection is closed.
/// The returned join handle can be awaited to get notified when the connection is closed (or, if given, when the timeout is reached).
///
/// The socket fd number may be re-used by a subsequent connection before we notice that the
/// old connection was closed. To detect this, [`connection_init`] registers every live
/// connection's fd together with a per-connection `still_open` flag in [`MONITORED_FDS`] and
/// stores that flag in the connection data. When the fd is re-used, `connection_init` flips the
/// old flag, so the monitor observes the close even though the kernel would happily report the
/// recycled fd as "still valid". Since the flag is registered when the connection is accepted,
/// this also covers the race where the fd is already re-used before this function is called:
/// the monitor then sees the flag already flipped.
#[cfg(target_os = "linux")]
pub fn connection_closed(req: &HttpRequest, timeout: Option<Duration>) -> BoxFuture<'static, ()> {
    use futures::TryFutureExt;
    use nix::errno::Errno;
    use std::time::Instant;

    const CONNECTION_MONITOR_INTERVAL_SECONDS: u64 = 1;

    if let Some(socket_fd) = req.conn_data::<SocketFd>() {
        let fd = socket_fd.fd;
        let still_open = socket_fd.still_open.clone();

        // 1-byte peek buffer: `recv` fills one byte if the connection is alive, returns
        // `Ok(0)` only on a closed connection, and `EAGAIN` on an idle-but-open socket.
        let mut data = [0u8; 1];

        let handle = crate::util::spawn(async move {
            let start = Instant::now();

            // NOTE: loop while the timeout has NOT elapsed yet; exits once the timeout
            //       is reached so the caller learns about it (see function doc).
            while timeout.is_none_or(|t| start.elapsed() < t) {
                // the fd was handed back to the kernel and re-used by a new connection
                if !still_open.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }

                let r = peek_socket(fd, &mut data);

                match r {
                    Ok(0)
                    | Err(
                        Errno::EBADF
                        | Errno::ENOTCONN
                        | Errno::ECONNRESET
                        | Errno::ECONNABORTED
                        | Errno::ENOTSOCK
                        | Errno::EPIPE,
                    ) => {
                        // the connection seems to be closed
                        return;
                    }
                    _ => (), // the connection seems to be still valid
                }

                tokio::time::sleep(std::time::Duration::from_secs(
                    CONNECTION_MONITOR_INTERVAL_SECONDS,
                ))
                .await;
            }
        });

        // stop monitoring once the request is done, not only when the connection closes
        let handle = tokio_util::task::AbortOnDropHandle::new(handle);

        // TODO: return `pending` on JoinError?
        let handle = handle.unwrap_or_else(|_| ());

        Box::pin(handle)
    } else if let Some(timeout) = timeout {
        Box::pin(tokio::time::sleep(timeout))
    } else {
        Box::pin(futures::future::pending())
    }
}

// on non-linux systems we do not monitor the connections because they would require a different implementation

#[cfg(not(target_os = "linux"))]
pub fn connection_init(_connection: &dyn Any, _data: &mut Extensions) {}

#[cfg(not(target_os = "linux"))]
pub fn connection_closed(_req: &HttpRequest, timeout: Option<Duration>) -> BoxFuture<'static, ()> {
    if let Some(timeout) = timeout {
        Box::pin(tokio::time::sleep(timeout))
    } else {
        Box::pin(futures::future::pending())
    }
}

pub trait CacheControlHeader {
    fn cache_control_header(&self) -> (HeaderName, HeaderValue);
}

impl CacheControlHeader for CacheHint {
    fn cache_control_header(&self) -> (HeaderName, HeaderValue) {
        let value = match self.expires().seconds_to_expiration() {
            // RFC 2616:
            // "To mark a response as "never expires," an origin server sends an Expires date approximately one year
            // from the time the response is sent. HTTP/1.1 servers SHOULD NOT send Expires dates more than one year in the future."
            s if s > 31_536_000 => HeaderValue::from_str("private, max-age=31536000")
                .expect("should be a valid header value according to the HTTP standard"),
            0 => HeaderValue::from_str("no-cache")
                .expect("should be a valid header value according to the HTTP standard"),
            s => HeaderValue::from_str(&format!("private, max-age={s}"))
                .expect("should be a valid header value according to the HTTP standard"),
        };

        (actix_http::header::CACHE_CONTROL, value)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use indoc::indoc;

    #[test]
    fn it_splits_512_blocking_threads_over_the_workers_with_a_minimum_of_32() {
        let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        assert_eq!(
            calculate_max_blocking_threads_per_worker(0),
            calculate_max_blocking_threads_per_worker(cores)
        );
        assert_eq!(calculate_max_blocking_threads_per_worker(4), 128);
        assert_eq!(calculate_max_blocking_threads_per_worker(64), 32);
    }

    #[test]
    fn it_reports_the_cause_chain_of_request_errors() {
        let error = actix_web::Error::from(crate::error::Error::WebServer {
            source: crate::server::WebServerError::BindAddress {
                address: ([127, 0, 0, 1], 3030).into(),
                source: std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    "Address already in use",
                ),
            },
        });

        assert_eq!(
            request_error_report(&error).to_string(),
            indoc! {"
                The web server failed
                  1: Could not bind to address 127.0.0.1:3030
                  2: Address already in use"}
        );
    }

    #[test]
    fn it_reports_the_display_text_of_unknown_request_errors() {
        let error = actix_web::error::ErrorBadRequest("Invalid input");

        assert_eq!(request_error_report(&error).to_string(), "Invalid input");
    }

    #[test]
    fn it_does_not_block_when_peeking_an_idle_blocking_socket() {
        use nix::errno::Errno;
        use std::{os::fd::AsRawFd, os::unix::net::UnixStream, sync::mpsc, thread};

        let (socket, peer) = UnixStream::pair().expect("should create a local socket pair");
        let fd = socket.as_raw_fd();
        let (sender, receiver) = mpsc::channel();
        let probe = thread::spawn(move || {
            let mut data = [0u8; 1];
            let result = peek_socket(fd, &mut data);
            let _ = sender.send(result);
            drop(socket);
        });

        match receiver.recv_timeout(Duration::from_secs(1)) {
            Ok(Err(Errno::EAGAIN)) => {}
            Ok(result) => panic!("idle socket probe should return EAGAIN, got {result:?}"),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // If the probe regresses to a blocking recv, closing the peer makes it return EOF
                // so the test can still join the worker instead of leaving a hung test thread.
                drop(peer);
                probe
                    .join()
                    .expect("probe thread should stop after peer close");
                panic!("idle blocking socket probe should return promptly");
            }
            Err(error) => panic!("probe result channel should stay connected: {error}"),
        }
        probe.join().expect("probe thread should finish");
    }

    #[tokio::test]
    async fn it_invalidates_old_fd_flag_on_fd_reuse() {
        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("should bind to a free port");
        let address = listener
            .local_addr()
            .expect("should return the listener's address");

        let client_a =
            std::net::TcpStream::connect(address).expect("should connect to the listener");
        let accepted_a = listener.accept().expect("should accept connection a").0;
        accepted_a
            .set_nonblocking(true)
            .expect("should make connection a non-blocking");
        let connection_a = tokio::net::TcpStream::from_std(accepted_a)
            .expect("should register connection a with the io driver");

        let mut data_a = Extensions::default();
        connection_init(&connection_a, &mut data_a);
        let socket_fd_a = data_a
            .remove::<SocketFd>()
            .expect("connection_init should insert a SocketFd");
        assert!(
            socket_fd_a
                .still_open
                .load(std::sync::atomic::Ordering::SeqCst)
        );

        let mut data_b = Extensions::default();
        // Registering this accepted socket again simulates a new connection claiming the same fd,
        // without relying on the kernel's fd allocation order while tests run in parallel.
        connection_init(&connection_a, &mut data_b);

        // the flag of the old connection must be invalidated so its monitor reports the close
        assert!(
            !socket_fd_a
                .still_open
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        let socket_fd_b = data_b
            .get::<SocketFd>()
            .expect("connection_init should insert a SocketFd");
        assert!(
            socket_fd_b
                .still_open
                .load(std::sync::atomic::Ordering::SeqCst)
        );

        drop(client_a);
    }

    /// The premise [`connection_init`] relies on: the kernel hands back the lowest free fd number,
    /// so a new connection really can land on the fd of a closed one. The deterministic test above
    /// covers the flag invalidation without depending on this, but only this test proves the
    /// premise. Ignored because it depends on the fd allocation order, which parallel tests can
    /// disturb; run it with `--ignored` on an otherwise idle machine.
    #[tokio::test]
    #[ignore = "depends on the kernel's fd allocation order, which parallel tests disturb"]
    async fn it_reuses_the_closed_connections_fd_number() {
        use std::os::unix::io::AsRawFd;

        let listener =
            std::net::TcpListener::bind("127.0.0.1:0").expect("should bind to a free port");
        let address = listener
            .local_addr()
            .expect("should return the listener's address");

        let client_a =
            std::net::TcpStream::connect(address).expect("should connect to the listener");
        let accepted_a = listener.accept().expect("should accept connection a").0;
        accepted_a
            .set_nonblocking(true)
            .expect("should make connection a non-blocking");
        let connection_a = tokio::net::TcpStream::from_std(accepted_a)
            .expect("should register connection a with the io driver");
        let fd_a = connection_a.as_raw_fd();

        let mut data_a = Extensions::default();
        connection_init(&connection_a, &mut data_a);
        let socket_fd_a = data_a
            .remove::<SocketFd>()
            .expect("connection_init should insert a SocketFd");

        drop(connection_a);
        drop(client_a);

        let client_b =
            std::net::TcpStream::connect(address).expect("should connect to the listener");
        let accepted_b = listener.accept().expect("should accept connection b").0;
        accepted_b
            .set_nonblocking(true)
            .expect("should make connection b non-blocking");
        let connection_b = tokio::net::TcpStream::from_std(accepted_b)
            .expect("should register connection b with the io driver");

        assert_eq!(
            connection_b.as_raw_fd(),
            fd_a,
            "the kernel should have reused the fd of the closed connection"
        );

        let mut data_b = Extensions::default();
        connection_init(&connection_b, &mut data_b);

        // the flag of the old connection must be invalidated so its monitor reports the close
        assert!(
            !socket_fd_a
                .still_open
                .load(std::sync::atomic::Ordering::SeqCst),
            "re-using the fd number must invalidate the flag of the previous connection"
        );

        drop(client_b);
    }

    #[tokio::test]
    async fn it_serves_the_server_info_passed_in_by_the_binary() {
        use actix_web::{App, test};

        let server_info = ServerInfo {
            build_date: "2026-11-10",
            commit_hash: "abc123",
            version: "1.2.3",
            features: "feature-a,feature-b",
        };
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(server_info))
                .route("/info", web::get().to(server_info_handler)),
        )
        .await;

        let response: serde_json::Value =
            test::call_and_read_body_json(&app, test::TestRequest::get().uri("/info").to_request())
                .await;

        assert_eq!(
            response,
            serde_json::json!({
                "buildDate": "2026-11-10",
                "commitHash": "abc123",
                "version": "1.2.3",
                "features": "feature-a,feature-b",
            })
        );
    }
}
