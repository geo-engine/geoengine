use crate::{
    api::{
        apidoc::{ApiDoc, ApiSpecs},
        handlers,
    },
    config::{self, get_config_element},
    contexts::{ApplicationContext, PostgresContext},
    error::{self, Result},
    users::UserSession,
    util::{
        apidoc::{CollapseInlinedFieldDescriptions, DeriveDiscriminatorMapping},
        middleware::{error_boundary, finish_write_requests, reject_head_requests},
        postgres::DatabaseConnectionConfig,
        route_filter::RouteFilter,
        server::{AppState, ServerInfo, log_server_info, not_found_handler, request_span, routes},
    },
};
use bb8_postgres::tokio_postgres::NoTls;
use futures::StreamExt;
use geoengine_datatypes::raster::TilingSpecification;
use geoengine_error::classified_error;
use geoengine_operators::{
    engine::ChunkByteSize, machine_learning::inference::InferenceEnvironment,
    processing::ExpressionEnvironment, util::gdal::register_gdal_drivers_from_list,
};
use snafu::ResultExt;
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::runtime::Handle;
use utoipa::{Modify, OpenApi};
use utoipa_axum::router::OpenApiRouter;

/// Logged once the server accepts requests; `check-successful-startup` waits for it.
pub const STARTUP_MESSAGE: &str = "✅ Server accepts requests";

/// How long open requests may delay a graceful shutdown. Websockets are not waited for: hyper
/// hands upgraded connections over and no longer tracks them.
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a client may take to send a request head, also the next one on an idle keep-alive
/// connection, so slow or idle clients cannot hold connections open.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Errors of the web server.
#[classified_error(strict)]
pub enum WebServerError {
    /// The web server could not bind to its configured address, e.g. because it is in use.
    #[error(internal, "Could not bind to address {address}")]
    BindAddress {
        address: SocketAddr,
        source: std::io::Error,
    },
    /// The handlers of SIGINT and SIGTERM could not be installed.
    #[error(internal, "Could not install the signal handlers")]
    SignalHandlers { source: std::io::Error },
    /// The configured `[web.routes]` do not fit the routes of the API.
    #[error(wrapping, "Invalid configuration of the API routes")]
    Routes {
        source: crate::util::route_filter::RouteFilterError,
    },
    /// The task that serves the requests on the HTTP runtime panicked or was cancelled.
    #[error(internal, "The web server stopped unexpectedly")]
    ServerTask { source: tokio::task::JoinError },
}

async fn start<C>(
    static_files_dir: Option<PathBuf>,
    web_config: config::Web,
    server_info: ServerInfo,
    app_ctx: C,
    http_runtime: Handle,
) -> Result<(), WebServerError>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    tracing::info!(
        worker_threads = http_runtime.metrics().num_workers(),
        max_blocking_threads = web_config.max_blocking_threads.get(),
        "HTTP runtime"
    );

    let Api { router, specs } = api::<C>(web_config.version_api, &web_config.routes);
    web_config.routes.check_served(&specs).context(Routes)?;
    let mut api = router.merge(api_docs_routes(specs));
    if let Some(static_files_dir) = static_files_dir {
        api = api.nest_service(
            "/static",
            tower_http::services::ServeDir::new(static_files_dir),
        );
    }
    let app = app(
        &web_config.api_prefix,
        api,
        AppState {
            app_ctx,
            server_info,
        },
    );

    http_runtime
        .spawn(bind_and_serve(app, web_config.bind_address))
        .await
        .context(ServerTask)?
}

/// Checks `filter` against the complete specs, so a pattern for a switched-off route is no typo.
fn check_route_filter(filter: &RouteFilter) -> Result<(), WebServerError> {
    filter
        .check(&crate::api::apidoc::api_specs())
        .context(Routes)
}

/// Serves `app` on `bind_address` until SIGINT or SIGTERM.
async fn bind_and_serve(app: axum::Router, address: SocketAddr) -> Result<(), WebServerError> {
    let shutdown = shutdown_signals().context(SignalHandlers)?;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .context(BindAddress { address })?;
    tracing::info!(%address, "{STARTUP_MESSAGE}");

    serve(listener, app, shutdown).await;
    Ok(())
}

/// How the server shuts down: gracefully on SIGTERM (e.g. from a container runtime), immediately
/// on SIGINT (Ctrl+C).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shutdown {
    /// Lets open requests finish for at most [`GRACEFUL_SHUTDOWN_TIMEOUT`].
    Graceful,
    /// Drops open requests.
    Immediate,
}

/// Serves HTTP/1 connections of `listener` with `app` until the first item of `shutdown`. On a
/// graceful shutdown, open requests may finish for at most [`GRACEFUL_SHUTDOWN_TIMEOUT`], unless
/// an immediate shutdown follows.
pub(crate) async fn serve(
    mut listener: tokio::net::TcpListener,
    app: axum::Router,
    shutdown: impl futures::Stream<Item = Shutdown>,
) {
    let connections = hyper_util::server::graceful::GracefulShutdown::new();
    let mut shutdown = std::pin::pin!(shutdown);

    let first_shutdown = loop {
        let stream = tokio::select! {
            stream = accept(&mut listener) => stream,
            Some(shutdown) = shutdown.next() => break shutdown,
        };

        let connection = connections.watch(serve_connection(stream, app.clone()));
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::debug!(%error, "HTTP connection ended with an error");
            }
        });
    };
    drop(listener);

    if first_shutdown == Shutdown::Immediate {
        return;
    }

    let mut immediate_shutdown =
        shutdown.filter(|shutdown| std::future::ready(*shutdown == Shutdown::Immediate));
    tokio::select! {
        () = connections.shutdown() => {}
        () = tokio::time::sleep(GRACEFUL_SHUTDOWN_TIMEOUT) => tracing::warn!(
            timeout = ?GRACEFUL_SHUTDOWN_TIMEOUT,
            "Closed open connections after the graceful shutdown timeout"
        ),
        Some(_) = immediate_shutdown.next() => {}
    }
}

/// The next connection of `listener`. axum skips errors of single connections and retries others,
/// e.g. too many open files, after a second.
async fn accept(
    listener: &mut tokio::net::TcpListener,
) -> hyper_util::rt::TokioIo<tokio::net::TcpStream> {
    let (stream, _) = axum::serve::Listener::accept(listener).await;
    // so small writes, e.g. short JSON responses, are not delayed until the client acknowledges
    // the previous ones (Nagle's algorithm)
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%error, "Could not set TCP_NODELAY");
    }
    hyper_util::rt::TokioIo::new(stream)
}

/// Serves the HTTP/1 requests of one connection, including websocket upgrades.
fn serve_connection(
    stream: hyper_util::rt::TokioIo<tokio::net::TcpStream>,
    app: axum::Router,
) -> impl hyper_util::server::graceful::GracefulConnection<
    Error = Box<dyn std::error::Error + Send + Sync>,
> {
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new())
            .http1_only();
    builder
        .http1()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT);

    builder
        .serve_connection_with_upgrades(stream, hyper_util::service::TowerToHyperService::new(app))
        .into_owned()
}

/// A graceful shutdown for every SIGTERM, an immediate one for every SIGINT. The handlers are
/// installed right away.
fn shutdown_signals() -> std::io::Result<impl futures::Stream<Item = Shutdown>> {
    use tokio::signal::unix::{SignalKind, signal};

    let terminate = signal(SignalKind::terminate())?;
    let interrupt = signal(SignalKind::interrupt())?;

    Ok(futures::stream::unfold(
        (terminate, interrupt),
        |(mut terminate, mut interrupt)| async move {
            let shutdown = tokio::select! {
                _ = terminate.recv() => Shutdown::Graceful,
                _ = interrupt.recv() => Shutdown::Immediate,
            };
            tracing::info!(?shutdown, "Shutting down the server");
            Some((shutdown, (terminate, interrupt)))
        },
    ))
}

/// A file of the Swagger UI, the index for an empty `file`. The axum integration of
/// `utoipa-swagger-ui` is not used, since it redirects `/swagger-ui` to an absolute path that
/// misses the API prefix.
fn swagger_ui_file(
    file: &str,
    config: Arc<utoipa_swagger_ui::Config<'static>>,
) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    use axum::response::IntoResponse;

    match utoipa_swagger_ui::serve(file, config) {
        Ok(Some(file)) => {
            let content_encoding = file
                .gzpipped
                .then_some([(header::CONTENT_ENCODING, "gzip")]);
            (
                [(header::CONTENT_TYPE, file.content_type)],
                content_encoding,
                file.bytes.into_owned(),
            )
                .into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

/// The OpenAPI documents and the Swagger UI.
fn api_docs_routes<S>(ApiSpecs { openapi, ebv }: ApiSpecs) -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    // relative URLs, so the Swagger UI also finds the documents behind a proxy
    let swagger_config = Arc::new(utoipa_swagger_ui::Config::new([
        utoipa_swagger_ui::Url::new("Geo Engine", "../api-docs/openapi.json"),
        utoipa_swagger_ui::Url::new("EBV", "../api-docs/ebv/openapi.json"),
    ]));

    axum::Router::new()
        .route(
            "/api-docs/openapi.json",
            axum::routing::get(move || std::future::ready(axum::Json(openapi))),
        )
        .route(
            "/api-docs/ebv/openapi.json",
            axum::routing::get(move || std::future::ready(axum::Json(ebv))),
        )
        .route(
            "/swagger-ui",
            // relative, so the redirect keeps the API prefix, also behind a proxy
            axum::routing::get(|| std::future::ready(axum::response::Redirect::to("swagger-ui/"))),
        )
        .route(
            "/swagger-ui/",
            axum::routing::get({
                let swagger_config = swagger_config.clone();
                move || std::future::ready(swagger_ui_file("", swagger_config))
            }),
        )
        .route(
            "/swagger-ui/{*file}",
            axum::routing::get(
                move |axum::extract::Path(file): axum::extract::Path<String>| {
                    std::future::ready(swagger_ui_file(&file, swagger_config))
                },
            ),
        )
        .route_layer(axum::middleware::from_fn(reject_head_requests))
}

/// The API: its routes and its OpenAPI documents, both built from the `#[utoipa::path]` attributes
/// of the handlers.
pub struct Api<C> {
    /// The routes, without prefix and middleware, so tests can use them as well.
    pub router: axum::Router<AppState<C>>,
    pub specs: ApiSpecs,
}

/// Builds the [`Api`] with the routes `filter` lets through. `version_api` only decides whether
/// `/info` is routed; the spec always has it, so it does not depend on that setting.
pub fn api<C>(version_api: bool, filter: &RouteFilter) -> Api<C>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    let (router, mut openapi) = routes!(
        OpenApiRouter::with_openapi(ApiDoc::openapi()),
        filter,
        crate::util::server::available_handler
    )
    .merge(handlers::cache::init_cache_routes::<C>(filter))
    .merge(handlers::wcs::init_wcs_routes::<C>(filter))
    .merge(handlers::wfs::init_wfs_routes::<C>(filter))
    .merge(handlers::wms::init_wms_routes::<C>(filter))
    .merge(handlers::users::init_user_routes::<C>(filter))
    .merge(handlers::projects::init_project_routes::<C>(filter))
    .merge(handlers::layers::init_layer_routes::<C>(filter))
    .merge(handlers::datasets::init_dataset_routes::<C>(filter))
    .merge(handlers::upload::init_upload_routes::<C>(filter))
    .merge(handlers::plots::init_plot_routes::<C>(filter))
    .merge(handlers::machine_learning::init_ml_routes::<C>(filter))
    .merge(handlers::permissions::init_permissions_routes::<C>(filter))
    .merge(handlers::spatial_references::init_spatial_reference_routes::<C>(filter))
    .merge(handlers::tasks::init_task_routes::<C>(filter))
    .merge(handlers::processing_graphs::init_processing_graph_routes::<C>(filter))
    .split_for_parts();

    let (info_router, info_openapi) = routes!(
        OpenApiRouter::<AppState<C>>::new(),
        filter,
        crate::util::server::server_info_handler
    )
    .split_for_parts();
    openapi.merge(info_openapi);

    let ogc_routes = handlers::ogc::init_ogc_routes::<C>(&filter.nested("/ogc"));
    // without an active OGC route, its catch-all and its CORS handling are left out as well
    let (ogc_router, ogc_openapi) = if ogc_routes.get_openapi().paths.paths.is_empty() {
        OpenApiRouter::new()
    } else {
        OpenApiRouter::new().nest("/ogc", ogc_routes)
    }
    .split_for_parts();
    openapi.merge(ogc_openapi);

    // they work on the schemas, which the router only collects from the handlers
    DeriveDiscriminatorMapping.modify(&mut openapi);
    CollapseInlinedFieldDescriptions.modify(&mut openapi);

    // EBV is served with the API, but documented separately
    let (ebv_router, ebv) = handlers::ebv::init_ebv_routes::<C>(filter).split_for_parts();

    let router = router.merge(ebv_router);
    let router = if version_api {
        router.merge(info_router)
    } else {
        router
    };

    Api {
        router: router.merge(ogc_router),
        specs: ApiSpecs { openapi, ebv },
    }
}

/// The whole app: `api` under `api_prefix`, with all middleware.
pub fn app<C>(api_prefix: &str, api: axum::Router<AppState<C>>, state: AppState<C>) -> axum::Router
where
    C: Clone + Send + Sync + 'static,
{
    let api = if api_prefix.is_empty() || api_prefix == "/" {
        api
    } else {
        axum::Router::new().nest(api_prefix, api)
    };

    api.fallback(not_found_handler)
        .with_state(state)
        .layer(axum::middleware::from_fn(finish_write_requests))
        // accepts request bodies with `gzip`, `deflate`, `br` or `zstd` encoding
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        .layer(
            // only the span with the request log of `request_span`; the default events would log
            // every 5xx response a second time, at ERROR level
            tower_http::trace::TraceLayer::new_for_http()
                .make_span_with(request_span)
                .on_request(())
                .on_response(())
                .on_body_chunk(())
                .on_eos(())
                .on_failure(()),
        )
        .layer(axum::middleware::from_fn(error_boundary))
}

///
///  Starts the webserver for the Geo Engine API.
///
/// Requests are served on `http_runtime`, queries run on the current runtime.
///
pub async fn start_server(
    static_files_dir: Option<PathBuf>,
    server_info: ServerInfo,
    http_runtime: Handle,
) -> Result<()> {
    log_server_info(&server_info)?;

    let oidc_config: crate::config::Oidc = get_config_element()?;
    let web_config: crate::config::Web = get_config_element()?;
    // before the database setup, so an invalid configuration stops the server right away
    check_route_filter(&web_config.routes).context(error::WebServer)?;
    let cache_config: crate::config::Cache = get_config_element()?;
    let quota_config: crate::config::Quota = get_config_element()?;
    let gdal_process_pool_config: crate::config::GdalProcessPool = get_config_element()?;

    let data_path_config: config::DataProvider = get_config_element()?;

    let query_context_config = config::get_config_element::<config::QueryContext>()?;
    let chunk_byte_size = query_context_config.chunk_byte_size.into();

    let tiling_spec = config::get_config_element::<config::TilingSpecification>()?.into();

    register_gdal_drivers_from_list(config::get_config_element::<config::Gdal>()?.allowed_drivers);

    start_postgres(
        data_path_config,
        tiling_spec,
        oidc_config,
        chunk_byte_size,
        query_context_config.rayon_threads,
        static_files_dir,
        web_config,
        cache_config,
        quota_config,
        gdal_process_pool_config,
        server_info,
        http_runtime,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "the arguments are parts of the config"
)]
async fn start_postgres(
    data_path_config: config::DataProvider,
    tiling_spec: TilingSpecification,
    oidc_config: crate::config::Oidc,
    chunk_byte_size: ChunkByteSize,
    rayon_threads: usize,
    static_files_dir: Option<PathBuf>,
    web_config: config::Web,
    cache_config: crate::config::Cache,
    quota_config: crate::config::Quota,
    gdal_process_pool_config: crate::config::GdalProcessPool,
    server_info: ServerInfo,
    http_runtime: Handle,
) -> Result<()> {
    {
        let db_config: DatabaseConnectionConfig =
            config::get_config_element::<config::Postgres>()?.into();

        let expression_environment =
            ExpressionEnvironment::new(config::get_config_element::<config::Expression>()?.into());
        expression_environment
            .initialize()
            .await
            .expect("successful compilation process is necessary for expression operators to work");

        let inference_worker = config::get_config_element::<config::InferenceWorker>()?;
        inference_worker.validate()?;
        let inference_environment =
            InferenceEnvironment::new(inference_worker.into()).map_err(|error| {
                error::Error::MachineLearning {
                    source: Box::new(error),
                }
            })?;

        let ctx = PostgresContext::new_with_data(
            db_config.pg_config(),
            NoTls,
            data_path_config.dataset_defs_path,
            data_path_config.provider_defs_path,
            data_path_config.layer_defs_path,
            data_path_config.layer_collection_defs_path,
            tiling_spec,
            chunk_byte_size,
            rayon_threads,
            oidc_config,
            cache_config,
            quota_config,
            gdal_process_pool_config,
            inference_environment,
            expression_environment,
        )
        .await?;

        start(static_files_dir, web_config, server_info, ctx, http_runtime)
            .await
            .context(error::WebServer)
    }
}

#[cfg(test)]
mod tests {
    use crate::contexts::{PostgresContext, Session};
    use crate::ge_context;

    use crate::users::UserAuth;
    use crate::util::tests::{
        Bearer, TestRequest, read_body_string, send_test_request, spawn_test_server,
    };
    use axum::http::header;
    use std::time::{Duration, Instant};
    use tokio_postgres::NoTls;

    /// Status and body of a request to `app` with the session of `session`.
    async fn send(
        app: &axum::Router,
        method: axum::http::Method,
        uri: &str,
        session: &crate::users::UserSession,
    ) -> (u16, String) {
        use tower::ServiceExt;

        let request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {}", session.id()))
            .body(axum::body::Body::empty())
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[ge_context::test]
    async fn it_switches_off_the_denied_routes(app_ctx: PostgresContext<NoTls>) {
        use crate::util::route_filter::RouteFilter;
        use crate::util::server::AppState;
        use crate::util::tests::TEST_SERVER_INFO;
        use axum::http::Method;

        const ROUTE_NOT_FOUND: &str = "https://geoengine.io/errors/#route-not-found";
        const OGC_LAYER: &str =
            "/ogc/ce5e84db-cbf9-48a2-9a32-d4b7cc56ea74/cd1e7d80-dd84-488c-9440-cf7bac70a143";

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let filter: RouteFilter = serde_json::from_value(serde_json::json!({
            "allow": ["*"],
            "deny": ["ML", "/layerDb/*", "OGC API", "/dataset/volumes", "/dataset/auto"],
        }))
        .unwrap();

        // the router must find the disabled routes without and with the prefix the API is nested at
        for prefix in ["", "/api"] {
            let super::Api { router, specs } = super::api(true, &filter);
            let app = super::app(
                prefix,
                router.merge(super::api_docs_routes(specs)),
                AppState {
                    app_ctx: app_ctx.clone(),
                    server_info: TEST_SERVER_INFO,
                },
            );

            for (method, path) in [
                (Method::GET, "/ml/models".to_owned()),
                (Method::GET, "/layerDb/providers".to_owned()),
                (Method::GET, OGC_LAYER.to_owned()),
                // the aliases of OGC routes, which are not in the spec
                (Method::HEAD, OGC_LAYER.to_owned()),
                (Method::GET, format!("{OGC_LAYER}/collections/")),
                // static paths next to `/dataset/{dataset}`, which must not get its handlers
                (Method::GET, "/dataset/volumes".to_owned()),
                (Method::HEAD, "/dataset/volumes".to_owned()),
                (Method::POST, "/dataset/auto".to_owned()),
            ] {
                let (status, body) =
                    send(&app, method.clone(), &format!("{prefix}{path}"), &session).await;
                assert_eq!(status, 404, "{method} {prefix}{path}");
                if method != Method::HEAD {
                    let problem: serde_json::Value = serde_json::from_str(&body).unwrap();
                    assert_eq!(problem["type"], ROUTE_NOT_FOUND, "{method} {prefix}{path}");
                }
            }

            for path in ["/available", "/layers/collections?offset=0&limit=10"] {
                let (status, body) =
                    send(&app, Method::GET, &format!("{prefix}{path}"), &session).await;
                assert!(status < 300, "GET {prefix}{path}: {status} {body}");
            }

            let (status, spec) = send(
                &app,
                Method::GET,
                &format!("{prefix}/api-docs/openapi.json"),
                &session,
            )
            .await;
            assert_eq!(status, 200);
            let spec: serde_json::Value = serde_json::from_str(&spec).unwrap();
            let paths = spec["paths"].as_object().unwrap();
            assert!(paths.contains_key("/layers/collections"));
            assert!(
                !paths.keys().any(|path| path.starts_with("/ml/")
                    || path.starts_with("/layerDb/")
                    || path.starts_with("/ogc/")),
                "{:?}",
                paths.keys().collect::<Vec<_>>()
            );
        }
    }

    /// An error case of [`it_keeps_the_error_responses_stable`]: a request and its response.
    struct ErrorCase {
        name: &'static str,
        request: TestRequest,
        status: u16,
        /// The problem details without the `requestId`, which differs in each response.
        body: &'static str,
    }

    /// Status and body of error responses are part of the API: clients rely on the problem types
    /// and details, so they must not change by accident.
    #[ge_context::test]
    #[allow(clippy::too_many_lines)] // one table of all cases
    async fn it_keeps_the_error_responses_stable(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let auth = (header::AUTHORIZATION, Bearer::new(session.id().to_string()));

        let cases = [
            ErrorCase {
                name: "unknown route",
                request: TestRequest::get().uri("/doesNotExist"),
                status: 404,
                body: r#"{"type":"https://geoengine.io/errors/#route-not-found","title":"Route not found","status":404,"detail":"The requested route does not exist","retryable":false}"#,
            },
            ErrorCase {
                name: "wrong method",
                request: TestRequest::post()
                    .uri("/tasks/list")
                    .append_header(auth.clone()),
                status: 405,
                body: r#"{"type":"https://geoengine.io/errors/#method-not-allowed","title":"Method not allowed","status":405,"detail":"The HTTP method is not allowed for this route","retryable":false}"#,
            },
            ErrorCase {
                name: "invalid path parameter",
                request: TestRequest::get()
                    .uri("/tasks/no-uuid/status")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"type":"https://geoengine.io/errors/#invalid-path","title":"Invalid path","status":400,"detail":"The path is invalid","causes":["Cannot parse `id` with value `no-uuid`: UUID parsing failed: invalid character: found `n` at 0"],"retryable":false}"#,
            },
            ErrorCase {
                name: "invalid path parameter before missing session",
                request: TestRequest::get().uri("/wms/no-uuid?request=GetMap"),
                status: 400,
                body: r#"{"type":"https://geoengine.io/errors/#invalid-path","title":"Invalid path","status":400,"detail":"The path is invalid","causes":["Cannot parse `processingGraph` with value `no-uuid`: UUID parsing failed: invalid character: found `n` at 0"],"retryable":false}"#,
            },
            ErrorCase {
                name: "unknown task",
                request: TestRequest::get()
                    .uri("/tasks/4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11/status")
                    .append_header(auth.clone()),
                status: 404,
                body: r#"{"type":"https://geoengine.io/errors/#task-not-found","title":"Task not found","status":404,"detail":"Task 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11 does not exist or is not accessible","retryable":false}"#,
            },
            ErrorCase {
                name: "invalid query",
                request: TestRequest::get()
                    .uri("/tasks/list?limit=abc")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"type":"https://geoengine.io/errors/#invalid-query","title":"Invalid query","status":400,"detail":"The query string is invalid","causes":["invalid digit found in string"],"retryable":false}"#,
            },
            ErrorCase {
                name: "invalid query values",
                request: TestRequest::get()
                    .uri("/tasks/list?offset=0&limit=100000")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"type":"https://geoengine.io/errors/#validation-failed","title":"Validation failed","status":400,"detail":"The request is invalid: limit: invalid limit (too large)","retryable":false}"#,
            },
            ErrorCase {
                name: "missing session",
                request: TestRequest::get().uri("/tasks/list"),
                status: 401,
                body: r#"{"type":"https://geoengine.io/errors/#unauthorized","title":"Unauthorized","status":401,"detail":"Header with authorization token not provided.","retryable":false}"#,
            },
            ErrorCase {
                name: "wrong auth scheme",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Basic abc")),
                status: 401,
                body: r#"{"type":"https://geoengine.io/errors/#unauthorized","title":"Unauthorized","status":401,"detail":"Authentication scheme must be Bearer.","retryable":false}"#,
            },
            ErrorCase {
                name: "invalid session token",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Bearer abc")),
                status: 401,
                body: r#"{"type":"https://geoengine.io/errors/#unauthorized","title":"Unauthorized","status":401,"detail":"Identifier does not have the right format.","retryable":false}"#,
            },
            ErrorCase {
                name: "unknown session",
                request: TestRequest::get().uri("/tasks/list").append_header((
                    header::AUTHORIZATION,
                    "Bearer 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11",
                )),
                status: 401,
                body: r#"{"type":"https://geoengine.io/errors/#unauthorized","title":"Unauthorized","status":401,"detail":"The session id is invalid.","retryable":false}"#,
            },
        ];

        for case in cases {
            let response = send_test_request(case.request, app_ctx.clone()).await;
            let status = response.status().as_u16();
            let mut body: serde_json::Value =
                serde_json::from_str(&read_body_string(response).await)
                    .expect("the body should be JSON");
            // the request id differs in each response
            let request_id = body
                .as_object_mut()
                .and_then(|body| body.remove("requestId"));
            assert!(request_id.is_some(), "{}: {body}", case.name);
            let expected: serde_json::Value =
                serde_json::from_str(case.body).expect("the expected body should be JSON");
            assert_eq!((status, body), (case.status, expected), "{}", case.name);
        }
    }

    #[tokio::test]
    async fn it_redirects_to_the_swagger_ui_under_the_api_prefix() {
        use tower::ServiceExt;

        let app = super::app(
            "/api",
            super::api_docs_routes(crate::api::apidoc::api_specs()),
            crate::util::server::AppState {
                app_ctx: (),
                server_info: crate::util::tests::TEST_SERVER_INFO,
            },
        );
        let get = |uri: &str| {
            axum::http::Request::get(uri)
                .body(axum::body::Body::empty())
                .unwrap()
        };

        let redirect = app.clone().oneshot(get("/api/swagger-ui")).await.unwrap();
        assert_eq!(redirect.status(), 303);
        assert_eq!(redirect.headers()[header::LOCATION], "swagger-ui/");

        let index = app.oneshot(get("/api/swagger-ui/")).await.unwrap();
        assert_eq!(index.status(), 200);
        assert_eq!(index.headers()[header::CONTENT_TYPE], "text/html");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn it_finishes_write_requests_of_closed_connections() {
        use tokio::io::AsyncWriteExt;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new()
            .route(
                "/write",
                axum::routing::delete(move || {
                    let tx = tx.clone();
                    async move {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        tx.send(()).unwrap();
                    }
                }),
            )
            .layer(axum::middleware::from_fn(
                crate::util::middleware::finish_write_requests,
            ));
        let address = spawn_test_server(app).await;

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"DELETE /write HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(client);

        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the write request should run to the end")
            .unwrap();
    }

    #[tokio::test]
    async fn it_decompresses_request_bodies() {
        use std::io::Write;
        use tower::ServiceExt;

        let echo = axum::Router::new().route(
            "/echo",
            axum::routing::post(
                |crate::util::extractors::Json(value): crate::util::extractors::Json<
                    serde_json::Value,
                >| async move { axum::Json(value) },
            ),
        );
        let app = super::app(
            "",
            echo,
            crate::util::server::AppState {
                app_ctx: (),
                server_info: crate::util::tests::TEST_SERVER_INFO,
            },
        );

        let json = br#"{"answer":42}"#;
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gzip.write_all(json).unwrap();
        let mut deflate =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        deflate.write_all(json).unwrap();

        for (encoding, body) in [
            ("gzip", gzip.finish().unwrap()),
            ("deflate", deflate.finish().unwrap()),
        ] {
            let request = axum::http::Request::post("/echo")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_ENCODING, encoding)
                .body(axum::body::Body::from(body))
                .unwrap();

            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), 200, "{encoding}");
            let body = crate::util::tests::read_body(response).await;
            assert_eq!(&body[..], json, "{encoding}");
        }

        let request = axum::http::Request::post("/echo")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_ENCODING, "unknown")
            .body(axum::body::Body::from(json.as_slice()))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), 415);
        let body = crate::util::tests::read_body(response).await;
        let problem: crate::api::model::responses::ProblemDetails =
            serde_json::from_slice(&body).unwrap();
        assert_eq!(
            problem.r#type,
            "https://geoengine.io/errors/#unsupported-media-type"
        );
        assert_eq!(problem.detail, "The request is invalid.");
    }

    /// Waits until the server closes `client` and returns how long that took.
    async fn time_until_closed(mut client: tokio::net::TcpStream) -> Duration {
        use tokio::io::AsyncReadExt;

        let start = Instant::now();
        let mut buffer = [0; 1024];
        let read = tokio::time::timeout(Duration::from_secs(10), client.read(&mut buffer))
            .await
            .expect("the server should close the connection");
        assert!(matches!(read, Ok(0) | Err(_)), "unexpected data: {read:?}");
        start.elapsed()
    }

    /// Slow or idle clients cannot keep connections open.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_closes_connections_without_a_request_head_in_time() {
        use tokio::io::AsyncWriteExt;

        let address = spawn_test_server(axum::Router::new()).await;

        let idle = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut slow = tokio::net::TcpStream::connect(address).await.unwrap();
        slow.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();

        let (idle, slow) = tokio::join!(time_until_closed(idle), time_until_closed(slow));
        for elapsed in [idle, slow] {
            assert!(
                elapsed >= super::HEADER_READ_TIMEOUT.saturating_sub(Duration::from_millis(500))
                    && elapsed < super::HEADER_READ_TIMEOUT + Duration::from_secs(2),
                "closed after {elapsed:?}"
            );
        }
    }

    /// SIGTERM lets open requests finish, SIGINT stops at once, also after a SIGTERM.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_waits_for_open_requests_only_on_a_graceful_shutdown() {
        use super::Shutdown;
        use tokio::io::AsyncWriteExt;

        for (shutdowns_sent, waits) in [
            (vec![Shutdown::Graceful], true),
            (vec![Shutdown::Immediate], false),
            (
                vec![Shutdown::Graceful, Shutdown::Graceful, Shutdown::Immediate],
                false,
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let app = axum::Router::new().route(
                "/slow",
                axum::routing::get(|| async {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    "done"
                }),
            );
            let (signals, shutdowns) = futures::channel::mpsc::unbounded();
            let server = tokio::spawn(super::serve(listener, app, shutdowns));

            let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
            client
                .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;

            let start = Instant::now();
            for shutdown in &shutdowns_sent {
                signals.unbounded_send(*shutdown).unwrap();
            }
            server.await.unwrap();
            let elapsed = start.elapsed();

            assert_eq!(
                elapsed > Duration::from_secs(1),
                waits,
                "{shutdowns_sent:?} took {elapsed:?}"
            );
        }
    }
}
