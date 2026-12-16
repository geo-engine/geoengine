use crate::{
    api::{apidoc::ApiDoc, handlers},
    config::{self, get_config_element},
    contexts::{ApplicationContext, PostgresContext},
    error::{Error, Result},
    users::UserSession,
    util::{
        middleware::{output_request_id, reject_head_requests},
        postgres::DatabaseConnectionConfig,
        server::{
            AppState, ServerInfo, log_server_info, not_found_handler, render_404_405, request_span,
        },
    },
};
use bb8_postgres::tokio_postgres::NoTls;
use geoengine_datatypes::raster::TilingSpecification;
use geoengine_operators::{
    engine::ChunkByteSize, machine_learning::onnx_util::OrtEnvironment,
    processing::ExpressionEnvironment, util::gdal::register_gdal_drivers_from_list,
};
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::runtime::Handle;
use utoipa::OpenApi;

/// Logged once the server accepts requests; `check-successful-startup` waits for it.
pub const STARTUP_MESSAGE: &str = "Server accepts requests";

/// How long open connections, e.g. websockets, may delay the shutdown, as long as actix waited
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

async fn start<C>(
    static_files_dir: Option<PathBuf>,
    web_config: config::Web,
    server_info: ServerInfo,
    app_ctx: C,
    http_runtime: Handle,
) -> Result<(), Error>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    tracing::info!(
        workers = http_runtime.metrics().num_workers(),
        "HTTP workers"
    );

    let mut api = api_routes::<C>(web_config.version_api).merge(api_docs_routes());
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
        .spawn(serve(app, web_config.bind_address))
        .await?
}

/// Serves `app` until SIGINT or SIGTERM, then lets open connections finish for at most
/// [`GRACEFUL_SHUTDOWN_TIMEOUT`].
async fn serve(app: axum::Router, bind_address: SocketAddr) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(bind_address).await?;
    tracing::info!(address = %bind_address, "{STARTUP_MESSAGE}");

    let (shutdown_started, shutdown_started_rx) = tokio::sync::watch::channel(false);
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        shutdown_signal().await;
        let _ = shutdown_started.send(true);
    });

    tokio::select! {
        result = server => result?,
        () = graceful_shutdown_timeout(shutdown_started_rx) => tracing::warn!(
            timeout = ?GRACEFUL_SHUTDOWN_TIMEOUT,
            "Closed open connections after the graceful shutdown timeout"
        ),
    }

    Ok(())
}

/// Resolves on SIGINT or SIGTERM.
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate =
        signal(SignalKind::terminate()).expect("the SIGTERM handler must be installable");
    let mut interrupt =
        signal(SignalKind::interrupt()).expect("the SIGINT handler must be installable");

    let signal = tokio::select! {
        _ = terminate.recv() => "SIGTERM",
        _ = interrupt.recv() => "SIGINT",
    };
    tracing::info!(signal, "Shutting down the server gracefully");
}

/// Resolves [`GRACEFUL_SHUTDOWN_TIMEOUT`] after the graceful shutdown started.
async fn graceful_shutdown_timeout(mut shutdown_started: tokio::sync::watch::Receiver<bool>) {
    if shutdown_started.wait_for(|started| *started).await.is_err() {
        // the server stopped without a shutdown signal
        std::future::pending::<()>().await;
    }
    tokio::time::sleep(GRACEFUL_SHUTDOWN_TIMEOUT).await;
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
fn api_docs_routes<S>() -> axum::Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    let api_doc = ApiDoc::openapi();
    let ebv_api_doc = handlers::ebv::ApiDoc::openapi();

    // relative URLs, so the Swagger UI also finds the documents behind a proxy
    let swagger_config = Arc::new(utoipa_swagger_ui::Config::new([
        utoipa_swagger_ui::Url::new("Geo Engine", "../api-docs/openapi.json"),
        utoipa_swagger_ui::Url::new("EBV", "../api-docs/ebv/openapi.json"),
    ]));

    axum::Router::new()
        .route(
            "/api-docs/openapi.json",
            axum::routing::get(move || std::future::ready(axum::Json(api_doc))),
        )
        .route(
            "/api-docs/ebv/openapi.json",
            axum::routing::get(move || std::future::ready(axum::Json(ebv_api_doc))),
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

/// The API routes on axum, without prefix and middleware, so tests can use them as well.
pub fn api_routes<C>(version_api: bool) -> axum::Router<AppState<C>>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    let routes = axum::Router::new()
        .merge(handlers::cache::init_cache_routes::<C>())
        .merge(handlers::wcs::init_wcs_routes::<C>())
        .merge(handlers::wfs::init_wfs_routes::<C>())
        .merge(handlers::wms::init_wms_routes::<C>())
        .merge(handlers::users::init_user_routes::<C>())
        .merge(handlers::projects::init_project_routes::<C>())
        .merge(handlers::layers::init_layer_routes::<C>())
        .merge(handlers::datasets::init_dataset_routes::<C>())
        .merge(handlers::upload::init_upload_routes::<C>())
        .merge(handlers::plots::init_plot_routes::<C>())
        .merge(handlers::machine_learning::init_ml_routes::<C>())
        .merge(handlers::permissions::init_permissions_routes::<C>())
        .merge(handlers::spatial_references::init_spatial_reference_routes::<C>())
        .merge(handlers::tasks::init_task_routes::<C>())
        .merge(handlers::processing_graphs::init_processing_graph_routes::<C>())
        .merge(handlers::ebv::init_ebv_routes::<C>())
        .route(
            "/available",
            axum::routing::get(crate::util::server::available_handler),
        );
    let routes = if version_api {
        routes.route(
            "/info",
            axum::routing::get(crate::util::server::server_info_handler::<C>),
        )
    } else {
        routes
    };

    routes
        // actix answered `HEAD` only where a route has its own handler for it
        .route_layer(axum::middleware::from_fn(reject_head_requests))
        .merge(handlers::ogc::init_ogc_routes::<C>())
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
        .layer(axum::middleware::map_response(render_404_405))
        .layer(tower_http::trace::TraceLayer::new_for_http().make_span_with(request_span))
        .layer(axum::middleware::from_fn(output_request_id))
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

#[allow(clippy::too_many_arguments)]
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
            OrtEnvironment::default(),
            expression_environment,
        )
        .await?;

        start(static_files_dir, web_config, server_info, ctx, http_runtime).await
    }
}

#[cfg(test)]
mod tests {
    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::{PostgresContext, Session};
    use crate::ge_context;

    use crate::users::UserAuth;
    use crate::util::tests::{
        Bearer, TestRequest, read_body_string, send_test_request, spawn_test_server,
    };
    use axum::http::header;
    use std::time::{Duration, Instant};
    use tokio_postgres::NoTls;

    /// An error case of [`it_answers_errors_like_actix`]: a request and the response actix gave.
    struct ErrorCase {
        name: &'static str,
        request: TestRequest,
        status: u16,
        body: &'static str,
    }

    /// Error responses are byte for byte the same as the ones of actix, recorded while both
    /// frameworks answered the same routes.
    #[ge_context::test]
    async fn it_answers_errors_like_actix(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let auth = (header::AUTHORIZATION, Bearer::new(session.id().to_string()));

        let cases = [
            ErrorCase {
                name: "unknown route",
                request: TestRequest::get().uri("/doesNotExist"),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "wrong method",
                request: TestRequest::post()
                    .uri("/tasks/list")
                    .append_header(auth.clone()),
                status: 405,
                body: r#"{"error":"MethodNotAllowed","message":"HTTP method not allowed."}"#,
            },
            ErrorCase {
                name: "invalid path parameter",
                request: TestRequest::get()
                    .uri("/tasks/no-uuid/status")
                    .append_header(auth.clone()),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "invalid path parameter before missing session",
                request: TestRequest::get().uri("/wms/no-uuid?request=GetMap"),
                status: 404,
                body: r#"{"error":"NotFound","message":"Not Found"}"#,
            },
            ErrorCase {
                name: "unknown task",
                request: TestRequest::get()
                    .uri("/tasks/4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11/status")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"Task","message":"TaskError: Task not found with id: 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11"}"#,
            },
            ErrorCase {
                name: "invalid query",
                request: TestRequest::get()
                    .uri("/tasks/list?limit=abc")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"UnableToParseQueryString","message":"Unable to parse query string: invalid digit found in string"}"#,
            },
            ErrorCase {
                name: "invalid query values",
                request: TestRequest::get()
                    .uri("/tasks/list?offset=0&limit=100000")
                    .append_header(auth.clone()),
                status: 400,
                body: r#"{"error":"ValidationError","message":"limit: invalid limit (too large)\n"}"#,
            },
            ErrorCase {
                name: "missing session",
                request: TestRequest::get().uri("/tasks/list"),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Header with authorization token not provided."}"#,
            },
            ErrorCase {
                name: "wrong auth scheme",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Basic abc")),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Authentication scheme must be Bearer."}"#,
            },
            ErrorCase {
                name: "invalid session token",
                request: TestRequest::get()
                    .uri("/tasks/list")
                    .append_header((header::AUTHORIZATION, "Bearer abc")),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: Identifier does not have the right format."}"#,
            },
            ErrorCase {
                name: "unknown session",
                request: TestRequest::get().uri("/tasks/list").append_header((
                    header::AUTHORIZATION,
                    "Bearer 4b5f2a9e-5c43-4a3e-9e0f-3d9b8f9f3c11",
                )),
                status: 401,
                body: r#"{"error":"Unauthorized","message":"Authorization error: The session id is invalid."}"#,
            },
        ];

        for case in cases {
            let response = send_test_request(case.request, app_ctx.clone()).await;
            let status = response.status().as_u16();
            let body = read_body_string(response).await;
            assert_eq!(
                (status, body.as_str()),
                (case.status, case.body),
                "{}",
                case.name
            );
        }
    }

    #[ge_context::test]
    async fn it_renders_404_for_unknown_routes(app_ctx: PostgresContext<NoTls>) {
        let res = send_test_request(TestRequest::get().uri("/doesNotExist"), app_ctx).await;
        ErrorResponse::assert(res, 404, "NotFound", "Not Found").await;
    }

    #[tokio::test]
    async fn it_redirects_to_the_swagger_ui_under_the_api_prefix() {
        use tower::ServiceExt;

        let app = super::app(
            "/api",
            super::api_docs_routes(),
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

    /// Reports how long the handler ran when it is dropped.
    struct DropGuard(tokio::sync::mpsc::UnboundedSender<Duration>, Instant);

    impl Drop for DropGuard {
        fn drop(&mut self) {
            let _ = self.0.send(self.1.elapsed());
        }
    }

    /// When the client goes away, hyper drops the handler future (HTTP/1.1), and with it the query
    /// that `run_query` runs for the handler. This replaces the former monitoring of socket fds.
    #[tokio::test(flavor = "multi_thread")]
    async fn it_cancels_handlers_of_closed_connections() {
        use tokio::io::AsyncWriteExt;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/wait",
            axum::routing::get(move || {
                let guard = DropGuard(tx.clone(), Instant::now());
                async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    drop(guard);
                    "done"
                }
            }),
        );
        let address = spawn_test_server(app).await;

        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(b"GET /wait HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(client);

        let elapsed = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the handler should be dropped before it finishes")
            .unwrap();
        assert!(
            elapsed < Duration::from_secs(1),
            "dropped after {elapsed:?}"
        );
    }
}
