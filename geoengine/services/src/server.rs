use crate::{
    api::{apidoc::ApiDoc, handlers},
    config::{self, get_config_element},
    contexts::{ApplicationContext, PostgresContext},
    error::{Error, Result},
    users::UserSession,
    util::{
        middleware::{OutputRequestId, output_request_id, reject_head_requests},
        postgres::DatabaseConnectionConfig,
        server::{
            AppState, CustomRootSpanBuilder, ServerInfo, calculate_max_blocking_threads_per_worker,
            configure_extractors, log_server_info, not_found_handler, render_404, render_404_405,
            render_405, request_span, serve_openapi_json,
        },
    },
};
use actix_files::Files;
use actix_web::{App, FromRequest, HttpServer, http, middleware, web};
use bb8_postgres::tokio_postgres::NoTls;
use geoengine_datatypes::raster::TilingSpecification;
use geoengine_operators::{
    engine::ChunkByteSize, machine_learning::onnx_util::OrtEnvironment,
    processing::ExpressionEnvironment, util::gdal::register_gdal_drivers_from_list,
};
use std::path::PathBuf;
use tracing_actix_web::TracingLogger;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

async fn start<C>(
    static_files_dir: Option<PathBuf>,
    web_config: config::Web,
    server_info: ServerInfo,
    app_ctx: C,
) -> Result<(), Error>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: FromRequest,
{
    let workers = web_config.workers;
    let max_blocking_threads_per_worker = if web_config.max_blocking_threads_per_worker > 0 {
        web_config.max_blocking_threads_per_worker
    } else {
        calculate_max_blocking_threads_per_worker(workers)
    };

    tracing::info!(
        workers = if workers > 0 {
            workers
        } else {
            // actix' default
            std::thread::available_parallelism().map_or(2, std::num::NonZeroUsize::get)
        },
        max_blocking_threads_per_worker,
        "HTTP workers"
    );

    let wrapped_ctx = web::Data::new(app_ctx);
    let server_info = web::Data::new(server_info);

    let openapi = ApiDoc::openapi();

    let server = HttpServer::new(move || {
        let mut api = web::scope(&web_config.api_prefix).configure(configure_extractors);

        let mut api_urls = vec![];

        api = serve_openapi_json(
            api,
            &mut api_urls,
            "Geo Engine",
            "../api-docs/openapi.json",
            "/api-docs/openapi.json",
            openapi.clone(),
        );

        // EBV endpoint
        {
            api = serve_openapi_json(
                api,
                &mut api_urls,
                "EBV",
                "../api-docs/ebv/openapi.json",
                "/api-docs/ebv/openapi.json",
                crate::api::handlers::ebv::ApiDoc::openapi(),
            );
        }

        api = api.service(SwaggerUi::new("/swagger-ui/{_:.*}").urls(api_urls));

        if let Some(static_files_dir) = static_files_dir.clone() {
            api = api.service(Files::new("/static", static_files_dir));
        }

        App::new()
            .app_data(wrapped_ctx.clone())
            .app_data(server_info.clone())
            .wrap(OutputRequestId)
            .wrap(
                middleware::ErrorHandlers::default()
                    .handler(http::StatusCode::NOT_FOUND, render_404)
                    .handler(http::StatusCode::METHOD_NOT_ALLOWED, render_405),
            )
            .wrap(TracingLogger::<CustomRootSpanBuilder>::new())
            .service(api)
    });
    let server = if workers > 0 {
        server.workers(workers)
    } else {
        server
    };
    server
        .worker_max_blocking_threads(max_blocking_threads_per_worker)
        .bind(web_config.bind_address)?
        .run()
        .await
        .map_err(Into::into)
}

/// The API routes on axum, without prefix and middleware, so tests can use them as well.
pub fn api_routes<C>() -> axum::Router<AppState<C>>
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    axum::Router::new()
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
        )
        .route(
            "/info",
            axum::routing::get(crate::util::server::server_info_handler::<C>),
        )
        // actix answered `HEAD` only where a route has its own handler for it
        .route_layer(axum::middleware::from_fn(reject_head_requests))
        .merge(handlers::ogc::init_ogc_routes::<C>())
}

/// The whole app on axum: the API routes under `api_prefix`, with all middleware.
pub fn app<C>(api_prefix: &str, state: AppState<C>) -> axum::Router
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    let api = api_routes::<C>();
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
pub async fn start_server(
    static_files_dir: Option<PathBuf>,
    server_info: ServerInfo,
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

        start(static_files_dir, web_config, server_info, ctx).await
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
