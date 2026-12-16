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
        let mut api = web::scope(&web_config.api_prefix)
            .configure(configure_extractors)
            .configure(handlers::datasets::init_dataset_routes::<C>)
            .configure(handlers::layers::init_layer_routes::<C>)
            .configure(handlers::projects::init_project_routes::<C>)
            .configure(handlers::upload::init_upload_routes::<C>)
            .configure(handlers::processing_graphs::init_processing_graph_routes::<C>)
            .configure(handlers::ogc::init_ogc_routes::<C>)
            .route(
                "/available",
                web::get().to(crate::util::server::available_handler),
            );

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
            api = api.service(web::scope("/ebv").configure(handlers::ebv::init_ebv_routes::<C>()));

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

        if web_config.version_api {
            api = api.route(
                "/info",
                web::get().to(crate::util::server::server_info_handler),
            );
        }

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
        .merge(handlers::plots::init_plot_routes::<C>())
        .merge(handlers::machine_learning::init_ml_routes::<C>())
        .merge(handlers::permissions::init_permissions_routes::<C>())
        .merge(handlers::spatial_references::init_spatial_reference_routes::<C>())
        .merge(handlers::tasks::init_task_routes::<C>())
        .merge(crate::axum_spike::ws::init_ws_routes::<C>())
        .route(
            "/available",
            axum::routing::get(crate::axum_spike::general::available_handler),
        )
        .route(
            "/info",
            axum::routing::get(crate::axum_spike::general::server_info_handler::<C>),
        )
}

/// The whole app on axum: the API routes under `api_prefix`, with all middleware.
pub fn app<C>(api_prefix: &str, state: AppState<C>) -> axum::Router
where
    C: ApplicationContext<Session = UserSession>,
    C::Session: axum::extract::FromRequestParts<AppState<C>> + Send,
{
    let api = api_routes::<C>().route_layer(axum::middleware::from_fn(reject_head_requests));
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
