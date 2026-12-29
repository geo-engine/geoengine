use crate::{
    api::handlers::spatial_references::SpatialReferenceCache,
    api::model::services::Volume,
    config::{Cache, Oidc, Quota, get_config_element},
    contexts::{
        ApplicationContext, CurrentSchemaMigration, ExecutionContextImpl, GeoEngineDb,
        MigrationResult, QueryContextImpl, QuotaCheckerImpl, SessionContext, SessionId,
        initialize_database, migrations,
    },
    datasets::{DatasetName, external::stac::StacRequestRegistry, upload::Volumes},
    error::{self, Error, Result},
    layers::{
        add_from_directory::{
            add_datasets_from_directory, add_layer_collections_from_directory,
            add_layers_from_directory, add_providers_from_directory,
        },
        external::DataConnectorSession,
        provider_registry::DataConnectorRegistry,
    },
    machine_learning::error::MachineLearningError,
    processing_graphs::processing_graph::ProcessingGraphId,
    queries::read_status::{ProcessingGraphReadStatus, ReadStatusRegistry},
    quota::{ComputationId, QuotaTrackingFactory, initialize_quota_tracking},
    tasks::{SimpleTaskManagerContext, TypedTaskManagerBackend, UserTaskManager},
    users::{OidcManager, UserAuth, UserId, UserSession, oidc_access_token_of_session},
};
use async_trait::async_trait;
use bb8_postgres::{
    PostgresConnectionManager,
    bb8::Pool,
    bb8::PooledConnection,
    tokio_postgres::{Config, Socket, tls::MakeTlsConnect, tls::TlsConnect},
};
use geoengine_datatypes::{
    machine_learning::MlModelName, primitives::CacheTtlSeconds, raster::TilingSpecification,
    util::test::TestDefault,
};
use geoengine_operators::{
    cache::{new_raster_cache::NewRasterCacheEnum, shared_cache::SharedCache},
    engine::{ChunkByteSize, GdalReadAhead},
    machine_learning::inference::InferenceEnvironment,
    meta::quota::QuotaChecker,
    processing::ExpressionEnvironment,
    source::gdal_worker_process::{GdalProcessPool, GdalProcessPoolAccess},
    util::create_rayon_thread_pool,
};
use oauth2::AccessToken;
use rayon::ThreadPool;
use snafu::ResultExt;
use std::{path::PathBuf, sync::Arc};
use tokio_postgres::error::SqlState;
use tracing::{info, instrument};

// TODO: do not report postgres error details to user

/// A contex with references to Postgres backends of the dbs. Automatically migrates schema on instantiation
#[derive(Clone)]
pub struct PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    thread_pool: Arc<ThreadPool>,
    exe_ctx_tiling_spec: TilingSpecification,
    query_ctx_chunk_size: ChunkByteSize,
    query_ctx_footprint_boxes_per_step_limit: usize,
    query_ctx_footprint_tiles_limit: usize,
    task_manager: Arc<TypedTaskManagerBackend>,
    oidc_manager: OidcManager,
    quota: QuotaTrackingFactory,
    pub(crate) pool: Pool<PostgresConnectionManager<Tls>>,
    volumes: Volumes,
    tile_cache: Arc<SharedCache>,
    new_raster_cache: Option<Arc<NewRasterCacheEnum>>,
    default_cache_ttl: CacheTtlSeconds,
    provider_registry: Arc<DataConnectorRegistry>,
    stac_request_registry: StacRequestRegistry,
    gdal_process_pool: Arc<GdalProcessPool>,
    /// the rate limited reads of the queries of all sessions, see [`ReadStatusRegistry`]
    read_status_registry: Arc<ReadStatusRegistry>,
    inference_environment: InferenceEnvironment,
    expression_environment: ExpressionEnvironment,
    gdal_read_ahead: GdalReadAhead,
    /// see [`geoengine_operators::engine::ExecutionContext::warp_mode_max_memory_per_tile`]
    warp_mode_max_memory_per_tile: usize,
    /// see [`geoengine_operators::engine::ExecutionContext::reprojection_approximation_error`]
    reprojection_approximation_error: geoengine_datatypes::util::NonNegativeFiniteF64,
    /// runs query tasks, so they leave the single-threaded HTTP workers
    processing_runtime: tokio::runtime::Handle,
    /// shared with the execution contexts as their [`CrsMetadataLookup`](geoengine_datatypes::spatial_reference::CrsMetadataLookup)
    spatial_reference_cache: Arc<SpatialReferenceCache>,
}

/// Specification of a [`PostgresContext`] created by [`PostgresContext::new_with_context_spec`].
pub struct ContextSpec<Tls> {
    pub config: Config,
    pub tls: Tls,
    pub exe_ctx_tiling_spec: TilingSpecification,
    pub query_ctx_chunk_size: ChunkByteSize,
    pub quota_config: Quota,
    pub oidc_manager: OidcManager,
    pub gdal_process_pool_config: crate::config::GdalProcessPool,
    pub inference_environment: InferenceEnvironment,
    pub expression_environment: ExpressionEnvironment,
}

impl<Tls> PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    /// Uses another inference worker, e.g. a test worker for tests that run models.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_inference_environment(
        mut self,
        inference_environment: InferenceEnvironment,
    ) -> Self {
        self.inference_environment = inference_environment;
        self
    }

    /// The most boxes a footprint keeps for one time step, from `[query_context]`.
    fn footprint_boxes_per_step_limit() -> Result<usize> {
        Ok(get_config_element::<crate::config::QueryContext>()?.footprint_boxes_per_step_limit)
    }

    /// The most output tiles whose source an operator visits for a footprint query, from
    /// `[query_context]`.
    fn footprint_tiles_limit() -> Result<usize> {
        Ok(get_config_element::<crate::config::QueryContext>()?.footprint_tiles_limit)
    }

    /// The registry of the STAC request coordinators, configured by `[stac_cache]`.
    fn stac_request_registry() -> Result<StacRequestRegistry> {
        let config = get_config_element::<crate::config::StacCache>()?;
        Ok(StacRequestRegistry::new().with_config(config))
    }

    pub async fn new_with_context_spec(
        ContextSpec {
            config,
            tls,
            exe_ctx_tiling_spec,
            query_ctx_chunk_size,
            quota_config,
            oidc_manager,
            gdal_process_pool_config,
            inference_environment,
            expression_environment,
        }: ContextSpec<Tls>,
    ) -> Result<Self> {
        let pg_mgr = PostgresConnectionManager::new(config, tls);

        let pool = Pool::builder().build(pg_mgr).await?;

        Self::create_pro_database(pool.get().await?).await?;

        let provider_registry = Arc::new(DataConnectorRegistry::default());
        gdal_process_pool_config.validate()?;
        let gdal_process_pool: Arc<GdalProcessPool> = GdalProcessPool::new(
            gdal_process_pool_config.number_of_processes as usize,
            gdal_process_pool_config.max_active_processes as usize,
            gdal_process_pool_config.max_dataset_processes as usize,
            gdal_process_pool_config.header_cache_entries,
            gdal_process_pool_config.worker.into(),
        );
        let stac_request_registry = Self::stac_request_registry()?;
        let db = PostgresDb::new(
            pool.clone(),
            UserSession::admin_session(),
            provider_registry.clone(),
            stac_request_registry.clone(),
            gdal_process_pool.clone(),
            OidcManager::default(),
        );
        let quota = initialize_quota_tracking(
            quota_config.mode,
            db,
            quota_config.increment_quota_buffer_size,
            quota_config.increment_quota_buffer_timeout_seconds,
        );

        // tests run the new raster cache and block reads when the settings enable them
        let cache_config = get_config_element::<Cache>()?;
        cache_config.validate()?;
        let new_raster_cache = cache_config.new_raster_cache();

        Ok(PostgresContext {
            task_manager: Arc::new(TypedTaskManagerBackend::new(
                tokio::runtime::Handle::current(),
            )),
            thread_pool: create_rayon_thread_pool(0),
            exe_ctx_tiling_spec,
            query_ctx_chunk_size,
            query_ctx_footprint_boxes_per_step_limit: Self::footprint_boxes_per_step_limit()?,
            query_ctx_footprint_tiles_limit: Self::footprint_tiles_limit()?,
            oidc_manager,
            quota,
            pool,
            volumes: Default::default(),
            tile_cache: Arc::new(SharedCache::test_default()),
            new_raster_cache,
            default_cache_ttl: CacheTtlSeconds::new(0),
            provider_registry,
            stac_request_registry,
            gdal_process_pool,
            read_status_registry: Arc::new(ReadStatusRegistry::new(
                gdal_process_pool_config.throttling.status_expiry,
            )),
            inference_environment,
            expression_environment,
            gdal_read_ahead: get_config_element::<crate::config::QueryContext>()?.gdal_read_ahead(),
            warp_mode_max_memory_per_tile: get_config_element::<crate::config::QueryContext>()?
                .warp_mode_max_memory_per_tile(),
            reprojection_approximation_error: get_config_element::<crate::config::QueryContext>()?
                .reprojection_approximation_error_px,
            processing_runtime: tokio::runtime::Handle::current(),
            spatial_reference_cache: Arc::new(SpatialReferenceCache::new(get_config_element::<
                crate::config::SpatialReferenceCache,
            >()?)),
        })
    }

    #[expect(
        clippy::too_many_arguments,
        clippy::missing_panics_doc,
        reason = "the arguments are parts of the config; the cache config was validated"
    )]
    pub async fn new_with_oidc(
        config: Config,
        tls: Tls,
        oidc_db: OidcManager,
        cache_config: Cache,
        quota_config: Quota,
        gdal_process_pool_config: crate::config::GdalProcessPool,
        inference_environment: InferenceEnvironment,
        expression_environment: ExpressionEnvironment,
    ) -> Result<Self> {
        cache_config.validate()?;
        let pg_mgr = PostgresConnectionManager::new(config, tls);

        let pool = Pool::builder().build(pg_mgr).await?;

        Self::create_pro_database(pool.get().await?).await?;

        let provider_registry = Arc::new(DataConnectorRegistry::default());
        gdal_process_pool_config.validate()?;
        let gdal_process_pool: Arc<GdalProcessPool> = GdalProcessPool::new(
            gdal_process_pool_config.number_of_processes as usize,
            gdal_process_pool_config.max_active_processes as usize,
            gdal_process_pool_config.max_dataset_processes as usize,
            gdal_process_pool_config.header_cache_entries,
            gdal_process_pool_config.worker.into(),
        );
        let stac_request_registry = Self::stac_request_registry()?;
        let db = PostgresDb::new(
            pool.clone(),
            UserSession::admin_session(),
            provider_registry.clone(),
            stac_request_registry.clone(),
            gdal_process_pool.clone(),
            OidcManager::default(),
        );
        let quota = initialize_quota_tracking(
            quota_config.mode,
            db,
            quota_config.increment_quota_buffer_size,
            quota_config.increment_quota_buffer_timeout_seconds,
        );

        let new_raster_cache = cache_config.new_raster_cache();

        Ok(PostgresContext {
            task_manager: Arc::new(TypedTaskManagerBackend::new(
                tokio::runtime::Handle::current(),
            )),
            thread_pool: create_rayon_thread_pool(0),
            exe_ctx_tiling_spec: TestDefault::test_default(),
            query_ctx_chunk_size: TestDefault::test_default(),
            query_ctx_footprint_boxes_per_step_limit: Self::footprint_boxes_per_step_limit()?,
            query_ctx_footprint_tiles_limit: Self::footprint_tiles_limit()?,
            oidc_manager: oidc_db,
            quota,
            pool,
            volumes: Default::default(),
            tile_cache: Arc::new(
                SharedCache::new(
                    cache_config.shared_cache_size_in_mb(),
                    cache_config.landing_zone_ratio,
                )
                .expect("tile cache creation should work because the config is valid"),
            ),
            new_raster_cache,
            default_cache_ttl: CacheTtlSeconds::new(cache_config.default_ttl_seconds),
            provider_registry,
            stac_request_registry,
            gdal_process_pool,
            read_status_registry: Arc::new(ReadStatusRegistry::new(
                gdal_process_pool_config.throttling.status_expiry,
            )),
            inference_environment,
            expression_environment,
            gdal_read_ahead: get_config_element::<crate::config::QueryContext>()?.gdal_read_ahead(),
            warp_mode_max_memory_per_tile: get_config_element::<crate::config::QueryContext>()?
                .warp_mode_max_memory_per_tile(),
            reprojection_approximation_error: get_config_element::<crate::config::QueryContext>()?
                .reprojection_approximation_error_px,
            processing_runtime: tokio::runtime::Handle::current(),
            spatial_reference_cache: Arc::new(SpatialReferenceCache::new(get_config_element::<
                crate::config::SpatialReferenceCache,
            >()?)),
        })
    }

    // TODO: check if the datasets exist already and don't output warnings when skipping them
    #[instrument(skip_all)]
    #[expect(
        clippy::too_many_arguments,
        clippy::missing_panics_doc,
        reason = "the arguments are parts of the config; the cache config was validated"
    )]
    pub async fn new_with_data(
        config: Config,
        tls: Tls,
        dataset_defs_path: PathBuf,
        provider_defs_path: PathBuf,
        layer_defs_path: PathBuf,
        layer_collection_defs_path: PathBuf,
        exe_ctx_tiling_spec: TilingSpecification,
        query_ctx_chunk_size: ChunkByteSize,
        rayon_threads: usize,
        oidc_config: Oidc,
        cache_config: Cache,
        quota_config: Quota,
        gdal_process_pool_config: crate::config::GdalProcessPool,
        inference_environment: InferenceEnvironment,
        expression_environment: ExpressionEnvironment,
    ) -> Result<Self> {
        cache_config.validate()?;
        let pg_mgr = PostgresConnectionManager::new(config, tls);

        let pool = Pool::builder().build(pg_mgr).await?;

        let created_schema = Self::create_pro_database(pool.get().await?).await?;

        let provider_registry = Arc::new(DataConnectorRegistry::default());
        gdal_process_pool_config.validate()?;
        let gdal_process_pool: Arc<GdalProcessPool> = GdalProcessPool::new(
            gdal_process_pool_config.number_of_processes as usize,
            gdal_process_pool_config.max_active_processes as usize,
            gdal_process_pool_config.max_dataset_processes as usize,
            gdal_process_pool_config.header_cache_entries,
            gdal_process_pool_config.worker.into(),
        );
        let stac_request_registry = Self::stac_request_registry()?;
        let db = PostgresDb::new(
            pool.clone(),
            UserSession::admin_session(),
            provider_registry.clone(),
            stac_request_registry.clone(),
            gdal_process_pool.clone(),
            OidcManager::default(),
        );
        let quota = initialize_quota_tracking(
            quota_config.mode,
            db,
            quota_config.increment_quota_buffer_size,
            quota_config.increment_quota_buffer_timeout_seconds,
        );

        let new_raster_cache = cache_config.new_raster_cache();

        let app_ctx = PostgresContext {
            task_manager: Arc::new(TypedTaskManagerBackend::new(
                tokio::runtime::Handle::current(),
            )),
            thread_pool: create_rayon_thread_pool(rayon_threads),
            exe_ctx_tiling_spec,
            query_ctx_chunk_size,
            query_ctx_footprint_boxes_per_step_limit: Self::footprint_boxes_per_step_limit()?,
            query_ctx_footprint_tiles_limit: Self::footprint_tiles_limit()?,
            oidc_manager: OidcManager::from(oidc_config),
            quota,
            pool,
            volumes: Default::default(),
            tile_cache: Arc::new(
                SharedCache::new(
                    cache_config.shared_cache_size_in_mb(),
                    cache_config.landing_zone_ratio,
                )
                .expect("tile cache creation should work because the config is valid"),
            ),
            new_raster_cache,
            default_cache_ttl: CacheTtlSeconds::new(cache_config.default_ttl_seconds),
            provider_registry,
            stac_request_registry,
            gdal_process_pool,
            read_status_registry: Arc::new(ReadStatusRegistry::new(
                gdal_process_pool_config.throttling.status_expiry,
            )),
            inference_environment,
            expression_environment,
            gdal_read_ahead: get_config_element::<crate::config::QueryContext>()?.gdal_read_ahead(),
            warp_mode_max_memory_per_tile: get_config_element::<crate::config::QueryContext>()?
                .warp_mode_max_memory_per_tile(),
            reprojection_approximation_error: get_config_element::<crate::config::QueryContext>()?
                .reprojection_approximation_error_px,
            // the server builds its context on the main runtime, which then runs all queries
            processing_runtime: tokio::runtime::Handle::current(),
            spatial_reference_cache: Arc::new(SpatialReferenceCache::new(get_config_element::<
                crate::config::SpatialReferenceCache,
            >()?)),
        };

        info!(
            threads = app_ctx.thread_pool.current_num_threads(),
            "Rayon pool"
        );
        info!(
            number_of_processes = gdal_process_pool_config.number_of_processes,
            max_active_processes = gdal_process_pool_config.max_active_processes,
            max_dataset_processes = gdal_process_pool_config.max_dataset_processes,
            "GDAL process pool"
        );
        info!(
            gdal_source = app_ctx.gdal_read_ahead.gdal_source,
            multi_band_gdal_source = app_ctx.gdal_read_ahead.multi_band_gdal_source,
            "GDAL read-ahead per query"
        );

        if created_schema {
            info!("Populating database with initial data...");

            let mut db = app_ctx.session_context(UserSession::admin_session()).db();

            add_layers_from_directory(&mut db, layer_defs_path).await;
            add_layer_collections_from_directory(&mut db, layer_collection_defs_path).await;

            add_datasets_from_directory(&mut db, dataset_defs_path).await;

            add_providers_from_directory(&mut db, provider_defs_path.clone()).await;
        }

        Ok(app_ctx)
    }

    /// Creates the database schema. Returns true if the schema was created, false if it already existed.
    pub(crate) async fn create_pro_database(
        mut conn: PooledConnection<'_, PostgresConnectionManager<Tls>>,
    ) -> Result<bool> {
        Self::maybe_clear_database(&conn).await?;

        let migration = initialize_database(
            &mut conn,
            Box::new(CurrentSchemaMigration),
            &migrations::all_migrations(),
        )
        .await?;

        Ok(migration == MigrationResult::CreatedDatabase)
    }

    /// Clears the database if the Settings demand and the database properties allows it.
    pub(crate) async fn maybe_clear_database(
        conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
    ) -> Result<()> {
        let postgres_config = get_config_element::<crate::config::Postgres>()?;
        let database_status = Self::check_schema_status(conn).await?;
        let schema_name = postgres_config.schema;

        match database_status {
            DatabaseStatus::InitializedClearDatabase
                if postgres_config.clear_database_on_start && schema_name != "pg_temp" =>
            {
                info!("Clearing schema {schema_name}.");
                conn.batch_execute(&format!("DROP SCHEMA {schema_name} CASCADE;"))
                    .await?;
            }
            DatabaseStatus::InitializedKeepDatabase if postgres_config.clear_database_on_start => {
                return Err(Error::ClearDatabaseOnStartupNotAllowed);
            }
            DatabaseStatus::InitializedClearDatabase
            | DatabaseStatus::InitializedKeepDatabase
            | DatabaseStatus::Unitialized => (),
        }

        Ok(())
    }

    async fn check_schema_status(
        conn: &PooledConnection<'_, PostgresConnectionManager<Tls>>,
    ) -> Result<DatabaseStatus> {
        let stmt = match conn
            .prepare("SELECT clear_database_on_start from geoengine;")
            .await
        {
            Ok(stmt) => stmt,
            Err(e) => {
                if let Some(code) = e.code()
                    && *code == SqlState::UNDEFINED_TABLE
                {
                    info!("Initializing schema.");
                    return Ok(DatabaseStatus::Unitialized);
                }
                return Err(error::Error::TokioPostgres { source: e });
            }
        };

        let row = conn.query_one(&stmt, &[]).await?;

        if row.get(0) {
            Ok(DatabaseStatus::InitializedClearDatabase)
        } else {
            Ok(DatabaseStatus::InitializedKeepDatabase)
        }
    }
}

impl<Tls> GdalProcessPoolAccess for PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        &self.gdal_process_pool
    }
    /// The application context runs no query itself, so there is no user to tell.
    fn read_status_listener(
        &self,
    ) -> Arc<dyn geoengine_operators::source::gdal_worker_process::ReadStatusListener> {
        geoengine_operators::source::gdal_worker_process::noop_read_status_listener()
    }
}

enum DatabaseStatus {
    Unitialized,
    InitializedClearDatabase,
    InitializedKeepDatabase,
}

#[async_trait]
impl<Tls> ApplicationContext for PostgresContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    type SessionContext = PostgresSessionContext<Tls>;
    type Session = UserSession;

    fn session_context(&self, session: Self::Session) -> Self::SessionContext {
        PostgresSessionContext {
            session,
            context: self.clone(),
        }
    }

    async fn session_by_id(&self, session_id: SessionId) -> Result<Self::Session> {
        self.user_session_by_id(session_id)
            .await
            .map_err(Box::new)
            .context(error::Unauthorized)
    }

    fn oidc_manager(&self) -> &OidcManager {
        &self.oidc_manager
    }

    fn spatial_reference_cache(&self) -> &SpatialReferenceCache {
        &self.spatial_reference_cache
    }

    async fn clear_caches(&self, session: Self::Session) -> Result<()> {
        if !session.is_admin() {
            return Err(Error::Unauthorized {
                source: Box::new(Error::OperationRequiresAdminPrivilige),
            });
        }
        let gdal_result = self.gdal_process_pool.clear_caches().await;
        self.provider_registry.clear_caches().await;
        self.tile_cache.clear().await;
        if let Some(cache) = &self.new_raster_cache {
            cache.clear();
        }
        gdal_result.map_err(|source| Error::Operator {
            source: geoengine_operators::error::Error::QueryingProcessorFailed {
                source: Box::new(source),
            },
        })
    }
}

#[derive(Clone)]
pub struct PostgresSessionContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    session: UserSession,
    context: PostgresContext<Tls>,
}

#[async_trait]
impl<Tls> SessionContext for PostgresSessionContext<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    type Session = UserSession;
    type GeoEngineDB = PostgresDb<Tls>;

    type TaskContext = SimpleTaskManagerContext;
    type TaskManager = UserTaskManager; // this does not persist across restarts
    type QueryContext = QueryContextImpl;
    type ExecutionContext = ExecutionContextImpl<Self::GeoEngineDB>;

    fn db(&self) -> Self::GeoEngineDB {
        PostgresDb::new(
            self.context.pool.clone(),
            self.session.clone(),
            self.context.provider_registry.clone(),
            self.context.stac_request_registry.clone(),
            self.context.gdal_process_pool.clone(),
            self.context.oidc_manager.clone(),
        )
    }

    fn tasks(&self) -> Self::TaskManager {
        UserTaskManager::new(self.context.task_manager.clone(), self.session.clone())
    }

    fn query_context_reported_as(
        &self,
        processing_graph: ProcessingGraphId,
        computation: ComputationId,
        reported_processing_graph: ProcessingGraphId,
    ) -> Result<Self::QueryContext> {
        // TODO: load config only once

        Ok(QueryContextImpl::new_with_extensions(
            self.context.query_ctx_chunk_size,
            self.context.exe_ctx_tiling_spec,
            self.context.thread_pool.clone(),
            self.context.gdal_process_pool.clone(),
            self.context.default_cache_ttl,
            Some(self.context.tile_cache.clone()),
            self.context.new_raster_cache.clone(),
            Some(self.context.quota.create_quota_tracking(
                &self.session,
                processing_graph,
                computation,
            )),
            Some(Box::new(QuotaCheckerImpl { user_db: self.db() }) as QuotaChecker),
            self.context.gdal_read_ahead,
            self.context.processing_runtime.clone(),
            self.context
                .read_status_registry
                .listener(self.session.id, reported_processing_graph),
        )
        .with_footprint_boxes_per_step_limit(self.context.query_ctx_footprint_boxes_per_step_limit)
        .with_footprint_tiles_limit(self.context.query_ctx_footprint_tiles_limit))
    }

    fn read_status(&self) -> Vec<ProcessingGraphReadStatus> {
        self.context
            .read_status_registry
            .session_status(self.session.id)
    }

    fn execution_context(&self) -> Result<Self::ExecutionContext> {
        Ok(ExecutionContextImpl::<PostgresDb<Tls>>::new(
            self.db(),
            self.context.thread_pool.clone(),
            self.context.exe_ctx_tiling_spec,
            self.context.gdal_process_pool.clone(),
            self.context.new_raster_cache.clone(),
            self.context.default_cache_ttl,
            self.context.inference_environment.clone(),
            self.context.expression_environment.clone(),
            self.context.warp_mode_max_memory_per_tile,
            self.context.reprojection_approximation_error,
            self.context.spatial_reference_cache.clone(),
        ))
    }

    fn volumes(&self) -> Result<Vec<Volume>> {
        Ok(self
            .context
            .volumes
            .volumes
            .iter()
            .map(|v| Volume {
                name: v.name.0.clone(),
                path: if self.session.is_admin() {
                    Some(v.path.to_string_lossy().to_string())
                } else {
                    None
                },
            })
            .collect())
    }

    fn session(&self) -> &Self::Session {
        &self.session
    }

    fn processing_runtime(&self) -> tokio::runtime::Handle {
        self.context.processing_runtime.clone()
    }
}

#[derive(Debug, Clone)]
pub struct PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    pub(crate) conn_pool: Pool<PostgresConnectionManager<Tls>>,
    pub(crate) session: UserSession,
    pub(crate) provider_registry: Arc<DataConnectorRegistry>,
    pub(crate) stac_request_registry: StacRequestRegistry,
    pub(crate) gdal_process_pool: Arc<GdalProcessPool>,
    pub(crate) oidc_manager: OidcManager,
}

impl<Tls> PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    pub fn new(
        conn_pool: Pool<PostgresConnectionManager<Tls>>,
        session: UserSession,
        provider_registry: Arc<DataConnectorRegistry>,
        stac_request_registry: StacRequestRegistry,
        gdal_process_pool: Arc<GdalProcessPool>,
        oidc_manager: OidcManager,
    ) -> Self {
        Self {
            conn_pool,
            session,
            provider_registry,
            stac_request_registry,
            gdal_process_pool,
            oidc_manager,
        }
    }

    /// Check whether the namepsace of the given dataset is allowed for insertion
    pub(crate) fn check_dataset_namespace(&self, id: &DatasetName) -> Result<()> {
        let is_ok = match &id.namespace {
            Some(namespace) => namespace.as_str() == self.session.user.id.to_string(),
            None => self.session.is_admin(),
        };

        if is_ok {
            Ok(())
        } else {
            Err(Error::InvalidDatasetIdNamespace)
        }
    }

    /// Check whether the namepsace of the given model is allowed for insertion
    pub(crate) fn check_ml_model_namespace(
        &self,
        name: &MlModelName,
    ) -> Result<(), MachineLearningError> {
        let is_ok = match &name.namespace {
            Some(namespace) => namespace.as_str() == self.session.user.id.to_string(),
            None => self.session.is_admin(),
        };

        if is_ok {
            Ok(())
        } else {
            Err(MachineLearningError::InvalidModelNamespace { name: name.clone() })
        }
    }
}

impl<Tls> GeoEngineDb for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
}

#[async_trait]
impl<Tls> DataConnectorSession for PostgresDb<Tls>
where
    Tls: MakeTlsConnect<Socket> + Clone + Send + Sync + 'static + std::fmt::Debug,
    <Tls as MakeTlsConnect<Socket>>::Stream: Send + Sync,
    <Tls as MakeTlsConnect<Socket>>::TlsConnect: Send,
    <<Tls as MakeTlsConnect<Socket>>::TlsConnect as TlsConnect<Socket>>::Future: Send,
{
    fn session_id(&self) -> SessionId {
        self.session.id
    }

    fn user_id(&self) -> UserId {
        self.session.user.id
    }

    async fn oidc_access_token(&self) -> Result<Option<AccessToken>> {
        oidc_access_token_of_session(&self.conn_pool, &self.oidc_manager, self.session.id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::model::projects::UpdateProject as ApiUpdateProject,
        config::QuotaTrackingMode,
        datasets::{
            AddDataset, DatasetIdAndName,
            external::netcdfcf::NetCdfCfDataProviderDefinition,
            listing::{
                DatasetListOptions, DatasetListing, DatasetProvider, Provenance, ProvenanceOutput,
            },
            storage::{DatasetStore, MetaDataDefinition},
            upload::{FileId, FileUpload, Upload, UploadDb, UploadId},
        },
        ge_context,
        layers::{
            layer::{
                AddLayer, AddLayerCollection, CollectionItem, LayerCollection,
                LayerCollectionListOptions, LayerCollectionListing, LayerListing,
                ProviderLayerCollectionId, ProviderLayerId,
            },
            listing::{LayerCollectionId, LayerCollectionProvider, SearchParameters, SearchType},
            storage::{
                DEFAULT_LAYER_COLLECTION_IDS, INTERNAL_PROVIDER_ID, LayerDb, LayerProviderDb,
                LayerProviderListing, LayerProviderListingOptions, UNSORTED_COLLECTION_ID,
            },
        },
        machine_learning::{MlModel, MlModelDb, MlModelIdAndName},
        permissions::{
            DefaultCollectionPermission, Permission, PermissionDb, PermissionDbError, Role,
            RoleDescription, RoleId,
        },
        processing_graphs::{processing_graph::ProcessingGraph, registry::ProcessingGraphRegistry},
        projects::{
            CreateProject, LayerUpdate, LoadVersion, OrderBy, PlotUpdate, PointSymbology,
            ProjectDb, ProjectId, ProjectLayerUpdate, ProjectListOptions, ProjectListing,
            STRectangle, UpdateProject,
        },
        users::{
            OidcTokens, RoleDb, RoleDbError, SessionTokenStore, UserClaims, UserCredentials,
            UserDb, UserId, UserRegistration,
        },
        util::tests::{
            MockQuotaTracking, admin_login,
            mock_oidc::{MockRefreshServerConfig, mock_refresh_server},
            register_ndvi_processing_graph_helper,
        },
    };
    use bb8_postgres::tokio_postgres::NoTls;
    use futures::join;
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use geoengine_datatypes::{
        collections::VectorDataType,
        dataset::{DataProviderId, LayerId},
        machine_learning::MlTensorShape3D,
        primitives::{
            BoundingBox2D, CacheTtlSeconds, ColumnSelection, Coordinate2D, DateTime, Duration,
            FeatureDataType, Measurement, RasterQueryRectangle, TimeGranularity, TimeInstance,
            TimeInterval, TimeStep, VectorQueryRectangle,
        },
        raster::{GeoTransform, GridBoundingBox2D, RasterDataType},
        spatial_reference::{SpatialReference, SpatialReferenceOption},
        test_data,
        util::Identifier,
    };
    use geoengine_error::{ClassifiedError, ErrorKind};
    use geoengine_operators::{
        engine::{
            MetaData, MetaDataProvider, PlotOperator, RasterBandDescriptors,
            RasterResultDescriptor, StaticMetaData, TimeDescriptor, TypedOperator,
            TypedResultDescriptor, VectorColumnInfo, VectorOperator, VectorResultDescriptor,
        },
        machine_learning::MlModelMetadata,
        mock::{MockPointSource, MockPointSourceParams, SpatialBoundsDerive},
        plot::{Statistics, StatisticsParams},
        source::{
            CsvHeader, FileNotFoundHandling, FormatSpecifics, GdalDatasetGeoTransform,
            GdalDatasetParameters, GdalLoadingInfo, GdalMetaDataList, GdalMetaDataRegular,
            GdalMetaDataStatic, GdalMetadataNetCdfCf, OgrSourceColumnSpec, OgrSourceDataset,
            OgrSourceDatasetTimeType, OgrSourceDurationSpec, OgrSourceErrorSpec,
            OgrSourceTimeFormat,
        },
    };
    use httptest::Server;
    use oauth2::{AccessToken, RefreshToken};
    use openidconnect::SubjectIdentifier;
    use serde_json::json;
    use std::collections::HashSet;
    use std::str::FromStr;
    use uuid::Uuid;

    #[ge_context::test]
    async fn it_clears_operator_cache_even_if_gdal_clearance_fails(
        mut app_ctx: PostgresContext<NoTls>,
    ) {
        use geoengine_datatypes::{
            primitives::{BandSelection, CacheHint},
            raster::{Grid2D, RasterTile2D},
        };
        use geoengine_operators::{
            cache::{error::CacheError, shared_cache::AsyncCache},
            engine::CanonicOperatorName,
            source::gdal_worker_process::{GdalProcessPoolError, WorkerConfig},
        };

        let session = admin_login(&app_ctx).await;
        let cache = app_ctx.tile_cache.clone();
        let operator = CanonicOperatorName::new(&"clear_failure_regression").unwrap();
        let query = RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [1, 1]).unwrap(),
            TimeInterval::default(),
            BandSelection::first(),
        );
        let query_id =
            <SharedCache as AsyncCache<RasterTile2D<u8>>>::insert_query(&cache, &operator, &query)
                .await
                .unwrap();
        cache
            .insert_query_element(
                &operator,
                &query_id,
                RasterTile2D::new(
                    TimeInterval::default(),
                    [0, 0].into(),
                    0,
                    GeoTransform::test_default(),
                    Grid2D::new_filled([2, 2].into(), 7_u8).into(),
                    CacheHint::max_duration(),
                ),
            )
            .await
            .unwrap();
        <SharedCache as AsyncCache<RasterTile2D<u8>>>::finish_query(&cache, &operator, &query_id)
            .await
            .unwrap();
        assert!(
            <SharedCache as AsyncCache<RasterTile2D<u8>>>::query_cache(&cache, &operator, &query)
                .await
                .unwrap()
                .is_some()
        );

        // Dropping this runtime closes the broker channel without starting any workers.
        app_ctx.gdal_process_pool = tokio::task::spawn_blocking(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            GdalProcessPool::new_with_tokio_handle(
                runtime.handle(),
                0,
                0,
                0,
                geoengine_operators::source::gdal_worker_process::DEFAULT_HEADER_CACHE_ENTRIES,
                WorkerConfig::default(),
            )
        })
        .await
        .unwrap();

        let error = app_ctx.clear_caches(session).await.unwrap_err();
        let Error::Operator {
            source: geoengine_operators::error::Error::QueryingProcessorFailed { source },
        } = error
        else {
            panic!("Expected the GDAL clearance error");
        };
        assert!(matches!(
            source.downcast_ref::<GdalProcessPoolError>(),
            Some(GdalProcessPoolError::WorkerPanic)
        ));
        assert!(matches!(
            <SharedCache as AsyncCache<RasterTile2D<u8>>>::query_cache(&cache, &operator, &query)
                .await,
            Ok(None) | Err(CacheError::OperatorCacheEntryNotFound)
        ));
    }

    #[ge_context::test]
    async fn test(app_ctx: PostgresContext<NoTls>) {
        anonymous(&app_ctx).await;

        let _user_id = user_reg_login(&app_ctx).await;

        let session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".into(),
                password: "secret123".into(),
            })
            .await
            .unwrap();

        create_projects(&app_ctx, &session).await;

        let projects = list_projects(&app_ctx, &session).await;

        set_session(&app_ctx, &projects).await;

        let project_id = projects[0].id;

        update_projects(&app_ctx, &session, project_id).await;

        add_permission(&app_ctx, &session, project_id).await;

        delete_project(&app_ctx, &session, project_id).await;
    }

    #[ge_context::test]
    async fn test_external(app_ctx: PostgresContext<NoTls>) {
        anonymous(&app_ctx).await;

        let session = external_user_login_twice(&app_ctx).await;

        create_projects(&app_ctx, &session).await;

        let projects = list_projects(&app_ctx, &session).await;

        set_session_external(&app_ctx, &projects).await;

        let project_id = projects[0].id;

        update_projects(&app_ctx, &session, project_id).await;

        add_permission(&app_ctx, &session, project_id).await;

        delete_project(&app_ctx, &session, project_id).await;
    }

    fn tokens_from_duration(duration: Duration) -> OidcTokens {
        OidcTokens {
            access: AccessToken::new("AccessToken".to_string()),
            refresh: None,
            expires_in: duration,
        }
    }

    async fn set_session(app_ctx: &PostgresContext<NoTls>, projects: &[ProjectListing]) {
        let credentials = UserCredentials {
            email: "foo@example.com".into(),
            password: "secret123".into(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        set_session_in_database(app_ctx, projects, session).await;
    }

    async fn set_session_external(app_ctx: &PostgresContext<NoTls>, projects: &[ProjectListing]) {
        let external_user_claims = UserClaims {
            external_id: SubjectIdentifier::new("Foo bar Id".into()),
            email: "foo@bar.de".into(),
            real_name: "Foo Bar".into(),
        };

        let session = app_ctx
            .login_external(
                external_user_claims,
                tokens_from_duration(Duration::minutes(10)),
            )
            .await
            .unwrap();

        set_session_in_database(app_ctx, projects, session).await;
    }

    async fn set_session_in_database(
        app_ctx: &PostgresContext<NoTls>,
        projects: &[ProjectListing],
        session: UserSession,
    ) {
        let db = app_ctx.session_context(session.clone()).db();

        db.set_session_project(projects[0].id).await.unwrap();

        assert_eq!(
            app_ctx.session_by_id(session.id).await.unwrap().project,
            Some(projects[0].id)
        );

        let rect = STRectangle::new_unchecked(SpatialReference::epsg_4326(), 0., 1., 2., 3., 1, 2);
        db.set_session_view(rect.clone()).await.unwrap();
        assert_eq!(
            app_ctx.session_by_id(session.id).await.unwrap().view,
            Some(rect)
        );
    }

    async fn delete_project(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
        project_id: ProjectId,
    ) {
        let db = app_ctx.session_context(session.clone()).db();

        db.delete_project(project_id).await.unwrap();

        assert!(db.load_project(project_id).await.is_err());
    }

    async fn add_permission(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
        project_id: ProjectId,
    ) {
        let db = app_ctx.session_context(session.clone()).db();

        assert!(
            db.has_permission(project_id, Permission::Owner)
                .await
                .unwrap()
        );

        let user2 = app_ctx
            .register_user(UserRegistration {
                email: "user2@example.com".into(),
                password: "12345678".into(),
                real_name: "User2".into(),
            })
            .await
            .unwrap();

        let session2 = app_ctx
            .login(UserCredentials {
                email: "user2@example.com".into(),
                password: "12345678".into(),
            })
            .await
            .unwrap();

        let db2 = app_ctx.session_context(session2.clone()).db();
        assert!(
            !db2.has_permission(project_id, Permission::Owner)
                .await
                .unwrap()
        );

        db.add_permission(user2.into(), project_id, Permission::Read)
            .await
            .unwrap();

        assert!(
            db2.has_permission(project_id, Permission::Read)
                .await
                .unwrap()
        );
    }

    #[allow(clippy::too_many_lines)]
    fn project_layer_update(
        name: &str,
        processing_graph: crate::processing_graphs::processing_graph::ProcessingGraphId,
        symbology: Option<crate::projects::Symbology>,
    ) -> ProjectLayerUpdate {
        ProjectLayerUpdate {
            id: None,
            name: name.into(),
            description: String::new(),
            processing_graph,
            symbology,
            properties: vec![],
            metadata: Default::default(),
            visibility: Default::default(),
            source: None,
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn update_projects(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
        project_id: ProjectId,
    ) {
        let db = app_ctx.session_context(session.clone()).db();

        let project = db
            .load_project_version(project_id, LoadVersion::Latest)
            .await
            .unwrap();

        let layer_processing_graph_id = db
            .register_processing_graph(ProcessingGraph {
                operator: TypedOperator::Vector(
                    MockPointSource {
                        params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                    }
                    .typed(),
                ),
            })
            .await
            .unwrap();

        assert!(
            db.load_processing_graph(&layer_processing_graph_id)
                .await
                .is_ok()
        );

        let plot_processing_graph_id = db
            .register_processing_graph(ProcessingGraph {
                operator: Statistics {
                    params: StatisticsParams {
                        column_names: vec![],
                        percentiles: vec![],
                    },
                    sources: MockPointSource {
                        params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                    }
                    .typed()
                    .into(),
                }
                .typed()
                .into(),
            })
            .await
            .unwrap();

        assert!(
            db.load_processing_graph(&plot_processing_graph_id)
                .await
                .is_ok()
        );

        // add a plot
        let update = UpdateProject {
            id: project.id,
            name: Some("Test9 Updated".into()),
            description: None,
            layers: Some(vec![LayerUpdate::UpdateOrInsert(project_layer_update(
                "TestLayer",
                layer_processing_graph_id,
                Some(PointSymbology::default().into()),
            ))]),
            plots: Some(vec![PlotUpdate::UpdateOrInsert(project_layer_update(
                "Test Plot",
                plot_processing_graph_id,
                None,
            ))]),
            bounds: None,
            time_step: None,
        };
        db.update_project(update).await.unwrap();

        let versions = db.list_project_versions(project_id).await.unwrap();
        assert_eq!(versions.len(), 2);

        // add second plot
        let update = UpdateProject {
            id: project.id,
            name: Some("Test9 Updated".into()),
            description: None,
            layers: Some(vec![LayerUpdate::UpdateOrInsert(project_layer_update(
                "TestLayer",
                layer_processing_graph_id,
                Some(PointSymbology::default().into()),
            ))]),
            plots: Some(vec![
                PlotUpdate::UpdateOrInsert(project_layer_update(
                    "Test Plot",
                    plot_processing_graph_id,
                    None,
                )),
                PlotUpdate::UpdateOrInsert(project_layer_update(
                    "Test Plot",
                    plot_processing_graph_id,
                    None,
                )),
            ]),
            bounds: None,
            time_step: None,
        };
        db.update_project(update).await.unwrap();

        let versions = db.list_project_versions(project_id).await.unwrap();
        assert_eq!(versions.len(), 3);

        // delete plots
        let update = UpdateProject {
            id: project.id,
            name: None,
            description: None,
            layers: None,
            plots: Some(vec![]),
            bounds: None,
            time_step: None,
        };
        db.update_project(update).await.unwrap();

        let versions = db.list_project_versions(project_id).await.unwrap();
        assert_eq!(versions.len(), 4);
    }

    async fn list_projects(
        app_ctx: &PostgresContext<NoTls>,
        session: &UserSession,
    ) -> Vec<ProjectListing> {
        let options = ProjectListOptions {
            order: OrderBy::NameDesc,
            offset: 0,
            limit: 2,
        };

        let db = app_ctx.session_context(session.clone()).db();

        let projects = db.list_projects(options).await.unwrap();

        assert_eq!(projects.len(), 2);
        assert_eq!(projects[0].name, "Test9");
        assert_eq!(projects[1].name, "Test8");
        projects
    }

    async fn create_projects(app_ctx: &PostgresContext<NoTls>, session: &UserSession) {
        let db = app_ctx.session_context(session.clone()).db();

        for i in 0..10 {
            let create = CreateProject {
                name: format!("Test{i}"),
                description: format!("Test{}", 10 - i),
                bounds: STRectangle::new(
                    SpatialReferenceOption::Unreferenced,
                    0.,
                    0.,
                    1.,
                    1.,
                    0,
                    1,
                )
                .unwrap(),
                time_step: None,
            };
            db.create_project(create).await.unwrap();
        }
    }

    async fn user_reg_login(app_ctx: &PostgresContext<NoTls>) -> UserId {
        let user_registration = UserRegistration {
            email: "foo@example.com".into(),
            password: "secret123".into(),
            real_name: "Foo Bar".into(),
        };

        let user_id = app_ctx.register_user(user_registration).await.unwrap();

        let credentials = UserCredentials {
            email: "foo@example.com".into(),
            password: "secret123".into(),
        };

        let session = app_ctx.login(credentials).await.unwrap();

        let db = app_ctx.session_context(session.clone()).db();

        app_ctx.session_by_id(session.id).await.unwrap();

        db.logout().await.unwrap();

        assert!(app_ctx.session_by_id(session.id).await.is_err());

        user_id
    }

    async fn external_user_login_twice(app_ctx: &PostgresContext<NoTls>) -> UserSession {
        let external_user_claims = UserClaims {
            external_id: SubjectIdentifier::new("Foo bar Id".into()),
            email: "foo@bar.de".into(),
            real_name: "Foo Bar".into(),
        };
        let duration = Duration::minutes(30);

        let login_result = app_ctx
            .login_external(external_user_claims.clone(), tokens_from_duration(duration))
            .await;
        assert!(login_result.is_ok());

        let session_1 = login_result.unwrap();
        let user_id = session_1.user.id; //TODO: Not a deterministic test.

        let db1 = app_ctx.session_context(session_1.clone()).db();

        assert!(session_1.user.email.is_some());
        assert_eq!(session_1.user.email.unwrap(), "foo@bar.de");
        assert!(session_1.user.real_name.is_some());
        assert_eq!(session_1.user.real_name.unwrap(), "Foo Bar");

        let expected_duration = session_1.created + duration;
        assert_eq!(session_1.valid_until, expected_duration);

        assert!(app_ctx.session_by_id(session_1.id).await.is_ok());

        assert!(db1.logout().await.is_ok());

        assert!(app_ctx.session_by_id(session_1.id).await.is_err());

        let duration = Duration::minutes(10);
        let login_result = app_ctx
            .login_external(external_user_claims.clone(), tokens_from_duration(duration))
            .await;
        assert!(login_result.is_ok());

        let session_2 = login_result.unwrap();
        let result = session_2.clone();

        assert!(session_2.user.email.is_some()); //TODO: Technically, user details could change for each login. For simplicity, this is not covered yet.
        assert_eq!(session_2.user.email.unwrap(), "foo@bar.de");
        assert!(session_2.user.real_name.is_some());
        assert_eq!(session_2.user.real_name.unwrap(), "Foo Bar");
        assert_eq!(session_2.user.id, user_id);

        let expected_duration = session_2.created + duration;
        assert_eq!(session_2.valid_until, expected_duration);

        assert!(app_ctx.session_by_id(session_2.id).await.is_ok());

        result
    }

    async fn anonymous(app_ctx: &PostgresContext<NoTls>) {
        let now: DateTime = chrono::offset::Utc::now().into();
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let then: DateTime = chrono::offset::Utc::now().into();

        assert!(session.created >= now && session.created <= then);
        assert!(session.valid_until > session.created);

        let session = app_ctx.session_by_id(session.id).await.unwrap();

        let db = app_ctx.session_context(session.clone()).db();

        db.logout().await.unwrap();

        assert!(app_ctx.session_by_id(session.id).await.is_err());
    }

    #[ge_context::test]
    async fn it_runs_queries_on_the_runtime_it_was_created_on(app_ctx: PostgresContext<NoTls>) {
        use geoengine_operators::engine::QueryContext;

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let query_ctx = app_ctx
            .session_context(session)
            .query_context(ProcessingGraphId::new(), ComputationId::new())
            .unwrap();

        assert_eq!(
            query_ctx.processing_runtime().id(),
            tokio::runtime::Handle::current().id()
        );
    }

    #[ge_context::test]
    async fn it_persists_processing_graphs(app_ctx: PostgresContext<NoTls>) {
        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                }
                .typed(),
            ),
        };

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session);

        let db = ctx.db();
        let id = db
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        drop(ctx);

        let processing_graph = db.load_processing_graph(&id).await.unwrap();

        let json = serde_json::to_value(&processing_graph).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "type":"Vector",
                "operator": {
                    "type": "MockPointSource",
                    "params": {
                        "points": [
                            {"x":1.0,"y":2.0},
                            {"x":1.0,"y":2.0},
                            {"x":1.0,"y":2.0}
                        ],
                        "spatialBounds": {
                            "type": "none",
                        }
                    }
                }
            })
        );
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_persists_datasets(app_ctx: PostgresContext<NoTls>) {
        let loading_info = OgrSourceDataset {
            file_name: PathBuf::from("test.csv"),
            layer_name: "test.csv".to_owned(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::Start {
                start_field: "start".to_owned(),
                start_format: OgrSourceTimeFormat::Auto,
                duration: OgrSourceDurationSpec::Zero,
            },
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: Some(FormatSpecifics::Csv {
                    header: CsvHeader::Auto,
                }),
                x: "x".to_owned(),
                y: None,
                int: vec![],
                float: vec![],
                text: vec![],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        };

        let meta_data = MetaDataDefinition::OgrMetaData(StaticMetaData::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > {
            loading_info: loading_info.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns: [(
                    "foo".to_owned(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Float,
                        measurement: Measurement::Unitless,
                    },
                )]
                .into_iter()
                .collect(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        });

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let dataset_name = DatasetName::new(Some(session.user.id.to_string()), "my_dataset");

        let db = app_ctx.session_context(session.clone()).db();
        let DatasetIdAndName {
            id: dataset_id,
            name: dataset_name,
        } = db
            .add_dataset(
                AddDataset {
                    name: Some(dataset_name.clone()),
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    source_operator: "OgrSource".to_owned(),
                    symbology: None,
                    provenance: Some(vec![Provenance {
                        citation: "citation".to_owned(),
                        license: "license".to_owned(),
                        uri: "uri".to_owned(),
                    }]),
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data,
                None,
            )
            .await
            .unwrap();

        let datasets = db
            .list_datasets(DatasetListOptions {
                filter: None,
                order: crate::datasets::listing::OrderBy::NameAsc,
                offset: 0,
                limit: 10,
                tags: None,
            })
            .await
            .unwrap();

        assert_eq!(datasets.len(), 1);

        assert_eq!(
            datasets[0],
            DatasetListing {
                id: dataset_id,
                name: dataset_name,
                display_name: "Ogr Test".to_owned(),
                description: "desc".to_owned(),
                source_operator: "OgrSource".to_owned(),
                symbology: None,
                tags: vec!["upload".to_owned(), "test".to_owned()],
                // create a TypedResultDescriptor object then concert it to the API model
                result_descriptor: TypedResultDescriptor::Vector(VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [(
                        "foo".to_owned(),
                        VectorColumnInfo {
                            data_type: FeatureDataType::Float,
                            measurement: Measurement::Unitless
                        }
                    )]
                    .into_iter()
                    .collect(),
                    time: None,
                    bbox: None,
                })
                .into()
            },
        );

        let provenance = db.load_provenance(&dataset_id).await.unwrap();

        assert_eq!(
            provenance,
            ProvenanceOutput {
                data: dataset_id.into(),
                provenance: Some(vec![Provenance {
                    citation: "citation".to_owned(),
                    license: "license".to_owned(),
                    uri: "uri".to_owned(),
                }])
            }
        );

        let meta_data: Box<dyn MetaData<OgrSourceDataset, _, _>> =
            db.meta_data(&dataset_id.into()).await.unwrap();

        assert_eq!(
            meta_data
                .loading_info(VectorQueryRectangle::new(
                    BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into()),
                    TimeInterval::default(),
                    ColumnSelection::all()
                ))
                .await
                .unwrap(),
            loading_info
        );
    }

    #[ge_context::test]
    async fn it_persists_uploads(app_ctx: PostgresContext<NoTls>) {
        let id = UploadId::from_str("2de18cd8-4a38-4111-a445-e3734bc18a80").unwrap();
        let input = Upload {
            id,
            files: vec![FileUpload {
                id: FileId::from_str("e80afab0-831d-4d40-95d6-1e4dfd277e72").unwrap(),
                name: "test.csv".to_owned(),
                byte_size: 1337,
            }],
        };

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let db = app_ctx.session_context(session.clone()).db();

        db.create_upload(input.clone()).await.unwrap();

        let upload = db.load_upload(id).await.unwrap();

        assert_eq!(upload, input);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_persists_layer_providers(app_ctx: PostgresContext<NoTls>) {
        let db = app_ctx.session_context(UserSession::admin_session()).db();

        let provider = NetCdfCfDataProviderDefinition {
            name: "netcdfcf".to_string(),
            description: "NetCdfCfProviderDefinition".to_string(),
            priority: Some(33),
            data: test_data!("netcdf4d/").into(),
            overviews: test_data!("netcdf4d/overviews/").into(),
            cache_ttl: Some(CacheTtlSeconds::new(0)),
        };

        let provider_id = db.add_layer_provider(provider.into()).await.unwrap();

        let providers = db
            .list_layer_providers(LayerProviderListingOptions {
                offset: 0,
                limit: 10,
            })
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);

        assert_eq!(
            providers[0],
            LayerProviderListing {
                id: provider_id,
                name: "netcdfcf".to_owned(),
                priority: 33,
            }
        );

        let provider = db.load_layer_provider(provider_id).await.unwrap();

        let datasets = provider
            .load_layer_collection(
                &provider.get_root_layer_collection_id().await.unwrap(),
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 10,
                },
            )
            .await
            .unwrap();

        assert_eq!(datasets.items.len(), 5);
    }

    #[ge_context::test]
    async fn it_lists_only_permitted_datasets(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        };

        let _id = db1.add_dataset(ds, meta.into(), None).await.unwrap();

        let list1 = db1
            .list_datasets(DatasetListOptions {
                filter: None,
                order: crate::datasets::listing::OrderBy::NameAsc,
                offset: 0,
                limit: 1,
                tags: None,
            })
            .await
            .unwrap();

        assert_eq!(list1.len(), 1);

        let list2 = db2
            .list_datasets(DatasetListOptions {
                filter: None,
                order: crate::datasets::listing::OrderBy::NameAsc,
                offset: 0,
                limit: 1,
                tags: None,
            })
            .await
            .unwrap();

        assert_eq!(list2.len(), 0);
    }

    #[ge_context::test]
    async fn it_shows_only_permitted_provenance(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        };

        let id = db1.add_dataset(ds, meta.into(), None).await.unwrap().id;

        assert!(db1.load_provenance(&id).await.is_ok());

        assert!(db2.load_provenance(&id).await.is_err());
    }

    #[ge_context::test]
    async fn it_updates_permissions(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        };

        let id = db1.add_dataset(ds, meta.into(), None).await.unwrap().id;

        assert!(db1.load_dataset(&id).await.is_ok());

        assert!(db2.load_dataset(&id).await.is_err());

        db1.add_permission(session2.user.id.into(), id, Permission::Read)
            .await
            .unwrap();

        assert!(db2.load_dataset(&id).await.is_ok());
    }

    #[ge_context::test]
    async fn it_uses_roles_for_permissions(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        };

        let id = db1.add_dataset(ds, meta.into(), None).await.unwrap().id;

        assert!(db1.load_dataset(&id).await.is_ok());

        assert!(db2.load_dataset(&id).await.is_err());

        db1.add_permission(session2.user.id.into(), id, Permission::Read)
            .await
            .unwrap();

        assert!(db2.load_dataset(&id).await.is_ok());
    }

    #[ge_context::test]
    async fn it_secures_meta_data(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        };

        let id = db1.add_dataset(ds, meta.into(), None).await.unwrap().id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        > = db1.meta_data(&id.into()).await;

        assert!(meta.is_ok());

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        > = db2.meta_data(&id.into()).await;

        assert!(meta.is_err());

        db1.add_permission(session2.user.id.into(), id, Permission::Read)
            .await
            .unwrap();

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        > = db2.meta_data(&id.into()).await;

        assert!(meta.is_ok());
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_loads_all_meta_data_types(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let db = app_ctx.session_context(session.clone()).db();

        let vector_descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let raster_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            time: TimeDescriptor::new_irregular(None),
            spatial_grid: geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.),
                GridBoundingBox2D::new([0, 0], [1, 1]).unwrap(),
            ),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let vector_ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let raster_ds = AddDataset {
            name: None,
            display_name: "GdalDataset".to_string(),
            description: "My Gdal dataset".to_string(),
            source_operator: "GdalSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let gdal_params = GdalDatasetParameters {
            file_path: Default::default(),
            rasterband_channel: 0,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: Default::default(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
            },
            width: 0,
            height: 0,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: None,
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: false,
            retry: None,
        };

        let meta = StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: vector_descriptor.clone(),
            phantom: Default::default(),
        };

        let id = db
            .add_dataset(vector_ds, meta.into(), None)
            .await
            .unwrap()
            .id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        > = db.meta_data(&id.into()).await;

        assert!(meta.is_ok());

        let meta = GdalMetaDataRegular {
            result_descriptor: raster_descriptor.clone(),
            params: gdal_params.clone(),
            time_placeholders: Default::default(),
            data_time: Default::default(),
            step: TimeStep {
                granularity: TimeGranularity::Millis,
                step: 0,
            },
            cache_ttl: None,
        };

        let id = db
            .add_dataset(raster_ds.clone(), meta.into(), None)
            .await
            .unwrap()
            .id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        > = db.meta_data(&id.into()).await;

        assert!(meta.is_ok());

        let meta = GdalMetaDataStatic {
            time: None,
            params: gdal_params.clone(),
            result_descriptor: raster_descriptor.clone(),
            cache_ttl: None,
        };

        let id = db
            .add_dataset(raster_ds.clone(), meta.into(), None)
            .await
            .unwrap()
            .id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        > = db.meta_data(&id.into()).await;

        assert!(meta.is_ok());

        let meta = GdalMetaDataList {
            result_descriptor: raster_descriptor.clone(),
            params: vec![],
        };

        let id = db
            .add_dataset(raster_ds.clone(), meta.into(), None)
            .await
            .unwrap()
            .id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        > = db.meta_data(&id.into()).await;

        assert!(meta.is_ok());

        let meta = GdalMetadataNetCdfCf {
            result_descriptor: raster_descriptor.clone(),
            params: gdal_params.clone(),
            start: TimeInstance::MIN,
            end: TimeInstance::MAX,
            step: TimeStep {
                granularity: TimeGranularity::Millis,
                step: 0,
            },
            band_offset: 0,
            cache_ttl: None,
        };

        let id = db
            .add_dataset(raster_ds.clone(), meta.into(), None)
            .await
            .unwrap()
            .id;

        let meta: geoengine_operators::util::Result<
            Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        > = db.meta_data(&id.into()).await;

        assert!(meta.is_ok());
    }

    #[ge_context::test]
    async fn it_secures_uploads(app_ctx: PostgresContext<NoTls>) {
        let session1 = app_ctx.create_anonymous_session().await.unwrap();
        let session2 = app_ctx.create_anonymous_session().await.unwrap();

        let db1 = app_ctx.session_context(session1.clone()).db();
        let db2 = app_ctx.session_context(session2.clone()).db();

        let upload_id = UploadId::new();

        let upload = Upload {
            id: upload_id,
            files: vec![FileUpload {
                id: FileId::new(),
                name: "test.bin".to_owned(),
                byte_size: 1024,
            }],
        };

        db1.create_upload(upload).await.unwrap();

        assert!(db1.load_upload(upload_id).await.is_ok());

        assert!(db2.load_upload(upload_id).await.is_err());
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_collects_layers(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let layer_db = app_ctx.session_context(session).db();

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams {
                        points: vec![(1., 2.).into(); 3],
                        spatial_bounds: SpatialBoundsDerive::None,
                    },
                }
                .typed(),
            ),
        };

        let root_collection_id = layer_db.get_root_layer_collection_id().await.unwrap();

        let layer1 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer1".to_string(),
                    description: "Layer 1".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: [("meta".to_string(), "datum".to_string())].into(),
                    properties: vec![("proper".to_string(), "tee".to_string()).into()],
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        assert_eq!(
            layer_db.load_layer(&layer1).await.unwrap(),
            crate::layers::layer::Layer {
                id: ProviderLayerId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    layer_id: layer1.clone(),
                },
                name: "Layer1".to_string(),
                description: "Layer 1".to_string(),
                symbology: None,
                processing_graph: processing_graph.clone(),
                metadata: [("meta".to_string(), "datum".to_string())].into(),
                properties: vec![("proper".to_string(), "tee".to_string()).into()],
            }
        );

        let collection1_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection1".to_string(),
                    description: "Collection 1".to_string(),
                    properties: Default::default(),
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let layer2 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let collection2_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection2".to_string(),
                    description: "Collection 2".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        layer_db
            .add_collection_to_parent(&collection2_id, &collection1_id)
            .await
            .unwrap();

        let root_collection = layer_db
            .load_layer_collection(
                &root_collection_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id,
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: LayerCollectionId(UNSORTED_COLLECTION_ID.to_string()),
                        },
                        name: "Unsorted".to_string(),
                        description: "Unsorted Layers".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer1,
                        },
                        name: "Layer1".to_string(),
                        description: "Layer 1".to_string(),
                        properties: vec![("proper".to_string(), "tee".to_string()).into()],
                    })
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1 = layer_db
            .load_layer_collection(
                &collection1_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id,
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id,
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2,
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    })
                ],
                entry_label: None,
                properties: vec![],
            }
        );
    }

    /// The order follows the collation of the database.
    #[ge_context::test]
    async fn it_lists_collections_in_en_us_order(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;
        let layer_db = app_ctx.session_context(session).db();
        let root_collection_id = layer_db.get_root_layer_collection_id().await.unwrap();

        for name in ["Natural", "NDVI"] {
            layer_db
                .add_layer_collection(
                    AddLayerCollection {
                        name: name.to_string(),
                        description: String::new(),
                        properties: Default::default(),
                    },
                    &root_collection_id,
                )
                .await
                .unwrap();
        }

        let names = layer_db
            .load_layer_collection(
                &root_collection_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|item| match item {
                CollectionItem::Collection(c) => c.name,
                CollectionItem::Layer(l) => l.name,
            })
            .collect::<Vec<_>>();
        assert_eq!(names, ["Natural", "NDVI", "Unsorted"]);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_searches_layers(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let layer_db = app_ctx.session_context(session).db();

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                }
                .typed(),
            ),
        };

        let root_collection_id = layer_db.get_root_layer_collection_id().await.unwrap();

        let layer1 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer1".to_string(),
                    description: "Layer 1".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: [("meta".to_string(), "datum".to_string())].into(),
                    properties: vec![("proper".to_string(), "tee".to_string()).into()],
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let collection1_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection1".to_string(),
                    description: "Collection 1".to_string(),
                    properties: Default::default(),
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let layer2 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let collection2_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection2".to_string(),
                    description: "Collection 2".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let root_collection_all = layer_db
            .search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_all,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id.clone(),
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: LayerCollectionId(
                                "ffb2dd9e-f5ad-427c-b7f1-c9a0c7a0ae3f".to_string()
                            ),
                        },
                        name: "Unsorted".to_string(),
                        description: "Unsorted Layers".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer1.clone(),
                        },
                        name: "Layer1".to_string(),
                        description: "Layer 1".to_string(),
                        properties: vec![("proper".to_string(), "tee".to_string()).into()],
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2.clone(),
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let root_collection_filtered = layer_db
            .search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "lection".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_filtered,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id.clone(),
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_all = layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_all,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2.clone(),
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_fulltext = layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_fulltext,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![CollectionItem::Layer(LayerListing {
                    r#type: Default::default(),
                    id: ProviderLayerId {
                        provider_id: INTERNAL_PROVIDER_ID,
                        layer_id: layer2.clone(),
                    },
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    properties: vec![],
                }),],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_prefix = layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_prefix,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_prefix2 = layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "Lay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_prefix2,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![CollectionItem::Layer(LayerListing {
                    r#type: Default::default(),
                    id: ProviderLayerId {
                        provider_id: INTERNAL_PROVIDER_ID,
                        layer_id: layer2.clone(),
                    },
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    properties: vec![],
                }),],
                entry_label: None,
                properties: vec![],
            }
        );
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_searches_layers_with_permissions(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let admin_layer_db = app_ctx.session_context(admin_session).db();

        let user_session = app_ctx.create_anonymous_session().await.unwrap();
        let user_layer_db = app_ctx.session_context(user_session.clone()).db();

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams {
                        points: vec![Coordinate2D::new(1., 2.); 3],
                        spatial_bounds: geoengine_operators::mock::SpatialBoundsDerive::Derive,
                    },
                }
                .typed(),
            ),
        };

        let root_collection_id = admin_layer_db.get_root_layer_collection_id().await.unwrap();

        let layer1 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer1".to_string(),
                    description: "Layer 1".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: [("meta".to_string(), "datum".to_string())].into(),
                    properties: vec![("proper".to_string(), "tee".to_string()).into()],
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let collection1_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection1".to_string(),
                    description: "Collection 1".to_string(),
                    properties: Default::default(),
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let layer2 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let collection2_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection2".to_string(),
                    description: "Collection 2".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let collection3_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection3".to_string(),
                    description: "Collection 3".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let layer3 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer3".to_string(),
                    description: "Layer 3".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection2_id,
            )
            .await
            .unwrap();

        // Grant user permissions for collection1, collection2, layer1 and layer2
        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                collection1_id.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                collection2_id.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                layer1.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                layer2.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        // Ensure admin sees everything we added
        let admin_root_collection_all = admin_layer_db
            .search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            admin_root_collection_all,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id.clone(),
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection3_id.clone(),
                        },
                        name: "Collection3".to_string(),
                        description: "Collection 3".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: LayerCollectionId(
                                "ffb2dd9e-f5ad-427c-b7f1-c9a0c7a0ae3f".to_string()
                            ),
                        },
                        name: "Unsorted".to_string(),
                        description: "Unsorted Layers".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer1.clone(),
                        },
                        name: "Layer1".to_string(),
                        description: "Layer 1".to_string(),
                        properties: vec![("proper".to_string(), "tee".to_string()).into()],
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2.clone(),
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer3.clone(),
                        },
                        name: "Layer3".to_string(),
                        description: "Layer 3".to_string(),
                        properties: vec![],
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let root_collection_all = user_layer_db
            .search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_all,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id.clone(),
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: LayerCollectionId(
                                "ffb2dd9e-f5ad-427c-b7f1-c9a0c7a0ae3f".to_string()
                            ),
                        },
                        name: "Unsorted".to_string(),
                        description: "Unsorted Layers".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer1.clone(),
                        },
                        name: "Layer1".to_string(),
                        description: "Layer 1".to_string(),
                        properties: vec![("proper".to_string(), "tee".to_string()).into()],
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2.clone(),
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let root_collection_filtered = user_layer_db
            .search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "lection".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_filtered,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: root_collection_id.clone(),
                },
                name: "Layers".to_string(),
                description: "All available Geo Engine layers".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection1_id.clone(),
                        },
                        name: "Collection1".to_string(),
                        description: "Collection 1".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_all = user_layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_all,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: collection2_id.clone(),
                        },
                        name: "Collection2".to_string(),
                        description: "Collection 2".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: layer2.clone(),
                        },
                        name: "Layer2".to_string(),
                        description: "Layer 2".to_string(),
                        properties: vec![],
                    }),
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_fulltext = user_layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_fulltext,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![CollectionItem::Layer(LayerListing {
                    r#type: Default::default(),
                    id: ProviderLayerId {
                        provider_id: INTERNAL_PROVIDER_ID,
                        layer_id: layer2.clone(),
                    },
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    properties: vec![],
                }),],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_prefix = user_layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_prefix,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![],
                entry_label: None,
                properties: vec![],
            }
        );

        let collection1_filtered_prefix2 = user_layer_db
            .search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "Lay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_filtered_prefix2,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: collection1_id.clone(),
                },
                name: "Collection1".to_string(),
                description: "Collection 1".to_string(),
                items: vec![CollectionItem::Layer(LayerListing {
                    r#type: Default::default(),
                    id: ProviderLayerId {
                        provider_id: INTERNAL_PROVIDER_ID,
                        layer_id: layer2.clone(),
                    },
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    properties: vec![],
                }),],
                entry_label: None,
                properties: vec![],
            }
        );
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_autocompletes_layers(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let layer_db = app_ctx.session_context(session).db();

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                }
                .typed(),
            ),
        };

        let root_collection_id = layer_db.get_root_layer_collection_id().await.unwrap();

        let _layer1 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer1".to_string(),
                    description: "Layer 1".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: [("meta".to_string(), "datum".to_string())].into(),
                    properties: vec![("proper".to_string(), "tee".to_string()).into()],
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let collection1_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection1".to_string(),
                    description: "Collection 1".to_string(),
                    properties: Default::default(),
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let _layer2 = layer_db
            .add_layer(
                AddLayer {
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let _collection2_id = layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection2".to_string(),
                    description: "Collection 2".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let root_collection_all = layer_db
            .autocomplete_search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_all,
            vec![
                "Collection1".to_string(),
                "Collection2".to_string(),
                "Layer1".to_string(),
                "Layer2".to_string(),
                "Unsorted".to_string(),
            ]
        );

        let root_collection_filtered = layer_db
            .autocomplete_search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "lection".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_filtered,
            vec!["Collection1".to_string(), "Collection2".to_string(),]
        );

        let collection1_all = layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_all,
            vec!["Collection2".to_string(), "Layer2".to_string(),]
        );

        let collection1_filtered_fulltext = layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_fulltext, vec!["Layer2".to_string(),]);

        let collection1_filtered_prefix = layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_prefix, Vec::<String>::new());

        let collection1_filtered_prefix2 = layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "Lay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_prefix2, vec!["Layer2".to_string(),]);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_autocompletes_layers_with_permissions(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let admin_layer_db = app_ctx.session_context(admin_session).db();

        let user_session = app_ctx.create_anonymous_session().await.unwrap();
        let user_layer_db = app_ctx.session_context(user_session.clone()).db();

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                MockPointSource {
                    params: MockPointSourceParams {
                        points: vec![Coordinate2D::new(1., 2.); 3],
                        spatial_bounds: geoengine_operators::mock::SpatialBoundsDerive::Derive,
                    },
                }
                .typed(),
            ),
        };

        let root_collection_id = admin_layer_db.get_root_layer_collection_id().await.unwrap();

        let layer1 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer1".to_string(),
                    description: "Layer 1".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: [("meta".to_string(), "datum".to_string())].into(),
                    properties: vec![("proper".to_string(), "tee".to_string()).into()],
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let collection1_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection1".to_string(),
                    description: "Collection 1".to_string(),
                    properties: Default::default(),
                },
                &root_collection_id,
            )
            .await
            .unwrap();

        let layer2 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer2".to_string(),
                    description: "Layer 2".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let collection2_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection2".to_string(),
                    description: "Collection 2".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let _collection3_id = admin_layer_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "Collection3".to_string(),
                    description: "Collection 3".to_string(),
                    properties: Default::default(),
                },
                &collection1_id,
            )
            .await
            .unwrap();

        let _layer3 = admin_layer_db
            .add_layer(
                AddLayer {
                    name: "Layer3".to_string(),
                    description: "Layer 3".to_string(),
                    symbology: None,
                    processing_graph: processing_graph.clone(),
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &collection2_id,
            )
            .await
            .unwrap();

        // Grant user permissions for collection1, collection2, layer1 and layer2
        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                collection1_id.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                collection2_id.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                layer1.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        admin_layer_db
            .add_permission(
                user_session.user.id.into(),
                layer2.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        // Ensure admin sees everything we added
        let admin_root_collection_all = admin_layer_db
            .autocomplete_search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            admin_root_collection_all,
            vec![
                "Collection1".to_string(),
                "Collection2".to_string(),
                "Collection3".to_string(),
                "Layer1".to_string(),
                "Layer2".to_string(),
                "Layer3".to_string(),
                "Unsorted".to_string(),
            ]
        );

        let root_collection_all = user_layer_db
            .autocomplete_search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_all,
            vec![
                "Collection1".to_string(),
                "Collection2".to_string(),
                "Layer1".to_string(),
                "Layer2".to_string(),
                "Unsorted".to_string(),
            ]
        );

        let root_collection_filtered = user_layer_db
            .autocomplete_search(
                &root_collection_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "lection".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_filtered,
            vec!["Collection1".to_string(), "Collection2".to_string(),]
        );

        let collection1_all = user_layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: String::new(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            collection1_all,
            vec!["Collection2".to_string(), "Layer2".to_string(),]
        );

        let collection1_filtered_fulltext = user_layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Fulltext,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_fulltext, vec!["Layer2".to_string(),]);

        let collection1_filtered_prefix = user_layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "ay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_prefix, Vec::<String>::new());

        let collection1_filtered_prefix2 = user_layer_db
            .autocomplete_search(
                &collection1_id,
                SearchParameters {
                    search_type: SearchType::Prefix,
                    search_string: "Lay".to_string(),
                    limit: 10,
                    offset: 0,
                },
            )
            .await
            .unwrap();

        assert_eq!(collection1_filtered_prefix2, vec!["Layer2".to_string(),]);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_reports_search_capabilities(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let layer_db = app_ctx.session_context(session).db();

        let capabilities = layer_db.capabilities().search;

        let root_collection_id = layer_db.get_root_layer_collection_id().await.unwrap();

        if capabilities.search_types.fulltext {
            assert!(
                layer_db
                    .search(
                        &root_collection_id,
                        SearchParameters {
                            search_type: SearchType::Fulltext,
                            search_string: String::new(),
                            limit: 10,
                            offset: 0,
                        },
                    )
                    .await
                    .is_ok()
            );

            if capabilities.autocomplete {
                assert!(
                    layer_db
                        .autocomplete_search(
                            &root_collection_id,
                            SearchParameters {
                                search_type: SearchType::Fulltext,
                                search_string: String::new(),
                                limit: 10,
                                offset: 0,
                            },
                        )
                        .await
                        .is_ok()
                );
            } else {
                assert!(
                    layer_db
                        .autocomplete_search(
                            &root_collection_id,
                            SearchParameters {
                                search_type: SearchType::Fulltext,
                                search_string: String::new(),
                                limit: 10,
                                offset: 0,
                            },
                        )
                        .await
                        .is_err()
                );
            }
        }
        if capabilities.search_types.prefix {
            assert!(
                layer_db
                    .search(
                        &root_collection_id,
                        SearchParameters {
                            search_type: SearchType::Prefix,
                            search_string: String::new(),
                            limit: 10,
                            offset: 0,
                        },
                    )
                    .await
                    .is_ok()
            );

            if capabilities.autocomplete {
                assert!(
                    layer_db
                        .autocomplete_search(
                            &root_collection_id,
                            SearchParameters {
                                search_type: SearchType::Prefix,
                                search_string: String::new(),
                                limit: 10,
                                offset: 0,
                            },
                        )
                        .await
                        .is_ok()
                );
            } else {
                assert!(
                    layer_db
                        .autocomplete_search(
                            &root_collection_id,
                            SearchParameters {
                                search_type: SearchType::Prefix,
                                search_string: String::new(),
                                limit: 10,
                                offset: 0,
                            },
                        )
                        .await
                        .is_err()
                );
            }
        }
    }

    #[ge_context::test]
    async fn it_tracks_used_quota_in_postgres(app_ctx: PostgresContext<NoTls>) {
        let _user = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();

        let session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
            })
            .await
            .unwrap();

        let admin_session = admin_login(&app_ctx).await;

        let quota = initialize_quota_tracking(
            QuotaTrackingMode::Check,
            app_ctx.session_context(admin_session).db(),
            0,
            60,
        );

        let tracking =
            quota.create_quota_tracking(&session, ProcessingGraphId::new(), ComputationId::new());

        tracking.mock_work_unit_done();
        tracking.mock_work_unit_done();

        let db = app_ctx.session_context(session).db();

        // wait for quota to be recorded
        let mut success = false;
        for _ in 0..10 {
            let used = db.quota_used().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;

            if used == 2 {
                success = true;
                break;
            }
        }

        assert!(success);
    }

    #[ge_context::test]
    async fn it_tracks_available_quota(app_ctx: PostgresContext<NoTls>) {
        let user = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();

        let session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
            })
            .await
            .unwrap();

        let admin_session = admin_login(&app_ctx).await;

        app_ctx
            .session_context(admin_session.clone())
            .db()
            .update_quota_available_by_user(&user, 1)
            .await
            .unwrap();

        let quota = initialize_quota_tracking(
            QuotaTrackingMode::Check,
            app_ctx.session_context(admin_session).db(),
            0,
            60,
        );

        let tracking =
            quota.create_quota_tracking(&session, ProcessingGraphId::new(), ComputationId::new());

        tracking.mock_work_unit_done();
        tracking.mock_work_unit_done();

        let db = app_ctx.session_context(session).db();

        // wait for quota to be recorded
        let mut success = false;
        for _ in 0..10 {
            let available = db.quota_available().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;

            if available == -1 {
                success = true;
                break;
            }
        }

        assert!(success);
    }

    #[ge_context::test]
    async fn it_updates_quota_in_postgres(app_ctx: PostgresContext<NoTls>) {
        let user = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();

        let session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret1234".to_string(),
            })
            .await
            .unwrap();

        let db = app_ctx.session_context(session.clone()).db();
        let admin_db = app_ctx.session_context(UserSession::admin_session()).db();

        assert_eq!(
            db.quota_available().await.unwrap(),
            crate::config::get_config_element::<crate::config::Quota>()
                .unwrap()
                .initial_credits
        );

        assert_eq!(
            admin_db.quota_available_by_user(&user).await.unwrap(),
            crate::config::get_config_element::<crate::config::Quota>()
                .unwrap()
                .initial_credits
        );

        admin_db
            .update_quota_available_by_user(&user, 123)
            .await
            .unwrap();

        assert_eq!(db.quota_available().await.unwrap(), 123);

        assert_eq!(admin_db.quota_available_by_user(&user).await.unwrap(), 123);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_removes_layer_collections(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let layer_db = app_ctx.session_context(session).db();

        let layer = AddLayer {
            name: "layer".to_string(),
            description: "description".to_string(),
            processing_graph: ProcessingGraph {
                operator: TypedOperator::Vector(
                    MockPointSource {
                        params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.); 3]),
                    }
                    .typed(),
                ),
            },
            symbology: None,
            metadata: Default::default(),
            properties: Default::default(),
        };

        let root_collection = &layer_db.get_root_layer_collection_id().await.unwrap();

        let collection = AddLayerCollection {
            name: "top collection".to_string(),
            description: "description".to_string(),
            properties: Default::default(),
        };

        let top_c_id = layer_db
            .add_layer_collection(collection, root_collection)
            .await
            .unwrap();

        let l_id = layer_db.add_layer(layer, &top_c_id).await.unwrap();

        let collection = AddLayerCollection {
            name: "empty collection".to_string(),
            description: "description".to_string(),
            properties: Default::default(),
        };

        let empty_c_id = layer_db
            .add_layer_collection(collection, &top_c_id)
            .await
            .unwrap();

        let items = layer_db
            .load_layer_collection(
                &top_c_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            items,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: top_c_id.clone(),
                },
                name: "top collection".to_string(),
                description: "description".to_string(),
                items: vec![
                    CollectionItem::Collection(LayerCollectionListing {
                        r#type: Default::default(),
                        id: ProviderLayerCollectionId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            collection_id: empty_c_id.clone(),
                        },
                        name: "empty collection".to_string(),
                        description: "description".to_string(),
                        properties: Default::default(),
                    }),
                    CollectionItem::Layer(LayerListing {
                        r#type: Default::default(),
                        id: ProviderLayerId {
                            provider_id: INTERNAL_PROVIDER_ID,
                            layer_id: l_id.clone(),
                        },
                        name: "layer".to_string(),
                        description: "description".to_string(),
                        properties: vec![],
                    })
                ],
                entry_label: None,
                properties: vec![],
            }
        );

        // remove empty collection
        layer_db.remove_layer_collection(&empty_c_id).await.unwrap();

        let items = layer_db
            .load_layer_collection(
                &top_c_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            items,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: INTERNAL_PROVIDER_ID,
                    collection_id: top_c_id.clone(),
                },
                name: "top collection".to_string(),
                description: "description".to_string(),
                items: vec![CollectionItem::Layer(LayerListing {
                    r#type: Default::default(),
                    id: ProviderLayerId {
                        provider_id: INTERNAL_PROVIDER_ID,
                        layer_id: l_id.clone(),
                    },
                    name: "layer".to_string(),
                    description: "description".to_string(),
                    properties: vec![],
                })],
                entry_label: None,
                properties: vec![],
            }
        );

        // remove top (not root) collection
        layer_db.remove_layer_collection(&top_c_id).await.unwrap();

        layer_db
            .load_layer_collection(
                &top_c_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap_err();

        // should be deleted automatically
        layer_db.load_layer(&l_id).await.unwrap_err();

        // it is not allowed to remove the root collection
        layer_db
            .remove_layer_collection(root_collection)
            .await
            .unwrap_err();
        layer_db
            .load_layer_collection(
                root_collection,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();
    }

    /// The checks use the constants, so an entry that is only added to the schema would not be protected.
    #[ge_context::test]
    async fn it_populates_exactly_the_default_entries(app_ctx: PostgresContext<NoTls>) {
        async fn ids(conn: &tokio_postgres::Client, query: &str) -> HashSet<Uuid> {
            let rows = conn.query(query, &[]).await.unwrap();
            rows.iter().map(|row| row.get(0)).collect()
        }

        let conn = app_ctx.pool.get().await.unwrap();

        assert_eq!(
            ids(&conn, "SELECT id FROM roles").await,
            HashSet::from(Role::default_role_ids().map(|role_id| role_id.0))
        );
        assert_eq!(
            ids(&conn, "SELECT id FROM layer_collections").await,
            HashSet::from(DEFAULT_LAYER_COLLECTION_IDS)
        );

        let user_roles: Vec<(RoleId, RoleId)> = conn
            .query("SELECT user_id, role_id FROM user_roles", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        assert_eq!(user_roles, [(Role::admin_role_id(), Role::admin_role_id())]);

        let permissions: HashSet<(RoleId, Permission, Option<Uuid>)> = conn
            .query(
                "SELECT role_id, permission, layer_collection_id FROM permissions",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();
        let default_permissions = DEFAULT_LAYER_COLLECTION_IDS
            .into_iter()
            .flat_map(|collection_id| {
                DefaultCollectionPermission::all()
                    .map(|default| (default.role_id, default.permission, Some(collection_id)))
            })
            .collect();
        assert_eq!(permissions, default_permissions);
    }

    #[ge_context::test]
    async fn it_keeps_the_registered_user_role_of_oidc_users(app_ctx: PostgresContext<NoTls>) {
        let oidc_session = app_ctx
            .login_external(
                UserClaims {
                    external_id: SubjectIdentifier::new("Foo bar Id".into()),
                    email: "foo@bar.de".into(),
                    real_name: "Foo Bar".into(),
                },
                tokens_from_duration(Duration::minutes(10)),
            )
            .await
            .unwrap();
        let user_id = oidc_session.user.id;

        let admin_session = admin_login(&app_ctx).await;
        let db = app_ctx.session_context(admin_session).db();

        let error = db
            .revoke_role(&Role::registered_user_role_id(), &user_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::users::RoleDbError::CannotRevokeDefaultRole { .. }
            ),
            "unexpected error: {error:?}"
        );

        db.assign_role(&Role::anonymous_role_id(), &user_id)
            .await
            .unwrap();
        db.revoke_role(&Role::anonymous_role_id(), &user_id)
            .await
            .unwrap();
    }

    #[ge_context::test]
    async fn it_keeps_the_default_collections_and_their_permissions(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = admin_login(&app_ctx).await;
        let db = app_ctx.session_context(session).db();

        let root_collection_id = db.get_root_layer_collection_id().await.unwrap();
        let unsorted_collection_id = LayerCollectionId(UNSORTED_COLLECTION_ID.to_string());

        let error = db
            .remove_layer_collection(&unsorted_collection_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::error::Error::LayerDb {
                    source: crate::layers::LayerDbError::CannotRemoveDefaultCollection { .. }
                }
            ),
            "unexpected error: {error:?}"
        );

        let error = db
            .remove_layer_collection_from_parent(&unsorted_collection_id, &root_collection_id)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                crate::error::Error::LayerDb {
                    source: crate::layers::LayerDbError::CannotDetachDefaultCollection { .. }
                }
            ),
            "unexpected error: {error:?}"
        );

        // it can be removed from other collections
        let other_collection_id = db
            .add_layer_collection(
                AddLayerCollection {
                    name: "other".to_string(),
                    description: String::new(),
                    properties: vec![],
                },
                &root_collection_id,
            )
            .await
            .unwrap();
        db.add_collection_to_parent(&unsorted_collection_id, &other_collection_id)
            .await
            .unwrap();
        db.remove_layer_collection_from_parent(&unsorted_collection_id, &other_collection_id)
            .await
            .unwrap();

        for collection_id in [&root_collection_id, &unsorted_collection_id] {
            let error = db
                .remove_permission(
                    Role::anonymous_role_id(),
                    collection_id.clone(),
                    Permission::Read,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    crate::permissions::PermissionDbError::CannotRevokeDefaultPermission { .. }
                ),
                "unexpected error: {error:?}"
            );
        }

        // other permissions on the default collections can be revoked
        let role_id = db.add_role("foo").await.unwrap();
        db.add_permission(role_id, unsorted_collection_id.clone(), Permission::Read)
            .await
            .unwrap();
        db.remove_permission(role_id, unsorted_collection_id, Permission::Read)
            .await
            .unwrap();
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_removes_collections_from_collections(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let db = app_ctx.session_context(session).db();

        let root_collection_id = &db.get_root_layer_collection_id().await.unwrap();

        let mid_collection_id = db
            .add_layer_collection(
                AddLayerCollection {
                    name: "mid collection".to_string(),
                    description: "description".to_string(),
                    properties: Default::default(),
                },
                root_collection_id,
            )
            .await
            .unwrap();

        let bottom_collection_id = db
            .add_layer_collection(
                AddLayerCollection {
                    name: "bottom collection".to_string(),
                    description: "description".to_string(),
                    properties: Default::default(),
                },
                &mid_collection_id,
            )
            .await
            .unwrap();

        let layer_id = db
            .add_layer(
                AddLayer {
                    name: "layer".to_string(),
                    description: "description".to_string(),
                    processing_graph: ProcessingGraph {
                        operator: TypedOperator::Vector(
                            MockPointSource {
                                params: MockPointSourceParams::new(vec![
                                    Coordinate2D::new(1., 2.);
                                    3
                                ]),
                            }
                            .typed(),
                        ),
                    },
                    symbology: None,
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &mid_collection_id,
            )
            .await
            .unwrap();

        // removing the mid collection…
        db.remove_layer_collection_from_parent(&mid_collection_id, root_collection_id)
            .await
            .unwrap();

        // …should remove itself
        db.load_layer_collection(&mid_collection_id, LayerCollectionListOptions::default())
            .await
            .unwrap_err();

        // …should remove the bottom collection
        db.load_layer_collection(&bottom_collection_id, LayerCollectionListOptions::default())
            .await
            .unwrap_err();

        // … and should remove the layer of the bottom collection
        db.load_layer(&layer_id).await.unwrap_err();

        // the root collection is still there
        db.load_layer_collection(root_collection_id, LayerCollectionListOptions::default())
            .await
            .unwrap();
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_removes_layers_from_collections(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        let db = app_ctx.session_context(session).db();

        let root_collection = &db.get_root_layer_collection_id().await.unwrap();

        let another_collection = db
            .add_layer_collection(
                AddLayerCollection {
                    name: "top collection".to_string(),
                    description: "description".to_string(),
                    properties: Default::default(),
                },
                root_collection,
            )
            .await
            .unwrap();

        let layer_in_one_collection = db
            .add_layer(
                AddLayer {
                    name: "layer 1".to_string(),
                    description: "description".to_string(),
                    processing_graph: ProcessingGraph {
                        operator: TypedOperator::Vector(
                            MockPointSource {
                                params: MockPointSourceParams::new(vec![
                                    Coordinate2D::new(1., 2.);
                                    3
                                ]),
                            }
                            .typed(),
                        ),
                    },
                    symbology: None,
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &another_collection,
            )
            .await
            .unwrap();

        let layer_in_two_collections = db
            .add_layer(
                AddLayer {
                    name: "layer 2".to_string(),
                    description: "description".to_string(),
                    processing_graph: ProcessingGraph {
                        operator: TypedOperator::Vector(
                            MockPointSource {
                                params: MockPointSourceParams::new(vec![
                                    Coordinate2D::new(1., 2.);
                                    3
                                ]),
                            }
                            .typed(),
                        ),
                    },
                    symbology: None,
                    metadata: Default::default(),
                    properties: Default::default(),
                },
                &another_collection,
            )
            .await
            .unwrap();

        db.load_layer(&layer_in_two_collections).await.unwrap();

        db.add_layer_to_collection(&layer_in_two_collections, root_collection)
            .await
            .unwrap();

        // remove first layer --> should be deleted entirely

        db.remove_layer_from_collection(&layer_in_one_collection, &another_collection)
            .await
            .unwrap();

        let number_of_layer_in_collection = db
            .load_layer_collection(
                &another_collection,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap()
            .items
            .len();
        assert_eq!(
            number_of_layer_in_collection,
            1 /* only the other collection should be here */
        );

        db.load_layer(&layer_in_one_collection).await.unwrap_err();

        // remove second layer --> should only be gone in collection

        db.remove_layer_from_collection(&layer_in_two_collections, &another_collection)
            .await
            .unwrap();

        let number_of_layer_in_collection = db
            .load_layer_collection(
                &another_collection,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap()
            .items
            .len();
        assert_eq!(
            number_of_layer_in_collection,
            0 /* both layers were deleted */
        );

        db.load_layer(&layer_in_two_collections).await.unwrap();
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_deletes_dataset(app_ctx: PostgresContext<NoTls>) {
        let loading_info = OgrSourceDataset {
            file_name: PathBuf::from("test.csv"),
            layer_name: "test.csv".to_owned(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::Start {
                start_field: "start".to_owned(),
                start_format: OgrSourceTimeFormat::Auto,
                duration: OgrSourceDurationSpec::Zero,
            },
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: Some(FormatSpecifics::Csv {
                    header: CsvHeader::Auto,
                }),
                x: "x".to_owned(),
                y: None,
                int: vec![],
                float: vec![],
                text: vec![],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        };

        let meta_data = MetaDataDefinition::OgrMetaData(StaticMetaData::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > {
            loading_info: loading_info.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns: [(
                    "foo".to_owned(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Float,
                        measurement: Measurement::Unitless,
                    },
                )]
                .into_iter()
                .collect(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        });

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let dataset_name = DatasetName::new(Some(session.user.id.to_string()), "my_dataset");

        let db = app_ctx.session_context(session.clone()).db();
        let dataset_id = db
            .add_dataset(
                AddDataset {
                    name: Some(dataset_name),
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    source_operator: "OgrSource".to_owned(),
                    symbology: None,
                    provenance: Some(vec![Provenance {
                        citation: "citation".to_owned(),
                        license: "license".to_owned(),
                        uri: "uri".to_owned(),
                    }]),
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data,
                None,
            )
            .await
            .unwrap()
            .id;

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        db.delete_dataset(dataset_id).await.unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_err());
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_deletes_admin_dataset(app_ctx: PostgresContext<NoTls>) {
        let dataset_name = DatasetName::new(None, "my_dataset");

        let loading_info = OgrSourceDataset {
            file_name: PathBuf::from("test.csv"),
            layer_name: "test.csv".to_owned(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::Start {
                start_field: "start".to_owned(),
                start_format: OgrSourceTimeFormat::Auto,
                duration: OgrSourceDurationSpec::Zero,
            },
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: Some(FormatSpecifics::Csv {
                    header: CsvHeader::Auto,
                }),
                x: "x".to_owned(),
                y: None,
                int: vec![],
                float: vec![],
                text: vec![],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        };

        let meta_data = MetaDataDefinition::OgrMetaData(StaticMetaData::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > {
            loading_info: loading_info.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns: [(
                    "foo".to_owned(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Float,
                        measurement: Measurement::Unitless,
                    },
                )]
                .into_iter()
                .collect(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        });

        let session = admin_login(&app_ctx).await;

        let db = app_ctx.session_context(session).db();
        let dataset_id = db
            .add_dataset(
                AddDataset {
                    name: Some(dataset_name),
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    source_operator: "OgrSource".to_owned(),
                    symbology: None,
                    provenance: Some(vec![Provenance {
                        citation: "citation".to_owned(),
                        license: "license".to_owned(),
                        uri: "uri".to_owned(),
                    }]),
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data,
                None,
            )
            .await
            .unwrap()
            .id;

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        db.delete_dataset(dataset_id).await.unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_err());
    }

    #[ge_context::test]
    async fn it_answers_adding_an_unknown_layer_to_a_collection_with_not_found(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = admin_login(&app_ctx).await;
        let db = app_ctx.session_context(session).db();

        let root_collection_id = db.get_root_layer_collection_id().await.unwrap();
        let unknown_layer = LayerId(uuid::Uuid::new_v4().to_string());

        let error = db
            .add_layer_to_collection(&unknown_layer, &root_collection_id)
            .await
            .unwrap_err();

        assert!(
            matches!(&error, crate::error::Error::UnknownLayerId { id } if *id == unknown_layer),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[ge_context::test]
    async fn it_answers_adding_an_unknown_collection_to_a_parent_with_not_found(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = admin_login(&app_ctx).await;
        let db = app_ctx.session_context(session).db();

        let root_collection_id = db.get_root_layer_collection_id().await.unwrap();
        let unknown_collection = LayerCollectionId(uuid::Uuid::new_v4().to_string());

        let error = db
            .add_collection_to_parent(&unknown_collection, &root_collection_id)
            .await
            .unwrap_err();

        assert!(
            matches!(&error, crate::error::Error::UnknownLayerCollectionId { id } if *id == unknown_collection),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[ge_context::test]
    async fn test_missing_layer_dataset_in_collection_listing(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;
        let db = app_ctx.session_context(session).db();

        let root_collection_id = &db.get_root_layer_collection_id().await.unwrap();

        let top_collection_id = db
            .add_layer_collection(
                AddLayerCollection {
                    name: "top collection".to_string(),
                    description: "description".to_string(),
                    properties: Default::default(),
                },
                root_collection_id,
            )
            .await
            .unwrap();

        let faux_layer = LayerId("faux".to_string());

        // this should fail
        db.add_layer_to_collection(&faux_layer, &top_collection_id)
            .await
            .unwrap_err();

        let root_collection_layers = db
            .load_layer_collection(
                &top_collection_id,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 20,
                },
            )
            .await
            .unwrap();

        assert_eq!(
            root_collection_layers,
            LayerCollection {
                id: ProviderLayerCollectionId {
                    provider_id: DataProviderId(
                        "ce5e84db-cbf9-48a2-9a32-d4b7cc56ea74".try_into().unwrap()
                    ),
                    collection_id: top_collection_id.clone(),
                },
                name: "top collection".to_string(),
                description: "description".to_string(),
                items: vec![],
                entry_label: None,
                properties: vec![],
            }
        );
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_restricts_layer_permissions(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let session1 = app_ctx.create_anonymous_session().await.unwrap();

        let admin_db = app_ctx.session_context(admin_session.clone()).db();
        let db1 = app_ctx.session_context(session1.clone()).db();

        let root = admin_db.get_root_layer_collection_id().await.unwrap();

        // add new collection as admin
        let new_collection_id = admin_db
            .add_layer_collection(
                AddLayerCollection {
                    name: "admin collection".to_string(),
                    description: String::new(),
                    properties: Default::default(),
                },
                &root,
            )
            .await
            .unwrap();

        // load as regular user, not visible
        let collection = db1
            .load_layer_collection(
                &root,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 10,
                },
            )
            .await
            .unwrap();
        assert!(!collection.items.iter().any(|c| match c {
            CollectionItem::Collection(c) => c.id.collection_id == new_collection_id,
            CollectionItem::Layer(_) => false,
        }));

        // give user read permission
        admin_db
            .add_permission(
                session1.user.id.into(),
                new_collection_id.clone(),
                Permission::Read,
            )
            .await
            .unwrap();

        // now visible
        let collection = db1
            .load_layer_collection(
                &root,
                LayerCollectionListOptions {
                    offset: 0,
                    limit: 10,
                },
            )
            .await
            .unwrap();

        assert!(collection.items.iter().any(|c| match c {
            CollectionItem::Collection(c) => c.id.collection_id == new_collection_id,
            CollectionItem::Layer(_) => false,
        }));
    }

    #[ge_context::test]
    async fn it_answers_assigning_an_unknown_role_or_user_with_not_found(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let admin_session = admin_login(&app_ctx).await;
        let admin_db = app_ctx.session_context(admin_session.clone()).db();

        let role_id = admin_db.add_role("foo").await.unwrap();
        let unknown_role_id = RoleId::new();
        let unknown_user_id = UserId::new();

        let error = admin_db
            .assign_role(&unknown_role_id, &admin_session.user.id)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, RoleDbError::RoleIdDoesNotExist { role_id } if *role_id == unknown_role_id),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::NotFound);

        let error = admin_db
            .assign_role(&role_id, &unknown_user_id)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, RoleDbError::UserIdDoesNotExist { user_id } if *user_id == unknown_user_id),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[ge_context::test]
    async fn it_answers_a_permission_for_an_unknown_role_with_not_found(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let db = app_ctx.session_context(session).db();

        let project_id = db
            .create_project(CreateProject {
                name: "project".to_string(),
                description: "description".to_string(),
                bounds: STRectangle::new(
                    SpatialReferenceOption::Unreferenced,
                    0.,
                    0.,
                    1.,
                    1.,
                    0,
                    1,
                )
                .unwrap(),
                time_step: None,
            })
            .await
            .unwrap();
        let unknown_role_id = RoleId::new();

        let error = db
            .add_permission(unknown_role_id, project_id, Permission::Read)
            .await
            .unwrap_err();

        assert!(
            matches!(&error, PermissionDbError::RoleIdDoesNotExist { role_id } if *role_id == unknown_role_id),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_handles_user_roles(app_ctx: PostgresContext<NoTls>) {
        let admin_session = admin_login(&app_ctx).await;
        let user_id = app_ctx
            .register_user(UserRegistration {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
                real_name: "Foo Bar".to_string(),
            })
            .await
            .unwrap();

        let admin_db = app_ctx.session_context(admin_session.clone()).db();

        // create a new role
        let role_id = admin_db.add_role("foo").await.unwrap();

        let user_session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
            })
            .await
            .unwrap();

        // user does not have the role yet

        assert!(!user_session.roles.contains(&role_id));

        //user can query their role descriptions (user role and registered user)
        assert_eq!(user_session.roles.len(), 2);

        let expected_user_role_description = RoleDescription {
            role: Role {
                id: RoleId::from(user_id),
                name: "foo@example.com".to_string(),
            },
            individual: true,
        };
        let expected_registered_role_description = RoleDescription {
            role: Role {
                id: Role::registered_user_role_id(),
                name: "user".to_string(),
            },
            individual: false,
        };

        let user_role_descriptions = app_ctx
            .session_context(user_session.clone())
            .db()
            .get_role_descriptions(&user_id)
            .await
            .unwrap();
        assert_eq!(
            vec![
                expected_user_role_description.clone(),
                expected_registered_role_description.clone(),
            ],
            user_role_descriptions
        );

        // we assign the role to the user
        admin_db.assign_role(&role_id, &user_id).await.unwrap();

        let user_session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
            })
            .await
            .unwrap();

        // should be present now
        assert!(user_session.roles.contains(&role_id));

        //user can query their role descriptions (now an additional foo role)
        let expected_foo_role_description = RoleDescription {
            role: Role {
                id: role_id,
                name: "foo".to_string(),
            },
            individual: false,
        };

        let user_role_descriptions = app_ctx
            .session_context(user_session.clone())
            .db()
            .get_role_descriptions(&user_id)
            .await
            .unwrap();
        assert_eq!(
            vec![
                expected_foo_role_description,
                expected_user_role_description.clone(),
                expected_registered_role_description.clone(),
            ],
            user_role_descriptions
        );

        // we revoke it
        admin_db.revoke_role(&role_id, &user_id).await.unwrap();

        let user_session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
            })
            .await
            .unwrap();

        // the role is gone now
        assert!(!user_session.roles.contains(&role_id));

        //user can query their role descriptions (user role and registered user)
        let user_role_descriptions = app_ctx
            .session_context(user_session.clone())
            .db()
            .get_role_descriptions(&user_id)
            .await
            .unwrap();
        assert_eq!(
            vec![
                expected_user_role_description.clone(),
                expected_registered_role_description.clone(),
            ],
            user_role_descriptions
        );

        // assign it again and then delete the whole role, should not be present at user

        admin_db.assign_role(&role_id, &user_id).await.unwrap();

        admin_db.remove_role(&role_id).await.unwrap();

        let user_session = app_ctx
            .login(UserCredentials {
                email: "foo@example.com".to_string(),
                password: "secret123".to_string(),
            })
            .await
            .unwrap();

        assert!(!user_session.roles.contains(&role_id));

        //user can query their role descriptions (user role and registered user)
        let user_role_descriptions = app_ctx
            .session_context(user_session.clone())
            .db()
            .get_role_descriptions(&user_id)
            .await
            .unwrap();
        assert_eq!(
            vec![
                expected_user_role_description,
                expected_registered_role_description.clone(),
            ],
            user_role_descriptions
        );
    }

    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_updates_project_layer_symbology(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let (_, processing_graph_id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let db = app_ctx.session_context(session.clone()).db();

        let create_project: CreateProject = serde_json::from_value(json!({
            "name": "Default",
            "description": "Default project",
            "bounds": {
                "boundingBox": {
                    "lowerLeftCoordinate": {
                        "x": -180,
                        "y": -90
                    },
                    "upperRightCoordinate": {
                        "x": 180,
                        "y": 90
                    }
                },
                "spatialReference": "EPSG:4326",
                "timeInterval": {
                    "start": 1_396_353_600_000i64,
                    "end": 1_396_353_600_000i64
                }
            },
            "timeStep": {
                "step": 1,
                "granularity": "months"
            }
        }))
        .unwrap();

        let project_id = db.create_project(create_project).await.unwrap();

        let update: UpdateProject = serde_json::from_value::<ApiUpdateProject>(json!({
            "id": project_id.to_string(),
            "layers": [{
                "name": "NDVI",
                "processingGraph": processing_graph_id.to_string(),
                "visibility": {
                    "data": true,
                    "legend": false
                },
                "symbology": {
                    "type": "raster",
                    "opacity": 1,
                    "rasterColorizer": {
                        "type": "singleBand",
                        "band": 0,
                        "bandColorizer": {
                            "type": "linearGradient",
                            "breakpoints": [{
                                "value": 1,
                                "color": [0, 0, 0, 255]
                            }, {
                                "value": 255,
                                "color": [255, 255, 255, 255]
                            }],
                            "noDataColor": [0, 0, 0, 0],
                            "overColor": [255, 255, 255, 127],
                            "underColor": [255, 255, 255, 127]
                        }
                    }
                }
            }]
        }))
        .unwrap()
        .into();

        db.update_project(update).await.unwrap();

        let update: UpdateProject = serde_json::from_value::<ApiUpdateProject>(json!({
            "id": project_id.to_string(),
            "layers": [{
                "name": "NDVI",
                "processingGraph": processing_graph_id.to_string(),
                "visibility": {
                    "data": true,
                    "legend": false
                },
                "symbology": {
                    "type": "raster",
                    "opacity": 1,
                    "rasterColorizer": {
                        "type": "singleBand",
                        "band": 0,
                        "bandColorizer": {
                        "type": "linearGradient",
                            "breakpoints": [{
                                "value": 1,
                                "color": [0, 0, 4, 255]
                            }, {
                                "value": 17.866_666_666_666_667,
                                "color": [11, 9, 36, 255]
                            }, {
                                "value": 34.733_333_333_333_334,
                                "color": [32, 17, 75, 255]
                            }, {
                                "value": 51.6,
                                "color": [59, 15, 112, 255]
                            }, {
                                "value": 68.466_666_666_666_67,
                                "color": [87, 21, 126, 255]
                            }, {
                                "value": 85.333_333_333_333_33,
                                "color": [114, 31, 129, 255]
                            }, {
                                "value": 102.199_999_999_999_99,
                                "color": [140, 41, 129, 255]
                            }, {
                                "value": 119.066_666_666_666_65,
                                "color": [168, 50, 125, 255]
                            }, {
                                "value": 135.933_333_333_333_34,
                                "color": [196, 60, 117, 255]
                            }, {
                                "value": 152.799_999_999_999_98,
                                "color": [222, 73, 104, 255]
                            }, {
                                "value": 169.666_666_666_666_66,
                                "color": [241, 96, 93, 255]
                            }, {
                                "value": 186.533_333_333_333_33,
                                "color": [250, 127, 94, 255]
                            }, {
                                "value": 203.399_999_999_999_98,
                                "color": [254, 159, 109, 255]
                            }, {
                                "value": 220.266_666_666_666_65,
                                "color": [254, 191, 132, 255]
                            }, {
                                "value": 237.133_333_333_333_3,
                                "color": [253, 222, 160, 255]
                            }, {
                                "value": 254,
                                "color": [252, 253, 191, 255]
                            }],
                            "noDataColor": [0, 0, 0, 0],
                            "overColor": [255, 255, 255, 127],
                            "underColor": [255, 255, 255, 127]
                        }
                    }
                }
            }]
        }))
        .unwrap()
        .into();

        db.update_project(update).await.unwrap();

        let update: UpdateProject = serde_json::from_value::<ApiUpdateProject>(json!({
            "id": project_id.to_string(),
            "layers": [{
                "name": "NDVI",
                "processingGraph": processing_graph_id.to_string(),
                "visibility": {
                    "data": true,
                    "legend": false
                },
                "symbology": {
                    "type": "raster",
                    "opacity": 1,
                    "rasterColorizer": {
                        "type": "singleBand",
                        "band": 0,
                        "bandColorizer": {
                            "type": "linearGradient",
                            "breakpoints": [{
                                "value": 1,
                                "color": [0, 0, 4, 255]
                            }, {
                                "value": 17.866_666_666_666_667,
                                "color": [11, 9, 36, 255]
                            }, {
                                "value": 34.733_333_333_333_334,
                                "color": [32, 17, 75, 255]
                            }, {
                                "value": 51.6,
                                "color": [59, 15, 112, 255]
                            }, {
                                "value": 68.466_666_666_666_67,
                                "color": [87, 21, 126, 255]
                            }, {
                                "value": 85.333_333_333_333_33,
                                "color": [114, 31, 129, 255]
                            }, {
                                "value": 102.199_999_999_999_99,
                                "color": [140, 41, 129, 255]
                            }, {
                                "value": 119.066_666_666_666_65,
                                "color": [168, 50, 125, 255]
                            }, {
                                "value": 135.933_333_333_333_34,
                                "color": [196, 60, 117, 255]
                            }, {
                                "value": 152.799_999_999_999_98,
                                "color": [222, 73, 104, 255]
                            }, {
                                "value": 169.666_666_666_666_66,
                                "color": [241, 96, 93, 255]
                            }, {
                                "value": 186.533_333_333_333_33,
                                "color": [250, 127, 94, 255]
                            }, {
                                "value": 203.399_999_999_999_98,
                                "color": [254, 159, 109, 255]
                            }, {
                                "value": 220.266_666_666_666_65,
                                "color": [254, 191, 132, 255]
                            }, {
                                "value": 237.133_333_333_333_3,
                                "color": [253, 222, 160, 255]
                            }, {
                                "value": 254,
                                "color": [252, 253, 191, 255]
                            }],
                            "noDataColor": [0, 0, 0, 0],
                            "overColor": [255, 255, 255, 127],
                            "underColor": [255, 255, 255, 127]
                        }
                    }
                }
            }]
        }))
        .unwrap()
        .into();

        db.update_project(update).await.unwrap();

        let update: UpdateProject = serde_json::from_value::<ApiUpdateProject>(json!({
            "id": project_id.to_string(),
            "layers": [{
                "name": "NDVI",
                "processingGraph": processing_graph_id.to_string(),
                "visibility": {
                    "data": true,
                    "legend": false
                },
                "symbology": {
                    "type": "raster",
                    "opacity": 1,
                    "rasterColorizer": {
                        "type": "singleBand",
                        "band": 0,
                        "bandColorizer": {
                            "type": "linearGradient",
                            "breakpoints": [{
                                "value": 1,
                                "color": [0, 0, 4, 255]
                            }, {
                                "value": 17.933_333_333_333_334,
                                "color": [11, 9, 36, 255]
                            }, {
                                "value": 34.866_666_666_666_67,
                                "color": [32, 17, 75, 255]
                            }, {
                                "value": 51.800_000_000_000_004,
                                "color": [59, 15, 112, 255]
                            }, {
                                "value": 68.733_333_333_333_33,
                                "color": [87, 21, 126, 255]
                            }, {
                                "value": 85.666_666_666_666_66,
                                "color": [114, 31, 129, 255]
                            }, {
                                "value": 102.6,
                                "color": [140, 41, 129, 255]
                            }, {
                                "value": 119.533_333_333_333_32,
                                "color": [168, 50, 125, 255]
                            }, {
                                "value": 136.466_666_666_666_67,
                                "color": [196, 60, 117, 255]
                            }, {
                                "value": 153.4,
                                "color": [222, 73, 104, 255]
                            }, {
                                "value": 170.333_333_333_333_31,
                                "color": [241, 96, 93, 255]
                            }, {
                                "value": 187.266_666_666_666_65,
                                "color": [250, 127, 94, 255]
                            }, {
                                "value": 204.2,
                                "color": [254, 159, 109, 255]
                            }, {
                                "value": 221.133_333_333_333_33,
                                "color": [254, 191, 132, 255]
                            }, {
                                "value": 238.066_666_666_666_63,
                                "color": [253, 222, 160, 255]
                            }, {
                                "value": 255,
                                "color": [252, 253, 191, 255]
                            }],
                            "noDataColor": [0, 0, 0, 0],
                            "overColor": [255, 255, 255, 127],
                            "underColor": [255, 255, 255, 127]
                        }
                    }
                }
            }]
        }))
        .unwrap()
        .into();

        // run two updates concurrently
        let (r0, r1) = join!(db.update_project(update.clone()), db.update_project(update));

        assert!(r0.is_ok());
        assert!(r1.is_ok());
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_resolves_dataset_names_to_ids(app_ctx: PostgresContext<NoTls>) {
        let admin_session = UserSession::admin_session();
        let db = app_ctx.session_context(admin_session.clone()).db();

        let loading_info = OgrSourceDataset {
            file_name: PathBuf::from("test.csv"),
            layer_name: "test.csv".to_owned(),
            data_type: Some(VectorDataType::MultiPoint),
            time: OgrSourceDatasetTimeType::Start {
                start_field: "start".to_owned(),
                start_format: OgrSourceTimeFormat::Auto,
                duration: OgrSourceDurationSpec::Zero,
            },
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: Some(FormatSpecifics::Csv {
                    header: CsvHeader::Auto,
                }),
                x: "x".to_owned(),
                y: None,
                int: vec![],
                float: vec![],
                text: vec![],
                bool: vec![],
                datetime: vec![],
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        };

        let meta_data = MetaDataDefinition::OgrMetaData(StaticMetaData::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > {
            loading_info: loading_info.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns: [(
                    "foo".to_owned(),
                    VectorColumnInfo {
                        data_type: FeatureDataType::Float,
                        measurement: Measurement::Unitless,
                    },
                )]
                .into_iter()
                .collect(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        });

        let DatasetIdAndName {
            id: dataset_id1,
            name: dataset_name1,
        } = db
            .add_dataset(
                AddDataset {
                    name: Some(DatasetName::new(None, "my_dataset".to_owned())),
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    source_operator: "OgrSource".to_owned(),
                    symbology: None,
                    provenance: Some(vec![Provenance {
                        citation: "citation".to_owned(),
                        license: "license".to_owned(),
                        uri: "uri".to_owned(),
                    }]),
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data.clone(),
                None,
            )
            .await
            .unwrap();

        let DatasetIdAndName {
            id: dataset_id2,
            name: dataset_name2,
        } = db
            .add_dataset(
                AddDataset {
                    name: Some(DatasetName::new(
                        Some(admin_session.user.id.to_string()),
                        "my_dataset".to_owned(),
                    )),
                    display_name: "Ogr Test".to_owned(),
                    description: "desc".to_owned(),
                    source_operator: "OgrSource".to_owned(),
                    symbology: None,
                    provenance: Some(vec![Provenance {
                        citation: "citation".to_owned(),
                        license: "license".to_owned(),
                        uri: "uri".to_owned(),
                    }]),
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data,
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            db.resolve_dataset_name_to_id(&dataset_name1)
                .await
                .unwrap()
                .unwrap(),
            dataset_id1
        );
        assert_eq!(
            db.resolve_dataset_name_to_id(&dataset_name2)
                .await
                .unwrap()
                .unwrap(),
            dataset_id2
        );
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_bulk_updates_quota(app_ctx: PostgresContext<NoTls>) {
        let admin_session = UserSession::admin_session();
        let db = app_ctx.session_context(admin_session.clone()).db();

        let user1 = app_ctx
            .register_user(UserRegistration {
                email: "user1@example.com".into(),
                password: "12345678".into(),
                real_name: "User1".into(),
            })
            .await
            .unwrap();

        let user2 = app_ctx
            .register_user(UserRegistration {
                email: "user2@example.com".into(),
                password: "12345678".into(),
                real_name: "User2".into(),
            })
            .await
            .unwrap();

        // single item in bulk
        db.bulk_increment_quota_used([(user1, 1)]).await.unwrap();

        assert_eq!(db.quota_used_by_user(&user1).await.unwrap(), 1);

        // multiple items in bulk
        db.bulk_increment_quota_used([(user1, 1), (user2, 3)])
            .await
            .unwrap();

        assert_eq!(db.quota_used_by_user(&user1).await.unwrap(), 2);
        assert_eq!(db.quota_used_by_user(&user2).await.unwrap(), 3);
    }

    async fn it_handles_oidc_tokens(app_ctx: PostgresContext<NoTls>) {
        let external_user_claims = UserClaims {
            external_id: SubjectIdentifier::new("Foo bar Id".into()),
            email: "foo@bar.de".into(),
            real_name: "Foo Bar".into(),
        };
        let tokens = OidcTokens {
            access: AccessToken::new("FIRST_ACCESS_TOKEN".into()),
            refresh: Some(RefreshToken::new("FIRST_REFRESH_TOKEN".into())),
            expires_in: Duration::seconds(2),
        };

        let login_result = app_ctx
            .login_external(external_user_claims.clone(), tokens)
            .await;
        assert!(login_result.is_ok());

        let session_id = login_result.unwrap().id;

        let access_token = app_ctx.get_access_token(session_id).await.unwrap();

        assert_eq!(
            "FIRST_ACCESS_TOKEN".to_string(),
            access_token.secret().to_owned()
        );

        //Access token duration oidc_login_refresh is 2 sec, i.e., session times out after 2 sec.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;

        let access_token = app_ctx.get_access_token(session_id).await.unwrap();

        assert_eq!(
            "SECOND_ACCESS_TOKEN".to_string(),
            access_token.secret().to_owned()
        );
    }

    pub fn oidc_only_refresh() -> (Server, impl Fn() -> OidcManager) {
        let mock_refresh_server_config = MockRefreshServerConfig {
            expected_discoveries: 1,
            token_duration: std::time::Duration::from_secs(2),
            creates_first_token: false,
            first_access_token: "FIRST_ACCESS_TOKEN".to_string(),
            first_refresh_token: "FIRST_REFRESH_TOKEN".to_string(),
            second_access_token: "SECOND_ACCESS_TOKEN".to_string(),
            second_refresh_token: "SECOND_REFRESH_TOKEN".to_string(),
            client_side_password: None,
        };

        let (server, oidc_manager) = mock_refresh_server(mock_refresh_server_config);

        (server, move || {
            OidcManager::from_oidc_with_static_tokens(oidc_manager.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_only_refresh")]
    async fn it_handles_oidc_tokens_without_encryption(app_ctx: PostgresContext<NoTls>) {
        it_handles_oidc_tokens(app_ctx).await;
    }

    #[ge_context::test(oidc_db = "oidc_only_refresh")]
    async fn it_refreshes_oidc_tokens_of_concurrent_requests_once(app_ctx: PostgresContext<NoTls>) {
        let external_user_claims = UserClaims {
            external_id: SubjectIdentifier::new("Foo bar Id".into()),
            email: "foo@bar.de".into(),
            real_name: "Foo Bar".into(),
        };
        let tokens = OidcTokens {
            access: AccessToken::new("FIRST_ACCESS_TOKEN".into()),
            refresh: Some(RefreshToken::new("FIRST_REFRESH_TOKEN".into())),
            expires_in: Duration::seconds(1),
        };

        let session_id = app_ctx
            .login_external(external_user_claims, tokens)
            .await
            .unwrap()
            .id;

        tokio::time::sleep(std::time::Duration::from_secs(2)).await;

        // the mock identity provider answers only one refresh
        let (first, second) = tokio::join!(
            app_ctx.get_access_token(session_id),
            app_ctx.get_access_token(session_id)
        );

        assert_eq!(first.unwrap().secret(), "SECOND_ACCESS_TOKEN");
        assert_eq!(second.unwrap().secret(), "SECOND_ACCESS_TOKEN");
    }

    pub fn oidc_only_refresh_with_encryption() -> (Server, impl Fn() -> OidcManager) {
        let mock_refresh_server_config = MockRefreshServerConfig {
            expected_discoveries: 1,
            token_duration: std::time::Duration::from_secs(2),
            creates_first_token: false,
            first_access_token: "FIRST_ACCESS_TOKEN".to_string(),
            first_refresh_token: "FIRST_REFRESH_TOKEN".to_string(),
            second_access_token: "SECOND_ACCESS_TOKEN".to_string(),
            second_refresh_token: "SECOND_REFRESH_TOKEN".to_string(),
            client_side_password: Some("password123".to_string()),
        };

        let (server, oidc_manager) = mock_refresh_server(mock_refresh_server_config);

        (server, move || {
            OidcManager::from_oidc_with_static_tokens(oidc_manager.clone())
        })
    }

    #[ge_context::test(oidc_db = "oidc_only_refresh_with_encryption")]
    async fn it_handles_oidc_tokens_with_encryption(app_ctx: PostgresContext<NoTls>) {
        it_handles_oidc_tokens(app_ctx).await;
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_resolves_ml_model_names_to_ids(app_ctx: PostgresContext<NoTls>) {
        let admin_session = UserSession::admin_session();
        let db = app_ctx.session_context(admin_session.clone()).db();

        let upload_id = UploadId::new();
        let upload = Upload {
            id: upload_id,
            files: vec![],
        };
        db.create_upload(upload).await.unwrap();

        let model = MlModel {
            description: "No real model here".to_owned(),
            display_name: "my unreal model".to_owned(),
            file_name: "myUnrealmodel.onnx".to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(17),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::F64,
                input_no_data_handling:
                    geoengine_operators::machine_learning::MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling:
                    geoengine_operators::machine_learning::MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: geoengine_datatypes::primitives::Measurement::classification(
                    "land cover".to_owned(),
                    [(0, "water".to_owned()), (1, "forest".to_owned())].into(),
                ),
                input_dim_order:
                    geoengine_operators::machine_learning::MlModelInputDimOrder::BandsFirst,
            },
            name: MlModelName::try_new(None::<&str>, "myUnrealModel").unwrap(),
            upload: upload_id,
        };

        let MlModelIdAndName {
            id: model_id,
            name: model_name,
        } = db.add_model(model.clone()).await.unwrap();

        assert_eq!(
            db.load_model(&model_name).await.unwrap().metadata,
            model.metadata
        );

        assert_eq!(
            db.resolve_model_name_to_id(&model_name)
                .await
                .unwrap()
                .unwrap(),
            model_id
        );
    }

    #[ge_context::test]
    async fn it_keeps_the_classified_error_of_an_unknown_data_connector_below_the_meta_data_error(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use geoengine_error::{ClassifiedError, ErrorKind};

        let session = admin_login(&app_ctx).await;
        let exe_ctx = app_ctx
            .session_context(session)
            .execution_context()
            .unwrap();
        let data_id = geoengine_datatypes::dataset::DataId::External(
            geoengine_datatypes::dataset::ExternalDataId {
                provider_id: DataProviderId::from_u128(0x1c3b_8042_300b_485c_95b5_0147_d9dc_068d),
                layer_id: LayerId("unknown".to_string()),
            },
        );

        let error = MetaDataProvider::<
            OgrSourceDataset,
            VectorResultDescriptor,
            VectorQueryRectangle,
        >::meta_data(&exe_ctx, &data_id)
        .await
        .unwrap_err();

        assert!(matches!(
            error,
            geoengine_operators::error::Error::DatasetMetaData { .. }
        ));
        let source = error
            .classified_source()
            .expect("the error of the data connector should be recovered");
        assert_eq!(error.kind(), source.kind());
        // an unknown data connector is not found, which the recovered source keeps
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }
}
