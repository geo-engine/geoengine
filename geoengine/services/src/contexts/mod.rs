use crate::{
    api::handlers::spatial_references::SpatialReferenceCache,
    api::model::services::Volume,
    config::{Cache, QuotaTrackingMode, get_config_element},
    datasets::{
        external::{WildliveDbCache, netcdfcf::NetCdfCfProviderDb},
        storage::DatasetDb,
    },
    error::Result,
    layers::{
        listing::LayerCollectionProvider,
        storage::{LayerDb, LayerProviderDb},
    },
    machine_learning::MlModelDb,
    permissions::PermissionDb,
    processing_graphs::{processing_graph::ProcessingGraphId, registry::ProcessingGraphRegistry},
    projects::ProjectDb,
    queries::read_status::ProcessingGraphReadStatus,
    quota::ComputationId,
    tasks::{TaskContext, TaskManager},
    users::{OidcManager, RoleDb, UserAuth, UserDb},
};
use async_trait::async_trait;
use geoengine_datatypes::spatial_reference::CrsMetadataLookup;
use geoengine_datatypes::{
    dataset::{DataId, DataProviderId, ExternalDataId, LayerId},
    machine_learning::MlModelName,
    primitives::{CacheTtlSeconds, RasterQueryRectangle, VectorQueryRectangle},
    raster::TilingSpecification,
};
use geoengine_operators::{
    cache::{
        cache_operator::InitializedCacheOperator,
        new_raster_cache::{BlockReadMode, NewRasterCacheEnum, RasterCacheOperator},
        shared_cache::SharedCache,
    },
    engine::{
        ChunkByteSize, CreateSpan, ExecutionContext, GdalReadAhead, InitializedPlotOperator,
        InitializedVectorOperator, MetaData, MetaDataProvider, QueryAbortRegistration,
        QueryAbortTrigger, QueryContext, RasterResultDescriptor, VectorResultDescriptor,
    },
    machine_learning::{MlModelLoadingInfo, inference::InferenceEnvironment},
    meta::{
        quota::{QuotaCheck, QuotaChecker, QuotaTracking},
        wrapper::InitializedOperatorWrapper,
    },
    mock::MockDatasetDataSourceLoadingInfo,
    processing::ExpressionEnvironment,
    source::{
        GdalLoadingInfo, MdLoadingInfo, MdLoadingInfoQueryRectangle, MultiBandGdalMetaData,
        MultiBandGdalMetaDataProvider, OgrSourceDataset,
        gdal_worker_process::{
            GdalProcessPool, GdalProcessPoolAccess, ReadStatusListener, noop_read_status_listener,
        },
    },
};
use rayon::ThreadPool;
use std::{str::FromStr, sync::Arc};
use tokio::sync::RwLock;

pub use migrations::{
    CurrentSchemaMigration, DatabaseVersion, Migration, MigrationResult, initialize_database,
    migrate_database,
};
pub use postgres::{ContextSpec, PostgresContext, PostgresDb, PostgresSessionContext};
pub use session::{Session, SessionId};

mod db_types;
pub(crate) mod migrations;
mod postgres;
mod session;

pub type Db<T> = Arc<RwLock<T>>;

/// The application context bundles shared resources.
/// It is passed to API handlers and allows creating a session context that provides access to resources.
#[async_trait]
pub trait ApplicationContext: 'static + Send + Sync + Clone + UserAuth {
    type SessionContext: SessionContext;
    type Session: Session + Clone;

    /// Create a new session context for the given session.
    fn session_context(&self, session: Self::Session) -> Self::SessionContext;

    /// Load a session by its id
    async fn session_by_id(&self, session_id: SessionId) -> Result<Self::Session>;

    fn oidc_manager(&self) -> &OidcManager;

    /// The spatial reference specifications that PROJ resolved for this application
    fn spatial_reference_cache(&self) -> &SpatialReferenceCache;

    /// Clear processing, provider metadata and GDAL caches. Requires an administrator.
    async fn clear_caches(&self, session: Self::Session) -> Result<()>;
}

/// The session context bundles resources that are specific to a session.
#[async_trait]
pub trait SessionContext: 'static + Send + Sync + Clone {
    type Session: Session + Clone;
    type GeoEngineDB: GeoEngineDb;
    type QueryContext: QueryContext;
    type ExecutionContext: ExecutionContext;
    type TaskContext: TaskContext;
    type TaskManager: TaskManager<Self::TaskContext>;

    /// Get the db for accessing resources
    fn db(&self) -> Self::GeoEngineDB;

    /// Get the task manager for accessing tasks
    fn tasks(&self) -> Self::TaskManager;

    /// Create a new query context for executing queries on processors
    // TODO: assign computation id inside SessionContext or let it be provided from outside?
    fn query_context(
        &self,
        processing_graph: ProcessingGraphId,
        computation: ComputationId,
    ) -> Result<Self::QueryContext> {
        self.query_context_reported_as(processing_graph, computation, processing_graph)
    }

    /// Like [`Self::query_context`], but reports the rate limited reads of the query as reads of
    /// `reported_processing_graph`, see [`Self::read_status`]: the processing graph that the user
    /// knows, when the query runs a graph wrapped around it, e.g. an OGC API tile of a layer.
    fn query_context_reported_as(
        &self,
        processing_graph: ProcessingGraphId,
        computation: ComputationId,
        reported_processing_graph: ProcessingGraphId,
    ) -> Result<Self::QueryContext>;

    /// Create a new execution context initializing operators
    fn execution_context(&self) -> Result<Self::ExecutionContext>;

    /// The processing graphs of this session whose queries currently wait for reads that their
    /// data source rate limits
    fn read_status(&self) -> Vec<ProcessingGraphReadStatus>;

    /// Get the list of available data volumes
    fn volumes(&self) -> Result<Vec<Volume>>;

    /// Get the current session
    fn session(&self) -> &Self::Session;

    /// The runtime that queries run on, see [`QueryContext::processing_runtime`]
    fn processing_runtime(&self) -> tokio::runtime::Handle;
}

/// The trait for accessing all resources
pub trait GeoEngineDb:
    std::fmt::Debug
    + DatasetDb
    + LayerCollectionProvider
    + LayerDb
    + LayerProviderDb
    + MlModelDb
    + NetCdfCfProviderDb
    + WildliveDbCache
    + PermissionDb
    + ProjectDb
    + RoleDb
    + UserDb
    + ProcessingGraphRegistry
{
}

pub struct QueryContextImpl {
    chunk_byte_size: ChunkByteSize,
    footprint_boxes_per_step_limit: usize,
    footprint_tiles_limit: usize,
    tiling_specification: TilingSpecification,
    thread_pool: Arc<ThreadPool>,
    default_cache_ttl: CacheTtlSeconds,
    cache: Option<Arc<SharedCache>>,
    new_raster_cache: Option<Arc<NewRasterCacheEnum>>,
    quota_tracking: Option<QuotaTracking>,
    quota_checker: Option<QuotaChecker>,
    abort_registration: QueryAbortRegistration,
    abort_trigger: Option<QueryAbortTrigger>,
    gdal_process_pool: Arc<GdalProcessPool>,
    gdal_read_ahead: GdalReadAhead,
    processing_runtime: tokio::runtime::Handle,
    /// hears about the reads of this query that their data source rate limits
    read_status_listener: Arc<dyn ReadStatusListener>,
}

impl QueryContextImpl {
    #[expect(
        clippy::too_many_arguments,
        reason = "the arguments are the parts of the context"
    )]
    pub fn new(
        chunk_byte_size: ChunkByteSize,
        tiling_specification: TilingSpecification,
        thread_pool: Arc<ThreadPool>,
        gdal_process_pool: Arc<GdalProcessPool>,
        default_cache_ttl: CacheTtlSeconds,
        gdal_read_ahead: GdalReadAhead,
        processing_runtime: tokio::runtime::Handle,
        read_status_listener: Arc<dyn ReadStatusListener>,
    ) -> Self {
        let (abort_registration, abort_trigger) = QueryAbortRegistration::new();
        QueryContextImpl {
            chunk_byte_size,
            footprint_boxes_per_step_limit:
                geoengine_operators::engine::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
            footprint_tiles_limit: geoengine_operators::engine::DEFAULT_FOOTPRINT_TILES_LIMIT,
            tiling_specification,
            thread_pool,
            default_cache_ttl,
            cache: None,
            new_raster_cache: None,
            quota_tracking: None,
            quota_checker: None,
            abort_registration,
            abort_trigger: Some(abort_trigger),
            gdal_process_pool,
            gdal_read_ahead,
            processing_runtime,
            read_status_listener,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the arguments are the parts of the context"
    )]
    pub fn new_with_extensions(
        chunk_byte_size: ChunkByteSize,
        tiling_specification: TilingSpecification,
        thread_pool: Arc<ThreadPool>,
        gdal_process_pool: Arc<GdalProcessPool>,
        default_cache_ttl: CacheTtlSeconds,
        cache: Option<Arc<SharedCache>>,
        new_raster_cache: Option<Arc<NewRasterCacheEnum>>,
        quota_tracking: Option<QuotaTracking>,
        quota_checker: Option<QuotaChecker>,
        gdal_read_ahead: GdalReadAhead,
        processing_runtime: tokio::runtime::Handle,
        read_status_listener: Arc<dyn ReadStatusListener>,
    ) -> Self {
        let (abort_registration, abort_trigger) = QueryAbortRegistration::new();
        QueryContextImpl {
            chunk_byte_size,
            footprint_boxes_per_step_limit:
                geoengine_operators::engine::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
            footprint_tiles_limit: geoengine_operators::engine::DEFAULT_FOOTPRINT_TILES_LIMIT,
            tiling_specification,
            thread_pool,
            default_cache_ttl,
            cache,
            new_raster_cache,
            quota_checker,
            quota_tracking,
            abort_registration,
            abort_trigger: Some(abort_trigger),
            gdal_process_pool,
            gdal_read_ahead,
            processing_runtime,
            read_status_listener,
        }
    }

    /// Sets the most boxes a footprint of one time step keeps.
    #[must_use]
    pub fn with_footprint_boxes_per_step_limit(
        mut self,
        footprint_boxes_per_step_limit: usize,
    ) -> Self {
        self.footprint_boxes_per_step_limit = footprint_boxes_per_step_limit;
        self
    }

    /// Sets the most output tiles whose source an operator visits for a footprint query.
    #[must_use]
    pub fn with_footprint_tiles_limit(mut self, footprint_tiles_limit: usize) -> Self {
        self.footprint_tiles_limit = footprint_tiles_limit;
        self
    }
}

#[async_trait::async_trait]
impl QueryContext for QueryContextImpl {
    fn chunk_byte_size(&self) -> ChunkByteSize {
        self.chunk_byte_size
    }

    fn footprint_boxes_per_step_limit(&self) -> usize {
        self.footprint_boxes_per_step_limit
    }

    fn footprint_tiles_limit(&self) -> usize {
        self.footprint_tiles_limit
    }

    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.thread_pool
    }

    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.default_cache_ttl
    }

    fn abort_registration(&self) -> &QueryAbortRegistration {
        &self.abort_registration
    }

    fn abort_trigger(&mut self) -> geoengine_operators::util::Result<QueryAbortTrigger> {
        self.abort_trigger
            .take()
            .ok_or(geoengine_operators::error::Error::AbortTriggerAlreadyUsed)
    }

    fn tiling_specification(&self) -> TilingSpecification {
        self.tiling_specification
    }

    fn quota_tracking(&self) -> Option<&geoengine_operators::meta::quota::QuotaTracking> {
        self.quota_tracking.as_ref()
    }

    fn quota_checker(&self) -> Option<&geoengine_operators::meta::quota::QuotaChecker> {
        self.quota_checker.as_ref()
    }

    fn cache(&self) -> Option<Arc<geoengine_operators::cache::shared_cache::SharedCache>> {
        self.cache.clone()
    }

    fn new_raster_cache(&self) -> Option<Arc<NewRasterCacheEnum>> {
        self.new_raster_cache.clone()
    }

    fn processing_runtime(&self) -> tokio::runtime::Handle {
        self.processing_runtime.clone()
    }

    fn gdal_read_ahead(&self) -> GdalReadAhead {
        self.gdal_read_ahead
    }
}

impl GdalProcessPoolAccess for QueryContextImpl {
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        &self.gdal_process_pool
    }
    fn read_status_listener(&self) -> Arc<dyn ReadStatusListener> {
        self.read_status_listener.clone()
    }
}

pub struct ExecutionContextImpl<D>
where
    D: DatasetDb + LayerProviderDb,
{
    db: D,
    thread_pool: Arc<ThreadPool>,
    tiling_specification: TilingSpecification,
    gdal_process_pool: Arc<GdalProcessPool>,
    new_raster_cache: Option<Arc<NewRasterCacheEnum>>,
    default_cache_ttl: CacheTtlSeconds,
    inference_environment: InferenceEnvironment,
    expression_environment: ExpressionEnvironment,
    warp_mode_max_memory_per_tile: usize,
    reprojection_approximation_error: geoengine_datatypes::util::NonNegativeFiniteF64,
    crs_metadata: Arc<dyn CrsMetadataLookup>,
}

impl<D> ExecutionContextImpl<D>
where
    D: DatasetDb + LayerProviderDb,
{
    #[expect(
        clippy::too_many_arguments,
        reason = "the arguments are the parts of the context"
    )]
    pub fn new(
        db: D,
        thread_pool: Arc<ThreadPool>,
        tiling_specification: TilingSpecification,
        gdal_process_pool: Arc<GdalProcessPool>,
        new_raster_cache: Option<Arc<NewRasterCacheEnum>>,
        default_cache_ttl: CacheTtlSeconds,
        inference_environment: InferenceEnvironment,
        expression_environment: ExpressionEnvironment,
        warp_mode_max_memory_per_tile: usize,
        reprojection_approximation_error: geoengine_datatypes::util::NonNegativeFiniteF64,
        crs_metadata: Arc<dyn CrsMetadataLookup>,
    ) -> Self {
        Self {
            db,
            thread_pool,
            tiling_specification,
            gdal_process_pool,
            new_raster_cache,
            default_cache_ttl,
            inference_environment,
            expression_environment,
            warp_mode_max_memory_per_tile,
            reprojection_approximation_error,
            crs_metadata,
        }
    }
}

#[async_trait::async_trait]
impl<D> ExecutionContext for ExecutionContextImpl<D>
where
    D: DatasetDb
        + MetaDataProvider<
            MockDatasetDataSourceLoadingInfo,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > + MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
        + MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
        + MultiBandGdalMetaDataProvider
        + MetaDataProvider<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>
        + LayerProviderDb
        + MlModelDb,
{
    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.thread_pool
    }

    fn tiling_specification(&self) -> TilingSpecification {
        self.tiling_specification
    }

    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.default_cache_ttl
    }

    fn wrap_initialized_raster_operator(
        &self,
        op: Box<dyn geoengine_operators::engine::InitializedRasterOperator>,
        span: CreateSpan,
    ) -> Box<dyn geoengine_operators::engine::InitializedRasterOperator> {
        let reads_cached_blocks = op.reads_cached_blocks();
        // `reads_cached_blocks` only says the operator can read blocks. Only with `On` do all its
        // files go through blocks; with `Auto`, local files read windows, so its tiles are cached
        let wrapped = Box::new(InitializedOperatorWrapper::new(op, span))
            as Box<dyn geoengine_operators::engine::InitializedRasterOperator>;

        let cache_config = get_config_element::<Cache>().expect(
            "Cache config should be present because it is part of the Settings-default.toml",
        );

        if cache_config.enabled
            && cache_config.enable_new_raster_cache
            && self.new_raster_cache.is_some()
        {
            if (cache_config.block_reads == BlockReadMode::On && reads_cached_blocks)
                || !cache_config.caches_raster_operator(wrapped.name())
            {
                return wrapped;
            }
            return Box::new(RasterCacheOperator::wrap_operator(wrapped));
        }

        if cache_config.enabled {
            return Box::new(InitializedCacheOperator::new(wrapped));
        }

        wrapped
    }

    fn wrap_initialized_vector_operator(
        &self,
        op: Box<dyn InitializedVectorOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedVectorOperator> {
        let wrapped = Box::new(InitializedOperatorWrapper::new(op, span))
            as Box<dyn InitializedVectorOperator>;

        if get_config_element::<Cache>()
            .expect(
                "Cache config should be present because it is part of the Settings-default.toml",
            )
            .enabled
        {
            return Box::new(InitializedCacheOperator::new(wrapped));
        }

        wrapped
    }

    fn wrap_initialized_plot_operator(
        &self,
        op: Box<dyn InitializedPlotOperator>,
        _span: CreateSpan,
    ) -> Box<dyn InitializedPlotOperator> {
        // as plots do not produce a stream of results, we have nothing to count for now
        op
    }

    async fn resolve_named_data(
        &self,
        data: &geoengine_datatypes::dataset::NamedData,
    ) -> Result<geoengine_datatypes::dataset::DataId, geoengine_operators::error::Error> {
        if let Some(provider) = &data.provider {
            // TODO: resolve provider name to provider id
            let provider_id = DataProviderId::from_str(provider)?;

            let data_id = ExternalDataId {
                provider_id,
                layer_id: LayerId(data.name.clone()),
            };

            return Ok(data_id.into());
        }

        let dataset_id = self
            .db
            .resolve_dataset_name_to_id(&data.into())
            .await
            .map_err(
                |source| geoengine_operators::error::Error::CannotResolveDatasetName {
                    name: data.clone(),
                    source: Box::new(source),
                },
            )?;

        // handle the case where the dataset name is not known
        let dataset_id = dataset_id
            .ok_or(geoengine_operators::error::Error::UnknownDatasetName { name: data.clone() })?;

        Ok(dataset_id.into())
    }

    async fn ml_model_loading_info(
        &self,
        name: &MlModelName,
    ) -> Result<MlModelLoadingInfo, geoengine_operators::error::Error> {
        let ml_model = self.db.load_model(&name.clone()).await.map_err(|source| {
            geoengine_operators::error::Error::CannotResolveMlModelName {
                name: name.clone(),
                source: Box::new(source),
            }
        })?;

        let storage_path = ml_model.model_path().map_err(|e| {
            geoengine_operators::error::Error::LoadingMlMetadataFailed {
                source: Box::new(e),
            }
        })?;
        Ok(MlModelLoadingInfo {
            storage_path,
            metadata: ml_model.metadata,
        })
    }

    fn inference_environment(&self) -> &InferenceEnvironment {
        &self.inference_environment
    }

    fn expression_environment(&self) -> &ExpressionEnvironment {
        &self.expression_environment
    }

    fn warp_mode_max_memory_per_tile(&self) -> usize {
        self.warp_mode_max_memory_per_tile
    }

    fn reprojection_approximation_error(&self) -> geoengine_datatypes::util::NonNegativeFiniteF64 {
        self.reprojection_approximation_error
    }

    fn crs_metadata(&self) -> &Arc<dyn CrsMetadataLookup> {
        &self.crs_metadata
    }
}

impl<D> GdalProcessPoolAccess for ExecutionContextImpl<D>
where
    D: DatasetDb + LayerProviderDb,
{
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        &self.gdal_process_pool
    }
    /// Execution contexts initialize operators and run no user query, so there is no one to tell.
    fn read_status_listener(&self) -> Arc<dyn ReadStatusListener> {
        noop_read_status_listener()
    }
}

// TODO: use macro(?) for delegating meta_data function to DatasetDB to avoid redundant code
#[async_trait]
impl<D>
    MetaDataProvider<MockDatasetDataSourceLoadingInfo, VectorResultDescriptor, VectorQueryRectangle>
    for ExecutionContextImpl<D>
where
    D: DatasetDb
        + MetaDataProvider<
            MockDatasetDataSourceLoadingInfo,
            VectorResultDescriptor,
            VectorQueryRectangle,
        > + LayerProviderDb,
{
    async fn meta_data(
        &self,
        data_id: &DataId,
    ) -> Result<
        Box<
            dyn MetaData<
                    MockDatasetDataSourceLoadingInfo,
                    VectorResultDescriptor,
                    VectorQueryRectangle,
                >,
        >,
        geoengine_operators::error::Error,
    > {
        match data_id {
            DataId::Internal { dataset_id: _ } => {
                self.db.meta_data(&data_id.clone()).await.map_err(|e| {
                    geoengine_operators::error::Error::LoadingInfo {
                        source: Box::new(e),
                    }
                })
            }
            DataId::External(external) => {
                self.db
                    .load_layer_provider(external.provider_id)
                    .await
                    .map_err(|e| geoengine_operators::error::Error::DatasetMetaData {
                        source: geoengine_error::ClassifiedBox::boxed(e),
                    })?
                    .meta_data(data_id)
                    .await
            }
        }
    }
}

// TODO: use macro(?) for delegating meta_data function to DatasetDB to avoid redundant code
#[async_trait]
impl<D> MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
    for ExecutionContextImpl<D>
where
    D: DatasetDb
        + MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
        + LayerProviderDb,
{
    async fn meta_data(
        &self,
        data_id: &DataId,
    ) -> Result<
        Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        geoengine_operators::error::Error,
    > {
        match data_id {
            DataId::Internal { dataset_id: _ } => {
                self.db.meta_data(&data_id.clone()).await.map_err(|e| {
                    geoengine_operators::error::Error::LoadingInfo {
                        source: Box::new(e),
                    }
                })
            }
            DataId::External(external) => {
                self.db
                    .load_layer_provider(external.provider_id)
                    .await
                    .map_err(|e| geoengine_operators::error::Error::DatasetMetaData {
                        source: geoengine_error::ClassifiedBox::boxed(e),
                    })?
                    .meta_data(data_id)
                    .await
            }
        }
    }
}

// TODO: use macro(?) for delegating meta_data function to DatasetDB to avoid redundant code
#[async_trait]
impl<D> MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
    for ExecutionContextImpl<D>
where
    D: DatasetDb
        + MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
        + LayerProviderDb,
{
    async fn meta_data(
        &self,
        data_id: &DataId,
    ) -> Result<
        Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        geoengine_operators::error::Error,
    > {
        match data_id {
            DataId::Internal { dataset_id: _ } => {
                self.db.meta_data(&data_id.clone()).await.map_err(|e| {
                    geoengine_operators::error::Error::LoadingInfo {
                        source: Box::new(e),
                    }
                })
            }
            DataId::External(external) => {
                self.db
                    .load_layer_provider(external.provider_id)
                    .await
                    .map_err(|e| geoengine_operators::error::Error::DatasetMetaData {
                        source: geoengine_error::ClassifiedBox::boxed(e),
                    })?
                    .meta_data(data_id)
                    .await
            }
        }
    }
}

#[async_trait]
impl<D> MultiBandGdalMetaDataProvider for ExecutionContextImpl<D>
where
    D: DatasetDb + MultiBandGdalMetaDataProvider + LayerProviderDb,
{
    async fn multi_band_gdal_meta_data(
        &self,
        data_id: &DataId,
    ) -> Result<Box<dyn MultiBandGdalMetaData>, geoengine_operators::error::Error> {
        match data_id {
            DataId::Internal { dataset_id: _ } => self
                .db
                .multi_band_gdal_meta_data(data_id)
                .await
                .map_err(|e| geoengine_operators::error::Error::LoadingInfo {
                    source: Box::new(e),
                }),
            DataId::External(external) => {
                self.db
                    .load_layer_provider(external.provider_id)
                    .await
                    .map_err(|e| geoengine_operators::error::Error::DatasetMetaData {
                        source: geoengine_error::ClassifiedBox::boxed(e),
                    })?
                    .multi_band_gdal_meta_data(data_id)
                    .await
            }
        }
    }
}

#[async_trait]
impl<D> MetaDataProvider<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>
    for ExecutionContextImpl<D>
where
    D: DatasetDb
        + LayerProviderDb
        + MetaDataProvider<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>,
{
    async fn meta_data(
        &self,
        data_id: &DataId,
    ) -> Result<
        Box<dyn MetaData<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>>,
        geoengine_operators::error::Error,
    > {
        match data_id {
            DataId::Internal { dataset_id: _ } => {
                self.db.meta_data(&data_id.clone()).await.map_err(|e| {
                    geoengine_operators::error::Error::LoadingInfo {
                        source: Box::new(e),
                    }
                })
            }
            // MD datasets exist only as internal datasets
            DataId::External(_) => Err(geoengine_operators::error::Error::DataIdTypeMissMatch),
        }
    }
}

pub struct QuotaCheckerImpl<U: UserDb> {
    pub(crate) user_db: U,
}

#[async_trait]
impl<U: UserDb> QuotaCheck for QuotaCheckerImpl<U> {
    async fn ensure_quota_available(&self) -> geoengine_operators::util::Result<()> {
        // TODO: cache the result, s.th. other operators in the same processing graph can re-use it
        let quota_check_enabled = crate::config::get_config_element::<crate::config::Quota>()
            .map_err(
                |e| geoengine_operators::error::Error::CreatingProcessorFailed {
                    source: Box::new(e),
                },
            )?
            .mode
            == QuotaTrackingMode::Check;

        if !quota_check_enabled {
            return Ok(());
        }

        let quota_available = self.user_db.quota_available().await.map_err(|e| {
            geoengine_operators::error::Error::CreatingProcessorFailed {
                source: Box::new(e),
            }
        })?;

        if quota_available <= 0 {
            return Err(geoengine_operators::error::Error::CreatingProcessorFailed {
                source: Box::new(crate::quota::QuotaError::QuotaExhausted),
            });
        }

        Ok(())
    }
}
