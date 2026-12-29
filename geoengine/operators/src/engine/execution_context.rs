use super::{
    CreateSpan, InitializedPlotOperator, InitializedRasterOperator, InitializedVectorOperator,
    MockQueryContext,
};
use crate::cache::shared_cache::SharedCache;
use crate::engine::{
    ChunkByteSize, RasterResultDescriptor, ResultDescriptor, VectorResultDescriptor,
};
use crate::error::Error;
use crate::machine_learning::MlModelLoadingInfo;
use crate::machine_learning::inference::InferenceEnvironment;
use crate::meta::quota::{QuotaChecker, QuotaTracking};
use crate::meta::wrapper::InitializedOperatorWrapper;
use crate::mock::MockDatasetDataSourceLoadingInfo;
use crate::processing::ExpressionEnvironment;
use crate::source::gdal_worker_process::{
    DEFAULT_HEADER_CACHE_ENTRIES, GdalProcessPool, GdalProcessPoolAccess, WorkerConfig,
};
use crate::source::{
    GdalLoadingInfo, MultiBandGdalMetaData, MultiBandGdalMetaDataProvider, OgrSourceDataset,
};
use crate::util::test::{test_expression_environment, test_inference_environment};
use crate::util::{Result, create_rayon_thread_pool};
use async_trait::async_trait;
use geoengine_datatypes::dataset::{DataId, NamedData};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_datatypes::primitives::{
    CacheTtlSeconds, RasterQueryRectangle, VectorQueryRectangle,
};
use geoengine_datatypes::raster::{TileSize, TileSizeLimits, TilingSpecification};
use geoengine_datatypes::spatial_reference::{CrsMetadataLookup, MixedCrsMetadataProvider};
use geoengine_datatypes::util::test::TestDefault;
use rayon::ThreadPool;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::HashMap;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::sync::Arc;

/// A context that provides certain utility access during operator initialization
#[async_trait::async_trait]
pub trait ExecutionContext: Send
    + Sync
    + MetaDataProvider<MockDatasetDataSourceLoadingInfo, VectorResultDescriptor, VectorQueryRectangle>
    + MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
    + MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
    + MultiBandGdalMetaDataProvider
    + GdalProcessPoolAccess
{
    fn thread_pool(&self) -> &Arc<ThreadPool>;
    fn tiling_specification(&self) -> TilingSpecification;
    /// The limits of the tile sizes that a user may set (`[raster.tiling_specification]`).
    fn tile_size_limits(&self) -> TileSizeLimits;
    fn default_cache_ttl(&self) -> CacheTtlSeconds;

    fn wrap_initialized_raster_operator(
        &self,
        op: Box<dyn InitializedRasterOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedRasterOperator>;

    fn wrap_initialized_vector_operator(
        &self,
        op: Box<dyn InitializedVectorOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedVectorOperator>;

    fn wrap_initialized_plot_operator(
        &self,
        op: Box<dyn InitializedPlotOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedPlotOperator>;

    async fn resolve_named_data(&self, data: &NamedData) -> Result<DataId>;

    async fn ml_model_loading_info(&self, name: &MlModelName) -> Result<MlModelLoadingInfo>;

    fn gdal_process_pool(&self) -> &Arc<GdalProcessPool> {
        self.get_gdal_pool()
    }

    /// The ONNX Runtime environment for creating ML model sessions.
    fn inference_environment(&self) -> &InferenceEnvironment;

    /// The environment for compiling expressions and sharing their libraries.
    fn expression_environment(&self) -> &ExpressionEnvironment;

    /// The upper limit in bytes for the memory that a `Warp` with the downsampling method `mode` may
    /// keep per output tile (`[query_context] warp_mode_max_memory_per_tile_mb`).
    fn warp_mode_max_memory_per_tile(&self) -> usize {
        DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE
    }

    /// The largest error in input pixels of the approximate coordinate transformation of a raster
    /// reprojection, for a `Warp` without `approximationErrorThreshold`, as `gdalwarp -et`; 0
    /// projects every pixel exactly (`[query_context] reprojection_approximation_error_px`).
    fn reprojection_approximation_error(&self) -> geoengine_datatypes::util::NonNegativeFiniteF64;

    /// The metadata of coordinate reference systems, e.g., their areas of use, which the server
    /// shares between all operators and requests, so that PROJ resolves each CRS only once.
    fn crs_metadata(&self) -> &Arc<dyn CrsMetadataLookup>;
}

/// The default of [`ExecutionContext::warp_mode_max_memory_per_tile`], 64 MB
pub const DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE: usize = 64 * 1024 * 1024;

/// The [`ExecutionContext::reprojection_approximation_error`] of [`MockExecutionContext`], 0.125
/// input pixels: GDAL's default for `gdalwarp -et`, as in the server's default settings
const TEST_DEFAULT_REPROJECTION_APPROXIMATION_ERROR:
    geoengine_datatypes::util::NonNegativeFiniteF64 =
    geoengine_datatypes::util::NonNegativeFiniteF64::new_unchecked(0.125);

#[async_trait]
pub trait MetaDataProvider<L, R, Q>
where
    R: ResultDescriptor,
{
    async fn meta_data(&self, id: &DataId) -> Result<Box<dyn MetaData<L, R, Q>>>;
}

#[async_trait]
pub trait MetaData<L, R, Q>: Debug + Send + Sync
where
    R: ResultDescriptor,
{
    async fn loading_info(&self, query: Q) -> Result<L>;
    async fn result_descriptor(&self) -> Result<R>;

    /// The dataset's tile size override, `None` means the configured default tile size.
    fn tile_size(&self) -> Option<TileSize> {
        None
    }

    fn box_clone(&self) -> Box<dyn MetaData<L, R, Q>>;
}

impl<L, R, Q> Clone for Box<dyn MetaData<L, R, Q>>
where
    R: ResultDescriptor,
{
    fn clone(&self) -> Box<dyn MetaData<L, R, Q>> {
        self.box_clone()
    }
}

pub struct MockExecutionContext {
    pub thread_pool: Arc<ThreadPool>,
    pub meta_data: HashMap<DataId, Box<dyn Any + Send + Sync>>,
    pub named_data: HashMap<NamedData, DataId>,
    pub ml_models: HashMap<MlModelName, MlModelLoadingInfo>,
    pub tiling_specification: TilingSpecification,
    pub tile_size_limits: TileSizeLimits,
    pub default_cache_ttl: CacheTtlSeconds,
    pub gdal_process_pool: Arc<GdalProcessPool>,
    pub inference_environment: InferenceEnvironment,
    pub expression_environment: ExpressionEnvironment,
    /// see [`ExecutionContext::warp_mode_max_memory_per_tile`]
    pub warp_mode_max_memory_per_tile: usize,
    /// see [`ExecutionContext::reprojection_approximation_error`]
    pub reprojection_approximation_error: geoengine_datatypes::util::NonNegativeFiniteF64,
    /// see [`ExecutionContext::crs_metadata`]
    pub crs_metadata: Arc<dyn CrsMetadataLookup>,
}

impl TestDefault for MockExecutionContext {
    fn test_default() -> Self {
        Self {
            thread_pool: create_rayon_thread_pool(0),
            meta_data: HashMap::default(),
            named_data: HashMap::default(),
            ml_models: HashMap::default(),
            tiling_specification: TilingSpecification::test_default(),
            tile_size_limits: TileSizeLimits::test_default(),
            default_cache_ttl: CacheTtlSeconds::new(0),
            gdal_process_pool: GdalProcessPool::new(
                2,
                2,
                2,
                DEFAULT_HEADER_CACHE_ENTRIES,
                WorkerConfig::default(),
            ),
            inference_environment: test_inference_environment(),
            expression_environment: test_expression_environment(),
            crs_metadata: Arc::new(MixedCrsMetadataProvider::default()),
            warp_mode_max_memory_per_tile: DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE,
            reprojection_approximation_error: TEST_DEFAULT_REPROJECTION_APPROXIMATION_ERROR,
        }
    }
}

impl MockExecutionContext {
    pub fn new_with_tiling_spec_and_tokio_handle(
        tiling_specification: TilingSpecification,
        handle: &tokio::runtime::Handle,
    ) -> Self {
        Self {
            thread_pool: create_rayon_thread_pool(0),
            meta_data: HashMap::default(),
            named_data: HashMap::default(),
            ml_models: HashMap::default(),
            tiling_specification,
            tile_size_limits: TileSizeLimits::test_default(),
            default_cache_ttl: CacheTtlSeconds::new(0),
            gdal_process_pool: GdalProcessPool::new_with_tokio_handle(
                handle,
                2,
                2,
                2,
                DEFAULT_HEADER_CACHE_ENTRIES,
                WorkerConfig::default(),
            ),
            inference_environment: test_inference_environment(),
            expression_environment: test_expression_environment(),
            crs_metadata: Arc::new(MixedCrsMetadataProvider::default()),
            warp_mode_max_memory_per_tile: DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE,
            reprojection_approximation_error: TEST_DEFAULT_REPROJECTION_APPROXIMATION_ERROR,
        }
    }

    pub fn new_with_tiling_spec(tiling_specification: TilingSpecification) -> Self {
        Self {
            thread_pool: create_rayon_thread_pool(0),
            meta_data: HashMap::default(),
            named_data: HashMap::default(),
            ml_models: HashMap::default(),
            tiling_specification,
            tile_size_limits: TileSizeLimits::test_default(),
            default_cache_ttl: CacheTtlSeconds::new(0),
            gdal_process_pool: GdalProcessPool::new(
                2,
                2,
                2,
                DEFAULT_HEADER_CACHE_ENTRIES,
                WorkerConfig::default(),
            ),
            inference_environment: test_inference_environment(),
            expression_environment: test_expression_environment(),
            crs_metadata: Arc::new(MixedCrsMetadataProvider::default()),
            warp_mode_max_memory_per_tile: DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE,
            reprojection_approximation_error: TEST_DEFAULT_REPROJECTION_APPROXIMATION_ERROR,
        }
    }

    pub fn new_with_tiling_spec_and_thread_count(
        tiling_specification: TilingSpecification,
        num_threads: usize,
    ) -> Self {
        Self {
            thread_pool: create_rayon_thread_pool(num_threads),
            meta_data: HashMap::default(),
            named_data: HashMap::default(),
            ml_models: HashMap::default(),
            tiling_specification,
            tile_size_limits: TileSizeLimits::test_default(),
            default_cache_ttl: CacheTtlSeconds::new(0),
            gdal_process_pool: GdalProcessPool::new(
                2,
                2,
                2,
                DEFAULT_HEADER_CACHE_ENTRIES,
                WorkerConfig::default(),
            ),
            inference_environment: test_inference_environment(),
            expression_environment: test_expression_environment(),
            crs_metadata: Arc::new(MixedCrsMetadataProvider::default()),
            warp_mode_max_memory_per_tile: DEFAULT_WARP_MODE_MAX_MEMORY_PER_TILE,
            reprojection_approximation_error: TEST_DEFAULT_REPROJECTION_APPROXIMATION_ERROR,
        }
    }

    pub fn add_meta_data<L, R, Q>(
        &mut self,
        data: DataId,
        named_data: NamedData,
        meta_data: Box<dyn MetaData<L, R, Q>>,
    ) where
        // a loading info can be a stream, which is not `Sync`; the boxed metadata is anyway
        L: 'static,
        R: Send + Sync + 'static + ResultDescriptor,
        Q: Send + Sync + 'static,
    {
        self.meta_data.insert(
            data.clone(),
            Box::new(meta_data) as Box<dyn Any + Send + Sync>,
        );

        self.named_data.insert(named_data, data);
    }

    /// Adds the meta data of a multi band GDAL dataset. The multi band GDAL source reads only meta
    /// data added with this, not with [`Self::add_meta_data`].
    pub fn add_multi_band_gdal_meta_data(
        &mut self,
        data: DataId,
        named_data: NamedData,
        meta_data: Box<dyn MultiBandGdalMetaData>,
    ) {
        self.meta_data.insert(data.clone(), Box::new(meta_data));

        self.named_data.insert(named_data, data);
    }

    pub fn delete_meta_data(&mut self, named_data: &NamedData) {
        let data = self.named_data.remove(named_data);
        if let Some(data) = data {
            self.meta_data.remove(&data);
        }
    }

    pub fn mock_query_context_test_default(&self) -> MockQueryContext {
        MockQueryContext::new(
            ChunkByteSize::test_default(),
            self.tiling_specification,
            self.thread_pool.clone(),
            self.gdal_process_pool.clone(),
            self.default_cache_ttl,
        )
    }

    pub fn mock_query_context(&self, chunk_byte_size: ChunkByteSize) -> MockQueryContext {
        MockQueryContext::new(
            chunk_byte_size,
            self.tiling_specification,
            self.thread_pool.clone(),
            self.gdal_process_pool.clone(),
            self.default_cache_ttl,
        )
    }

    pub fn mock_query_context_with_query_extensions(
        &self,
        chunk_byte_size: ChunkByteSize,
        cache: Option<Arc<SharedCache>>,
        quota_tracking: Option<QuotaTracking>,
        quota_checker: Option<QuotaChecker>,
    ) -> MockQueryContext {
        MockQueryContext::new_with_query_extensions(
            chunk_byte_size,
            self.tiling_specification,
            self.gdal_process_pool.clone(),
            self.default_cache_ttl,
            cache,
            quota_tracking,
            quota_checker,
        )
    }

    pub fn mock_query_context_with_chunk_size_and_thread_count(
        &self,
        chunk_byte_size: ChunkByteSize,
        num_threads: usize,
    ) -> MockQueryContext {
        MockQueryContext::with_chunk_size_and_thread_count(
            chunk_byte_size,
            self.tiling_specification,
            num_threads,
            self.gdal_process_pool.clone(),
            self.default_cache_ttl,
        )
    }
}

impl GdalProcessPoolAccess for MockExecutionContext {
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        &self.gdal_process_pool
    }

    fn read_status_listener(
        &self,
    ) -> Arc<dyn crate::source::gdal_worker_process::ReadStatusListener> {
        crate::source::gdal_worker_process::noop_read_status_listener()
    }
}

#[async_trait::async_trait]
impl ExecutionContext for MockExecutionContext {
    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.thread_pool
    }

    fn tiling_specification(&self) -> TilingSpecification {
        self.tiling_specification
    }

    fn tile_size_limits(&self) -> TileSizeLimits {
        self.tile_size_limits
    }

    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.default_cache_ttl
    }

    fn wrap_initialized_raster_operator(
        &self,
        op: Box<dyn InitializedRasterOperator>,
        _span: CreateSpan,
    ) -> Box<dyn InitializedRasterOperator> {
        op
    }

    fn wrap_initialized_vector_operator(
        &self,
        op: Box<dyn InitializedVectorOperator>,
        _span: CreateSpan,
    ) -> Box<dyn InitializedVectorOperator> {
        op
    }

    fn wrap_initialized_plot_operator(
        &self,
        op: Box<dyn InitializedPlotOperator>,
        _span: CreateSpan,
    ) -> Box<dyn InitializedPlotOperator> {
        op
    }

    async fn resolve_named_data(&self, data: &NamedData) -> Result<DataId> {
        self.named_data
            .get(data)
            .cloned()
            .ok_or_else(|| Error::UnknownDatasetName { name: data.clone() })
    }

    async fn ml_model_loading_info(&self, name: &MlModelName) -> Result<MlModelLoadingInfo> {
        self.ml_models
            .get(name)
            .cloned()
            .ok_or_else(|| Error::UnknownMlModelName { name: name.clone() })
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

#[async_trait]
impl<L, R, Q> MetaDataProvider<L, R, Q> for MockExecutionContext
where
    L: 'static,
    R: 'static + ResultDescriptor,
    Q: 'static,
{
    async fn meta_data(&self, id: &DataId) -> Result<Box<dyn MetaData<L, R, Q>>> {
        let meta_data = self
            .meta_data
            .get(id)
            .ok_or(Error::UnknownDataId)?
            .downcast_ref::<Box<dyn MetaData<L, R, Q>>>()
            .ok_or(Error::InvalidMetaDataType)?;

        Ok(meta_data.clone())
    }
}

#[async_trait]
impl MultiBandGdalMetaDataProvider for MockExecutionContext {
    async fn multi_band_gdal_meta_data(
        &self,
        id: &DataId,
    ) -> Result<Box<dyn MultiBandGdalMetaData>> {
        let meta_data = self
            .meta_data
            .get(id)
            .ok_or(Error::UnknownDataId)?
            .downcast_ref::<Box<dyn MultiBandGdalMetaData>>()
            .ok_or(Error::InvalidMetaDataType)?;

        Ok(meta_data.clone())
    }
}

#[derive(PartialEq, Eq, Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StaticMetaData<L, R, Q>
where
    L: Debug + Clone + Send + Sync + 'static,
    R: Debug + Send + Sync + 'static + ResultDescriptor,
    Q: Debug + Clone + Send + Sync + 'static,
{
    pub loading_info: L,
    pub result_descriptor: R,
    #[serde(skip)]
    pub phantom: PhantomData<Q>,
}

#[async_trait]
impl<L, R, Q> MetaData<L, R, Q> for StaticMetaData<L, R, Q>
where
    L: Debug + Clone + Send + Sync + 'static,
    R: Debug + Send + Sync + 'static + ResultDescriptor,
    Q: Debug + Clone + Send + Sync + 'static,
{
    async fn loading_info(&self, _query: Q) -> Result<L> {
        Ok(self.loading_info.clone())
    }

    async fn result_descriptor(&self) -> Result<R> {
        Ok(self.result_descriptor.clone())
    }

    fn box_clone(&self) -> Box<dyn MetaData<L, R, Q>> {
        Box::new(self.clone())
    }
}

mod db_types {
    use geoengine_datatypes::delegate_from_to_sql;
    use postgres_types::{FromSql, ToSql};

    use super::*;

    pub type MockMetaData = StaticMetaData<
        MockDatasetDataSourceLoadingInfo,
        VectorResultDescriptor,
        VectorQueryRectangle,
    >;

    #[derive(Debug, ToSql, FromSql)]
    #[postgres(name = "MockMetaData")]
    pub struct MockMetaDataDbType {
        pub loading_info: MockDatasetDataSourceLoadingInfo,
        pub result_descriptor: VectorResultDescriptor,
    }

    impl From<&MockMetaData> for MockMetaDataDbType {
        fn from(other: &MockMetaData) -> Self {
            Self {
                loading_info: other.loading_info.clone(),
                result_descriptor: other.result_descriptor.clone(),
            }
        }
    }

    impl TryFrom<MockMetaDataDbType> for MockMetaData {
        type Error = Error;

        fn try_from(other: MockMetaDataDbType) -> Result<Self, Self::Error> {
            Ok(Self {
                loading_info: other.loading_info,
                result_descriptor: other.result_descriptor,
                phantom: PhantomData,
            })
        }
    }

    pub type OgrMetaData =
        StaticMetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>;

    #[derive(Debug, ToSql, FromSql)]
    #[postgres(name = "OgrMetaData")]
    pub struct OgrMetaDataDbType {
        pub loading_info: OgrSourceDataset,
        pub result_descriptor: VectorResultDescriptor,
    }

    impl From<&StaticMetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>
        for OgrMetaDataDbType
    {
        fn from(other: &OgrMetaData) -> Self {
            Self {
                loading_info: other.loading_info.clone(),
                result_descriptor: other.result_descriptor.clone(),
            }
        }
    }

    impl TryFrom<OgrMetaDataDbType> for OgrMetaData {
        type Error = Error;

        fn try_from(other: OgrMetaDataDbType) -> Result<Self, Self::Error> {
            Ok(Self {
                loading_info: other.loading_info,
                result_descriptor: other.result_descriptor,
                phantom: PhantomData,
            })
        }
    }

    delegate_from_to_sql!(MockMetaData, MockMetaDataDbType);
    delegate_from_to_sql!(OgrMetaData, OgrMetaDataDbType);
}

/// A mock execution context that wraps all operators with a statistics operator.
pub struct StatisticsWrappingMockExecutionContext {
    pub inner: MockExecutionContext,
    /// Also wraps raster operators with the raster cache, as the server does with
    /// `[cache] enable_new_raster_cache`. Queries then need a query context with a raster cache.
    pub cache_raster_operators: bool,
}

impl TestDefault for StatisticsWrappingMockExecutionContext {
    fn test_default() -> Self {
        Self {
            inner: MockExecutionContext::test_default(),
            cache_raster_operators: false,
        }
    }
}

impl StatisticsWrappingMockExecutionContext {
    pub fn mock_query_context_with_query_extensions(
        &self,
        chunk_byte_size: ChunkByteSize,
        cache: Option<Arc<SharedCache>>,
        quota_tracking: Option<QuotaTracking>,
        quota_checker: Option<QuotaChecker>,
    ) -> MockQueryContext {
        self.inner.mock_query_context_with_query_extensions(
            chunk_byte_size,
            cache,
            quota_tracking,
            quota_checker,
        )
    }
}

#[async_trait::async_trait]
impl ExecutionContext for StatisticsWrappingMockExecutionContext {
    fn thread_pool(&self) -> &Arc<ThreadPool> {
        &self.inner.thread_pool
    }

    fn tiling_specification(&self) -> TilingSpecification {
        self.inner.tiling_specification
    }

    fn tile_size_limits(&self) -> TileSizeLimits {
        self.inner.tile_size_limits
    }

    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.inner.default_cache_ttl
    }

    fn wrap_initialized_raster_operator(
        &self,
        op: Box<dyn InitializedRasterOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedRasterOperator> {
        let wrapped = InitializedOperatorWrapper::new(op, span).boxed();
        if self.cache_raster_operators {
            return Box::new(
                crate::cache::new_raster_cache::RasterCacheOperator::wrap_operator(wrapped),
            );
        }
        wrapped
    }

    fn wrap_initialized_vector_operator(
        &self,
        op: Box<dyn InitializedVectorOperator>,
        span: CreateSpan,
    ) -> Box<dyn InitializedVectorOperator> {
        InitializedOperatorWrapper::new(op, span).boxed()
    }

    fn wrap_initialized_plot_operator(
        &self,
        op: Box<dyn InitializedPlotOperator>,
        _span: CreateSpan,
    ) -> Box<dyn InitializedPlotOperator> {
        op
    }

    async fn resolve_named_data(&self, data: &NamedData) -> Result<DataId> {
        self.inner.resolve_named_data(data).await
    }

    async fn ml_model_loading_info(&self, name: &MlModelName) -> Result<MlModelLoadingInfo> {
        self.inner.ml_model_loading_info(name).await
    }

    fn inference_environment(&self) -> &InferenceEnvironment {
        self.inner.inference_environment()
    }

    fn expression_environment(&self) -> &ExpressionEnvironment {
        self.inner.expression_environment()
    }

    fn warp_mode_max_memory_per_tile(&self) -> usize {
        self.inner.warp_mode_max_memory_per_tile()
    }

    fn reprojection_approximation_error(&self) -> geoengine_datatypes::util::NonNegativeFiniteF64 {
        self.inner.reprojection_approximation_error()
    }

    fn crs_metadata(&self) -> &Arc<dyn CrsMetadataLookup> {
        self.inner.crs_metadata()
    }
}

impl GdalProcessPoolAccess for StatisticsWrappingMockExecutionContext {
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        self.inner.get_gdal_pool()
    }

    fn read_status_listener(
        &self,
    ) -> Arc<dyn crate::source::gdal_worker_process::ReadStatusListener> {
        self.inner.read_status_listener()
    }
}

#[async_trait]
impl<L, R, Q> MetaDataProvider<L, R, Q> for StatisticsWrappingMockExecutionContext
where
    L: 'static,
    R: 'static + ResultDescriptor,
    Q: 'static,
{
    async fn meta_data(&self, id: &DataId) -> Result<Box<dyn MetaData<L, R, Q>>> {
        self.inner.meta_data(id).await
    }
}

#[async_trait]
impl MultiBandGdalMetaDataProvider for StatisticsWrappingMockExecutionContext {
    async fn multi_band_gdal_meta_data(
        &self,
        id: &DataId,
    ) -> Result<Box<dyn MultiBandGdalMetaData>> {
        self.inner.multi_band_gdal_meta_data(id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::collections::VectorDataType;
    use geoengine_datatypes::spatial_reference::SpatialReferenceOption;

    #[tokio::test]
    async fn cache_ttl_is_scoped_to_the_execution_context() {
        let mut first = MockExecutionContext::test_default();
        let mut second = MockExecutionContext::test_default();
        first.default_cache_ttl = CacheTtlSeconds::new(17);
        second.default_cache_ttl = CacheTtlSeconds::new(31);

        assert_eq!(first.default_cache_ttl().seconds(), 17);
        assert_eq!(second.default_cache_ttl().seconds(), 31);
        assert_eq!(
            first
                .mock_query_context_test_default()
                .default_cache_ttl
                .seconds(),
            17
        );
        assert_eq!(
            second
                .mock_query_context_test_default()
                .default_cache_ttl
                .seconds(),
            31
        );
    }

    #[tokio::test]
    async fn test() {
        let info = StaticMetaData {
            loading_info: 1_i32,
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::Data,
                spatial_reference: SpatialReferenceOption::Unreferenced,
                columns: Default::default(),
                time: None,
                bbox: None,
            },
            phantom: Default::default(),
        };

        let info: Box<dyn MetaData<i32, VectorResultDescriptor, VectorQueryRectangle>> =
            Box::new(info);

        let info2: Box<dyn Any + Send + Sync> = Box::new(info);

        let info3 = info2
            .downcast_ref::<Box<dyn MetaData<i32, VectorResultDescriptor, VectorQueryRectangle>>>()
            .unwrap();

        assert_eq!(
            info3.result_descriptor().await.unwrap(),
            VectorResultDescriptor {
                data_type: VectorDataType::Data,
                spatial_reference: SpatialReferenceOption::Unreferenced,
                columns: Default::default(),
                time: None,
                bbox: None,
            }
        );
    }
}
