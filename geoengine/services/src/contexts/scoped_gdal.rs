use crate::{config, datasets::external::stac::delegation::DelegationSettings, error::Error};
use futures::{StreamExt, stream::BoxStream};
use geoengine_datatypes::{
    primitives::{
        CacheHint, CacheTtlSeconds, RasterQueryRectangle, SpatialResolution, TimeInterval,
    },
    raster::{GridBoundingBox2D, Pixel, RasterTile2D, TilingSpecification},
};
use geoengine_operators::engine::RasterQueryProcessor;
use geoengine_operators::{
    cache::shared_cache::SharedCache,
    engine::{
        BoxRasterQueryProcessor, CanonicOperatorName, ChunkByteSize, GdalReadAhead,
        InitializedRasterOperator, ProcessingGraphOperatorPath, QueryAbortRegistration,
        QueryAbortTrigger, QueryContext, QueryProcessor, RasterResultDescriptor,
        TypedRasterOperator, TypedRasterQueryProcessor,
    },
    meta::quota::{QuotaChecker, QuotaTracking},
    optimization::OptimizationError,
    source::gdal_worker_process::{GdalProcessPool, GdalProcessPoolAccess, WorkerConfig},
    util::Result,
};
use std::sync::{Arc, OnceLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(super) fn delegation_enabled() -> bool {
    config::get_config_element::<DelegationSettings>()
        .expect("STAC delegation settings must be valid")
        .enabled()
}

pub(crate) struct ScopedGdalPool {
    pool: Arc<GdalProcessPool>,
    runtime: Option<tokio::runtime::Runtime>,
    _permit: OwnedSemaphorePermit,
}

impl ScopedGdalPool {
    async fn new(limit: &'static OnceLock<Arc<Semaphore>>) -> crate::error::Result<Self> {
        let config = config::get_config_element::<config::GdalProcessPool>()?;
        let limit =
            limit.get_or_init(|| Arc::new(Semaphore::new(config.number_of_processes as usize)));
        let permit = limit
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::StacDelegationUnavailable)?;
        let mut worker = WorkerConfig::from(config.worker);
        // The existing worker logs GDAL config values at trace level.
        "off".clone_into(&mut worker.logging.log_spec);
        worker.logging.log_to_file = false;
        worker.open_telemetry.enabled = false;
        tokio::task::spawn_blocking(move || {
            // The pool broker retains its own channel sender. Own its runtime so dropping
            // this scope cancels the broker and closes the worker even with that sender alive.
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .map_err(|_| Error::StacDelegationUnavailable)?;
            let pool = GdalProcessPool::new_with_tokio_handle(
                runtime.handle(),
                1,
                1,
                1,
                config.header_cache_entries,
                worker,
            );
            Ok(Self {
                pool,
                runtime: Some(runtime),
                _permit: permit,
            })
        })
        .await
        .map_err(|_| Error::StacDelegationUnavailable)?
    }

    async fn for_raster() -> crate::error::Result<Self> {
        static LIMIT: OnceLock<Arc<Semaphore>> = OnceLock::new();
        Self::new(&LIMIT).await
    }

    pub(crate) async fn for_probes() -> crate::error::Result<Self> {
        // Probes may run while their parent source already holds a raster worker.
        static LIMIT: OnceLock<Arc<Semaphore>> = OnceLock::new();
        Self::new(&LIMIT).await
    }

    pub(crate) fn pool(&self) -> &Arc<GdalProcessPool> {
        &self.pool
    }
}

impl Drop for ScopedGdalPool {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

pub(super) struct ScopedRasterOperator(pub Box<dyn InitializedRasterOperator>);

impl InitializedRasterOperator for ScopedRasterOperator {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.0.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let processor = self.0.query_processor()?;
        Ok(geoengine_operators::call_on_generic_raster_processor!(
            processor,
            processor => {
                let scoped: BoxRasterQueryProcessor<_> = Box::new(ScopedRasterQuery(processor));
                scoped.into()
            }
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.0.canonic_name()
    }

    fn name(&self) -> &'static str {
        self.0.name()
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.0.path()
    }

    fn data(&self) -> Option<String> {
        self.0.data()
    }

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.0.optimize(resolution)
    }
}

struct ScopedRasterQuery<T>(BoxRasterQueryProcessor<T>);

fn scoped_read_error(_: geoengine_operators::error::Error) -> geoengine_operators::error::Error {
    geoengine_operators::error::Error::QueryingProcessorFailed {
        source: Box::new(Error::StacDelegationUnavailable),
    }
}

#[async_trait::async_trait]
impl<T: Pixel> QueryProcessor for ScopedRasterQuery<T> {
    type Output = RasterTile2D<T>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = geoengine_datatypes::primitives::BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let scoped = ScopedGdalPool::for_raster().await.map_err(|source| {
            geoengine_operators::error::Error::QueryingProcessorFailed {
                source: Box::new(source),
            }
        })?;
        let stream = async_stream::try_stream! {
            let scoped_ctx = ScopedQueryContext { parent: ctx, scoped };
            let mut tiles = self.0.query(query, &scoped_ctx).await.map_err(scoped_read_error)?;
            while let Some(tile) = tiles.next().await {
                let mut tile = tile.map_err(scoped_read_error)?;
                tile.cache_hint = CacheHint::no_cache();
                yield tile;
            }
        };
        Ok(Box::pin(stream))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.0.result_descriptor()
    }
}

#[async_trait::async_trait]
impl<T: Pixel> RasterQueryProcessor for ScopedRasterQuery<T> {
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.0.time_query(query, ctx).await
    }
}

struct ScopedQueryContext<'a> {
    parent: &'a dyn QueryContext,
    scoped: ScopedGdalPool,
}

impl GdalProcessPoolAccess for ScopedQueryContext<'_> {
    fn get_gdal_pool(&self) -> &Arc<GdalProcessPool> {
        self.scoped.pool()
    }
}

impl QueryContext for ScopedQueryContext<'_> {
    fn chunk_byte_size(&self) -> ChunkByteSize {
        self.parent.chunk_byte_size()
    }
    fn tiling_specification(&self) -> TilingSpecification {
        self.parent.tiling_specification()
    }
    fn thread_pool(&self) -> &Arc<rayon::ThreadPool> {
        self.parent.thread_pool()
    }
    fn default_cache_ttl(&self) -> CacheTtlSeconds {
        self.parent.default_cache_ttl()
    }
    fn gdal_read_ahead(&self) -> GdalReadAhead {
        self.parent.gdal_read_ahead()
    }
    fn quota_tracking(&self) -> Option<&QuotaTracking> {
        self.parent.quota_tracking()
    }
    fn quota_checker(&self) -> Option<&QuotaChecker> {
        self.parent.quota_checker()
    }
    fn cache(&self) -> Option<Arc<SharedCache>> {
        None
    }
    fn processing_runtime(&self) -> tokio::runtime::Handle {
        self.parent.processing_runtime()
    }
    fn abort_registration(&self) -> &QueryAbortRegistration {
        self.parent.abort_registration()
    }
    fn abort_trigger(&mut self) -> Result<QueryAbortTrigger> {
        Err(geoengine_operators::error::Error::QueryingProcessorFailed {
            source: Box::new(Error::StacDelegationUnavailable),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasets::external::stac::{StacProviderS3Config, asset_probe::AssetProber};
    use httptest::{
        Expectation, Server, all_of,
        matchers::{contains, matches, request},
        responders::status_code,
    };

    #[tokio::test]
    async fn private_workers_do_not_share_s3_file_state() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("data.tif");
        {
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u8, _>(&path, 1, 1, 1)
                .unwrap();
            dataset
                .set_geo_transform(&[0., 1., 0., 0., 0., -1.])
                .unwrap();
        }
        let bytes = std::fs::read(path).unwrap();
        let server = Server::run();
        for method in ["HEAD", "GET"] {
            server.expect(
                Expectation::matching(all_of![
                    request::method_path(method, "/bucket/data.tif"),
                    request::headers(contains(("authorization", matches("Credential=allowed/")))),
                ])
                .times(if method == "HEAD" { 0.. } else { 1.. })
                .respond_with(if method == "HEAD" {
                    status_code(200)
                        .insert_header("content-length", bytes.len().to_string())
                        .body(Vec::new())
                } else {
                    status_code(200).body(bytes.clone())
                }),
            );
        }
        server.expect(
            Expectation::matching(all_of![
                request::path("/bucket/data.tif"),
                request::headers(contains(("authorization", matches("Credential=denied/")))),
            ])
            .times(1..)
            .respond_with(status_code(403).body("<Error><Code>AccessDenied</Code></Error>")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/bucket/"),
                request::headers(contains(("authorization", matches("Credential=denied/")))),
            ])
            .times(..)
            .respond_with(status_code(403).body("<Error><Code>AccessDenied</Code></Error>")),
        );
        let config = |access_key: &str| StacProviderS3Config {
            endpoint: server.url_str("/").trim_end_matches('/').to_owned(),
            access_key: Some(access_key.to_owned()),
            secret_key: Some("mock-secret".to_owned()),
        };
        let first = ScopedGdalPool::for_raster().await.unwrap();
        let second = ScopedGdalPool::for_raster().await.unwrap();
        let path = std::path::PathBuf::from("s3://bucket/data.tif");
        AssetProber::new(first.pool().clone())
            .probe(path.clone(), Some(&config("allowed")), None)
            .await
            .unwrap();
        assert!(
            AssetProber::new(second.pool().clone())
                .probe(path, Some(&config("denied")), None)
                .await
                .is_err()
        );

        let pool = first.pool().clone();
        drop(first);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while pool.clear_caches().await.is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the private pool stops when its query ends");
    }
}
