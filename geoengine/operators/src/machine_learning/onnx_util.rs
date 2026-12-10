use crate::machine_learning::{
    MachineLearningError, MlModelLoadingInfo, MlModelMetadata,
    error::{
        BlockingTask, InvalidInputPixelShape, InvalidInputTensorShape, InvalidOutputPixelShape,
        InvalidOutputType, MetadataModelInputShapeMismatch, MetadataModelInputTypeMismatch,
        MetadataModelOutputShapeMismatch, MultipleInputsNotSupported, Ort, UnsupportedInOutMapping,
        UnsupportedNumberOfOutputAttributes,
    },
};
use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    raster::{GridShape2D, GridSize, RasterDataType},
};
use moka::future::Cache;
use ort::{
    environment::{Environment, GlobalThreadPoolOptions},
    session::{Session, builder::PrepackedWeights},
};
use snafu::{ResultExt, ensure};
use std::{
    num::NonZeroUsize,
    ops::{Deref, DerefMut},
    path::PathBuf,
    sync::{Arc, Mutex, Once},
    time::{Duration, Instant},
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};

/// Limits for running ONNX models, see `[machine_learning]` in `Settings-default.toml`.
#[derive(Clone, Debug)]
pub struct OrtConfig {
    /// Threads of the one ONNX Runtime thread pool that all sessions share, 0 lets ONNX Runtime choose
    pub intra_threads: usize,
    /// How many inferences of one model run at the same time, each in its own session
    pub sessions_per_model: NonZeroUsize,
    /// How many tiles of one query are predicted at the same time
    pub tiles_per_query: NonZeroUsize,
    /// How many models stay loaded
    pub max_cached_models: u64,
    /// How long a model stays loaded without being requested
    pub idle_ttl: Duration,
    /// How often idle models are unloaded, also if nobody uses the cache
    pub sweep_interval: Duration,
}

#[derive(Debug)]
struct Inner {
    environment: OnceCell<Environment>,
    /// The key is the storage path of the model file. Models are only added, never changed, so a path always holds the same model.
    pools: Cache<PathBuf, Arc<SessionPool>>,
    maintenance: Once,
    config: OrtConfig,
}

/// The ONNX Runtime environment of an application and the models it keeps loaded.
///
/// ONNX Runtime allows only one environment per process.
/// Create one `OrtEnvironment` per application and clone it into everything that creates sessions.
/// The environment is created lazily, which avoids initializing ONNX Runtime (and its log output) if no model is used.
#[derive(Clone, Debug)]
pub struct OrtEnvironment(Arc<Inner>);

impl OrtEnvironment {
    pub fn new(config: OrtConfig) -> Self {
        let pools = Cache::builder()
            .max_capacity(config.max_cached_models)
            .time_to_idle(config.idle_ttl)
            // releasing sessions frees the model's memory, which must not block an async worker;
            // a pool still in use is released wherever its last user drops it
            .eviction_listener(|_path, pool, _cause| {
                crate::util::spawn_blocking(move || drop(pool));
            })
            .build();

        Self(Arc::new(Inner {
            environment: OnceCell::new(),
            pools,
            maintenance: Once::new(),
            config,
        }))
    }

    /// Uses an existing ONNX Runtime environment, whose thread pool replaces `config.intra_threads`.
    /// For tests, which need several configurations, but ONNX Runtime allows only one environment per process.
    ///
    /// # Panics
    ///
    /// Never, since the environment of a new `OrtEnvironment` is not set yet.
    pub fn with_environment(config: OrtConfig, environment: Environment) -> Self {
        let this = Self::new(config);
        this.0
            .environment
            .set(environment)
            .expect("the environment of a new `OrtEnvironment` is not set yet");
        this
    }

    /// How many tiles of one query are predicted at the same time
    pub fn tiles_per_query(&self) -> usize {
        self.0.config.tiles_per_query.get()
    }

    /// Returns the environment and creates it on first use.
    pub async fn get(&self) -> Result<&Environment, MachineLearningError> {
        let intra_threads = self.0.config.intra_threads;
        self.0
            .environment
            .get_or_try_init(|| async move { create_ort_environment(intra_threads) })
            .await
    }

    /// Returns the sessions of the model and loads it if it is not loaded yet.
    /// Concurrent callers wait for the same load. A failed load is not kept, so the next caller tries again.
    pub async fn session_pool(
        &self,
        loading_info: &MlModelLoadingInfo,
    ) -> Result<Arc<SessionPool>, Arc<MachineLearningError>> {
        self.0.maintenance.call_once(|| spawn_maintenance(&self.0));

        self.0
            .pools
            .try_get_with(loading_info.storage_path.clone(), async {
                let environment = self.get().await?.clone();
                let loading_info = loading_info.clone();
                let sessions_per_model = self.0.config.sessions_per_model;
                crate::util::spawn_blocking(move || {
                    SessionPool::load(environment, loading_info, sessions_per_model)
                })
                .await
                .context(BlockingTask)?
                .map(Arc::new)
            })
            .await
    }
}

/// Starts the task that unloads idle models.
/// The cache only does this while it is used, but an idle server should free the memory as well.
/// The task only holds a weak reference and ends together with the environment.
fn spawn_maintenance(inner: &Arc<Inner>) {
    let sweep_interval = inner.config.sweep_interval;
    let inner = Arc::downgrade(inner);

    crate::util::spawn(async move {
        loop {
            tokio::time::sleep(sweep_interval).await;

            let Some(inner) = inner.upgrade() else {
                return;
            };
            inner.pools.run_pending_tasks().await;
        }
    });
}

/// Creates an ONNX Runtime environment whose sessions share one thread pool of `intra_threads` threads (0 lets ONNX Runtime choose).
/// Prefer [`OrtEnvironment`], since ONNX Runtime allows only one environment per process.
pub fn create_ort_environment(intra_threads: usize) -> Result<Environment, MachineLearningError> {
    let thread_pool = GlobalThreadPoolOptions::default()
        .with_intra_threads(intra_threads)
        // waiting threads would spin on CPUs that tokio and GDAL need
        .and_then(|options| options.with_spin_control(false))
        .context(Ort)?;

    ort::init()
        .with_global_thread_pool(thread_pool)
        .build()
        .context(Ort)
}

/// The sessions of one model.
///
/// `Session::run` takes `&mut self`, so each concurrent inference needs a session of its own.
/// The pool creates up to `sessions_per_model` sessions on demand and keeps them for the next inferences.
/// The mutex only guards taking and returning a session and is never held across an `.await`;
/// neither `moka` nor `dashmap` hands out exclusive objects.
#[derive(Debug)]
pub struct SessionPool {
    idle: Mutex<Vec<Session>>,
    /// One permit per session, so at most `sessions_per_model` sessions exist and run at the same time
    permits: Arc<Semaphore>,
    /// The sessions of the model share their prepacked weights instead of holding a copy each
    weights: PrepackedWeights,
    environment: Environment,
    loading_info: MlModelLoadingInfo,
}

impl SessionPool {
    /// Creates the pool with its first session, which checks that the model matches its metadata.
    fn load(
        environment: Environment,
        loading_info: MlModelLoadingInfo,
        sessions_per_model: NonZeroUsize,
    ) -> Result<Self, MachineLearningError> {
        let start = Instant::now();
        let weights = PrepackedWeights::new();
        let session =
            load_onnx_model_from_loading_info(&environment, &loading_info, Some(&weights))?;
        check_onnx_model_matches_metadata(&session, &loading_info.metadata)?;

        tracing::info!(
            model = %loading_info.storage_path.display(),
            load_ms = start.elapsed().as_millis(),
            "loaded ONNX model"
        );

        Ok(Self {
            idle: Mutex::new(vec![session]),
            permits: Arc::new(Semaphore::new(sessions_per_model.get())),
            weights,
            environment,
            loading_info,
        })
    }

    /// Returns a session for one inference, and waits while all sessions of the model are in use.
    /// The session returns to the pool when the lease is dropped.
    ///
    /// # Panics
    ///
    /// Never, since the semaphore is never closed and no code panics while holding the lock.
    pub async fn lease(self: &Arc<Self>) -> Result<SessionLease, MachineLearningError> {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("the semaphore is never closed");

        let idle = self
            .idle
            .lock()
            .expect("no code panics while holding the lock")
            .pop();
        let session = match idle {
            Some(session) => session,
            None => {
                let pool = self.clone();
                crate::util::spawn_blocking(move || {
                    load_onnx_model_from_loading_info(
                        &pool.environment,
                        &pool.loading_info,
                        Some(&pool.weights),
                    )
                })
                .await
                .context(BlockingTask)??
            }
        };

        Ok(SessionLease {
            session: Some(session),
            pool: self.clone(),
            _permit: permit,
        })
    }
}

/// A session of a [`SessionPool`], which returns to the pool when dropped.
#[derive(Debug)]
pub struct SessionLease {
    session: Option<Session>,
    pool: Arc<SessionPool>,
    // dropped after `drop` returned the session, so a waiting lease finds it
    _permit: OwnedSemaphorePermit,
}

impl Deref for SessionLease {
    type Target = Session;

    fn deref(&self) -> &Session {
        self.session.as_ref().expect("only taken in drop")
    }
}

impl DerefMut for SessionLease {
    fn deref_mut(&mut self) -> &mut Session {
        self.session.as_mut().expect("only taken in drop")
    }
}

impl Drop for SessionLease {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            self.pool
                .idle
                .lock()
                .expect("no code panics while holding the lock")
                .push(session);
        }
    }
}

/// Creates a session of the model.
/// Sessions created with the same `weights` share their prepacked weights.
pub fn load_onnx_model_from_loading_info(
    ort_environment: &Environment,
    ml_model_loading_info: &MlModelLoadingInfo,
    weights: Option<&PrepackedWeights>,
) -> Result<Session, MachineLearningError> {
    let mut builder = Session::builder(ort_environment).context(Ort)?;
    if let Some(weights) = weights {
        builder = builder
            .with_prepacked_weights(weights)
            .map_err(ort::Error::from)
            .context(Ort)?;
    }
    builder
        .commit_from_file(&ml_model_loading_info.storage_path)
        .context(Ort)
        .inspect_err(|e| {
            tracing::debug!(
                "Could not create ONNX session for {:?}. Error: {}",
                ml_model_loading_info.storage_path.file_name(),
                e
            );
        })
}

pub fn check_model_shape(
    model_metadata: &MlModelMetadata,
    tiling_shape: GridShape2D,
) -> Result<(), MachineLearningError> {
    check_model_input_shape_supported(model_metadata, tiling_shape)?;
    check_model_output_shape_supported(model_metadata, tiling_shape)?;
    check_input_output_mapping_supported(model_metadata)
}

pub fn check_model_input_shape_supported(
    model_metadata: &MlModelMetadata,
    tiling_shape: GridShape2D,
) -> Result<(), MachineLearningError> {
    // check that we can use the model input shape with the operator
    ensure!(
        model_metadata.input_is_single_pixel()
            || model_metadata
                .input_shape
                .yx_matches_tile_shape(&tiling_shape),
        InvalidInputPixelShape {
            tensor_shape: model_metadata.input_shape,
            tiling_shape
        }
    );

    Ok(())
}

pub fn check_model_output_shape_supported(
    model_metadata: &MlModelMetadata,
    tiling_shape: GridShape2D,
) -> Result<(), MachineLearningError> {
    // check that we can use the model output shape with the operator
    ensure!(
        model_metadata.output_is_single_pixel()
            || model_metadata
                .output_shape
                .yx_matches_tile_shape(&tiling_shape),
        InvalidOutputPixelShape {
            tensor_shape: model_metadata.output_shape,
            tiling_shape
        }
    );

    ensure!(
        model_metadata.output_is_single_attribute(),
        UnsupportedNumberOfOutputAttributes {
            output_attributes: model_metadata.num_output_bands()
        }
    );

    Ok(())
}

pub fn check_input_output_mapping_supported(
    model_metadata: &MlModelMetadata,
) -> Result<(), MachineLearningError> {
    ensure!(
        model_metadata.input_shape.axis_size_x() == model_metadata.output_shape.axis_size_x()
            && model_metadata.input_shape.axis_size_y()
                == model_metadata.output_shape.axis_size_y(),
        UnsupportedInOutMapping {
            in_shape: model_metadata.input_shape,
            out_shape: model_metadata.output_shape
        }
    );

    Ok(())
}

pub fn try_onnx_tensor_to_ml_tensorshape_3d(
    tensor_dimensions: &ort::value::Shape,
) -> Result<MlTensorShape3D, MachineLearningError> {
    let td: &[i64] = tensor_dimensions.as_ref();

    match *td {
        [] | [-1..=1] => Ok(MlTensorShape3D {
            x: 1,
            y: 1,
            bands: 1,
        }),
        [bands] | [-1..=1, bands] if bands > 0 => Ok(MlTensorShape3D {
            x: 1,
            y: 1,
            bands: (bands as u32),
        }),
        [x, y] | [-1..=1, x, y] if x > 0 && y > 0 => Ok(MlTensorShape3D {
            x: x as u32,
            y: y as u32,
            bands: 1,
        }),
        [x, y, bands] | [-1..=1, x, y, bands] if x > 0 && y > 0 && bands > 0 => {
            Ok(MlTensorShape3D {
                x: x as u32,
                y: y as u32,
                bands: bands as u32,
            })
        }
        _ => Err(MachineLearningError::InvalidDimensions {
            dimensions: td.to_vec(),
        }),
    }
}

///
/// Check that the session input is a tensor with the dimension specified in the metadata.
///
/// # Panics
///
/// If the input is a tensor but no `tensor_dimension` is provided.
///
pub fn check_onnx_model_input_matches_metadata(
    session: &Session,
    metadata_input: MlTensorShape3D,
    metadata_input_type: RasterDataType,
) -> Result<(), MachineLearningError> {
    let inputs = &session.inputs();
    ensure!(
        inputs.len() == 1,
        MultipleInputsNotSupported {
            num_inputs: inputs.len()
        }
    );

    let input = &inputs[0];

    let (Some(input_tensor_type), Some(tensor_shape)) =
        (input.dtype().tensor_type(), input.dtype().tensor_shape())
    else {
        return Err(MachineLearningError::InvalidInputType {
            input_type: input.dtype().clone(),
        });
    };

    let shape = try_onnx_tensor_to_ml_tensorshape_3d(tensor_shape)?;

    ensure!(
        shape == metadata_input,
        MetadataModelInputShapeMismatch {
            model_dimensions: (*tensor_shape).to_vec(),
            model_shape: shape,
            metadata_shape: metadata_input
        }
    );

    let input_raster_type = try_raster_datatype_from_tensor_element_type(input_tensor_type)?;

    ensure!(
        input_raster_type == metadata_input_type,
        MetadataModelInputTypeMismatch {
            model_tensor_type: input_tensor_type,
            model_raster_type: input_raster_type,
            metadata_type: metadata_input_type
        }
    );

    Ok(())
}

///
/// Check that the session output is a tensor with the dimension speified in the metadata.
///
/// # Panics
///
/// If the output is a tensor but no `tensor_dimension` is provided.
///
pub fn check_onnx_model_output_matches_metadata(
    session: &Session,
    metadata_output: MlTensorShape3D,
    metadata_output_type: RasterDataType,
) -> Result<(), MachineLearningError> {
    let outputs = &session.outputs();

    // we assume that the first output is the one to use
    // TODO: make this configurable?
    let output = &outputs[0];
    ensure!(
        output.dtype().is_tensor(),
        InvalidOutputType {
            output_type: output.dtype().clone()
        }
    );

    let dimensions = output
        .dtype()
        .tensor_shape()
        .expect("input must be a tensor. checked before!");

    let shape = try_onnx_tensor_to_ml_tensorshape_3d(dimensions)?;

    ensure!(
        shape == metadata_output,
        MetadataModelOutputShapeMismatch {
            model_dimensions: (*dimensions).to_vec(),
            model_shape: shape,
            metadata_shape: metadata_output
        }
    );

    let output_tensor_type = output
        .dtype()
        .tensor_type()
        .expect("output must be a tensor. ckecked above!");
    let output_raster_type = try_raster_datatype_from_tensor_element_type(output_tensor_type)?;

    ensure!(
        output_raster_type == metadata_output_type,
        MetadataModelInputTypeMismatch {
            model_tensor_type: output_tensor_type,
            model_raster_type: output_raster_type,
            metadata_type: metadata_output_type
        }
    );

    Ok(())
}

pub fn check_onnx_model_matches_metadata(
    session: &Session,
    model_metadata: &MlModelMetadata,
) -> Result<(), MachineLearningError> {
    check_onnx_model_input_matches_metadata(
        session,
        model_metadata.input_shape,
        model_metadata.input_type,
    )?;
    check_onnx_model_output_matches_metadata(
        session,
        model_metadata.output_shape,
        model_metadata.output_type,
    )
}

pub fn check_model_input_features(
    model_metadata: &MlModelMetadata,
    tiling_shape: GridShape2D,
    num_bands: u32,
) -> Result<(), MachineLearningError> {
    let used_in_shape = if model_metadata.input_is_single_pixel() {
        MlTensorShape3D::new_single_pixel_bands(num_bands)
    } else {
        MlTensorShape3D::new_y_x_bands(
            tiling_shape.axis_size_y() as u32,
            tiling_shape.axis_size_x() as u32,
            num_bands,
        )
    };

    // check that number of input bands fits number of model features
    ensure!(
        model_metadata.input_shape == used_in_shape,
        InvalidInputTensorShape {
            input_shape: used_in_shape,
            model_shape: model_metadata.input_shape
        }
    );

    Ok(())
}

// can't implement `TryFrom` here because `RasterDataType` is in operators crate
pub(crate) fn try_raster_datatype_from_tensor_element_type(
    value: ort::value::TensorElementType,
) -> Result<RasterDataType, MachineLearningError> {
    match value {
        ort::value::TensorElementType::Float32 => Ok(RasterDataType::F32),
        ort::value::TensorElementType::Uint8 | ort::value::TensorElementType::Bool => {
            Ok(RasterDataType::U8)
        }
        ort::value::TensorElementType::Int8 => Ok(RasterDataType::I8),
        ort::value::TensorElementType::Uint16 => Ok(RasterDataType::U16),
        ort::value::TensorElementType::Int16 => Ok(RasterDataType::I16),
        ort::value::TensorElementType::Int32 => Ok(RasterDataType::I32),
        ort::value::TensorElementType::Int64 => Ok(RasterDataType::I64),
        ort::value::TensorElementType::Float64 => Ok(RasterDataType::F64),
        ort::value::TensorElementType::Uint32 => Ok(RasterDataType::U32),
        ort::value::TensorElementType::Uint64 => Ok(RasterDataType::U64),
        _ => Err(MachineLearningError::UnsupportedTensorElementType {
            element_type: value,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine_learning::{MlModelInputNoDataHandling, MlModelOutputNoDataHandling};
    use crate::util::test::{test_ort_config, test_ort_environment};
    use geoengine_datatypes::test_data;
    use std::sync::Weak;

    fn classification_model() -> MlModelLoadingInfo {
        MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
            },
        }
    }

    /// An own cache with `config`, sharing the one ONNX Runtime environment of the tests.
    async fn environment_with(config: OrtConfig) -> OrtEnvironment {
        let environment = test_ort_environment().get().await.unwrap().clone();
        OrtEnvironment::with_environment(config, environment)
    }

    fn one_session_per_model() -> OrtConfig {
        OrtConfig {
            sessions_per_model: NonZeroUsize::MIN,
            ..test_ort_config()
        }
    }

    #[tokio::test]
    async fn it_shares_the_sessions_of_a_model() {
        let environment = environment_with(test_ort_config()).await;
        let model = classification_model();

        let (first, second) = tokio::join!(
            environment.session_pool(&model),
            environment.session_pool(&model)
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        assert!(Arc::ptr_eq(&first, &second));

        let third = environment.session_pool(&model).await.unwrap();
        assert!(Arc::ptr_eq(&first, &third));
    }

    #[tokio::test]
    async fn it_waits_for_a_session_and_reuses_it() {
        let environment = environment_with(one_session_per_model()).await;
        let pool = environment
            .session_pool(&classification_model())
            .await
            .unwrap();

        let first = pool.lease().await.unwrap();
        let first_session = first.inner();

        assert!(
            tokio::time::timeout(Duration::from_millis(100), pool.lease())
                .await
                .is_err(),
            "the only session is in use"
        );

        drop(first);

        let second = pool.lease().await.unwrap();
        assert!(Arc::ptr_eq(&first_session, &second.inner()));
    }

    #[tokio::test]
    async fn it_returns_the_session_of_a_cancelled_task() {
        let environment = environment_with(one_session_per_model()).await;
        let pool = environment
            .session_pool(&classification_model())
            .await
            .unwrap();

        let task_pool = pool.clone();
        let task = tokio::spawn(async move {
            let _lease = task_pool.lease().await.unwrap();
            std::future::pending::<()>().await;
        });
        // the task holds the session
        while pool.permits.available_permits() > 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        tokio::time::timeout(Duration::from_secs(10), pool.lease())
            .await
            .expect("the session of the cancelled task should be back")
            .unwrap();
    }

    #[tokio::test]
    async fn it_retries_after_a_failure() {
        let environment = environment_with(test_ort_config()).await;
        let directory = tempfile::tempdir().unwrap();
        let model = MlModelLoadingInfo {
            storage_path: directory.path().join("model.onnx"),
            ..classification_model()
        };

        assert!(environment.session_pool(&model).await.is_err());

        std::fs::copy(&classification_model().storage_path, &model.storage_path).unwrap();

        assert!(environment.session_pool(&model).await.is_ok());
    }

    #[tokio::test]
    async fn it_rejects_a_model_that_does_not_match_its_metadata() {
        let environment = environment_with(test_ort_config()).await;
        let mut model = classification_model();
        model.metadata.input_shape = MlTensorShape3D::new_single_pixel_bands(3);

        assert!(environment.session_pool(&model).await.is_err());
    }

    #[tokio::test]
    async fn it_unloads_idle_models_without_further_requests() {
        let environment = environment_with(OrtConfig {
            idle_ttl: Duration::from_millis(50),
            sweep_interval: Duration::from_millis(10),
            ..test_ort_config()
        })
        .await;

        let pool = environment
            .session_pool(&classification_model())
            .await
            .unwrap();
        let unloaded: Weak<SessionPool> = Arc::downgrade(&pool);

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            unloaded.upgrade().is_some(),
            "a user keeps the model loaded"
        );

        drop(pool);

        tokio::time::timeout(Duration::from_secs(10), async {
            while unloaded.upgrade().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the model should be unloaded");
    }
}
