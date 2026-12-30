//! A worker that runs the ONNX models of Geo Engine in a process of its own.
//!
//! It speaks a subset of the `KServe` v2 (Open Inference Protocol) REST API, over HTTP/1.1 and HTTP/2 without TLS:
//! - `GET /v2/health/{live,ready}` (no API key)
//! - `POST /v2/repository/models/{name}/load` with the model file in `parameters["file:1/model.onnx"]` (base64)
//! - `POST /v2/repository/models/{name}/unload`
//! - `GET /v2/models/{name}` and `GET /v2/models/{name}/ready`
//! - `POST /v2/models/{name}/infer` with the binary tensor extension (JSON header, then raw little-endian bytes),
//!   answering the requested `outputs` (the first output if none) in their order, each with its own binary part,
//!   and, optionally, Triton's request parameter `timeout` in microseconds, after which the inference ends
//!
//! A busy worker answers `503` with `Retry-After`.
//!
//! Every other route requires `Authorization: Bearer <web.api_key>`.
#![cfg_attr(
    test,
    allow(
        clippy::allow_attributes,
        clippy::allow_attributes_without_reason,
        reason = "exceptions in tests need no explanation"
    )
)]

pub mod settings;

// the protocol's tensor bytes are little-endian, and the worker reads and writes them as they lie in memory
#[cfg(target_endian = "big")]
compile_error!("the inference worker supports little-endian hosts only");

use axum::{
    Router,
    body::{Body, Bytes},
    extract::{self, Request},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use moka::future::Cache;
use ort::{
    environment::{Environment, GlobalThreadPoolOptions},
    session::{RunOptions, Session, builder::PrepackedWeights},
    value::{DynValue, PrimitiveTensorElementType, TensorElementType, TensorRef},
};
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    fmt::Debug,
    net::SocketAddr,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

/// The header of the binary tensor extension that tells the length of the JSON part of a body.
pub const INFERENCE_HEADER_CONTENT_LENGTH: &str = "Inference-Header-Content-Length";

/// Limits of the worker, from its [`settings::Settings`].
#[derive(Clone, Debug)]
pub struct Config {
    /// Clients send it as `Authorization: Bearer <api_key>`
    pub api_key: String,
    /// Threads of the one ONNX Runtime thread pool of all models
    pub intra_threads: usize,
    /// Inferences of one model running at the same time, each in a session of its own
    pub sessions_per_model: usize,
    /// The most rows of one run, for models whose first input dimension is dynamic
    pub rows_per_run: usize,
    /// Memory of the loaded models in MiB, each counted as its file times (`sessions_per_model` + 1)
    pub max_models_mb: u64,
    /// Models loaded at the same time, each holding its base64 body and its decoded file
    pub parallel_loads: usize,
    /// Inference requests in progress at the same time, each holding its input and output
    pub max_in_flight: usize,
    /// How long a request waits for a free slot before it gets `503`
    pub queue_timeout: Duration,
    /// Largest model file, base64-encoded
    pub max_model_bytes: usize,
    /// Largest input of one inference. A request reads its body before it waits for a slot, so memory is bounded
    /// by the number of open requests times this, not by `max_in_flight`.
    pub max_infer_bytes: usize,
    /// HTTP worker threads
    pub http_workers: usize,
}

/// Creates the ONNX Runtime environment, whose sessions share one thread pool.
/// ONNX Runtime allows only one environment per process.
pub fn create_environment(intra_threads: usize) -> ort::Result<Environment> {
    let thread_pool = GlobalThreadPoolOptions::default()
        .with_intra_threads(intra_threads)
        // waiting threads would spin on CPUs that other requests need
        .and_then(|options| options.with_spin_control(false))?;
    ort::init().with_global_thread_pool(thread_pool).build()
}

/// The models of the worker and its limits.
pub struct State {
    environment: Environment,
    models: Cache<String, Arc<Model>>,
    in_flight: Arc<Semaphore>,
    loads: Arc<Semaphore>,
    /// the expected `Authorization` header
    authorization: Vec<u8>,
    config: Config,
}

impl State {
    /// The state of a worker without models. ONNX Runtime allows one `environment` per process.
    pub fn new(config: Config, environment: Environment) -> Self {
        Self {
            environment,
            models: Cache::builder()
                .max_capacity(config.max_models_mb)
                .weigher(|_, model: &Arc<Model>| model.weight_mb)
                .build(),
            in_flight: Arc::new(Semaphore::new(config.max_in_flight)),
            loads: Arc::new(Semaphore::new(config.parallel_loads)),
            authorization: format!("Bearer {}", config.api_key).into_bytes(),
            config,
        }
    }
}

/// The runtime of the worker: `http_workers` threads serve the requests, and inferences and model loads
/// run on its blocking threads.
pub fn runtime(config: &Config) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.http_workers)
        .enable_all()
        .build()
}

/// The HTTP server, which accepts HTTP/1.1 and HTTP/2 without TLS (h2c), and the address it listens on.
pub async fn serve(
    state: State,
    address: &str,
) -> std::io::Result<(
    axum::serve::Serve<tokio::net::TcpListener, Router, Router>,
    SocketAddr,
)> {
    let listener = tokio::net::TcpListener::bind(address).await?;
    let address = listener.local_addr()?;
    Ok((axum::serve(listener, router(Arc::new(state))), address))
}

/// Starts the worker on a free local port in a thread of its own, e.g. for tests of its clients.
#[cfg(feature = "test-util")]
pub fn spawn(config: Config, environment: Environment) -> std::io::Result<SocketAddr> {
    let (sender, receiver) = std::sync::mpsc::channel();
    let runtime = runtime(&config)?;

    std::thread::spawn(move || {
        runtime.block_on(async move {
            match serve(State::new(config, environment), "127.0.0.1:0").await {
                Ok((server, address)) => {
                    let _ = sender.send(Ok(address));
                    let _ = server.await;
                }
                Err(error) => {
                    let _ = sender.send(Err(error));
                }
            }
        });
    });

    receiver
        .recv()
        .map_err(|_| std::io::Error::other("the worker thread ended before it listened"))?
}

/// The API key of [`test_worker`], from `Settings-test.toml`.
#[cfg(feature = "test-util")]
pub const TEST_API_KEY: &str = "test-key";

/// Starts one worker per process on a free local port and returns its address, for tests of its clients.
/// It uses [`TEST_API_KEY`].
///
/// # Panics
///
/// If ONNX Runtime or the worker cannot start.
#[cfg(feature = "test-util")]
pub fn test_worker() -> SocketAddr {
    static ADDRESS: std::sync::OnceLock<SocketAddr> = std::sync::OnceLock::new();

    *ADDRESS.get_or_init(|| {
        let config = settings::Settings::test()
            .config()
            .expect("the test settings should be valid");
        let environment =
            create_environment(config.intra_threads).expect("ONNX Runtime should start in tests");
        spawn(config, environment).expect("the test worker should start")
    })
}

/// The routes of the worker, see the crate documentation.
/// The handlers read the bodies themselves, with the limits of the `Config`.
pub fn router(state: Arc<State>) -> Router {
    Router::new()
        .route("/v2/repository/models/{name}/load", post(load))
        .route("/v2/repository/models/{name}/unload", post(unload))
        .route("/v2/models/{name}", get(metadata))
        .route("/v2/models/{name}/ready", get(ready))
        .route("/v2/models/{name}/infer", post(infer))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_key,
        ))
        .route("/v2/health/live", get(StatusCode::OK))
        .route("/v2/health/ready", get(StatusCode::OK))
        .with_state(state)
}

async fn require_api_key(
    extract::State(state): extract::State<Arc<State>>,
    request: Request,
    next: Next,
) -> Response {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .is_some_and(|value| value.as_bytes() == state.authorization);

    if !authorized {
        return ApiError::new(StatusCode::UNAUTHORIZED, "missing or wrong API key").into_response();
    }
    next.run(request).await
}

/// An error answer in the format of the `KServe` protocol, `{"error": "…"}`.
#[derive(Clone, Debug)]
pub struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    fn not_found(name: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            format!("model `{name}` is not loaded"),
        )
    }

    fn busy() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "all slots are busy, retry later",
        )
    }

    fn onnx(error: &ort::Error) -> Self {
        Self::new(StatusCode::BAD_REQUEST, format!("ONNX Runtime: {error}"))
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl From<tokio::task::JoinError> for ApiError {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            axum::Json(serde_json::json!({ "error": self.message })),
        )
            .into_response();
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            // the longest pause a client should make; a slot may free up any moment
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        response
    }
}

/// A loaded model: its file and the sessions created from it.
struct Model {
    bytes: Arc<[u8]>,
    /// Idle sessions. `Session::run` takes `&mut self`, so each concurrent inference needs a session of its own.
    /// A mutex is sufficient because it protects only brief take/return operations, never inference or session
    /// creation. Requests wait for a free slot on `permits` (up to `queue_timeout`), not on this mutex. A channel
    /// would add queue/ownership machinery without improving the pool: the semaphore limits concurrent checkouts,
    /// and a missing idle session is created on demand.
    sessions: Mutex<Vec<Session>>,
    /// The weights that ONNX Runtime prepacks for its kernels (e.g. of `MatMul` and `Conv`), shared by the sessions
    weights: PrepackedWeights,
    /// One permit per session, so at most `sessions_per_model` sessions exist
    permits: Arc<Semaphore>,
    inputs: Vec<TensorMetadata>,
    outputs: Vec<TensorMetadata>,
    /// The weight in the model cache, see [`model_weight_mb`]
    weight_mb: u32,
}

/// The memory of a model in MiB: its file, kept to create sessions, and a copy of its weights in each session.
fn model_weight_mb(file_bytes: usize, sessions_per_model: usize) -> u64 {
    (file_bytes.div_ceil(1024 * 1024) as u64).saturating_mul(sessions_per_model as u64 + 1)
}

/// A tensor of a model, in the names of the `KServe` protocol: `datatype` is e.g. `FP32`, `-1` in `shape` is a
/// dynamic size.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct TensorMetadata {
    pub name: String,
    pub datatype: String,
    pub shape: Vec<i64>,
}

impl Model {
    /// Creates the first session, which checks that ONNX Runtime can run the model.
    fn new(
        environment: &Environment,
        bytes: Vec<u8>,
        sessions_per_model: usize,
    ) -> Result<Self, ApiError> {
        let weights = PrepackedWeights::new();
        let session = create_session(environment, &bytes, &weights)?;
        let tensor = |outlet: &ort::value::Outlet| {
            Some(TensorMetadata {
                name: outlet.name().to_string(),
                datatype: datatype_name(outlet.dtype().tensor_type()?)?.to_string(),
                shape: outlet.dtype().tensor_shape()?.to_vec(),
            })
        };
        // the model cannot run without any of its inputs, so all of them must be tensors the worker supports
        let inputs = session
            .inputs()
            .iter()
            .map(|outlet| {
                tensor(outlet).ok_or_else(|| {
                    ApiError::bad_request(format!(
                        "input `{}` is no tensor of a supported datatype",
                        outlet.name()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        // only tensors, e.g. classifiers from `skl2onnx` also return a sequence of maps
        let outputs = session.outputs().iter().filter_map(tensor).collect();

        Ok(Self {
            inputs,
            outputs,
            weight_mb: u32::try_from(model_weight_mb(bytes.len(), sessions_per_model))
                .unwrap_or(u32::MAX),
            bytes: bytes.into(),
            sessions: Mutex::new(vec![session]),
            weights,
            permits: Arc::new(Semaphore::new(sessions_per_model)),
        })
    }

    /// Runs one inference on an idle session, or on a new one if all are in use.
    /// The caller holds one of the `permits`.
    fn run(
        &self,
        environment: &Environment,
        run_options: &RunOptions,
        input: &InferInput,
        data: &[u8],
        output_names: &[String],
    ) -> Result<Vec<RunOutput>, ApiError> {
        let idle = self.sessions.lock().expect("no panic while locked").pop();
        let mut session = match idle {
            Some(session) => session,
            None => create_session(environment, &self.bytes, &self.weights)?,
        };

        let result = run_session(&mut session, run_options, input, data, output_names);

        self.sessions
            .lock()
            .expect("no panic while locked")
            .push(session);
        result
    }
}

fn create_session(
    environment: &Environment,
    bytes: &[u8],
    weights: &PrepackedWeights,
) -> Result<Session, ApiError> {
    Session::builder(environment)
        .and_then(|builder| {
            builder
                .with_prepacked_weights(weights)
                .map_err(ort::Error::from)
        })
        .and_then(|mut builder| builder.commit_from_memory(bytes))
        .map_err(|error| ApiError::onnx(&error))
}

fn datatype_name(element_type: TensorElementType) -> Option<&'static str> {
    Some(match element_type {
        TensorElementType::Float32 => "FP32",
        TensorElementType::Float64 => "FP64",
        TensorElementType::Int8 => "INT8",
        TensorElementType::Int16 => "INT16",
        TensorElementType::Int32 => "INT32",
        TensorElementType::Int64 => "INT64",
        TensorElementType::Uint8 => "UINT8",
        TensorElementType::Uint16 => "UINT16",
        TensorElementType::Uint32 => "UINT32",
        TensorElementType::Uint64 => "UINT64",
        TensorElementType::Bool => "BOOL",
        _ => return None,
    })
}

/// Calls `$function::<T>($args)` with the Rust type `T` of a `KServe` datatype.
/// `BOOL` is not supported: `bool` is not `bytemuck::Pod`.
macro_rules! with_datatype {
    ($datatype:expr, $function:ident ( $($args:expr),* )) => {
        match $datatype {
            "FP32" => $function::<f32>($($args),*),
            "FP64" => $function::<f64>($($args),*),
            "INT8" => $function::<i8>($($args),*),
            "INT16" => $function::<i16>($($args),*),
            "INT32" => $function::<i32>($($args),*),
            "INT64" => $function::<i64>($($args),*),
            "UINT8" => $function::<u8>($($args),*),
            "UINT16" => $function::<u16>($($args),*),
            "UINT32" => $function::<u32>($($args),*),
            "UINT64" => $function::<u64>($($args),*),
            other => Err(ApiError::bad_request(format!("datatype {other} is not supported"))),
        }
    };
}

fn datatype_size(datatype: &str) -> Result<usize, ApiError> {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "every arm of the macro returns a `Result`"
    )]
    fn size<T>() -> Result<usize, ApiError> {
        Ok(size_of::<T>())
    }
    with_datatype!(datatype, size())
}

fn run_session(
    session: &mut Session,
    run_options: &RunOptions,
    input: &InferInput,
    data: &[u8],
    output_names: &[String],
) -> Result<Vec<RunOutput>, ApiError> {
    with_datatype!(
        input.datatype.as_str(),
        run_typed(session, run_options, input, data, output_names)
    )
}

/// Copies the bytes into values; the bytes may be unaligned. The caller checked that the length fits.
fn pod_vec<T: bytemuck::Pod>(data: &[u8]) -> Vec<T> {
    let mut values = vec![T::zeroed(); data.len() / size_of::<T>()];
    bytemuck::cast_slice_mut(&mut values).copy_from_slice(data);
    values
}

fn run_typed<T: PrimitiveTensorElementType + bytemuck::Pod + Debug>(
    session: &mut Session,
    run_options: &RunOptions,
    input: &InferInput,
    data: &[u8],
    output_names: &[String],
) -> Result<Vec<RunOutput>, ApiError> {
    // ONNX Runtime reads the request body in place; it is copied only if it lies unaligned in memory
    let values: Cow<[T]> = match bytemuck::try_cast_slice(data) {
        Ok(values) => Cow::Borrowed(values),
        Err(_) => Cow::Owned(pod_vec(data)),
    };
    let tensor = TensorRef::from_array_view((input.shape.clone(), &*values))
        .map_err(|error| ApiError::onnx(&error))?;

    let outputs = session
        .run_with_options(ort::inputs![input.name.as_str() => tensor], run_options)
        .map_err(|error| ApiError::onnx(&error))?;
    output_names
        .iter()
        .map(|output_name| {
            let output = outputs.get(output_name).ok_or_else(|| {
                ApiError::bad_request(format!("the model has no output `{output_name}`"))
            })?;
            let datatype = output
                .dtype()
                .tensor_type()
                .and_then(datatype_name)
                .ok_or_else(|| {
                    ApiError::bad_request(format!("output `{output_name}` is no tensor"))
                })?;
            with_datatype!(datatype, run_output(datatype, output))
        })
        .collect()
}

/// The output of one run, copied out of ONNX Runtime.
fn run_output<T: PrimitiveTensorElementType + bytemuck::Pod>(
    datatype: &'static str,
    value: &DynValue,
) -> Result<RunOutput, ApiError> {
    let (shape, data) = value
        .try_extract_tensor::<T>()
        .map_err(|error| ApiError::onnx(&error))?;
    Ok(RunOutput {
        datatype,
        shape: shape.to_vec(),
        data: bytemuck::cast_slice(data).to_vec(),
    })
}

/// The output of one run of a model.
struct RunOutput {
    datatype: &'static str,
    shape: Vec<i64>,
    data: Vec<u8>,
}

/// Writes the answer's body: the JSON header, then for each output its parts of the blocks of rows one after another.
/// `runs` holds the outputs of each block of rows in the order of `output_names`.
fn answer_body(
    model_name: &str,
    output_names: &[String],
    runs: &[Vec<RunOutput>],
) -> Result<InferOutput, ApiError> {
    let mut headers = Vec::with_capacity(output_names.len());
    for (index, output_name) in output_names.iter().enumerate() {
        let mut blocks = runs.iter().map(|run| &run[index]);
        let first = blocks
            .next()
            .ok_or_else(|| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "no run"))?;
        let mut shape = first.shape.clone();
        let mut data_length = first.data.len();
        for output in blocks {
            // a model whose first input dimension is dynamic keeps it in its output, e.g. one label per pixel
            let fits = output.datatype == first.datatype
                && output.shape.get(1..) == first.shape.get(1..)
                && !shape.is_empty();
            if !fits {
                return Err(ApiError::bad_request(
                    "the outputs of the blocks of rows do not fit together, set `onnx.rows_per_run` above the rows",
                ));
            }
            shape[0] += output.shape[0];
            data_length += output.data.len();
        }
        headers.push(serde_json::json!({
            "name": output_name,
            "datatype": first.datatype,
            "shape": shape,
            "parameters": { "binary_data_size": data_length },
        }));
    }
    let data_length: usize = runs.iter().flatten().map(|output| output.data.len()).sum();

    let mut body = serde_json::to_vec(&serde_json::json!({
        "model_name": model_name,
        "outputs": headers,
    }))
    .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let header_length = body.len();
    body.reserve_exact(data_length);
    for index in 0..output_names.len() {
        for run in runs {
            body.extend_from_slice(&run[index].data);
        }
    }

    Ok(InferOutput {
        header_length,
        body,
    })
}

/// The rows of each run if the request is split along its first dimension: in blocks of `rows_per_run`, if the
/// model declares that dimension dynamic (a batch, e.g. the pixels of a pixel model). ONNX Runtime runs one large
/// batch of a tree ensemble on few cores, but the blocks of it on many.
fn row_blocks(
    model_shape: &[i64],
    shape: &[i64],
    rows_per_run: usize,
) -> Option<Vec<Range<usize>>> {
    let rows = usize::try_from(*shape.first()?).ok()?;
    (model_shape.first() == Some(&-1) && rows > rows_per_run).then(|| {
        (0..rows)
            .step_by(rows_per_run)
            .map(|start| start..(start + rows_per_run).min(rows))
            .collect()
    })
}

/// The runs of a request, see [`row_blocks`]: its input and data, or its blocks of rows.
fn runs(
    model_shape: &[i64],
    input: InferInput,
    data: Bytes,
    rows_per_run: usize,
    outputs: usize,
) -> Result<Vec<(InferInput, Bytes)>, ApiError> {
    let Some(blocks) = row_blocks(model_shape, &input.shape, rows_per_run) else {
        return Ok(vec![(input, data)]);
    };
    // joining the blocks' outputs along their first dimension is wrong for outputs like a count of detections
    if outputs > 1 {
        return Err(ApiError::bad_request(format!(
            "several outputs are supported for at most `onnx.rows_per_run` ({rows_per_run}) rows"
        )));
    }
    let row_bytes = data.len() / blocks.last().map_or(1, |rows| rows.end);
    Ok(blocks
        .into_iter()
        .map(|rows| {
            let mut block = input.clone();
            block.shape[0] = (rows.end - rows.start) as i64;
            (
                block,
                data.slice(rows.start * row_bytes..rows.end * row_bytes),
            )
        })
        .collect())
}

/// The parts of a load request the worker reads; it ignores e.g. `config`.
#[derive(Debug, Deserialize)]
struct LoadRequest<'a> {
    #[serde(borrow, default)]
    parameters: LoadParameters<'a>,
}

#[derive(Debug, Default, Deserialize)]
struct LoadParameters<'a> {
    /// The model file in base64, borrowed from the body
    #[serde(borrow, rename = "file:1/model.onnx")]
    model: Option<Cow<'a, str>>,
}

fn validate_name(name: &str) -> Result<(), ApiError> {
    let valid = !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if valid {
        Ok(())
    } else {
        Err(ApiError::bad_request(
            "model names consist of at most 128 letters, digits, `-`, `_` and `.`",
        ))
    }
}

/// The model file of a load request.
fn model_file(body: &[u8]) -> Result<Vec<u8>, ApiError> {
    let request: LoadRequest = serde_json::from_slice(body)
        .map_err(|error| ApiError::bad_request(format!("invalid load request: {error}")))?;
    let file = request.parameters.model.ok_or_else(|| {
        ApiError::bad_request(
            "the worker has no model repository, send the model as `file:1/model.onnx`",
        )
    })?;
    base64::engine::general_purpose::STANDARD
        .decode(file.as_bytes())
        .map_err(|error| ApiError::bad_request(format!("the model file is no base64: {error}")))
}

async fn load(
    extract::State(state): extract::State<Arc<State>>,
    extract::Path(name): extract::Path<String>,
    body: Body,
) -> Result<StatusCode, ApiError> {
    validate_name(&name)?;

    if state.models.contains_key(&name) {
        return Ok(StatusCode::OK);
    }
    // before the body is read, so that `parallel_loads` bounds the memory of the bodies
    let _loading = acquire(&state.loads, Instant::now() + state.config.queue_timeout).await?;
    if state.models.contains_key(&name) {
        return Ok(StatusCode::OK);
    }

    let body = read_body(body, state.config.max_model_bytes).await?;
    // decoding hundreds of MB takes a second, in which the HTTP thread would stall its other requests
    let bytes = tokio::task::spawn_blocking(move || model_file(&body)).await??;
    let weight_mb = model_weight_mb(bytes.len(), state.config.sessions_per_model);
    if weight_mb > state.config.max_models_mb {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "the model needs {weight_mb} MiB with its sessions, more than `onnx.max_models_mb` ({})",
                state.config.max_models_mb
            ),
        ));
    }

    let span = tracing::info_span!("load_model", model = %name, model_bytes = bytes.len());
    let loader_state = state.clone();
    state
        .models
        .try_get_with(name.clone(), async move {
            let sessions_per_model = loader_state.config.sessions_per_model;
            tokio::task::spawn_blocking(move || {
                let _entered = span.enter();
                Model::new(&loader_state.environment, bytes, sessions_per_model).map(Arc::new)
            })
            .await?
        })
        .await
        .map_err(|error| (*error).clone())?;

    Ok(StatusCode::OK)
}

async fn unload(
    extract::State(state): extract::State<Arc<State>>,
    extract::Path(name): extract::Path<String>,
) -> StatusCode {
    state.models.invalidate(&name).await;
    StatusCode::OK
}

async fn ready(
    extract::State(state): extract::State<Arc<State>>,
    extract::Path(name): extract::Path<String>,
) -> Result<StatusCode, ApiError> {
    if state.models.contains_key(&name) {
        Ok(StatusCode::OK)
    } else {
        Err(ApiError::not_found(&name))
    }
}

async fn metadata(
    extract::State(state): extract::State<Arc<State>>,
    extract::Path(name): extract::Path<String>,
) -> Result<axum::Json<serde_json::Value>, ApiError> {
    let model = state
        .models
        .get(&name)
        .await
        .ok_or_else(|| ApiError::not_found(&name))?;

    Ok(axum::Json(serde_json::json!({
        "name": name,
        "versions": ["1"],
        "platform": "onnxruntime_onnx",
        "inputs": model.inputs,
        "outputs": model.outputs,
    })))
}

#[derive(Debug, Deserialize)]
struct InferRequest {
    inputs: Vec<InferInput>,
    #[serde(default)]
    outputs: Vec<RequestedOutput>,
    #[serde(default)]
    parameters: InferParameters,
}

#[derive(Debug, Default, Deserialize)]
struct InferParameters {
    /// How long the client waits for the answer, in microseconds, as Triton's `timeout` parameter
    timeout: Option<u64>,
}

#[derive(Clone, Debug, Deserialize)]
struct InferInput {
    name: String,
    shape: Vec<i64>,
    datatype: String,
    #[serde(default)]
    parameters: BinaryDataParameters,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct BinaryDataParameters {
    binary_data_size: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct RequestedOutput {
    name: String,
}

/// The body of an answer in the binary tensor format, and the length of its JSON part.
struct InferOutput {
    header_length: usize,
    body: Vec<u8>,
}

/// Waits for a permit until `deadline`, and answers `503` after it.
async fn acquire(
    semaphore: &Arc<Semaphore>,
    deadline: Instant,
) -> Result<OwnedSemaphorePermit, ApiError> {
    tokio::time::timeout_at(deadline, semaphore.clone().acquire_owned())
        .await
        .map_err(|_| ApiError::busy())?
        .map_err(|_| ApiError::busy())
}

/// Ends the inference of a request that ended early; a finished inference ignores it.
struct TerminateOnDrop(Arc<RunOptions>);

impl Drop for TerminateOnDrop {
    fn drop(&mut self) {
        if let Err(error) = self.0.terminate() {
            tracing::warn!("Failed to end an inference: {error}");
        }
    }
}

async fn read_body(body: Body, limit: usize) -> Result<Bytes, ApiError> {
    axum::body::to_bytes(body, limit).await.map_err(|error| {
        // `to_bytes` wraps the limit's error
        if std::error::Error::source(&error)
            .is_some_and(<dyn std::error::Error>::is::<http_body_util::LengthLimitError>)
        {
            ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("the body is larger than {limit} bytes"),
            )
        } else {
            ApiError::bad_request(format!("the body cannot be read: {error}"))
        }
    })
}

/// The input of an inference request, its data, the requested outputs and the parameters, checked against the model.
fn parse_infer_request(
    model: &Model,
    header_length: usize,
    body: &Bytes,
) -> Result<(InferInput, Bytes, Vec<String>, InferParameters), ApiError> {
    if header_length > body.len() {
        return Err(ApiError::bad_request("the body is shorter than its header"));
    }
    let mut infer_request: InferRequest = serde_json::from_slice(&body[..header_length])
        .map_err(|error| ApiError::bad_request(format!("invalid request header: {error}")))?;
    let data = body.slice(header_length..);

    let [input] = <[InferInput; 1]>::try_from(std::mem::take(&mut infer_request.inputs))
        .map_err(|_| ApiError::bad_request("exactly one input is supported"))?;
    let [expected_input] = model.inputs.as_slice() else {
        return Err(ApiError::bad_request("models with one input are supported"));
    };
    if input.name != expected_input.name || input.datatype != expected_input.datatype {
        return Err(ApiError::bad_request(format!(
            "the model expects the input `{}` of {}",
            expected_input.name, expected_input.datatype
        )));
    }
    let elements = input.shape.iter().try_fold(1usize, |product, &dimension| {
        product.checked_mul(usize::try_from(dimension).ok()?)
    });
    let expected_bytes =
        elements.and_then(|elements| elements.checked_mul(datatype_size(&input.datatype).ok()?));
    if expected_bytes != Some(data.len())
        || input
            .parameters
            .binary_data_size
            .is_some_and(|size| size != data.len())
    {
        return Err(ApiError::bad_request(
            "the input data does not match its shape and datatype",
        ));
    }

    let output_names = if infer_request.outputs.is_empty() {
        vec![
            model
                .outputs
                .first()
                .ok_or_else(|| ApiError::bad_request("the model has no tensor output"))?
                .name
                .clone(),
        ]
    } else {
        infer_request
            .outputs
            .into_iter()
            .map(|output| output.name)
            .collect()
    };

    Ok((input, data, output_names, infer_request.parameters))
}

async fn infer(
    extract::State(state): extract::State<Arc<State>>,
    extract::Path(name): extract::Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let model = state
        .models
        .get(&name)
        .await
        .ok_or_else(|| ApiError::not_found(&name))?;

    let header_length: usize = headers
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "only the binary tensor extension is supported, `{INFERENCE_HEADER_CONTENT_LENGTH}` is missing"
            ))
        })?;

    let queued = Instant::now();
    let queue_deadline = queued + state.config.queue_timeout;
    // before the body is read, so that `max_in_flight` bounds the memory of the bodies
    let in_flight = acquire(&state.in_flight, queue_deadline).await?;
    let body = read_body(body, state.config.max_infer_bytes).await?;

    let (input, data, output_names, parameters) =
        parse_infer_request(&model, header_length, &body)?;

    // after it, nobody waits for the answer
    let deadline = parameters
        .timeout
        .map(|timeout| queued + Duration::from_micros(timeout));
    let session_deadline = deadline.map_or(queue_deadline, |deadline| deadline.min(queue_deadline));

    let runs = runs(
        &model.inputs[0].shape,
        input,
        data,
        state.config.rows_per_run,
        output_names.len(),
    )?;

    let span = tracing::debug_span!(
        "inference",
        model = %name,
        input_bytes = body.len() - header_length,
        runs = runs.len(),
        output_bytes = tracing::field::Empty,
    );
    let run_options = Arc::new(RunOptions::new().map_err(|error| ApiError::onnx(&error))?);
    // stops the inference if this request ends before it: at its deadline, or if the client goes away
    let _terminate = TerminateOnDrop(run_options.clone());
    // held until all runs are done, even if the request gets cancelled
    let in_flight = Arc::new(in_flight);
    // each run of the request waits for a session of its own, as a request does
    let output_names = Arc::new(output_names);
    let runs = futures::future::try_join_all(runs.into_iter().map(|(input, data)| {
        let (state, model, run_options) = (state.clone(), model.clone(), run_options.clone());
        let (in_flight, output_names, span) =
            (in_flight.clone(), output_names.clone(), span.clone());
        async move {
            let session_permit = acquire(&model.permits, session_deadline).await?;
            tokio::task::spawn_blocking(move || {
                let _permits = (in_flight, session_permit);
                let _entered = span.enter();
                model.run(
                    &state.environment,
                    &run_options,
                    &input,
                    &data,
                    &output_names,
                )
            })
            .await?
        }
    }));
    let outputs = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, runs)
            .await
            .map_err(|_| ApiError::new(StatusCode::GATEWAY_TIMEOUT, "the request timed out"))?,
        None => runs.await,
    }?;
    let output = answer_body(&name, &output_names, &outputs)?;
    span.record("output_bytes", output.body.len() - output.header_length);

    Ok((
        [
            (
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/octet-stream"),
            ),
            (
                header::HeaderName::from_static("inference-header-content-length"),
                header::HeaderValue::from(output.header_length),
            ),
        ],
        output.body,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::request::Builder;
    use ort::value::Tensor;
    use std::sync::LazyLock;
    use tower::ServiceExt;

    const KEY: &str = "test-key"; // from `Settings-test.toml`

    static ENVIRONMENT: LazyLock<Environment> =
        LazyLock::new(|| create_environment(2).expect("ONNX Runtime should start in tests"));

    fn config() -> Config {
        Config {
            // the tests of a busy worker wait this long
            queue_timeout: Duration::from_millis(200),
            ..settings::Settings::test().config().unwrap()
        }
    }

    fn model_file(file: &str) -> Vec<u8> {
        std::fs::read(format!(
            "{}/../test_data/ml/onnx/{file}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    }

    fn app(state: State) -> (Router, Arc<State>) {
        let state = Arc::new(state);
        (router(state.clone()), state)
    }

    async fn call(app: &Router, request: Request) -> Response {
        app.clone().oneshot(request).await.unwrap()
    }

    async fn body(response: Response) -> Bytes {
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
    }

    fn with_key(request: Builder) -> Builder {
        request.header(header::AUTHORIZATION, format!("Bearer {KEY}"))
    }

    fn load_request(model: &str, bytes: &[u8]) -> Request {
        let body = serde_json::json!({
            "parameters": {
                "config": "{}",
                "file:1/model.onnx": base64::engine::general_purpose::STANDARD.encode(bytes),
            }
        });
        with_key(Request::post(format!("/v2/repository/models/{model}/load")))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// `pixels` are rows of `width` values
    fn infer_request(model: &str, input_name: &str, pixels: &[f32], width: usize) -> Request {
        infer_request_with_outputs(model, input_name, pixels, width, &[])
    }

    fn infer_request_with_outputs(
        model: &str,
        input_name: &str,
        pixels: &[f32],
        width: usize,
        outputs: &[&str],
    ) -> Request {
        let data: &[u8] = bytemuck::cast_slice(pixels);
        let header = serde_json::to_vec(&serde_json::json!({
            "inputs": [{
                "name": input_name,
                "shape": [pixels.len() / width, width],
                "datatype": "FP32",
                "parameters": { "binary_data_size": data.len() },
            }],
            "outputs": outputs.iter().map(|name| serde_json::json!({ "name": name })).collect::<Vec<_>>(),
        }))
        .unwrap();
        let mut body = header.clone();
        body.extend_from_slice(data);

        with_key(Request::post(format!("/v2/models/{model}/infer")))
            .header(INFERENCE_HEADER_CONTENT_LENGTH, header.len())
            .body(Body::from(body))
            .unwrap()
    }

    /// The JSON header and the data of an inference answer
    async fn answer(response: Response) -> (serde_json::Value, Vec<u8>) {
        assert_eq!(response.status(), StatusCode::OK);
        let header_length: usize = response
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = body(response).await;
        (
            serde_json::from_slice(&body[..header_length]).unwrap(),
            body[header_length..].to_vec(),
        )
    }

    async fn metadata(app: &Router, model: &str) -> serde_json::Value {
        let request = with_key(Request::get(format!("/v2/models/{model}")))
            .body(Body::empty())
            .unwrap();
        serde_json::from_slice(&body(call(app, request).await).await).unwrap()
    }

    async fn input_name(app: &Router, model: &str) -> String {
        metadata(app, model).await["inputs"][0]["name"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[tokio::test]
    async fn it_requires_the_api_key_except_for_health() {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));

        let health = call(
            &app,
            Request::get("/v2/health/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(health.status(), StatusCode::OK);

        for authorization in [None, Some("Bearer wrong-key"), Some(KEY)] {
            let mut request = Request::get("/v2/models/classification");
            if let Some(authorization) = authorization {
                request = request.header(header::AUTHORIZATION, authorization);
            }
            let response = call(&app, request.body(Body::empty()).unwrap()).await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn it_runs_a_pushed_model_like_onnx_runtime() {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));
        let bytes = model_file("test_classification.onnx");

        let load = call(&app, load_request("classification", &bytes)).await;
        assert_eq!(load.status(), StatusCode::OK);
        // loading again is a no-op
        let load = call(&app, load_request("classification", &bytes)).await;
        assert_eq!(load.status(), StatusCode::OK);

        let metadata = metadata(&app, "classification").await;
        assert_eq!(metadata["inputs"][0]["datatype"], "FP32");
        assert_eq!(metadata["outputs"][0]["datatype"], "INT64");
        let input_name = metadata["inputs"][0]["name"].as_str().unwrap();

        let pixels = [0.1f32, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8];
        let response = call(
            &app,
            infer_request("classification", input_name, &pixels, 2),
        )
        .await;
        let (header, data) = answer(response).await;
        assert_eq!(header["outputs"][0]["datatype"], "INT64");
        let labels: Vec<i64> = pod_vec(&data);

        let mut session = Session::builder(&ENVIRONMENT)
            .unwrap()
            .commit_from_memory(&bytes)
            .unwrap();
        let outputs = session
            .run(ort::inputs![input_name => Tensor::from_array(([4i64, 2], pixels.to_vec())).unwrap()])
            .unwrap();
        let (_, expected) = outputs[0].try_extract_tensor::<i64>().unwrap();
        assert_eq!(labels, expected);
    }

    /// Pushes `file` as `model`, runs `pixels` (rows of `width` values) and returns the output bytes.
    async fn predict(file: &str, model: &str, pixels: &[f32], width: usize) -> Vec<u8> {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));
        let load = call(&app, load_request(model, &model_file(file))).await;
        assert_eq!(load.status(), StatusCode::OK);
        let input_name = input_name(&app, model).await;
        let response = call(&app, infer_request(model, &input_name, pixels, width)).await;
        answer(response).await.1
    }

    #[tokio::test]
    async fn it_classifies() {
        let pixels = [0.1f32, 0.2, 0.2, 0.3, 0.2, 0.2, 0.3, 0.1];
        let labels: Vec<i64> =
            pod_vec(&predict("test_classification.onnx", "classification", &pixels, 2).await);
        assert_eq!(labels, [33, 33, 42, 42]);
    }

    #[tokio::test]
    async fn it_regresses() {
        let pixels = [
            0.1f32, 0.1, 0.2, 0.1, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.2, 0.1,
        ];
        let values: Vec<f32> =
            pod_vec(&predict("test_regression.onnx", "regression", &pixels, 3).await);
        for (value, expected) in values.iter().zip([0.4f32, 0.5, 0.6, 0.5]) {
            assert!((value - expected).abs() < 1e-6, "{values:?}");
        }
        assert_eq!(values.len(), 4);
    }

    #[tokio::test]
    async fn it_answers_the_requested_outputs_in_their_order() {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));
        let load = call(
            &app,
            load_request("two_outputs", &model_file("test_two_outputs.onnx")),
        )
        .await;
        assert_eq!(load.status(), StatusCode::OK);

        // the rows whose first value is greater than the second, and their indices
        let pixels = [0.2f32, 0.1, 0.1, 0.2, 0.3, 0.1];
        let response = call(
            &app,
            infer_request_with_outputs("two_outputs", "X", &pixels, 2, &["rows", "indices"]),
        )
        .await;
        let (header, data) = answer(response).await;
        assert_eq!(
            header["outputs"],
            serde_json::json!([
                { "name": "rows", "datatype": "FP32", "shape": [2, 2], "parameters": { "binary_data_size": 16 } },
                { "name": "indices", "datatype": "INT64", "shape": [2], "parameters": { "binary_data_size": 16 } },
            ])
        );
        assert_eq!(pod_vec::<f32>(&data[..16]), [0.2, 0.1, 0.3, 0.1]);
        assert_eq!(pod_vec::<i64>(&data[16..]), [0, 2]);

        // 4 rows run in blocks of 3 and 1
        let response = call(
            &app,
            infer_request_with_outputs(
                "two_outputs",
                "X",
                &[pixels.as_slice(), &[0.5, 0.4]].concat(),
                2,
                &["rows", "indices"],
            ),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error = body(response).await;
        assert!(
            String::from_utf8_lossy(&error).contains("several outputs"),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn it_rejects_models_with_inputs_it_cannot_feed() {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));
        let load = call(
            &app,
            load_request("fp16", &model_file("test_fp16_input.onnx")),
        )
        .await;
        assert_eq!(load.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn it_rejects_unknown_models_and_short_bodies() {
        let (app, _) = app(State::new(config(), ENVIRONMENT.clone()));

        let unknown = call(&app, infer_request("classification", "x", &[0.0, 0.0], 2)).await;
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

        call(
            &app,
            load_request("classification", &model_file("test_classification.onnx")),
        )
        .await;
        let input_name = input_name(&app, "classification").await;

        // the header promises two pixels, but the body has one
        let header = serde_json::to_vec(&serde_json::json!({
            "inputs": [{ "name": input_name, "shape": [2, 2], "datatype": "FP32" }],
        }))
        .unwrap();
        let mut body = header.clone();
        body.extend_from_slice(bytemuck::cast_slice(&[0.0f32, 0.0]));
        let short = call(
            &app,
            with_key(Request::post("/v2/models/classification/infer"))
                .header(INFERENCE_HEADER_CONTENT_LENGTH, header.len())
                .body(Body::from(body))
                .unwrap(),
        )
        .await;
        assert_eq!(short.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn it_answers_busy_when_all_sessions_are_in_use() {
        let (app, state) = app(State::new(
            Config {
                sessions_per_model: 1,
                ..config()
            },
            ENVIRONMENT.clone(),
        ));
        call(
            &app,
            load_request("classification", &model_file("test_classification.onnx")),
        )
        .await;
        let input_name = input_name(&app, "classification").await;

        let model = state.models.get("classification").await.unwrap();
        let busy_session = model.permits.clone().acquire_owned().await.unwrap();

        let response = call(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");

        drop(busy_session);
        let response = call(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn it_admits_requests_before_it_reads_their_bodies() {
        let (app, state) = app(State::new(config(), ENVIRONMENT.clone()));
        call(
            &app,
            load_request("classification", &model_file("test_classification.onnx")),
        )
        .await;
        let input_name = input_name(&app, "classification").await;

        let all_slots = state
            .in_flight
            .clone()
            .acquire_many_owned(state.config.max_in_flight as u32)
            .await
            .unwrap();
        let response = call(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        let all_loads = state.loads.clone().acquire_owned().await.unwrap();
        let response = call(
            &app,
            load_request("regression", &model_file("test_regression.onnx")),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        drop((all_slots, all_loads));
        let response = call(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn it_rejects_models_beyond_its_memory() {
        // the file is less than 1 MiB, so the model weighs 1 MiB times (2 sessions + 1)
        let (app, _) = app(State::new(
            Config {
                max_models_mb: 2,
                ..config()
            },
            ENVIRONMENT.clone(),
        ));
        let response = call(
            &app,
            load_request("classification", &model_file("test_classification.onnx")),
        )
        .await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn it_rejects_bodies_beyond_its_limit() {
        let (app, _) = app(State::new(
            Config {
                max_model_bytes: 16,
                ..config()
            },
            ENVIRONMENT.clone(),
        ));
        let response = call(
            &app,
            load_request("classification", &model_file("test_classification.onnx")),
        )
        .await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn it_splits_only_dynamic_first_dimensions() {
        assert_eq!(
            row_blocks(&[-1, 4], &[7, 4], 3),
            Some(vec![0..3, 3..6, 6..7])
        );
        assert_eq!(row_blocks(&[-1, 4], &[3, 4], 3), None);
        assert_eq!(row_blocks(&[7, 4], &[7, 4], 3), None);
        assert_eq!(row_blocks(&[1, -1, -1, 4], &[1, 512, 512, 4], 3), None);
    }

    #[tokio::test]
    async fn it_ends_inferences_that_were_terminated() {
        let model = Model::new(&ENVIRONMENT, model_file("test_classification.onnx"), 1).unwrap();
        let input = InferInput {
            name: model.inputs[0].name.clone(),
            shape: vec![1, 2],
            datatype: "FP32".to_string(),
            parameters: BinaryDataParameters::default(),
        };
        let data: &[u8] = bytemuck::cast_slice(&[0.1f32, 0.2]);
        let output_names = [model.outputs[0].name.clone()];

        let terminated = RunOptions::new().unwrap();
        terminated.terminate().unwrap();
        assert!(
            model
                .run(&ENVIRONMENT, &terminated, &input, data, &output_names)
                .is_err()
        );
        // the session is back and runs the next inference
        let run_options = RunOptions::new().unwrap();
        assert!(
            model
                .run(&ENVIRONMENT, &run_options, &input, data, &output_names)
                .is_ok()
        );
        assert_eq!(model.sessions.lock().unwrap().len(), 1);
    }
}
