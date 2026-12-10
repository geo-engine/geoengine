//! A worker that runs the ONNX models of Geo Engine in a process of its own.
//!
//! It speaks a subset of the `KServe` v2 (Open Inference Protocol) REST API, over HTTP/1.1 and HTTP/2 without TLS:
//! - `GET /v2/health/{live,ready}` (no API key)
//! - `POST /v2/repository/models/{name}/load` with the model file in `parameters["file:1/model.onnx"]` (base64)
//! - `POST /v2/repository/models/{name}/unload`
//! - `GET /v2/models/{name}` and `GET /v2/models/{name}/ready`
//! - `POST /v2/models/{name}/infer` with the binary tensor extension (JSON header, then raw little-endian bytes)
//!
//! Every other route requires `Authorization: Bearer <API_KEY>`.

use actix_web::{
    App, HttpRequest, HttpResponse, HttpServer, ResponseError,
    body::MessageBody,
    dev::{Server, ServiceRequest, ServiceResponse},
    http::StatusCode,
    middleware::{Next, from_fn},
    web,
};
use base64::Engine;
use crossbeam_queue::ArrayQueue;
use moka::future::Cache;
use ort::{
    environment::{Environment, GlobalThreadPoolOptions},
    session::Session,
    value::{DynValue, PrimitiveTensorElementType, TensorElementType, TensorRef},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow, collections::HashMap, fmt::Debug, net::SocketAddr, str::FromStr, sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

/// The header of the binary tensor extension that tells the length of the JSON part of a body.
pub const INFERENCE_HEADER_CONTENT_LENGTH: &str = "Inference-Header-Content-Length";

/// Limits of the worker, read from environment variables by [`Config::from_env`].
#[derive(Clone, Debug)]
pub struct Config {
    /// Clients send it as `Authorization: Bearer <api_key>`
    pub api_key: String,
    /// Threads of the one ONNX Runtime thread pool of all models, 0 lets ONNX Runtime choose
    pub intra_threads: usize,
    /// Inferences of one model running at the same time, each in a session of its own
    pub sessions_per_model: usize,
    /// Models kept loaded
    pub max_models: u64,
    /// Inference requests in progress at the same time, each holding its input and output
    pub max_in_flight: usize,
    /// How long a request waits for a free slot before it gets `503`
    pub queue_timeout: Duration,
    /// Largest model file, base64-encoded
    pub max_model_bytes: usize,
    /// Largest input of one inference. A request reads its body before it waits for a slot, so memory is bounded
    /// by the number of open requests times this, not by `max_in_flight`.
    pub max_infer_bytes: usize,
    /// HTTP worker threads, 0 for one per core
    pub http_workers: usize,
}

impl Config {
    /// Reads the configuration from environment variables. Only `API_KEY` is required.
    pub fn from_env() -> Result<Self, String> {
        let api_key = std::env::var("API_KEY").unwrap_or_default();
        if api_key.is_empty() {
            return Err("API_KEY must be set, the worker does not run without one".to_string());
        }

        Ok(Self {
            api_key,
            intra_threads: env_or("INTRA_THREADS", 0)?,
            sessions_per_model: env_or("SESSIONS_PER_MODEL", 4)?,
            max_models: env_or("MAX_MODELS", 16)?,
            max_in_flight: env_or("MAX_IN_FLIGHT", 64)?,
            queue_timeout: Duration::from_millis(env_or("QUEUE_TIMEOUT_MS", 30_000)?),
            max_model_bytes: env_or::<usize>("MAX_MODEL_MB", 512)? * 1024 * 1024,
            max_infer_bytes: env_or::<usize>("MAX_INFER_MB", 64)? * 1024 * 1024,
            http_workers: env_or("HTTP_WORKERS", 0)?,
        })
    }
}

fn env_or<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| format!("{name} has an invalid value `{value}`")),
        Err(_) => Ok(default),
    }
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
    /// SHA-256 of the expected `Authorization` header, so that comparing it takes the same time for every key
    authorization_digest: Vec<u8>,
    config: Config,
}

impl State {
    /// The state of a worker without models. ONNX Runtime allows one `environment` per process.
    pub fn new(config: Config, environment: Environment) -> Self {
        Self {
            environment,
            models: Cache::builder().max_capacity(config.max_models).build(),
            in_flight: Arc::new(Semaphore::new(config.max_in_flight)),
            authorization_digest: Sha256::digest(format!("Bearer {}", config.api_key)).to_vec(),
            config,
        }
    }
}

/// Starts the HTTP server, which accepts HTTP/1.1 and HTTP/2 without TLS (h2c, detected by `bind`).
pub fn serve(state: State, address: &str) -> std::io::Result<(Server, Vec<SocketAddr>)> {
    let http_workers = state.config.http_workers;
    let max_model_bytes = state.config.max_model_bytes;
    let max_infer_bytes = state.config.max_infer_bytes;
    let state = web::Data::new(state);

    let mut server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            // `infer` reads raw bytes, `load` reads JSON
            .app_data(web::PayloadConfig::new(max_infer_bytes))
            .app_data(web::JsonConfig::default().limit(max_model_bytes))
            .configure(routes)
    });
    if http_workers > 0 {
        server = server.workers(http_workers);
    }
    let server = server.bind(address)?;
    let addresses = server.addrs();

    Ok((server.run(), addresses))
}

/// Starts the worker on a free local port in a thread of its own, e.g. for tests of its clients.
#[cfg(feature = "test-util")]
pub fn spawn(config: Config, environment: Environment) -> std::io::Result<SocketAddr> {
    let (sender, receiver) = std::sync::mpsc::channel();

    std::thread::spawn(move || {
        actix_rt::System::new().block_on(async move {
            match serve(State::new(config, environment), "127.0.0.1:0") {
                Ok((server, addresses)) => {
                    let _ = sender.send(Ok(addresses[0]));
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

/// The API key of [`test_worker`].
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
        let config = Config {
            api_key: TEST_API_KEY.to_string(),
            intra_threads: 2,
            sessions_per_model: 2,
            max_models: 8,
            max_in_flight: 16,
            queue_timeout: Duration::from_secs(10),
            max_model_bytes: 64 * 1024 * 1024,
            max_infer_bytes: 64 * 1024 * 1024,
            http_workers: 2,
        };
        let environment =
            create_environment(config.intra_threads).expect("ONNX Runtime should start in tests");
        spawn(config, environment).expect("the test worker should start")
    })
}

/// The routes of the worker, see the crate documentation.
pub fn routes(config: &mut web::ServiceConfig) {
    config
        .service(
            web::scope("/v2/health")
                .route("/live", web::get().to(HttpResponse::Ok))
                .route("/ready", web::get().to(HttpResponse::Ok)),
        )
        .service(
            web::scope("/v2")
                .wrap(from_fn(require_api_key))
                .route("/repository/models/{name}/load", web::post().to(load))
                .route("/repository/models/{name}/unload", web::post().to(unload))
                .route("/models/{name}", web::get().to(metadata))
                .route("/models/{name}/ready", web::get().to(ready))
                .route("/models/{name}/infer", web::post().to(infer)),
        );
}

async fn require_api_key(
    request: ServiceRequest,
    next: Next<impl MessageBody>,
) -> Result<ServiceResponse<impl MessageBody>, actix_web::Error> {
    let state = request
        .app_data::<web::Data<State>>()
        .expect("the app has the state");
    let authorized = request
        .headers()
        .get(actix_web::http::header::AUTHORIZATION)
        .is_some_and(|value| {
            Sha256::digest(value.as_bytes()).as_slice() == state.authorization_digest
        });

    if !authorized {
        return Err(ApiError::new(StatusCode::UNAUTHORIZED, "missing or wrong API key").into());
    }
    next.call(request).await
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

impl ResponseError for ApiError {
    fn status_code(&self) -> StatusCode {
        self.status
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status).json(serde_json::json!({ "error": self.message }))
    }
}

/// A loaded model: its file and the sessions created from it.
struct Model {
    bytes: Arc<[u8]>,
    /// Idle sessions. `Session::run` takes `&mut self`, so each concurrent inference needs a session of its own.
    sessions: ArrayQueue<Session>,
    /// One permit per session, so at most `sessions_per_model` sessions exist
    permits: Arc<Semaphore>,
    inputs: Vec<TensorMetadata>,
    outputs: Vec<TensorMetadata>,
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
        let session = create_session(environment, &bytes)?;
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

        let sessions = ArrayQueue::new(sessions_per_model.max(1));
        // cannot be full: it is new
        let _ = sessions.push(session);

        Ok(Self {
            inputs,
            outputs,
            bytes: bytes.into(),
            sessions,
            permits: Arc::new(Semaphore::new(sessions_per_model)),
        })
    }

    /// Runs one inference on an idle session, or on a new one if all are in use.
    /// The caller holds one of the `permits`.
    fn run(
        &self,
        environment: &Environment,
        model_name: &str,
        input: &InferInput,
        data: &[u8],
        output_name: &str,
    ) -> Result<InferOutput, ApiError> {
        let mut session = match self.sessions.pop() {
            Some(session) => session,
            None => create_session(environment, &self.bytes)?,
        };

        let result = run_session(&mut session, model_name, input, data, output_name);

        // cannot be full: each session outside the queue holds one of the `permits`
        let _ = self.sessions.push(session);
        result
    }
}

fn create_session(environment: &Environment, bytes: &[u8]) -> Result<Session, ApiError> {
    Session::builder(environment)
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
    #[allow(clippy::unnecessary_wraps)] // every arm of the macro returns a `Result`
    fn size<T>() -> Result<usize, ApiError> {
        Ok(size_of::<T>())
    }
    with_datatype!(datatype, size())
}

// shortcut: the bytes are read and written as little-endian, which is what the protocol defines, but only correct on
// little-endian hosts (x86, ARM); swap bytes when a big-endian host is needed.
fn run_session(
    session: &mut Session,
    model_name: &str,
    input: &InferInput,
    data: &[u8],
    output_name: &str,
) -> Result<InferOutput, ApiError> {
    with_datatype!(
        input.datatype.as_str(),
        run_typed(session, model_name, input, data, output_name)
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
    model_name: &str,
    input: &InferInput,
    data: &[u8],
    output_name: &str,
) -> Result<InferOutput, ApiError> {
    // ONNX Runtime reads the request body in place; it is copied only if it lies unaligned in memory
    let values: Cow<[T]> = match bytemuck::try_cast_slice(data) {
        Ok(values) => Cow::Borrowed(values),
        Err(_) => Cow::Owned(pod_vec(data)),
    };
    let tensor = TensorRef::from_array_view((input.shape.clone(), &*values))
        .map_err(|error| ApiError::onnx(&error))?;

    let outputs = session
        .run(ort::inputs![input.name.as_str() => tensor])
        .map_err(|error| ApiError::onnx(&error))?;
    let output = outputs
        .get(output_name)
        .ok_or_else(|| ApiError::bad_request(format!("the model has no output `{output_name}`")))?;
    let datatype = output
        .dtype()
        .tensor_type()
        .and_then(datatype_name)
        .ok_or_else(|| ApiError::bad_request(format!("output `{output_name}` is no tensor")))?;

    with_datatype!(
        datatype,
        infer_output(model_name, output_name, datatype, output)
    )
}

/// Writes the answer's body: the JSON header, then the output's bytes, which are copied once.
fn infer_output<T: PrimitiveTensorElementType + bytemuck::Pod>(
    model_name: &str,
    output_name: &str,
    datatype: &str,
    value: &DynValue,
) -> Result<InferOutput, ApiError> {
    let (shape, data) = value
        .try_extract_tensor::<T>()
        .map_err(|error| ApiError::onnx(&error))?;
    let data: &[u8] = bytemuck::cast_slice(data);

    let mut body = serde_json::to_vec(&serde_json::json!({
        "model_name": model_name,
        "outputs": [{
            "name": output_name,
            "datatype": datatype,
            "shape": shape.to_vec(),
            "parameters": { "binary_data_size": data.len() },
        }],
    }))
    .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let header_length = body.len();
    body.reserve_exact(data.len());
    body.extend_from_slice(data);

    Ok(InferOutput {
        header_length,
        body,
    })
}

#[derive(Debug, Deserialize)]
struct LoadRequest {
    #[serde(default)]
    parameters: HashMap<String, serde_json::Value>,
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

async fn load(
    state: web::Data<State>,
    name: web::Path<String>,
    request: web::Json<LoadRequest>,
) -> Result<HttpResponse, ApiError> {
    let name = name.into_inner();
    validate_name(&name)?;

    if state.models.contains_key(&name) {
        return Ok(HttpResponse::Ok().finish());
    }

    let file = request
        .parameters
        .iter()
        .find(|(key, _)| {
            key.starts_with("file:")
                && std::path::Path::new(key)
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("onnx"))
        })
        .and_then(|(_, value)| value.as_str())
        .ok_or_else(|| {
            ApiError::bad_request(
                "the worker has no model repository, send the model as `file:1/model.onnx`",
            )
        })?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(file)
        .map_err(|error| ApiError::bad_request(format!("the model file is no base64: {error}")))?;

    let span = tracing::info_span!("load_model", model = %name, model_bytes = bytes.len());
    let loader_state = state.clone();
    state
        .models
        .try_get_with(name.clone(), async move {
            let sessions_per_model = loader_state.config.sessions_per_model;
            web::block(move || {
                let _entered = span.enter();
                Model::new(&loader_state.environment, bytes, sessions_per_model).map(Arc::new)
            })
            .await
            .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        })
        .await
        .map_err(|error| (*error).clone())?;

    Ok(HttpResponse::Ok().finish())
}

async fn unload(state: web::Data<State>, name: web::Path<String>) -> HttpResponse {
    state.models.invalidate(name.as_str()).await;
    HttpResponse::Ok().finish()
}

async fn ready(state: web::Data<State>, name: web::Path<String>) -> Result<HttpResponse, ApiError> {
    if state.models.contains_key(name.as_str()) {
        Ok(HttpResponse::Ok().finish())
    } else {
        Err(ApiError::not_found(&name))
    }
}

async fn metadata(
    state: web::Data<State>,
    name: web::Path<String>,
) -> Result<HttpResponse, ApiError> {
    let model = state
        .models
        .get(name.as_str())
        .await
        .ok_or_else(|| ApiError::not_found(&name))?;

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "name": name.as_str(),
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
}

#[derive(Debug, Deserialize)]
struct InferInput {
    name: String,
    shape: Vec<i64>,
    datatype: String,
    #[serde(default)]
    parameters: BinaryDataParameters,
}

#[derive(Debug, Default, Deserialize)]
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

async fn infer(
    state: web::Data<State>,
    name: web::Path<String>,
    request: HttpRequest,
    body: web::Bytes,
) -> Result<HttpResponse, ApiError> {
    let model = state
        .models
        .get(name.as_str())
        .await
        .ok_or_else(|| ApiError::not_found(&name))?;

    let header_length: usize = request
        .headers()
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .ok_or_else(|| {
            ApiError::bad_request(format!(
                "only the binary tensor extension is supported, `{INFERENCE_HEADER_CONTENT_LENGTH}` is missing"
            ))
        })?;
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

    let output_name = match infer_request.outputs.first() {
        Some(output) => output.name.clone(),
        None => model
            .outputs
            .first()
            .ok_or_else(|| ApiError::bad_request("the model has no tensor output"))?
            .name
            .clone(),
    };

    let queued = Instant::now();
    let deadline = queued + state.config.queue_timeout;
    let in_flight = acquire(&state.in_flight, deadline).await?;
    let session_permit = acquire(&model.permits, deadline).await?;

    let span = tracing::debug_span!(
        "inference",
        model = %name,
        input_bytes = data.len(),
        output_bytes = tracing::field::Empty,
        // how long the request waited for a free slot
        queue_ms = u64::try_from(queued.elapsed().as_millis()).unwrap_or(u64::MAX),
    );
    let blocking_state = state.clone();
    let output = web::block(move || {
        // held until the inference is done, even if the request gets cancelled
        let _permits = (in_flight, session_permit);
        let _entered = span.enter();
        let output = model.run(
            &blocking_state.environment,
            &name,
            &input,
            &data,
            &output_name,
        )?;
        span.record("output_bytes", output.body.len() - output.header_length);
        Ok::<_, ApiError>(output)
    })
    .await
    .map_err(|error| ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))??;

    Ok(HttpResponse::Ok()
        .content_type("application/octet-stream")
        .insert_header((INFERENCE_HEADER_CONTENT_LENGTH, output.header_length))
        .body(output.body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::test;
    use ort::value::Tensor;
    use std::sync::LazyLock;

    const KEY: &str = "test-key";

    static ENVIRONMENT: LazyLock<Environment> =
        LazyLock::new(|| create_environment(2).expect("ONNX Runtime should start in tests"));

    fn config() -> Config {
        Config {
            api_key: KEY.to_string(),
            intra_threads: 2,
            sessions_per_model: 2,
            max_models: 4,
            max_in_flight: 8,
            queue_timeout: Duration::from_millis(200),
            max_model_bytes: 64 * 1024 * 1024,
            max_infer_bytes: 64 * 1024 * 1024,
            http_workers: 1,
        }
    }

    fn model_file(file: &str) -> Vec<u8> {
        std::fs::read(format!(
            "{}/../test_data/ml/onnx/{file}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap()
    }

    async fn app(
        state: web::Data<State>,
    ) -> impl actix_web::dev::Service<
        actix_http::Request,
        Response = ServiceResponse,
        Error = actix_web::Error,
    > {
        test::init_service(App::new().app_data(state).configure(routes)).await
    }

    fn with_key(request: test::TestRequest) -> test::TestRequest {
        request.insert_header(("Authorization", format!("Bearer {KEY}")))
    }

    fn load_request(model: &str, bytes: &[u8]) -> test::TestRequest {
        with_key(test::TestRequest::post().uri(&format!("/v2/repository/models/{model}/load")))
            .set_json(serde_json::json!({
                "parameters": {
                    "config": "{}",
                    "file:1/model.onnx": base64::engine::general_purpose::STANDARD.encode(bytes),
                }
            }))
    }

    /// `pixels` are rows of `width` values
    fn infer_request(
        model: &str,
        input_name: &str,
        pixels: &[f32],
        width: usize,
    ) -> test::TestRequest {
        let data: &[u8] = bytemuck::cast_slice(pixels);
        let header = serde_json::to_vec(&serde_json::json!({
            "inputs": [{
                "name": input_name,
                "shape": [pixels.len() / width, width],
                "datatype": "FP32",
                "parameters": { "binary_data_size": data.len() },
            }],
        }))
        .unwrap();
        let mut body = header.clone();
        body.extend_from_slice(data);

        with_key(test::TestRequest::post().uri(&format!("/v2/models/{model}/infer")))
            .insert_header((INFERENCE_HEADER_CONTENT_LENGTH, header.len()))
            .set_payload(body)
    }

    /// The JSON header and the data of an inference answer
    async fn answer(response: ServiceResponse) -> (serde_json::Value, Vec<u8>) {
        assert_eq!(response.status(), StatusCode::OK);
        let header_length: usize = response
            .headers()
            .get(INFERENCE_HEADER_CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = test::read_body(response).await;
        (
            serde_json::from_slice(&body[..header_length]).unwrap(),
            body[header_length..].to_vec(),
        )
    }

    async fn input_name(
        app: &impl actix_web::dev::Service<
            actix_http::Request,
            Response = ServiceResponse,
            Error = actix_web::Error,
        >,
        model: &str,
    ) -> String {
        let metadata: serde_json::Value = test::call_and_read_body_json(
            app,
            with_key(test::TestRequest::get().uri(&format!("/v2/models/{model}"))).to_request(),
        )
        .await;
        metadata["inputs"][0]["name"].as_str().unwrap().to_string()
    }

    #[actix_web::test]
    async fn it_requires_the_api_key_except_for_health() {
        let app = app(web::Data::new(State::new(config(), ENVIRONMENT.clone()))).await;

        let health = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/v2/health/ready")
                .to_request(),
        )
        .await;
        assert_eq!(health.status(), StatusCode::OK);

        for authorization in [None, Some("Bearer wrong-key"), Some(KEY)] {
            let mut request = test::TestRequest::get().uri("/v2/models/classification");
            if let Some(authorization) = authorization {
                request = request.insert_header(("Authorization", authorization));
            }
            let response = test::try_call_service(&app, request.to_request()).await;
            let status = match response {
                Ok(response) => response.status(),
                Err(error) => error.as_response_error().status_code(),
            };
            assert_eq!(status, StatusCode::UNAUTHORIZED);
        }
    }

    #[actix_web::test]
    async fn it_runs_a_pushed_model_like_onnx_runtime() {
        let app = app(web::Data::new(State::new(config(), ENVIRONMENT.clone()))).await;
        let bytes = model_file("test_classification.onnx");

        let load =
            test::call_service(&app, load_request("classification", &bytes).to_request()).await;
        assert_eq!(load.status(), StatusCode::OK);
        // loading again is a no-op
        let load =
            test::call_service(&app, load_request("classification", &bytes).to_request()).await;
        assert_eq!(load.status(), StatusCode::OK);

        let metadata: serde_json::Value = test::call_and_read_body_json(
            &app,
            with_key(test::TestRequest::get().uri("/v2/models/classification")).to_request(),
        )
        .await;
        assert_eq!(metadata["inputs"][0]["datatype"], "FP32");
        assert_eq!(metadata["outputs"][0]["datatype"], "INT64");
        let input_name = metadata["inputs"][0]["name"].as_str().unwrap();

        let pixels = [0.1f32, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8];
        let response = test::call_service(
            &app,
            infer_request("classification", input_name, &pixels, 2).to_request(),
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
        let app = app(web::Data::new(State::new(config(), ENVIRONMENT.clone()))).await;
        let load =
            test::call_service(&app, load_request(model, &model_file(file)).to_request()).await;
        assert_eq!(load.status(), StatusCode::OK);
        let input_name = input_name(&app, model).await;
        let response = test::call_service(
            &app,
            infer_request(model, &input_name, pixels, width).to_request(),
        )
        .await;
        answer(response).await.1
    }

    #[actix_web::test]
    async fn it_classifies() {
        let pixels = [0.1f32, 0.2, 0.2, 0.3, 0.2, 0.2, 0.3, 0.1];
        let labels: Vec<i64> =
            pod_vec(&predict("test_classification.onnx", "classification", &pixels, 2).await);
        assert_eq!(labels, [33, 33, 42, 42]);
    }

    #[actix_web::test]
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

    #[actix_web::test]
    async fn it_rejects_models_with_inputs_it_cannot_feed() {
        let app = app(web::Data::new(State::new(config(), ENVIRONMENT.clone()))).await;
        let load = test::call_service(
            &app,
            load_request("fp16", &model_file("test_fp16_input.onnx")).to_request(),
        )
        .await;
        assert_eq!(load.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn it_rejects_unknown_models_and_short_bodies() {
        let app = app(web::Data::new(State::new(config(), ENVIRONMENT.clone()))).await;

        let unknown = test::call_service(
            &app,
            infer_request("classification", "x", &[0.0, 0.0], 2).to_request(),
        )
        .await;
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

        test::call_service(
            &app,
            load_request("classification", &model_file("test_classification.onnx")).to_request(),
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
        let short = test::call_service(
            &app,
            with_key(test::TestRequest::post().uri("/v2/models/classification/infer"))
                .insert_header((INFERENCE_HEADER_CONTENT_LENGTH, header.len()))
                .set_payload(body)
                .to_request(),
        )
        .await;
        assert_eq!(short.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn it_answers_busy_when_all_sessions_are_in_use() {
        let state = web::Data::new(State::new(
            Config {
                sessions_per_model: 1,
                ..config()
            },
            ENVIRONMENT.clone(),
        ));
        let app = app(state.clone()).await;
        test::call_service(
            &app,
            load_request("classification", &model_file("test_classification.onnx")).to_request(),
        )
        .await;
        let input_name = input_name(&app, "classification").await;

        let model = state.models.get("classification").await.unwrap();
        let busy_session = model.permits.clone().acquire_owned().await.unwrap();

        let response = test::call_service(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2).to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

        drop(busy_session);
        let response = test::call_service(
            &app,
            infer_request("classification", &input_name, &[0.1, 0.2], 2).to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
}
