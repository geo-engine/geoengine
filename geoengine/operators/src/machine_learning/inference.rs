//! Runs and checks the ONNX models in a separate inference worker, see the `geoengine-inference-worker` crate.
//! Geo Engine itself does not link ONNX Runtime.
//!
//! The client speaks the subset of the `KServe` v2 REST protocol that the worker offers: over HTTP/2 without TLS
//! for an `http://` endpoint, and over the protocol that TLS negotiates for an `https://` endpoint, e.g. a proxy.
//! It pushes a model to the worker on first use and again if the worker lost it, e.g. after a restart.

use crate::machine_learning::{
    MachineLearningError, MlModelLoadingInfo, error, model_checks::check_model_matches_metadata,
};
use base64::Engine;
use bytes::Bytes;
use geoengine_datatypes::raster::{RasterDataType, StaticRasterDataType};
use moka::future::Cache;
use reqwest::{
    StatusCode,
    header::{HeaderName, HeaderValue},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snafu::{OptionExt, ResultExt};
use std::{
    fmt::Write,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;
use tracing::Instrument;

const INFERENCE_HEADER_CONTENT_LENGTH: &str = "Inference-Header-Content-Length";

/// How to reach the inference worker, see `[inference_worker]` in `Settings-default.toml`.
/// It has no `Debug`, so that the key is never logged.
#[derive(Clone)]
pub struct InferenceConfig {
    /// The URL of the worker, e.g. `http://127.0.0.1:8000`
    pub endpoint: String,
    /// The header that carries the key, and its value, e.g. `("Authorization", "Bearer <key>")`
    pub authorization: Option<(String, String)>,
    /// How many tiles of one query are at the worker at the same time
    pub requests_per_query: NonZeroUsize,
    /// The timeout of one request, and how long a busy worker (`503`) is asked again
    pub request_timeout: Duration,
    /// The timeout of pushing a model to the worker, which uploads the file and builds its first session
    pub load_timeout: Duration,
    /// The first pause before a busy worker is asked again; it doubles with each retry
    pub busy_retry_delay: Duration,
    /// How many models the server remembers as pushed to the worker
    pub max_known_models: u64,
}

/// The connection to the inference worker that runs and checks all ONNX models.
///
/// Create one `InferenceEnvironment` per application and clone it into every execution context.
#[derive(Clone)]
pub struct InferenceEnvironment {
    client: reqwest::Client,
    endpoint: String,
    authorization: Option<(HeaderName, HeaderValue)>,
    requests_per_query: usize,
    request_timeout: Duration,
    load_timeout: Duration,
    busy_retry_delay: Duration,
    /// The models this server has put on the worker, by their file, so that one caller pushes and the others wait
    models: Cache<PathBuf, Arc<WorkerModel>>,
}

/// A model file on the worker.
struct WorkerModel {
    name: String,
    metadata: ModelMetadata,
}

impl std::fmt::Debug for InferenceEnvironment {
    // never prints the key
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferenceEnvironment")
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

impl InferenceEnvironment {
    pub fn new(config: InferenceConfig) -> Result<Self, MachineLearningError> {
        let authorization = config
            .authorization
            .map(|(name, value)| {
                let name = HeaderName::from_bytes(name.as_bytes()).ok().context(
                    error::InvalidWorkerSettings {
                        reason: "the name of the authorization header is invalid",
                    },
                )?;
                let mut value =
                    HeaderValue::from_str(&value)
                        .ok()
                        .context(error::InvalidWorkerSettings {
                            reason: "the value of the authorization header has invalid characters",
                        })?;
                value.set_sensitive(true);
                Ok::<_, MachineLearningError>((name, value))
            })
            .transpose()?;

        let mut client = reqwest::Client::builder()
            // tensors are much larger than the default stream window of 64 KB
            .http2_adaptive_window(true)
            .timeout(config.request_timeout);
        if config.endpoint.starts_with("http://") {
            // the worker accepts HTTP/2 without TLS, so all requests share one connection;
            // over TLS, the protocol is negotiated, so that a proxy speaking only HTTP/1.1 works
            client = client.http2_prior_knowledge();
        }
        let client = client.build().context(error::WorkerRequest)?;

        Ok(Self {
            client,
            endpoint: config.endpoint.trim_end_matches('/').to_string(),
            authorization,
            requests_per_query: config.requests_per_query.get(),
            request_timeout: config.request_timeout,
            load_timeout: config.load_timeout,
            busy_retry_delay: config.busy_retry_delay,
            // each entry is a name and a few tensor descriptions
            models: Cache::builder()
                .max_capacity(config.max_known_models)
                .build(),
        })
    }

    /// How many tiles of one query are at the worker at the same time
    pub fn requests_per_query(&self) -> usize {
        self.requests_per_query
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let request = self
            .client
            .request(method, format!("{}{path}", self.endpoint));
        match &self.authorization {
            Some((name, value)) => request.header(name, value),
            None => request,
        }
    }

    /// Makes sure that the worker has the model, checks the model against its metadata
    /// and returns the names of its input and output.
    pub async fn model(
        &self,
        loading_info: &MlModelLoadingInfo,
    ) -> Result<RemoteModel, MachineLearningError> {
        let worker_model = self
            .models
            .try_get_with(
                loading_info.storage_path.clone(),
                self.load(&loading_info.storage_path),
            )
            .await
            .context(error::ModelLoading)?;

        // the same file may be registered with other metadata, so this check is not cached
        check_model_matches_metadata(&worker_model.metadata, &loading_info.metadata)?;
        let (Some(input), Some(output)) = (
            worker_model.metadata.inputs.first(),
            worker_model.metadata.outputs.first(),
        ) else {
            return error::MissingTensorOutput.fail();
        };

        Ok(RemoteModel {
            name: worker_model.name.clone(),
            input_name: input.name.clone(),
            output_name: output.name.clone(),
        })
    }

    /// Pushes the model file to the worker unless it has it, and returns its name and metadata.
    async fn load(&self, path: &Path) -> Result<Arc<WorkerModel>, MachineLearningError> {
        // hashing and encoding a file of hundreds of MB takes a second, which the async threads must not wait
        let file = path.to_owned();
        let (name, body) = crate::util::spawn_blocking(move || {
            let bytes = std::fs::read(file)?;
            let body = serde_json::to_vec(&LoadRequest {
                parameters: LoadParameters {
                    config: r#"{"backend":"onnxruntime"}"#,
                    model: base64::engine::general_purpose::STANDARD.encode(&bytes),
                },
            })?;
            Ok::<_, std::io::Error>((model_name(&bytes), Bytes::from(body)))
        })
        .await
        .map_err(std::io::Error::other)
        .flatten()
        .context(error::ModelFile { path })?;

        let ready = self
            .request(reqwest::Method::GET, &format!("/v2/models/{name}/ready"))
            .send()
            .await
            .context(error::WorkerRequest)?;
        if ready.status() == StatusCode::NOT_FOUND {
            self.push(&name, &body).await?;
        } else {
            checked(ready).await?;
        }

        let get_metadata = || async {
            self.request(reqwest::Method::GET, &format!("/v2/models/{name}"))
                .send()
                .await
                .context(error::WorkerRequest)
        };
        let mut response = get_metadata().await?;
        if response.status() == StatusCode::NOT_FOUND {
            // the worker evicted it since `ready`
            self.push(&name, &body).await?;
            response = get_metadata().await?;
        }
        let metadata: ModelMetadata = checked(response)
            .await?
            .json()
            .await
            .context(error::WorkerRequest)?;

        Ok(Arc::new(WorkerModel { name, metadata }))
    }

    /// Sends the model file, as the body of a load request, to the worker.
    /// The worker loads few models at once, so a busy worker is asked again until `load_timeout`.
    async fn push(&self, name: &str, body: &Bytes) -> Result<(), MachineLearningError> {
        let path = format!("/v2/repository/models/{name}/load");
        async {
            let response = self
                .send_while_busy(Instant::now() + self.load_timeout, || {
                    self.request(reqwest::Method::POST, &path)
                        .timeout(self.load_timeout)
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .body(body.clone())
                })
                .await?;
            checked(response).await.map(|_| ())
        }
        .instrument(tracing::info_span!(
            "inference_worker_push",
            model = name,
            model_bytes = body.len()
        ))
        .await
    }

    /// Sends the request until the worker is not busy (`503`) or `deadline` passed, and returns the last answer.
    /// The pauses double, up to the one the worker's `Retry-After` asks for (1 s without it). The number of
    /// requests goes into the `requests` field of the current span.
    async fn send_while_busy(
        &self,
        deadline: Instant,
        request: impl Fn() -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, MachineLearningError> {
        let mut busy_delay = self.busy_retry_delay;
        let mut requests = 0_u32;
        loop {
            requests += 1;
            let response = request().send().await.context(error::WorkerRequest)?;
            if response.status() != StatusCode::SERVICE_UNAVAILABLE || Instant::now() >= deadline {
                tracing::Span::current().record("requests", requests);
                return Ok(response);
            }
            let longest = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()?.parse().ok())
                .map_or(Duration::from_secs(1), Duration::from_secs);
            let delay = busy_delay
                .min(longest)
                .min(deadline.saturating_duration_since(Instant::now()));
            tokio::time::sleep(delay).await;
            busy_delay = busy_delay.saturating_mul(2);
        }
    }

    /// Runs the model on `input` of `shape` and returns the `outputs` of these names, in their order.
    /// If the worker lost the model, it is pushed again once.
    pub async fn infer<TIn: bytemuck::Pod + Send>(
        &self,
        model: &RemoteModel,
        loading_info: &MlModelLoadingInfo,
        shape: &[i64],
        input: Vec<TIn>,
        outputs: &[&str],
    ) -> Result<Vec<InferenceOutput>, MachineLearningError> {
        self.infer_bytes(model, loading_info, shape, pod_bytes(input), outputs)
            .await
    }

    /// Like `infer`, with the input already as bytes, so that the caller's input type is not a type parameter here.
    /// Header and data are sent as two chunks, so the data is never copied; cloning them for a retry is free.
    pub(crate) async fn infer_bytes(
        &self,
        model: &RemoteModel,
        loading_info: &MlModelLoadingInfo,
        shape: &[i64],
        data: Bytes,
        outputs: &[&str],
    ) -> Result<Vec<InferenceOutput>, MachineLearningError> {
        let span = tracing::debug_span!(
            "inference_worker_infer",
            model = model.name,
            input_bytes = data.len(),
            output_bytes = tracing::field::Empty,
            requests = tracing::field::Empty,
        );
        self.infer_in_span(model, loading_info, shape, data, outputs)
            .instrument(span)
            .await
    }

    async fn infer_in_span(
        &self,
        model: &RemoteModel,
        loading_info: &MlModelLoadingInfo,
        shape: &[i64],
        data: Bytes,
        outputs: &[&str],
    ) -> Result<Vec<InferenceOutput>, MachineLearningError> {
        let mut header = serde_json::json!({
            "inputs": [{
                "name": model.input_name,
                "shape": shape,
                "datatype": datatype(loading_info.metadata.input_type),
                "parameters": { "binary_data_size": data.len() },
            }],
            "outputs": outputs
                .iter()
                .map(|name| serde_json::json!({ "name": name, "parameters": { "binary_data": true } }))
                .collect::<Vec<_>>(),
            // in microseconds, as Triton's; the worker ends the inference when this request times out
            "parameters": { "timeout": u64::try_from(self.request_timeout.as_micros()).unwrap_or(u64::MAX) },
        })
        .to_string()
        .into_bytes();
        // spaces after the JSON let the data start aligned in the worker's buffer, which then needs no copy of it
        header.resize(header.len().next_multiple_of(8), b' ');
        let header = Bytes::from(header);

        let deadline = Instant::now() + self.request_timeout;
        let mut pushed_again = false;
        let response = loop {
            let response = self
                .send_while_busy(deadline, || {
                    self.request(
                        reqwest::Method::POST,
                        &format!("/v2/models/{}/infer", model.name),
                    )
                    .header(INFERENCE_HEADER_CONTENT_LENGTH, header.len())
                    .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                    .header(reqwest::header::CONTENT_LENGTH, header.len() + data.len())
                    .body(reqwest::Body::wrap_stream(futures::stream::iter(
                        [header.clone(), data.clone()].map(Ok::<_, std::convert::Infallible>),
                    )))
                })
                .await?;

            if response.status() == StatusCode::NOT_FOUND && !pushed_again {
                pushed_again = true;
                // the worker lost the model, e.g. after a restart or an eviction; the tiles waiting for it share
                // one push
                self.models.invalidate(&loading_info.storage_path).await;
                self.model(loading_info).await?;
            } else {
                break checked(response).await?;
            }
        };

        read_answer(response, outputs).await
    }
}

/// An output of an inference: its name and shape as the worker answered them, and its data.
#[derive(Debug)]
pub struct InferenceOutput {
    pub name: String,
    pub shape: Vec<i64>,
    datatype: String,
    data: Bytes,
}

impl InferenceOutput {
    /// The values of the output, which must be of type `T`.
    pub fn values<T: StaticRasterDataType + bytemuck::Pod>(
        &self,
    ) -> Result<Vec<T>, MachineLearningError> {
        let expected = datatype(T::TYPE);
        let bytes = self
            .shape
            .iter()
            .try_fold(size_of::<T>(), |product, &dimension| {
                product.checked_mul(usize::try_from(dimension).ok()?)
            });
        snafu::ensure!(
            self.datatype == expected && bytes == Some(self.data.len()),
            error::InvalidWorkerAnswer {
                reason: format!(
                    "its output `{}` is no {expected} of shape {:?}",
                    self.name, self.shape
                ),
            }
        );
        // the data may lie unaligned in the answer
        let mut values = vec![T::zeroed(); self.data.len() / size_of::<T>()];
        bytemuck::cast_slice_mut(&mut values).copy_from_slice(&self.data);
        Ok(values)
    }

    /// The values of an output of `f32`, `i64` or `i32`, as `f32`, e.g. class labels of either type.
    pub fn values_as_f32(&self) -> Result<Vec<f32>, MachineLearningError> {
        Ok(match self.datatype.as_str() {
            "INT64" => self
                .values::<i64>()?
                .into_iter()
                .map(|v| v as f32)
                .collect(),
            "INT32" => self
                .values::<i32>()?
                .into_iter()
                .map(|v| v as f32)
                .collect(),
            _ => self.values::<f32>()?,
        })
    }
}

/// Reads an answer in the binary tensor format into its outputs, which must be the `requested` ones.
async fn read_answer(
    response: reqwest::Response,
    requested: &[&str],
) -> Result<Vec<InferenceOutput>, MachineLearningError> {
    let header_length: usize = response
        .headers()
        .get(INFERENCE_HEADER_CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .context(error::InvalidWorkerAnswer {
            reason: "it is not in the binary tensor format",
        })?;

    let body = response.bytes().await.context(error::WorkerRequest)?;
    tracing::Span::current().record("output_bytes", body.len().saturating_sub(header_length));
    let answer: InferResponse = body
        .get(..header_length)
        .and_then(|header| serde_json::from_slice(header).ok())
        .context(error::InvalidWorkerAnswer {
            reason: "its header is no valid JSON",
        })?;
    snafu::ensure!(
        answer
            .outputs
            .iter()
            .map(|output| output.name.as_str())
            .eq(requested.iter().copied()),
        error::InvalidWorkerAnswer {
            reason: format!("it has not the outputs {requested:?}"),
        }
    );

    let mut start = header_length;
    let outputs = answer
        .outputs
        .into_iter()
        .map(|output| {
            let end = start
                .checked_add(output.parameters.binary_data_size)
                .filter(|&end| end <= body.len())
                .context(error::InvalidWorkerAnswer {
                    reason: "it is shorter than the sizes of its outputs",
                })?;
            let data = body.slice(start..end);
            start = end;
            Ok(InferenceOutput {
                name: output.name,
                shape: output.shape,
                datatype: output.datatype,
                data,
            })
        })
        .collect::<Result<Vec<_>, MachineLearningError>>()?;
    snafu::ensure!(
        start == body.len(),
        error::InvalidWorkerAnswer {
            reason: "it is longer than the sizes of its outputs",
        }
    );

    Ok(outputs)
}

/// The body of `POST /v2/repository/models/{name}/load`, as the worker reads it.
#[derive(Serialize)]
struct LoadRequest {
    parameters: LoadParameters,
}

#[derive(Serialize)]
struct LoadParameters {
    /// The model configuration as JSON, as `KServe` servers like Triton expect it
    config: &'static str,
    /// The model file in base64
    #[serde(rename = "file:1/model.onnx")]
    model: String,
}

/// The values as bytes without copying them.
pub(crate) fn pod_bytes<T: bytemuck::Pod + Send>(values: Vec<T>) -> Bytes {
    Bytes::from_owner(PodBytes(values))
}

/// The values as bytes, for a request body that borrows them.
struct PodBytes<T>(Vec<T>);

impl<T: bytemuck::Pod> AsRef<[u8]> for PodBytes<T> {
    fn as_ref(&self) -> &[u8] {
        bytemuck::cast_slice(&self.0)
    }
}

/// The names of a model on the worker.
#[derive(Clone, Debug)]
pub struct RemoteModel {
    name: String,
    input_name: String,
    /// The first output, which the metadata describes
    pub output_name: String,
}

/// The name of a model file on the worker, from its content, so that servers sharing a worker never mix up models.
fn model_name(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .take(16)
        .fold(String::new(), |mut name, byte| {
            let _ = write!(name, "{byte:02x}");
            name
        })
}

fn datatype(data_type: RasterDataType) -> &'static str {
    match data_type {
        RasterDataType::U8 => "UINT8",
        RasterDataType::U16 => "UINT16",
        RasterDataType::U32 => "UINT32",
        RasterDataType::U64 => "UINT64",
        RasterDataType::I8 => "INT8",
        RasterDataType::I16 => "INT16",
        RasterDataType::I32 => "INT32",
        RasterDataType::I64 => "INT64",
        RasterDataType::F32 => "FP32",
        RasterDataType::F64 => "FP64",
    }
}

/// The tensor inputs and outputs of a model, as the worker reports them.
#[derive(Clone, Debug, Deserialize)]
pub struct ModelMetadata {
    pub inputs: Vec<TensorMetadata>,
    pub outputs: Vec<TensorMetadata>,
}

/// A tensor of a model; `datatype` is a `KServe` datatype like `FP32`, `-1` in `shape` is a dynamic size.
#[derive(Clone, Debug, Deserialize)]
pub struct TensorMetadata {
    pub name: String,
    pub datatype: String,
    pub shape: Vec<i64>,
}

#[derive(Deserialize)]
struct InferResponse {
    outputs: Vec<OutputMetadata>,
}

#[derive(Deserialize)]
struct OutputMetadata {
    name: String,
    datatype: String,
    shape: Vec<i64>,
    parameters: OutputParameters,
}

#[derive(Deserialize)]
struct OutputParameters {
    binary_data_size: usize,
}

#[derive(Deserialize)]
struct ErrorAnswer {
    error: String,
}

/// Turns an answer other than `2xx` into an error with the message of the worker.
async fn checked(response: reqwest::Response) -> Result<reqwest::Response, MachineLearningError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    // the worker's own errors are JSON; those of axum (e.g. an unknown route) or of a proxy are text
    let body = response.text().await.unwrap_or_default();
    let mut message =
        serde_json::from_str::<ErrorAnswer>(&body).map_or(body, |answer| answer.error);
    match status {
        StatusCode::UNAUTHORIZED => {
            message.push_str(" (set the key in `[inference_worker] auth_value`)");
        }
        StatusCode::PAYLOAD_TOO_LARGE => {
            message.push_str(
                " (a model larger than the worker's `web.max_model_mb` or `onnx.max_models_mb`, or a tile's input larger than its `web.max_infer_mb`)",
            );
        }
        _ => {}
    }
    error::WorkerAnswer { status, message }.fail()
}

/// The inference environment of a worker started once per test process.
#[cfg(test)]
pub(crate) fn test_worker_environment() -> InferenceEnvironment {
    InferenceEnvironment::new(crate::util::test::test_inference_config(
        &format!("http://{}", geoengine_inference_worker::test_worker()),
        Some(geoengine_inference_worker::TEST_API_KEY),
    ))
    .expect("the test worker environment should be valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine_learning::{
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use geoengine_datatypes::{
        machine_learning::MlTensorShape3D, primitives::Measurement, test_data,
    };

    #[tokio::test]
    async fn it_pushes_a_model_again_when_the_worker_lost_it() {
        let environment = test_worker_environment();
        let loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };
        let pixels = [0.1f32, 0.2, 0.2, 0.3, 0.2, 0.2, 0.3, 0.1];

        let model = environment.model(&loading_info).await.unwrap();
        let outputs = [model.output_name.as_str()];
        let labels: Vec<i64> = environment
            .infer(&model, &loading_info, &[4, 2], pixels.to_vec(), &outputs)
            .await
            .unwrap()[0]
            .values()
            .unwrap();
        assert_eq!(labels, [33, 33, 42, 42]);

        // like a restart of the worker
        checked(
            environment
                .request(
                    reqwest::Method::POST,
                    &format!("/v2/repository/models/{}/unload", model.name),
                )
                .send()
                .await
                .unwrap(),
        )
        .await
        .unwrap();

        let labels: Vec<i64> = environment
            .infer(&model, &loading_info, &[4, 2], pixels.to_vec(), &outputs)
            .await
            .unwrap()[0]
            .values()
            .unwrap();
        assert_eq!(labels, [33, 33, 42, 42]);
    }

    #[tokio::test]
    async fn it_returns_several_outputs_of_different_types_and_shapes() {
        let environment = test_worker_environment();
        let loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_two_outputs.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };
        let model = environment.model(&loading_info).await.unwrap();

        // the rows whose first value is greater than the second, and their indices
        let pixels = [0.2f32, 0.1, 0.1, 0.2, 0.3, 0.1];
        let outputs = environment
            .infer(
                &model,
                &loading_info,
                &[3, 2],
                pixels.to_vec(),
                &["rows", "indices"],
            )
            .await
            .unwrap();
        let [rows, indices] = outputs.as_slice() else {
            panic!("{outputs:?}");
        };
        assert_eq!(
            (rows.name.as_str(), rows.shape.as_slice()),
            ("rows", [2, 2].as_slice())
        );
        assert_eq!(rows.values::<f32>().unwrap(), [0.2, 0.1, 0.3, 0.1]);
        assert_eq!(
            (indices.name.as_str(), indices.shape.as_slice()),
            ("indices", [2].as_slice())
        );
        assert_eq!(indices.values::<i64>().unwrap(), [0, 2]);
        assert!(indices.values::<f64>().is_err());

        // no row fits
        let outputs = environment
            .infer(
                &model,
                &loading_info,
                &[1, 2],
                vec![0.1f32, 0.2],
                &["indices", "rows"],
            )
            .await
            .unwrap();
        assert_eq!(outputs[0].shape, [0]);
        assert_eq!(outputs[0].values::<i64>().unwrap(), Vec::<i64>::new());
        assert_eq!(outputs[1].shape, [0, 2]);
    }

    #[tokio::test]
    async fn it_backs_off_while_the_worker_is_busy() {
        use httptest::{Expectation, Server, matchers::request, responders::status_code};

        // pauses of 50, 100, 200 and 400 ms, then the rest of the second: about 6 requests, 20 without backoff
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/v2/models/m/infer"))
                .times(4..=8)
                .respond_with(
                    status_code(503)
                        .insert_header("Retry-After", "1")
                        .body(r#"{"error": "all slots are busy, retry later"}"#),
                ),
        );
        let environment = InferenceEnvironment::new(InferenceConfig {
            request_timeout: Duration::from_secs(1),
            ..crate::util::test::test_inference_config(&format!("http://{}", server.addr()), None)
        })
        .unwrap();
        let loading_info = MlModelLoadingInfo {
            storage_path: PathBuf::new(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };
        let model = RemoteModel {
            name: "m".to_string(),
            input_name: "x".to_string(),
            output_name: "y".to_string(),
        };

        let result = environment
            .infer(&model, &loading_info, &[1, 2], vec![0.1f32, 0.2], &["y"])
            .await;
        assert!(
            matches!(result, Err(MachineLearningError::WorkerAnswer { status, .. }) if status == StatusCode::SERVICE_UNAVAILABLE),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn it_pushes_a_model_while_the_worker_is_busy_loading_another() {
        use httptest::{Expectation, Server, cycle, matchers::request, responders::status_code};

        // the worker loads one model at a time, so the push waits for its turn
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/v2/repository/models/m/load"))
                .times(3)
                .respond_with(cycle![
                    status_code(503).insert_header("Retry-After", "1"),
                    status_code(503).insert_header("Retry-After", "1"),
                    status_code(200),
                ]),
        );
        let environment = InferenceEnvironment::new(crate::util::test::test_inference_config(
            &format!("http://{}", server.addr()),
            None,
        ))
        .unwrap();

        environment
            .push("m", &Bytes::from_static(b"{}"))
            .await
            .unwrap();
    }
}
