use crate::engine::{BoxRasterQueryProcessor, QueryContext, RasterResultDescriptor};
use crate::machine_learning::{
    MachineLearningError, MlModelLoadingInfo, MlModelMetadata, ensure_at_most_max_tile_size,
    error::{
        InputTypeMismatch, InvalidInputTensorShape, InvalidOutputType,
        MetadataModelInputShapeMismatch, MetadataModelInputTypeMismatch,
        MetadataModelOutputShapeMismatch, MultipleInputsNotSupported, Ort,
    },
};
use crate::util::Result;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    primitives::{BandSelection, CacheHint, RasterQueryRectangle, TimeInterval},
    raster::{
        GridBoundingBox2D, GridBounds, GridIntersection, GridOrEmpty, GridSize, Pixel,
        RasterDataType, TileInformation, TileInformationIter,
    },
};
use ndarray::{Array3, Array4, ArrayD, ArrayView2, Zip, s};
use ort::value::{PrimitiveTensorElementType, TensorRef};
use ort::{environment::Environment, session::Session};
use snafu::{ResultExt, ensure};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::OnceCell;

/// The ONNX Runtime environment of an application, created on first use.
///
/// ONNX Runtime allows only one environment per process.
/// Create one `OrtEnvironment` per application and clone it into everything that creates sessions.
/// Creating it lazily avoids initializing ONNX Runtime (and its log output) if no model is used.
#[derive(Clone, Debug, Default)]
pub struct OrtEnvironment(Arc<OnceCell<Environment>>);

impl OrtEnvironment {
    /// Returns the environment and creates it on first use.
    pub async fn get(&self) -> Result<&Environment, MachineLearningError> {
        self.0
            .get_or_try_init(|| async { create_ort_environment() })
            .await
    }
}

impl From<Environment> for OrtEnvironment {
    fn from(environment: Environment) -> Self {
        Self(Arc::new(OnceCell::new_with(Some(environment))))
    }
}

/// Creates an ONNX Runtime environment.
/// Prefer [`OrtEnvironment`], since ONNX Runtime allows only one environment per process.
pub fn create_ort_environment() -> Result<Environment, MachineLearningError> {
    ort::init().build().context(Ort)
}

pub fn load_onnx_model_from_loading_info(
    ort_environment: &Environment,
    ml_model_loading_info: &MlModelLoadingInfo,
) -> Result<Session, MachineLearningError> {
    Session::builder(ort_environment)
        .context(Ort)?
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

/// [`load_onnx_model_from_loading_info`] off the async runtime: loading reads and optimizes the
/// whole model file.
pub async fn load_onnx_model(
    ort_environment: &OrtEnvironment,
    ml_model_loading_info: &MlModelLoadingInfo,
) -> Result<Session> {
    let environment = ort_environment.get().await?.clone();
    let ml_model_loading_info = ml_model_loading_info.clone();
    Ok(crate::util::spawn_blocking(move || {
        load_onnx_model_from_loading_info(&environment, &ml_model_loading_info)
    })
    .await??)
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
        // NHWC: rows before columns
        [y, x] | [-1..=1, y, x] if x > 0 && y > 0 => Ok(MlTensorShape3D {
            x: x as u32,
            y: y as u32,
            bands: 1,
        }),
        [y, x, bands] | [-1..=1, y, x, bands] if x > 0 && y > 0 && bands > 0 => {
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
    // the output of a detection model is a list of candidates, not a raster: the operators check it
    ensure_at_most_max_tile_size(model_metadata.input_shape)?;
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

/// A model input read from a raster, see [`read_model_input`].
pub(crate) struct ModelInput<T> {
    /// NHWC, batch 1: `[1, window height, window width, bands]`, `no_data` where the source has none
    pub data: Array4<T>,
    /// `[window height, window width, bands]`: whether the pixel has data
    pub valid: Array3<bool>,
    /// merged over all source tiles read
    pub cache_hint: CacheHint,
}

// shortcut: each model window reads the whole source tiles under it again, from the cache if enabled; keep the last decoded tiles if benchmarks show the cost
/// Reads `window` of all `bands` of `source` at `time` into one model input.
///
/// One query reads the whole source tiles under the window, so that it hits the raster caches.
/// Pixels of the window outside the source's grid are `no_data` and invalid.
pub(crate) async fn read_model_input<T: Pixel>(
    source: &BoxRasterQueryProcessor<T>,
    window: GridBoundingBox2D,
    time: TimeInterval,
    bands: u32,
    no_data: T,
    ctx: &dyn QueryContext,
) -> Result<ModelInput<T>> {
    let [height, width] = window.axis_size();
    let mut input = ModelInput {
        data: Array4::from_elem((1, height, width, bands as usize), no_data),
        valid: Array3::from_elem((height, width, bands as usize), false),
        cache_hint: CacheHint::max_duration(),
    };

    let tiling_grid = source.raster_result_descriptor().tiling_grid_definition();
    let Some(readable) = window.intersection(&tiling_grid.tiling_grid_bounds()) else {
        return Ok(input);
    };
    let all_bands = BandSelection::new((0..bands).collect())?;

    // the source tiles under the window, whole
    let strategy = tiling_grid.generate_data_tiling_strategy();
    let tiles = strategy.global_pixel_grid_bounds_to_tile_grid_bounds(readable);
    let tile_bounds = |tile| {
        TileInformation::new(tile, strategy.tile_size, strategy.geo_transform).global_pixel_bounds()
    };
    let query = RasterQueryRectangle::new(
        GridBoundingBox2D::new_unchecked(
            tile_bounds(tiles.min_index()).min_index(),
            tile_bounds(tiles.max_index()).max_index(),
        ),
        time,
        all_bands,
    );

    // one tile at a time is copied into the window
    let mut tiles = source.raster_query(query, ctx).await?;
    while let Some(tile) = tiles.next().await {
        let tile = tile?;
        input.cache_hint.merge_with(&tile.cache_hint);

        let GridOrEmpty::Grid(grid) = &tile.grid_array else {
            continue;
        };
        let tile_bounds = tile.tile_information().global_pixel_bounds();
        let Some(copied) = tile_bounds.intersection(&window) else {
            continue;
        };
        let shape = (tile_bounds.axis_size_y(), tile_bounds.axis_size_x());
        // the copied pixels, in the tile and in the window
        let rows = |bounds: GridBoundingBox2D| {
            (copied.y_min() - bounds.y_min()) as usize..=(copied.y_max() - bounds.y_min()) as usize
        };
        let columns = |bounds: GridBoundingBox2D| {
            (copied.x_min() - bounds.x_min()) as usize..=(copied.x_max() - bounds.x_min()) as usize
        };
        let band = tile.band as usize;

        let values = ArrayView2::from_shape(shape, &grid.inner_grid.data).map_err(|_| {
            crate::error::Error::MustNotHappen {
                message: "a tile's data has the tile's shape".to_string(),
            }
        })?;
        let validity = ArrayView2::from_shape(shape, &grid.validity_mask.data).map_err(|_| {
            crate::error::Error::MustNotHappen {
                message: "a tile's mask has the tile's shape".to_string(),
            }
        })?;
        let validity = validity.slice(s![rows(tile_bounds), columns(tile_bounds)]);
        Zip::from(
            input
                .data
                .slice_mut(s![0, rows(window), columns(window), band]),
        )
        .and(values.slice(s![rows(tile_bounds), columns(tile_bounds)]))
        .and(validity)
        .for_each(|pixel, &value, &valid| *pixel = if valid { value } else { no_data });
        input
            .valid
            .slice_mut(s![rows(window), columns(window), band])
            .assign(&validity);
    }

    Ok(input)
}

/// Checks that the source has the bands and the data type of the model input.
pub(crate) fn check_model_input(
    metadata: &MlModelMetadata,
    source: &RasterResultDescriptor,
) -> Result<()> {
    ensure!(
        metadata.num_input_bands() == source.bands.count(),
        InvalidInputTensorShape {
            model_shape: metadata.input_shape,
            input_shape: MlTensorShape3D::new_y_x_bands(
                metadata.input_shape.y,
                metadata.input_shape.x,
                source.bands.count()
            ),
        }
    );
    ensure!(
        metadata.input_type == source.data_type,
        InputTypeMismatch {
            model_input_type: metadata.input_type,
            source_type: source.data_type,
        }
    );
    Ok(())
}

/// `bounds` grown by `[y, x]` pixels on each side.
pub(crate) fn grow(bounds: GridBoundingBox2D, [y, x]: [isize; 2]) -> GridBoundingBox2D {
    GridBoundingBox2D::new_unchecked(
        [bounds.y_min() - y, bounds.x_min() - x],
        [bounds.y_max() + y, bounds.x_max() + x],
    )
}

/// Runs the model on `input` off the async runtime and passes the shape and the values of its
/// first output to `decode`. Returns the session for the next run.
pub(crate) async fn run_model_blocking<TIn, TOut, R>(
    mut session: Session,
    input: ArrayD<TIn>,
    decode: impl FnOnce(&[i64], &[TOut]) -> Result<R> + Send + 'static,
) -> Result<(R, Session)>
where
    TIn: PrimitiveTensorElementType + std::fmt::Debug + Clone + Send + 'static,
    TOut: PrimitiveTensorElementType + Send + 'static,
    R: Send + 'static,
{
    crate::util::spawn_blocking(move || {
        // the first output is the prediction, its name varies, e.g. "output_label" vs "variable"
        let input_name = session.inputs()[0].name().to_string();
        let result = {
            let outputs = session
                .run(ort::inputs![input_name => TensorRef::from_array_view(&input).context(Ort)?])
                .context(Ort)?;
            let (shape, values) = outputs[0].try_extract_tensor::<TOut>().context(Ort)?;
            decode(shape, values)?
        };
        Ok((result, session))
    })
    .await?
}

/// Calls `f` for every tile of `tiles` at every time of `times`, in this order, and streams the
/// results. `f` gets the session and returns it for the next call.
pub(crate) fn per_time_and_tile<'a, T, Fut>(
    session: Session,
    times: BoxStream<'a, Result<TimeInterval>>,
    tiles: TileInformationIter,
    f: impl Fn(Session, TimeInterval, TileInformation) -> Fut + Send + 'a,
) -> BoxStream<'a, Result<T>>
where
    T: Send + 'a,
    Fut: Future<Output = Result<(T, Session)>> + Send + 'a,
{
    let times_and_tiles = times
        .map_ok(move |time| {
            stream::iter(tiles.clone()).map(move |tile| Ok::<_, crate::error::Error>((time, tile)))
        })
        .try_flatten()
        .boxed();
    stream::try_unfold(
        (session, times_and_tiles, f),
        |(session, mut times_and_tiles, f)| async move {
            let Some((time, tile)) = times_and_tiles.try_next().await? else {
                return Ok(None);
            };
            let (output, session) = f(session, time, tile).await?;
            Ok(Some((output, (session, times_and_tiles, f))))
        },
    )
    .boxed()
}
