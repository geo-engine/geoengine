use crate::machine_learning::{
    MachineLearningError, MlModelLoadingInfo, MlModelMetadata,
    error::{
        CreateOrtEnvironment, InvalidInputPixelShape, InvalidInputTensorShape,
        InvalidOutputPixelShape, InvalidOutputType, LoadModel, MetadataModelInputShapeMismatch,
        MetadataModelInputTypeMismatch, MetadataModelOutputShapeMismatch,
        MultipleInputsNotSupported, UnsupportedInOutMapping, UnsupportedNumberOfOutputAttributes,
    },
};
use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    raster::{GridShape2D, GridSize, RasterDataType},
};
use ort::{environment::Environment, session::Session};
use snafu::{ResultExt, ensure};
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
    ort::init().build().context(CreateOrtEnvironment)
}

pub fn load_onnx_model_from_loading_info(
    ort_environment: &Environment,
    ml_model_loading_info: &MlModelLoadingInfo,
) -> Result<Session, MachineLearningError> {
    let path = &ml_model_loading_info.storage_path;
    Session::builder(ort_environment)
        .and_then(|mut builder| builder.commit_from_file(path))
        .context(LoadModel { path })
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
