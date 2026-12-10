use crate::machine_learning::{
    MachineLearningError, MlModelMetadata,
    error::{
        InvalidInputPixelShape, InvalidInputTensorShape, InvalidOutputPixelShape,
        MetadataModelInputShapeMismatch, MetadataModelInputTypeMismatch,
        MetadataModelOutputShapeMismatch, MetadataModelOutputTypeMismatch, MissingTensorOutput,
        UnsupportedInOutMapping, UnsupportedNumberOfOutputAttributes,
    },
    inference::{ModelMetadata, TensorMetadata},
};
use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    raster::{GridShape2D, GridSize, RasterDataType},
};
use snafu::ensure;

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
    td: &[i64],
) -> Result<MlTensorShape3D, MachineLearningError> {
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

/// Checks that the model has one tensor input with the shape and type of the metadata.
pub fn check_onnx_model_input_matches_metadata(
    inputs: &[TensorMetadata],
    metadata_input: MlTensorShape3D,
    metadata_input_type: RasterDataType,
) -> Result<(), MachineLearningError> {
    // the worker reports tensors only, so a model with another input has none
    let [input] = inputs else {
        return Err(MachineLearningError::MultipleInputsNotSupported {
            num_inputs: inputs.len(),
        });
    };

    let shape = try_onnx_tensor_to_ml_tensorshape_3d(&input.shape)?;

    ensure!(
        shape == metadata_input,
        MetadataModelInputShapeMismatch {
            model_dimensions: input.shape.clone(),
            model_shape: shape,
            metadata_shape: metadata_input
        }
    );

    let input_raster_type = try_raster_datatype_from_tensor_element_type(&input.datatype)?;

    ensure!(
        input_raster_type == metadata_input_type,
        MetadataModelInputTypeMismatch {
            model_tensor_type: input.datatype.clone(),
            model_raster_type: input_raster_type,
            metadata_type: metadata_input_type
        }
    );

    Ok(())
}

/// Checks that the first tensor output of the model, which the operator uses, has the shape and type of the metadata.
pub fn check_onnx_model_output_matches_metadata(
    outputs: &[TensorMetadata],
    metadata_output: MlTensorShape3D,
    metadata_output_type: RasterDataType,
) -> Result<(), MachineLearningError> {
    // we assume that the first output is the one to use
    // TODO: make this configurable?
    let output = outputs.first().ok_or(MissingTensorOutput.build())?;

    let shape = try_onnx_tensor_to_ml_tensorshape_3d(&output.shape)?;

    ensure!(
        shape == metadata_output,
        MetadataModelOutputShapeMismatch {
            model_dimensions: output.shape.clone(),
            model_shape: shape,
            metadata_shape: metadata_output
        }
    );

    let output_raster_type = try_raster_datatype_from_tensor_element_type(&output.datatype)?;

    ensure!(
        output_raster_type == metadata_output_type,
        MetadataModelOutputTypeMismatch {
            model_tensor_type: output.datatype.clone(),
            model_raster_type: output_raster_type,
            metadata_type: metadata_output_type
        }
    );

    Ok(())
}

/// Checks the model, as the inference worker reports it, against its metadata.
pub fn check_onnx_model_matches_metadata(
    model: &ModelMetadata,
    model_metadata: &MlModelMetadata,
) -> Result<(), MachineLearningError> {
    check_onnx_model_input_matches_metadata(
        &model.inputs,
        model_metadata.input_shape,
        model_metadata.input_type,
    )?;
    check_onnx_model_output_matches_metadata(
        &model.outputs,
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

/// Maps a `KServe` datatype of the inference worker to a raster data type.
/// `BOOL` tensors are not supported, since the worker cannot run them.
pub(crate) fn try_raster_datatype_from_tensor_element_type(
    datatype: &str,
) -> Result<RasterDataType, MachineLearningError> {
    match datatype {
        "FP32" => Ok(RasterDataType::F32),
        "UINT8" => Ok(RasterDataType::U8),
        "INT8" => Ok(RasterDataType::I8),
        "UINT16" => Ok(RasterDataType::U16),
        "INT16" => Ok(RasterDataType::I16),
        "INT32" => Ok(RasterDataType::I32),
        "INT64" => Ok(RasterDataType::I64),
        "FP64" => Ok(RasterDataType::F64),
        "UINT32" => Ok(RasterDataType::U32),
        "UINT64" => Ok(RasterDataType::U64),
        _ => Err(MachineLearningError::UnsupportedTensorElementType {
            element_type: datatype.to_string(),
        }),
    }
}
