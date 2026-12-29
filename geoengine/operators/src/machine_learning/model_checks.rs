use crate::machine_learning::{
    MachineLearningError, MlModelInputDimOrder, MlModelMetadata,
    error::{
        AsymmetricModelHalo, InvalidInputTensorShape, MetadataModelInputShapeMismatch,
        MetadataModelInputTypeMismatch, MetadataModelOutputShapeMismatch,
        MetadataModelOutputTypeMismatch, MissingTensorOutput, ModelOutputLargerThanInput,
        ModelShapeTooLarge, SingleOutputPixelNotSupported, UnsupportedNumberOfOutputAttributes,
    },
    inference::{ModelMetadata, TensorMetadata},
};
use crate::util::Result;
use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    raster::{GridShape2D, GridSize, RasterDataType, TileSize},
};
use snafu::ensure;
use std::num::NonZeroUsize;

/// The size of the output tiles of the model, whose windows reach [`MlModelMetadata::halo`] pixels
/// beyond each tile. A model of single pixels runs on the tiles of its input.
pub fn model_tile_size(
    model_metadata: &MlModelMetadata,
    input_tile_size: TileSize,
    max_tile_size: NonZeroUsize,
) -> Result<TileSize> {
    check_model_shape_limits(model_metadata, max_tile_size)?;
    ensure!(
        model_metadata.output_is_single_attribute(),
        UnsupportedNumberOfOutputAttributes {
            output_attributes: model_metadata.num_output_bands()
        }
    );
    if model_metadata.input_is_single_pixel() && model_metadata.output_is_single_pixel() {
        return Ok(input_tile_size);
    }

    let (in_shape, out_shape) = (model_metadata.input_shape, model_metadata.output_shape);
    // shortcut: no single output pixel for a larger input, it needs one window per pixel; build that when a model needs it
    ensure!(
        !model_metadata.output_is_single_pixel(),
        SingleOutputPixelNotSupported {
            in_shape,
            out_shape
        }
    );
    ensure!(
        in_shape.y >= out_shape.y && in_shape.x >= out_shape.x,
        ModelOutputLargerThanInput {
            in_shape,
            out_shape
        }
    );
    ensure!(
        (in_shape.y - out_shape.y) % 2 == 0 && (in_shape.x - out_shape.x) % 2 == 0,
        AsymmetricModelHalo {
            in_shape,
            out_shape
        }
    );
    Ok(TileSize::new(out_shape.y as usize, out_shape.x as usize)?)
}

/// Rejects a model with more rows or columns than the largest tile: a model file must not make a
/// query allocate huge grids.
pub fn check_model_shape_limits(
    model_metadata: &MlModelMetadata,
    max_tile_size: NonZeroUsize,
) -> Result<(), MachineLearningError> {
    for shape in [model_metadata.input_shape, model_metadata.output_shape] {
        ensure!(
            shape.y as usize <= max_tile_size.get() && shape.x as usize <= max_tile_size.get(),
            ModelShapeTooLarge {
                shape,
                max: max_tile_size
            }
        );
    }
    Ok(())
}

/// Whether a model's tensor dimensions accept the shape that the operator sends or expects.
///
/// A dynamic dimension (-1) fits any size, e.g. the height and width of models that run on tiles of any size.
/// A leading batch dimension is optional; for models of single pixels, it holds the pixels of a tile.
pub fn tensor_dimensions_fit(
    dimensions: &[i64],
    shape: MlTensorShape3D,
    dim_order: MlModelInputDimOrder,
) -> bool {
    let MlTensorShape3D { y, x, bands } = shape;
    let sizes = if shape.x == 1 && shape.y == 1 {
        vec![bands]
    } else {
        match dim_order {
            MlModelInputDimOrder::BandsLast => vec![y, x, bands],
            MlModelInputDimOrder::BandsFirst => vec![bands, y, x],
        }
    };
    let fit = |dimensions: &[i64]| {
        let fits = |sizes: &[u32]| {
            dimensions.len() == sizes.len()
                && dimensions
                    .iter()
                    .zip(sizes)
                    .all(|(&dimension, &size)| dimension == -1 || dimension == i64::from(size))
        };
        // a single band may also be left out
        fits(&sizes)
            || (bands == 1
                && match dim_order {
                    MlModelInputDimOrder::BandsLast => fits(&sizes[..sizes.len() - 1]),
                    MlModelInputDimOrder::BandsFirst => fits(&sizes[1..]),
                })
    };

    fit(dimensions)
        || matches!(dimensions, [batch, rest @ ..] if (-1..=1).contains(batch) && fit(rest))
}

/// Checks that the model has one tensor input with the shape and type of the metadata.
pub fn check_model_input_matches_metadata(
    inputs: &[TensorMetadata],
    metadata_input: MlTensorShape3D,
    metadata_input_type: RasterDataType,
    dim_order: MlModelInputDimOrder,
) -> Result<(), MachineLearningError> {
    // the worker reports tensors only, so a model with another input has none
    let [input] = inputs else {
        return Err(MachineLearningError::MultipleInputsNotSupported {
            num_inputs: inputs.len(),
        });
    };

    ensure!(
        tensor_dimensions_fit(&input.shape, metadata_input, dim_order),
        MetadataModelInputShapeMismatch {
            model_dimensions: input.shape.clone(),
            metadata_shape: metadata_input,
            dim_order,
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
pub fn check_model_output_matches_metadata(
    outputs: &[TensorMetadata],
    metadata_output: MlTensorShape3D,
    metadata_output_type: RasterDataType,
    dim_order: MlModelInputDimOrder,
) -> Result<(), MachineLearningError> {
    // we assume that the first output is the one to use
    // TODO: make this configurable?
    let output = outputs.first().ok_or(MissingTensorOutput.build())?;

    let dimensions = &output.shape;

    ensure!(
        tensor_dimensions_fit(dimensions, metadata_output, dim_order),
        MetadataModelOutputShapeMismatch {
            model_dimensions: output.shape.clone(),
            metadata_shape: metadata_output,
            dim_order,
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
pub fn check_model_matches_metadata(
    model: &ModelMetadata,
    model_metadata: &MlModelMetadata,
) -> Result<(), MachineLearningError> {
    check_model_input_matches_metadata(
        &model.inputs,
        model_metadata.input_shape,
        model_metadata.input_type,
        model_metadata.input_dim_order,
    )?;
    check_model_output_matches_metadata(
        &model.outputs,
        model_metadata.output_shape,
        model_metadata.output_type,
        model_metadata.input_dim_order,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine_learning::{MlModelInputNoDataHandling, MlModelOutputNoDataHandling};
    use geoengine_datatypes::primitives::Measurement;

    /// The output tile size and halo of a square model of one band, over input tiles of 7.
    fn tiling(input: u32, output: u32) -> Result<(usize, usize)> {
        let metadata = MlModelMetadata {
            input_type: RasterDataType::F32,
            output_type: RasterDataType::F32,
            input_shape: MlTensorShape3D::new_y_x_bands(input, input, 1),
            output_shape: MlTensorShape3D::new_y_x_bands(output, output, 1),
            input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
            output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
            output_measurement: Measurement::Unitless,
            input_dim_order: MlModelInputDimOrder::BandsLast,
            resolution_independent: false,
        };
        let tile_size = model_tile_size(
            &metadata,
            TileSize::new_unchecked(7, 7),
            NonZeroUsize::new(4096).expect("it is not zero"),
        )?;
        assert_eq!(tile_size.axis_size_y(), tile_size.axis_size_x());
        let [halo_y, halo_x] = metadata.halo();
        assert_eq!(halo_y, halo_x);
        Ok((tile_size.axis_size_y(), halo_y))
    }

    fn error(input: u32, output: u32) -> String {
        tiling(input, output).unwrap_err().to_string()
    }

    #[test]
    fn it_derives_tile_size_and_halo() {
        assert_eq!(tiling(512, 512).unwrap(), (512, 0));
        assert_eq!(tiling(572, 388).unwrap(), (388, 92));
        assert_eq!(tiling(6, 4).unwrap(), (4, 1));
        // a model of single pixels runs on the input's tiles
        assert_eq!(tiling(1, 1).unwrap(), (7, 0));
    }

    #[test]
    fn it_rejects_models_larger_than_the_largest_tile() {
        assert!(error(5000, 4096).contains("more than 4096"));
        assert!(error(4096, 5000).contains("more than 4096"));
        assert!(tiling(4096, 4096).is_ok());
    }

    #[test]
    fn it_rejects_unsupported_mappings_of_input_to_output() {
        assert!(error(5, 1).contains("not supported yet"), "{}", error(5, 1));
        assert!(
            error(256, 1024).contains("change the resolution"),
            "{}",
            error(256, 1024)
        );
        assert!(
            error(512, 511).contains("asymmetric"),
            "{}",
            error(512, 511)
        );
    }

    #[test]
    fn it_fits_tensor_dimensions() {
        use MlModelInputDimOrder::{BandsFirst, BandsLast};
        let pixel = MlTensorShape3D::new_single_pixel_bands(4);
        let pixel_single_band = MlTensorShape3D::new_single_pixel_single_band();
        let tile = MlTensorShape3D::new_y_x_bands(512, 256, 3);
        let tile_single_band = MlTensorShape3D::new_y_x_bands(512, 256, 1);

        // the pixels of a tile, as many outputs as inputs
        assert!(tensor_dimensions_fit(&[-1, 4], pixel, BandsLast));
        assert!(tensor_dimensions_fit(&[4], pixel, BandsFirst));
        assert!(tensor_dimensions_fit(&[-1], pixel_single_band, BandsLast));
        assert!(tensor_dimensions_fit(
            &[-1, 1],
            pixel_single_band,
            BandsLast
        ));
        assert!(!tensor_dimensions_fit(&[-1, 3], pixel, BandsLast));

        assert!(tensor_dimensions_fit(&[1, 512, 256, 3], tile, BandsLast));
        assert!(tensor_dimensions_fit(&[512, 256, 3], tile, BandsLast));
        assert!(!tensor_dimensions_fit(&[1, 256, 512, 3], tile, BandsLast));
        assert!(!tensor_dimensions_fit(&[1, 3, 512, 256], tile, BandsLast));
        assert!(tensor_dimensions_fit(&[1, 3, 512, 256], tile, BandsFirst));
        assert!(!tensor_dimensions_fit(&[1, 512, 256, 3], tile, BandsFirst));

        // dynamic sizes
        assert!(tensor_dimensions_fit(&[-1, -1, -1, 3], tile, BandsLast));
        assert!(tensor_dimensions_fit(&[-1, 3, -1, -1], tile, BandsFirst));
        assert!(!tensor_dimensions_fit(&[-1, 2, -1, -1], tile, BandsFirst));

        // a single band may be left out
        assert!(tensor_dimensions_fit(
            &[-1, 512, 256],
            tile_single_band,
            BandsLast
        ));
        assert!(tensor_dimensions_fit(
            &[-1, 512, 256],
            tile_single_band,
            BandsFirst
        ));
        assert!(tensor_dimensions_fit(
            &[-1, 1, -1, -1],
            tile_single_band,
            BandsFirst
        ));
        assert!(tensor_dimensions_fit(
            &[-1, -1, -1, 1],
            tile_single_band,
            BandsLast
        ));

        // a batch of several tiles is not supported
        assert!(!tensor_dimensions_fit(&[2, 512, 256, 3], tile, BandsLast));
    }
}
