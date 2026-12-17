use std::path::PathBuf;

use geoengine_datatypes::{
    machine_learning::MlTensorShape3D,
    raster::{MAX_TILE_SIZE_AXIS, RasterDataType, TileSize},
};
use postgres_types::{FromSql, ToSql};

use crate::machine_learning::MachineLearningError;

/// Strategies to handle no-data in model inputs.
/// - `EncodedNoData`: If inputs have empty (no-data) pixels, pixels are mapped to a `no_data_value`. This is usefull if the model can handle missing data.
/// - `SkipIfNoData`: If any input pixel is empty (no-data), the output is also empty (no-data). This is usefull if the model can't handle missing data.
#[derive(PartialEq, Debug, Copy, Clone)]
pub enum MlModelInputNoDataHandling {
    EncodedNoData { no_data_value: f32 },
    SkipIfNoData,
}

impl MlModelInputNoDataHandling {
    pub fn no_data_value_encoding(self) -> Option<f32> {
        match self {
            MlModelInputNoDataHandling::EncodedNoData { no_data_value } => Some(no_data_value),
            MlModelInputNoDataHandling::SkipIfNoData => None,
        }
    }
}

/// Strategies to handle no-data in model outputs.
/// - `EncodedNoData`: If the model outputs a `no_data_value` pixel with the `no_data_value` are masked and are ignored by other operators.
/// - `NanIsNoData`: If the model produces NaN values, they are masked as as no data.
#[derive(PartialEq, Debug, Copy, Clone)]
pub enum MlModelOutputNoDataHandling {
    EncodedNoData { no_data_value: f32 },
    NanIsNoData,
}

impl MlModelOutputNoDataHandling {
    pub fn no_data_value_encoding(self) -> Option<f32> {
        match self {
            MlModelOutputNoDataHandling::EncodedNoData { no_data_value } => Some(no_data_value),
            MlModelOutputNoDataHandling::NanIsNoData => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MlModelLoadingInfo {
    pub storage_path: PathBuf,
    pub metadata: MlModelMetadata,
}

impl MlModelLoadingInfo {
    pub fn model_path_owned(&self) -> PathBuf {
        self.storage_path.clone()
    }
}

#[derive(Debug, Clone, PartialEq, ToSql, FromSql)]
pub struct MlModelMetadata {
    pub input_type: RasterDataType,
    pub output_type: RasterDataType,
    pub input_shape: MlTensorShape3D,
    pub output_shape: MlTensorShape3D, // TODO: output measurement, e.g. classification or regression, label names for classification. This would have to be provided by the model creator along the model file as it cannot be extracted from the model file(?)
    pub input_no_data_handling: MlModelInputNoDataHandling,
    pub output_no_data_handling: MlModelOutputNoDataHandling,
    /// The model also gives meaningful results on coarser pixels than its training data, so it
    /// may run on overview levels.
    pub resolution_independent: bool,
}

impl MlModelMetadata {
    pub fn num_input_bands(&self) -> u32 {
        self.input_shape.bands
    }

    pub fn num_output_bands(&self) -> u32 {
        self.output_shape.bands
    }

    pub fn input_is_single_pixel(&self) -> bool {
        self.input_shape.x == 1 && self.input_shape.y == 1
    }

    pub fn output_is_single_pixel(&self) -> bool {
        self.output_shape.x == 1 && self.output_shape.y == 1
    }

    pub fn output_is_single_attribute(&self) -> bool {
        self.num_output_bands() == 1
    }

    /// The output tiles of the model and the pixels around them that it reads.
    ///
    /// The output tiles have the size of the model output and the model reads
    /// `halo = (input - output) / 2` pixels around each of them, per axis, which must be
    /// non-negative and even. A per-pixel model (1×1 in and out) is applied to every pixel of a
    /// tile of `input_tile_size`.
    pub fn tiling(&self, input_tile_size: TileSize) -> Result<ModelTiling, MachineLearningError> {
        ensure_at_most_max_tile_size(self.input_shape)?;
        ensure_at_most_max_tile_size(self.output_shape)?;

        if self.input_is_single_pixel() && self.output_is_single_pixel() {
            return Ok(ModelTiling {
                tile: input_tile_size,
                halo: [0, 0],
            });
        }

        let error = || MachineLearningError::UnsupportedModelTiling {
            in_shape: self.input_shape,
            out_shape: self.output_shape,
        };

        // a single output pixel for a larger input would mean one model run per pixel
        if self.output_is_single_pixel() {
            return Err(error());
        }

        let input = [self.input_shape.y as usize, self.input_shape.x as usize];
        let output = [self.output_shape.y as usize, self.output_shape.x as usize];
        let halo = |axis: usize| {
            input[axis]
                .checked_sub(output[axis])
                .filter(|difference| difference % 2 == 0)
                .map(|difference| difference / 2)
        };

        match (halo(0), halo(1)) {
            (Some(halo_y), Some(halo_x)) => Ok(ModelTiling {
                tile: TileSize::new(output[0], output[1]).map_err(|_| error())?,
                halo: [halo_y, halo_x],
            }),
            _ => Err(error()),
        }
    }
}

/// Rejects a model shape with more rows or columns than the largest tile: a model file must not
/// make a query allocate huge grids.
pub fn ensure_at_most_max_tile_size(shape: MlTensorShape3D) -> Result<(), MachineLearningError> {
    if shape.y as usize > MAX_TILE_SIZE_AXIS || shape.x as usize > MAX_TILE_SIZE_AXIS {
        return Err(MachineLearningError::ModelShapeTooLarge {
            shape,
            max: MAX_TILE_SIZE_AXIS,
        });
    }
    Ok(())
}

/// How a model is applied to a raster, see [`MlModelMetadata::tiling`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelTiling {
    /// the size of the output tiles
    pub tile: TileSize,
    /// pixels `[y, x]` around an output tile that the model reads
    pub halo: [usize; 2],
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata(input: u32, output: u32) -> MlModelMetadata {
        MlModelMetadata {
            input_type: RasterDataType::F32,
            output_type: RasterDataType::F32,
            input_shape: MlTensorShape3D::new_y_x_bands(input, input, 1),
            output_shape: MlTensorShape3D::new_y_x_bands(output, output, 1),
            input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
            output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
            resolution_independent: false,
        }
    }

    fn tiling(input: u32, output: u32) -> Result<(usize, usize), MachineLearningError> {
        let tiling = metadata(input, output).tiling(TileSize::new_unchecked(7, 7))?;
        assert_eq!(tiling.tile.axis_size_y(), tiling.tile.axis_size_x());
        assert_eq!(tiling.halo[0], tiling.halo[1]);
        Ok((tiling.tile.axis_size_y(), tiling.halo[0]))
    }

    #[test]
    fn it_derives_tile_and_halo() {
        assert_eq!(tiling(512, 512).unwrap(), (512, 0));
        assert_eq!(tiling(572, 388).unwrap(), (388, 92));
        assert_eq!(tiling(6, 4).unwrap(), (4, 1));
    }

    #[test]
    fn it_applies_per_pixel_models_to_tiles() {
        assert_eq!(tiling(1, 1).unwrap(), (7, 0));
    }

    #[test]
    fn it_rejects_models_larger_than_the_largest_tile() {
        assert!(tiling(5000, 4096).is_err());
        assert!(tiling(4096, 5000).is_err());
        assert!(tiling(4096, 4096).is_ok());
    }

    #[test]
    fn it_rejects_unsupported_geometries() {
        // a patch classifier would run once per pixel
        assert!(tiling(5, 1).is_err());
        // resolution change
        assert!(tiling(256, 1024).is_err());
        // odd difference
        assert!(tiling(512, 511).is_err());
    }
}
