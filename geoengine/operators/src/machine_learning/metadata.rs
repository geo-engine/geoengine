use std::path::PathBuf;

use geoengine_datatypes::{
    machine_learning::MlTensorShape3D, primitives::Measurement, raster::RasterDataType,
};
use postgres_types::{FromSql, ToSql};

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
    pub output_shape: MlTensorShape3D,
    pub input_no_data_handling: MlModelInputNoDataHandling,
    pub output_no_data_handling: MlModelOutputNoDataHandling,
    /// e.g. the class names of a classification; the model file does not contain them
    pub output_measurement: Measurement,
    pub input_dim_order: MlModelInputDimOrder,
    /// The model also gives meaningful results on coarser pixels than its training data, so it
    /// may run on overview levels.
    pub resolution_independent: bool,
    /// How the outputs of a detection model are read into boxes; `None` for raster models
    pub detection: Option<MlModelDetection>,
}

/// How the outputs of a detection model are read into boxes.
#[derive(Debug, Clone, PartialEq)]
pub enum MlModelDetection {
    /// Raw YOLO candidates of one output: `cx cy w h`, an objectness if `objectness`, one score per
    /// class of the output measurement, and an angle in radians if `angle`.
    Yolo {
        objectness: bool,
        angle: bool,
        coordinates: DetectionCoordinates,
    },
    /// Rows of finished detections, their columns spread over the `outputs`. The first value of
    /// the output `count`, if any, says how many rows are valid.
    Boxes {
        coordinates: DetectionCoordinates,
        outputs: Vec<DetectionOutput>,
        count: Option<String>,
    },
}

impl MlModelDetection {
    pub fn coordinates(&self) -> DetectionCoordinates {
        match self {
            Self::Yolo { coordinates, .. } | Self::Boxes { coordinates, .. } => *coordinates,
        }
    }
}

/// Whether the boxes are in pixels of the model input or normalized to 0..1 of it.
#[derive(PartialEq, Eq, Debug, Copy, Clone, ToSql, FromSql)]
pub enum DetectionCoordinates {
    Pixels,
    Normalized,
}

/// An output of a detection model, read by its name, and the meaning of its columns.
#[derive(PartialEq, Eq, Debug, Clone, ToSql, FromSql)]
pub struct DetectionOutput {
    pub name: String,
    pub columns: Vec<DetectionColumn>,
}

/// The meaning of a column of a detection output.
#[derive(PartialEq, Eq, Debug, Copy, Clone, ToSql, FromSql)]
pub enum DetectionColumn {
    X1,
    Y1,
    X2,
    Y2,
    Cx,
    Cy,
    W,
    H,
    Score,
    Class,
    Ignore,
}

/// The order of the dimensions of a model's input and output tensors, after an optional batch dimension:
/// `[y, x, bands]` (`BandsLast`, e.g. `TensorFlow`) or `[bands, y, x]` (`BandsFirst`, e.g. `PyTorch`).
/// Models of single pixels always get `[pixels, bands]`.
#[derive(PartialEq, Eq, Debug, Copy, Clone, ToSql, FromSql)]
pub enum MlModelInputDimOrder {
    BandsLast,
    BandsFirst,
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

    /// The pixels `[y, x]` that the model reads beyond each side of its output, `(input - output) / 2`.
    pub fn halo(&self) -> [usize; 2] {
        let (input, output) = (self.input_shape, self.output_shape);
        [
            (input.y - output.y) as usize / 2,
            (input.x - output.x) as usize / 2,
        ]
    }
}
