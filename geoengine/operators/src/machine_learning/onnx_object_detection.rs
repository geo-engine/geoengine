use std::collections::HashMap;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use geoengine_datatypes::collections::{MultiPolygonCollection, VectorDataType};
use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
use geoengine_datatypes::primitives::{
    BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, FeatureData, FeatureDataType,
    Measurement, MultiPolygon, SpatialResolution, TimeInterval, VectorQueryRectangle,
};
use geoengine_datatypes::raster::{
    GridBoundingBox2D, GridBounds, GridIntersection, GridSize, RasterDataType, TileInformationIter,
    TileSize, TilingStrategy,
};
use ndarray::Array4;
use ort::session::Session;
use ort::value::TensorRef;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};

use crate::engine::{
    BoxRasterQueryProcessor, CanonicOperatorName, ExecutionContext, InitializedRasterOperator,
    InitializedSources, InitializedVectorOperator, Operator, OperatorName,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterQueryProcessor,
    SingleRasterSource, TypedRasterOperator, TypedVectorOperator, TypedVectorQueryProcessor,
    VectorColumnInfo, VectorOperator, VectorQueryProcessor, VectorResultDescriptor,
};
use crate::error;
use crate::machine_learning::{
    MlModelLoadingInfo,
    detection_decoder::{BoxFormat, Detection, DetectionDecoder, YoloBoxesDecoder, nms},
    ensure_at_most_max_tile_size,
    error::{
        InputResolutionMismatch, InputTypeMismatch, InvalidDetectionOverlap,
        InvalidInputTensorShape, Ort, TooManyDetectionClasses, UnsupportedDetectionOutputShape,
    },
    onnx_util::{OrtEnvironment, load_onnx_model, read_model_input},
};
use crate::optimization::OptimizationError;
use crate::util::Result;

/// How a detection model's raw output tensor should be decoded into boxes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DetectionLayout {
    /// YOLO raw (pre-NMS) detect output, channel-major `[4(+1 obj), C, N]`.
    /// `objectness` selects YOLOv5/v6/v7 (`true`, objectness at channel 4)
    /// vs YOLOv8/v9/v10 (`false`, class scores start at channel 4).
    YoloBoxes { objectness: bool },
}

/// Parameters of the [`OnnxObjectDetection`] operator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnnxObjectDetectionParams {
    /// The name of the detection model.
    pub model: MlModelName,
    /// The spatial resolution (in linear units per pixel) the model was trained at, positive.
    pub expected_resolution: f64,
    /// Relative tolerance for the resolution check, not negative. A source is accepted when
    /// `|actual - expected| / expected <= resolution_epsilon`.
    pub resolution_epsilon: f64,
    /// How to interpret the model's raw output tensor.
    pub layout: DetectionLayout,
    /// Number of object classes the model can predict, at most 256.
    pub num_classes: u32,
    /// Confidence threshold applied to decoded detections.
    pub conf_threshold: f32,
    /// `IoU` threshold for non-maximum suppression.
    pub iou_threshold: f32,
    /// How far each model window reaches beyond its core on each side, in pixels `[y, x]`;
    /// neighbouring windows share twice as many.
    /// Less than half the model input per axis.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub overlap: [u32; 2],
}

#[allow(clippy::trivially_copy_pass_by_ref)] // serde passes a reference
fn is_zero(overlap: &[u32; 2]) -> bool {
    *overlap == [0, 0]
}

impl OnnxObjectDetectionParams {
    pub fn new(model: MlModelName, expected_resolution: f64) -> Self {
        Self {
            model,
            expected_resolution,
            resolution_epsilon: 0.01,
            layout: DetectionLayout::YoloBoxes { objectness: false },
            num_classes: 1,
            conf_threshold: 0.5,
            iou_threshold: 0.5,
            overlap: [0, 0],
        }
    }
}

/// Applies an object-detection ONNX model to a raster and emits the detected
/// bounding boxes as `MultiPolygon` rectangle features.
///
/// The model runs on windows of its input size. Each window reaches `overlap` beyond its core on
/// each side, so neighbours share 2 × `overlap`; the cores tile the source grid. A detection is kept only by the window whose
/// core contains the centre of its box, so an object is usually reported once: there is no
/// non-maximum suppression across windows, which see different surroundings.
pub type OnnxObjectDetection = Operator<OnnxObjectDetectionParams, SingleRasterSource>;

impl OperatorName for OnnxObjectDetection {
    const TYPE_NAME: &'static str = "OnnxObjectDetection";
}

#[async_trait]
impl VectorOperator for OnnxObjectDetection {
    #[allow(clippy::too_many_lines)]
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedVectorOperator>> {
        let name = CanonicOperatorName::from(&self);
        let params = self.params;
        let source_operator = self.sources.raster.clone();

        let source = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?
            .raster;

        let in_descriptor = source.result_descriptor();
        let model_loading_info = context.ml_model_loading_info(&params.model).await?;
        let metadata = &model_loading_info.metadata;
        ensure_at_most_max_tile_size(metadata.input_shape)?;

        // the cores between the overlaps must not be empty
        let core = TileSize::new(
            (metadata.input_shape.y as usize).saturating_sub(2 * params.overlap[0] as usize),
            (metadata.input_shape.x as usize).saturating_sub(2 * params.overlap[1] as usize),
        );
        let Ok(core) = core else {
            return Err(InvalidDetectionOverlap {
                overlap: params.overlap,
                input_shape: metadata.input_shape,
            }
            .build()
            .into());
        };

        // class ids are stored as `u8`
        ensure!(
            params.num_classes <= 256,
            TooManyDetectionClasses {
                num_classes: params.num_classes
            }
        );

        // The model was trained at a specific spatial resolution; the source must
        // match it within the configured relative tolerance (no resampling).
        let actual = in_descriptor.spatial_grid.spatial_resolution();
        let expected = params.expected_resolution;
        let epsilon = params.resolution_epsilon;
        ensure!(
            expected > 0. && epsilon >= 0.,
            error::InvalidOperatorSpec {
                reason: format!(
                    "The expected resolution must be positive and its epsilon not negative, found {expected} and {epsilon}."
                ),
            }
        );
        let resolution_matches = (actual.x().get() - expected).abs() / expected <= epsilon
            && (actual.y().get() - expected).abs() / expected <= epsilon;
        ensure!(
            resolution_matches,
            InputResolutionMismatch {
                expected,
                actual: actual.x().get(),
                epsilon,
            }
        );

        // Detection models consume float tensors.
        ensure!(
            in_descriptor.data_type == RasterDataType::F32,
            InputTypeMismatch {
                model_input_type: RasterDataType::F32,
                source_type: in_descriptor.data_type,
            }
        );
        ensure!(
            metadata.input_type == RasterDataType::F32
                && metadata.output_type == RasterDataType::F32,
            error::InvalidOperatorSpec {
                reason: format!(
                    "A detection model must have f32 input and output, found {:?} and {:?}.",
                    metadata.input_type, metadata.output_type
                ),
            }
        );
        ensure!(
            metadata.num_input_bands() == in_descriptor.bands.count(),
            InvalidInputTensorShape {
                model_shape: metadata.input_shape,
                input_shape: MlTensorShape3D::new_y_x_bands(
                    metadata.input_shape.y,
                    metadata.input_shape.x,
                    in_descriptor.bands.count()
                ),
            }
        );

        let mut columns = HashMap::new();
        columns.insert(
            "class".to_string(),
            VectorColumnInfo {
                data_type: FeatureDataType::Category,
                measurement: Measurement::Unitless,
            },
        );
        columns.insert(
            "score".to_string(),
            VectorColumnInfo {
                data_type: FeatureDataType::Float,
                measurement: Measurement::Unitless,
            },
        );

        let result_descriptor = VectorResultDescriptor {
            data_type: VectorDataType::MultiPolygon,
            spatial_reference: in_descriptor.spatial_reference,
            columns,
            time: None,
            bbox: None,
        };

        Ok(Box::new(InitializedOnnxObjectDetection {
            name,
            path,
            params,
            result_descriptor,
            source,
            source_operator,
            model_loading_info,
            core,
            ort_environment: context.ort_environment().clone(),
        }))
    }

    span_fn!(OnnxObjectDetection);
}

pub struct InitializedOnnxObjectDetection {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: OnnxObjectDetectionParams,
    result_descriptor: VectorResultDescriptor,
    source: Box<dyn InitializedRasterOperator>,
    /// the source as given: the model has a fixed `expected_resolution`, so it is never optimized
    source_operator: TypedRasterOperator,
    model_loading_info: MlModelLoadingInfo,
    core: TileSize,
    ort_environment: OrtEnvironment,
}

impl InitializedVectorOperator for InitializedOnnxObjectDetection {
    fn result_descriptor(&self) -> &VectorResultDescriptor {
        &self.result_descriptor
    }

    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        let source = self.source.query_processor()?;
        let source = source
            .get_f32()
            .expect("source raster type was checked as f32 during initialization");

        Ok(TypedVectorQueryProcessor::MultiPolygon(
            OnnxObjectDetectionProcessor::new(
                source,
                self.result_descriptor.clone(),
                self.model_loading_info.clone(),
                self.params.clone(),
                self.core,
                self.ort_environment.clone(),
            )
            .boxed(),
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        OnnxObjectDetection::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        _target_resolution: SpatialResolution,
    ) -> Result<TypedVectorOperator, OptimizationError> {
        Ok(OnnxObjectDetection {
            params: self.params.clone(),
            sources: SingleRasterSource {
                raster: self.source_operator.clone(),
            },
        }
        .typed())
    }
}

pub struct OnnxObjectDetectionProcessor {
    source: BoxRasterQueryProcessor<f32>,
    result_descriptor: VectorResultDescriptor,
    model_loading_info: MlModelLoadingInfo,
    params: OnnxObjectDetectionParams,
    core: TileSize,
    ort_environment: OrtEnvironment,
}

impl OnnxObjectDetectionProcessor {
    fn new(
        source: BoxRasterQueryProcessor<f32>,
        result_descriptor: VectorResultDescriptor,
        model_loading_info: MlModelLoadingInfo,
        params: OnnxObjectDetectionParams,
        core: TileSize,
        ort_environment: OrtEnvironment,
    ) -> Self {
        Self {
            source,
            result_descriptor,
            model_loading_info,
            params,
            core,
            ort_environment,
        }
    }

    /// The window of the model around `core`.
    fn window(&self, core: GridBoundingBox2D) -> GridBoundingBox2D {
        let [overlap_y, overlap_x] = self.params.overlap.map(|overlap| overlap as isize);
        GridBoundingBox2D::new_unchecked(
            [core.y_min() - overlap_y, core.x_min() - overlap_x],
            [core.y_max() + overlap_y, core.x_max() + overlap_x],
        )
    }

    /// Runs the model on the window around `core` and returns the detections it keeps, if any.
    async fn detect(
        &self,
        mut session: Session,
        time: TimeInterval,
        core: GridBoundingBox2D,
        query_bounds: BoundingBox2D,
        ctx: &dyn QueryContext,
    ) -> Result<(Option<MultiPolygonCollection>, Session)> {
        let window = self.window(core);
        let metadata = &self.model_loading_info.metadata;
        let input = read_model_input(
            &self.source,
            window,
            time,
            metadata.input_shape.bands,
            metadata
                .input_no_data_handling
                .no_data_value_encoding()
                .unwrap_or(0.),
            ctx,
        )
        .await?;
        if !input.valid.iter().any(|&valid| valid) {
            return Ok((None, session));
        }

        let input_name = session.inputs()[0].name().to_string();
        let params = self.params.clone();
        let (session, detections) = crate::util::spawn_blocking(move || {
            let detections = run_model(&mut session, &input_name, &input.data)
                .and_then(|output| decode(&params, output));
            (session, detections)
        })
        .await?;
        let detections = detections?;

        // pixels of the window: the core starts at the overlap
        let [overlap_y, overlap_x] = self.params.overlap.map(|overlap| overlap as f32);
        let [window_height, window_width] = window.axis_size().map(|size| size as f32);
        let [core_height, core_width] = self.core.into_inner().map(|size| size as f32);
        let geo_transform = self
            .source
            .raster_result_descriptor()
            .tiling_grid_definition()
            .tiling_geo_transform();
        let origin = geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d(window.min_index());
        let world = |x: f32, y: f32| {
            Coordinate2D::new(
                origin.x + f64::from(x) * geo_transform.x_pixel_size().get(),
                origin.y + f64::from(y) * geo_transform.y_pixel_size().get(),
            )
        };

        let mut records = Vec::new();
        for detection in detections {
            // an unclipped box can be larger than the window, its centre would depend on the query
            let (x1, y1) = (detection.x1.max(0.), detection.y1.max(0.));
            let (x2, y2) = (
                detection.x2.min(window_width),
                detection.y2.min(window_height),
            );
            if x1 >= x2 || y1 >= y2 {
                continue;
            }
            let (centre_x, centre_y) = (f32::midpoint(x1, x2), f32::midpoint(y1, y2));
            let in_core = (overlap_x..overlap_x + core_width).contains(&centre_x)
                && (overlap_y..overlap_y + core_height).contains(&centre_y);
            if !in_core {
                continue;
            }

            let (upper_left, lower_right) = (world(x1, y1), world(x2, y2));
            let bounds = BoundingBox2D::new_upper_left_lower_right(upper_left, lower_right)?;
            if !bounds.intersects_bbox(&query_bounds) {
                continue;
            }

            let ring = vec![
                upper_left,
                (lower_right.x, upper_left.y).into(),
                lower_right,
                (upper_left.x, lower_right.y).into(),
                upper_left,
            ];
            records.push((
                MultiPolygon::new(vec![vec![ring]])?,
                detection.class_id as u8,
                f64::from(detection.score),
                time,
            ));
        }

        if records.is_empty() {
            return Ok((None, session));
        }
        Ok((Some(build_collection(&records, input.cache_hint)?), session))
    }
}

/// Decodes the model output, applies the confidence threshold and the non-maximum suppression.
fn decode(
    params: &OnnxObjectDetectionParams,
    (shape, raw): (Vec<i64>, Vec<f32>),
) -> Result<Vec<Detection>> {
    let DetectionLayout::YoloBoxes { objectness } = params.layout;
    let decoder = YoloBoxesDecoder::new(params.num_classes as usize, objectness, BoxFormat::Center);

    // The decoder flattens the tensor and recovers the candidate count by
    // integer division, so a channel count that disagrees with the shape
    // yields plausible but wrong detections. Reject instead.
    // Detectors export either `[channels, N]` or `[1, channels, N]`;
    // both are seen in practice, so accept either and derive the pair.
    let expected_channels = decoder.num_channels();
    let actual_channels = match shape.as_slice() {
        [channels, _] | [1, channels, _] => *channels,
        _ => -1,
    };
    ensure!(
        actual_channels == expected_channels as i64
            && expected_channels > 0
            && raw.len() % expected_channels == 0,
        UnsupportedDetectionOutputShape {
            shape: shape.iter().map(|d| *d as usize).collect::<Vec<_>>(),
            expected_channels,
        }
    );

    let detections = decoder
        .decode(&raw)
        .into_iter()
        .filter(|detection| detection.score >= params.conf_threshold)
        .collect::<Vec<_>>();
    Ok(nms(&detections, params.iou_threshold)
        .into_iter()
        .map(|i| detections[i])
        .collect())
}

/// Runs the model on one input and returns the shape and values of its first output.
fn run_model(
    session: &mut Session,
    input_name: &str,
    data: &Array4<f32>,
) -> Result<(Vec<i64>, Vec<f32>)> {
    let outputs = session
        .run(ort::inputs![input_name => TensorRef::from_array_view(data).context(Ort)?])
        .context(Ort)?;
    let (shape, raw) = outputs[0].try_extract_tensor::<f32>().context(Ort)?;
    Ok((shape.to_vec(), raw.to_vec()))
}

/// The state of the output stream: the next window is the one of the next core of `cores` at `time`.
struct QueryState<'a> {
    session: Session,
    times: BoxStream<'a, Result<TimeInterval>>,
    cores: TileInformationIter,
    time: Option<TimeInterval>,
}

#[async_trait]
impl QueryProcessor for OnnxObjectDetectionProcessor {
    type Output = MultiPolygonCollection;
    type SpatialBounds = BoundingBox2D;
    type Selection = ColumnSelection;
    type ResultDescription = VectorResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: VectorQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<MultiPolygonCollection>>> {
        let source_descriptor = self.source.raster_result_descriptor();
        let tiling_grid = source_descriptor.tiling_grid_definition();
        let geo_transform = tiling_grid.tiling_geo_transform();
        let input_shape = self.model_loading_info.metadata.input_shape;

        // a clipped box that intersects the query has its centre at most half a window away
        let query_pixels =
            geo_transform.bounding_box_2d_to_intersecting_grid_bounds(&query.spatial_bounds());
        let [half_y, half_x] = [input_shape.y, input_shape.x].map(|size| (size / 2) as isize);
        let query_pixels = GridBoundingBox2D::new_unchecked(
            [query_pixels.y_min() - half_y, query_pixels.x_min() - half_x],
            [query_pixels.y_max() + half_y, query_pixels.x_max() + half_x],
        );
        // a window reads data if its core is at most the overlap away from it
        let data_pixels = self.window(tiling_grid.tiling_grid_bounds());
        let Some(visited) = query_pixels.intersection(&data_pixels) else {
            return Ok(stream::empty().boxed());
        };

        let session = load_onnx_model(&self.ort_environment, &self.model_loading_info).await?;

        let state = QueryState {
            session,
            times: self.source.time_query(query.time_interval(), ctx).await?,
            cores: TilingStrategy::new(self.core, geo_transform)
                .tile_information_iterator_from_pixel_bounds(visited),
            time: None,
        };
        let query_bounds = query.spatial_bounds();

        // shortcut: one collection per model window, so chunks are small; batch them up to the chunk size if that shows in benchmarks
        let stream = stream::try_unfold(state, move |mut state| async move {
            loop {
                let core = match state.time {
                    Some(time) => state.cores.next().map(|core| (time, core)),
                    None => None,
                };
                let Some((time, core)) = core else {
                    match state.times.next().await {
                        Some(time) => {
                            state.time = Some(time?);
                            state.cores.reset();
                            continue;
                        }
                        None => return Ok(None),
                    }
                };

                let (collection, session) = self
                    .detect(
                        state.session,
                        time,
                        core.global_pixel_bounds(),
                        query_bounds,
                        ctx,
                    )
                    .await?;
                state.session = session;
                if let Some(collection) = collection {
                    return Ok(Some((collection, state)));
                }
            }
        });

        Ok(stream.boxed())
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        &self.result_descriptor
    }
}

fn build_collection(
    records: &[(MultiPolygon, u8, f64, TimeInterval)],
    cache_hint: CacheHint,
) -> Result<MultiPolygonCollection> {
    let geometries = records
        .iter()
        .map(|(geometry, ..)| geometry.clone())
        .collect();
    let time_intervals = records
        .iter()
        .map(|(_, _, _, time)| *time)
        .collect::<Vec<_>>();
    let classes = records
        .iter()
        .map(|(_, class_id, ..)| *class_id)
        .collect::<Vec<_>>();
    let scores = records
        .iter()
        .map(|(_, _, score, _)| *score)
        .collect::<Vec<_>>();

    let mut data = HashMap::new();
    data.insert("class".to_string(), FeatureData::Category(classes));
    data.insert("score".to_string(), FeatureData::Float(scores));

    MultiPolygonCollection::from_data(geometries, time_intervals, data, cache_hint)
        .map_err(error::Error::from)
}

#[cfg(test)]
mod tests {
    use approx::assert_abs_diff_eq;
    use futures::StreamExt;

    use crate::engine::{
        MockExecutionContext, ProcessingGraphOperatorPath, RasterBandDescriptors, RasterOperator,
        RasterResultDescriptor, SingleRasterSource, SpatialGridDescriptor, TimeDescriptor,
        VectorOperator,
    };
    use crate::machine_learning::{
        MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::util::Result;

    use geoengine_datatypes::collections::{
        FeatureCollectionInfos, IntoGeometryIterator, MultiPolygonCollection,
    };
    use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
    use geoengine_datatypes::primitives::TimeInterval;
    use geoengine_datatypes::primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, FeatureDataRef, GeometryRef,
        MultiPolygonAccess, TimeStep, VectorQueryRectangle,
    };
    use geoengine_datatypes::raster::{
        Grid, GridBoundingBox2D, RasterDataType, RasterTile2D, TileIdx, TileSize,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;

    use super::{DetectionLayout, OnnxObjectDetection, OnnxObjectDetectionParams};

    fn assert_ring(got: &[Coordinate2D], expected: &[(f64, f64)]) {
        assert_eq!(got.len(), expected.len());
        for (a, (ex, ey)) in got.iter().zip(expected) {
            assert_abs_diff_eq!(a.x, *ex, epsilon = 1e-9);
            assert_abs_diff_eq!(a.y, *ey, epsilon = 1e-9);
        }
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn it_detects_objects() {
        detect_objects().await;
    }

    #[allow(clippy::too_many_lines)]
    async fn detect_objects() {
        detect_objects_with_classes(2).await.unwrap();
    }

    /// The test model emits 6 channels for 2 classes. Declaring a different
    /// class count must be rejected instead of silently decoding garbage.
    #[tokio::test]
    async fn it_rejects_a_num_classes_that_disagrees_with_the_model() {
        let err = detect_objects_with_classes(5)
            .await
            .expect_err("num_classes must match the model's channel count");
        assert!(
            err.to_string().contains("not a single batch of"),
            "expected an output-shape rejection, got: {err}"
        );
    }

    #[allow(clippy::too_many_lines)]
    async fn detect_objects_with_classes(num_classes: u32) -> Result<usize> {
        // A single 4x4-core single-band f32 source tile at global position [0,0].
        // Pixel values are irrelevant: the test model emits a constant output,
        // so the assertions pin the *window* and its georeference, not the data.
        let stored = 4;
        let data: Vec<RasterTile2D<f32>> = vec![RasterTile2D {
            time: TimeInterval::new_unchecked(0, 5),
            tile_position: TileIdx::new_y_x(0, 0),
            band: 0,
            global_geo_transform: TestDefault::test_default(),
            grid_array: Grid::new([stored, stored].into(), vec![1.0f32; stored * stored])
                .unwrap()
                .into(),
            properties: Default::default(),
            cache_hint: CacheHint::no_cache(),
        }];

        let source = MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(0, 3, 0, 3).unwrap(),
                        TileSize::new_unchecked(4, 4),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let model_name = MlModelName {
            namespace: None,
            name: "test_detection".into(),
        };

        let op = OnnxObjectDetection {
            params: OnnxObjectDetectionParams {
                model: model_name.clone(),
                expected_resolution: 1.0,
                resolution_epsilon: 0.01,
                layout: DetectionLayout::YoloBoxes { objectness: false },
                num_classes,
                conf_threshold: 0.5,
                iou_threshold: 0.5,
                overlap: [0, 0],
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed();

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(4, 4);
        exe_ctx.ml_models.insert(
            model_name,
            MlModelLoadingInfo {
                storage_path: test_data!("ml/onnx/test_detection.onnx").to_owned(),
                metadata: MlModelMetadata {
                    input_type: RasterDataType::F32,
                    output_type: RasterDataType::F32,
                    input_shape: MlTensorShape3D::new_y_x_bands(4, 4, 1),
                    output_shape: MlTensorShape3D::new_y_x_bands(6, 4, 1),
                    input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                    output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                    resolution_independent: false,
                },
            },
        );

        let query_ctx = exe_ctx.mock_query_context_test_default();

        let initialized = op
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await?;
        let qp = initialized
            .query_processor()
            .unwrap()
            .multi_polygon()
            .unwrap();

        // Full source extent: world (0,-4) to (4,0) for the TestDefault transform.
        let query_rect = VectorQueryRectangle::new(
            BoundingBox2D::new(Coordinate2D::new(0.0, -4.0), Coordinate2D::new(4.0, 0.0)).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            ColumnSelection::all(),
        );

        let collections = qp
            .vector_query(query_rect, &query_ctx)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<MultiPolygonCollection>>>()?;

        assert_eq!(collections.len(), 1);
        let collection = &collections[0];
        assert_eq!(collection.len(), 2);

        let rings: Vec<Vec<Coordinate2D>> = collection
            .geometries()
            .map(|g| {
                let mp = g.as_geometry();
                mp.polygons()[0][0].clone()
            })
            .collect();

        // Feature 0: class 0, score 0.90 (highest confidence).
        assert_ring(
            &rings[0],
            &[
                (0.5, -0.5),
                (1.5, -0.5),
                (1.5, -1.5),
                (0.5, -1.5),
                (0.5, -0.5),
            ],
        );
        // Feature 1: class 1, score 0.85.
        assert_ring(
            &rings[1],
            &[
                (2.0, -2.0),
                (3.0, -2.0),
                (3.0, -3.0),
                (2.0, -3.0),
                (2.0, -2.0),
            ],
        );

        let classes = match collection.data("class").unwrap() {
            FeatureDataRef::Category(c) => c.as_ref().to_vec(),
            _ => panic!("expected a category column"),
        };
        assert_eq!(classes, vec![0u8, 1]);

        let scores = match collection.data("score").unwrap() {
            FeatureDataRef::Float(f) => f.as_ref().to_vec(),
            _ => panic!("expected a float column"),
        };
        // Scores round-trip through f32 in the model, so compare with a relaxed epsilon.
        assert_abs_diff_eq!(scores[0], 0.9, epsilon = 1e-6);
        assert_abs_diff_eq!(scores[1], 0.85, epsilon = 1e-6);

        Ok(collection.len())
    }
}

/// Tests of the model windows with a model that detects every pixel of value 1.
#[cfg(test)]
mod window_tests {
    use super::{OnnxObjectDetection, OnnxObjectDetectionParams, OnnxObjectDetectionProcessor};
    use crate::engine::{
        MockExecutionContext, ProcessingGraphOperatorPath, RasterQueryProcessor,
        SingleRasterSource, TypedRasterOperator, VectorOperator, VectorQueryProcessor,
    };
    use crate::machine_learning::onnx::window_tests::{RecordingProcessor, source, source_at};
    use crate::machine_learning::{
        MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use crate::util::test::test_ort_environment;
    use futures::TryStreamExt;
    use geoengine_datatypes::collections::{
        FeatureCollectionInfos, IntoGeometryIterator, MultiPolygonCollection,
    };
    use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
    use geoengine_datatypes::primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, MultiPolygonAccess, TimeInterval,
        VectorQueryRectangle,
    };
    use geoengine_datatypes::raster::{RasterDataType, TileIdx, TileSize};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;
    use std::sync::{Arc, Mutex};

    fn t0() -> TimeInterval {
        TimeInterval::new_unchecked(0, 5)
    }

    fn model_name() -> MlModelName {
        MlModelName {
            namespace: None,
            name: "pixels".into(),
        }
    }

    /// `test_detection_pixels.onnx`: an 8×8 window, every pixel of value 1 is an object of
    /// class 0 with a 3×3 box centred on it.
    fn exe_ctx(source_tile_size: usize) -> MockExecutionContext {
        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size =
            TileSize::new_unchecked(source_tile_size, source_tile_size);
        exe_ctx.ml_models.insert(
            model_name(),
            MlModelLoadingInfo {
                storage_path: test_data!("ml/onnx/test_detection_pixels.onnx").to_owned(),
                metadata: MlModelMetadata {
                    input_type: RasterDataType::F32,
                    output_type: RasterDataType::F32,
                    input_shape: MlTensorShape3D::new_y_x_bands(8, 8, 1),
                    output_shape: MlTensorShape3D::new_y_x_bands(6, 64, 1),
                    input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                    output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                    resolution_independent: false,
                },
            },
        );
        exe_ctx
    }

    fn params(overlap: u32) -> OnnxObjectDetectionParams {
        OnnxObjectDetectionParams {
            num_classes: 2,
            overlap: [overlap, overlap],
            ..OnnxObjectDetectionParams::new(model_name(), 1.)
        }
    }

    /// 16×16 pixels in tiles of 4, with the objects `(time, y, x)`.
    fn objects(
        times: &[TimeInterval],
        objects: &[(TimeInterval, isize, isize)],
    ) -> TypedRasterOperator {
        source(
            [16, 16],
            4,
            times,
            1,
            |time, _, y, x| {
                Some(if objects.contains(&(time, y, x)) {
                    1.
                } else {
                    0.
                })
            },
            |_| CacheHint::no_cache(),
        )
    }

    /// The world bounds of the pixels `y_min..y_max` × `x_min..x_max`.
    fn world([y_min, y_max, x_min, x_max]: [f64; 4]) -> BoundingBox2D {
        BoundingBox2D::new(
            Coordinate2D::new(x_min, -y_max),
            Coordinate2D::new(x_max, -y_min),
        )
        .unwrap()
    }

    async fn detect(
        source: TypedRasterOperator,
        overlap: u32,
        bounds: BoundingBox2D,
        time: TimeInterval,
    ) -> Vec<MultiPolygonCollection> {
        let exe_ctx = exe_ctx(4);
        OnnxObjectDetection {
            params: params(overlap),
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .multi_polygon()
        .unwrap()
        .vector_query(
            VectorQueryRectangle::new(bounds, time, ColumnSelection::all()),
            &exe_ctx.mock_query_context_test_default(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    }

    /// The boxes `[y_min, y_max, x_min, x_max]` in pixels and the times of all features.
    fn boxes(collections: &[MultiPolygonCollection]) -> Vec<([f64; 4], TimeInterval)> {
        collections
            .iter()
            .flat_map(|collection| {
                collection
                    .geometries()
                    .zip(collection.time_intervals().iter().copied())
                    .map(|(geometry, time)| {
                        let ring = &geometry.polygons()[0][0];
                        let (upper_left, lower_right) = (ring[0], ring[2]);
                        (
                            [-upper_left.y, -lower_right.y, upper_left.x, lower_right.x],
                            time,
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn everything() -> BoundingBox2D {
        world([0., 16., 0., 16.])
    }

    #[tokio::test]
    async fn it_reports_an_object_on_a_core_border_once() {
        // the source tiles of 4 differ from the model input of 8
        // with an overlap of 2, the cores are 4×4: pixel (3, 4) lies at the corner of four
        // cores, and all of their windows see it
        let found = detect(objects(&[t0()], &[(t0(), 3, 4)]), 2, everything(), t0()).await;
        assert_eq!(boxes(&found), vec![([2., 5., 3., 6.], t0())]);

        // without an overlap, the windows are the 8×8 cores: an object at the border of a window
        // is reported once, but its box is cut at the window
        let found = detect(objects(&[t0()], &[(t0(), 3, 8)]), 0, everything(), t0()).await;
        assert_eq!(boxes(&found), vec![([2., 5., 8., 10.], t0())]);
    }

    #[tokio::test]
    async fn it_detects_an_object_at_its_place_in_a_grid_whose_origin_is_far_from_zero() {
        // like NDVI: the data starts at (-180, 90), its pixel (0, 0) is pixel (-90, -180) of the
        // tiling grid, and its source tiles of 4 do not start at the data
        let source = source_at(
            Coordinate2D::new(-180., 90.),
            [16, 16],
            4,
            &[t0()],
            1,
            |_, _, y, x| Some(if (y, x) == (3, 4) { 1. } else { 0. }),
            |_| CacheHint::no_cache(),
        );
        let query =
            BoundingBox2D::new(Coordinate2D::new(-180., 74.), Coordinate2D::new(-164., 90.))
                .unwrap();
        let found = detect(source, 2, query, t0()).await;

        // the 3×3 box around the pixel (3, 4) of the data
        let rings = found
            .iter()
            .flat_map(|collection| {
                collection
                    .geometries()
                    .map(|geometry| geometry.polygons()[0][0].to_vec())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rings,
            vec![vec![
                Coordinate2D::new(-177., 88.),
                Coordinate2D::new(-174., 88.),
                Coordinate2D::new(-174., 85.),
                Coordinate2D::new(-177., 85.),
                Coordinate2D::new(-177., 88.),
            ]]
        );
    }

    #[tokio::test]
    async fn it_detects_in_each_time_step() {
        let t1 = TimeInterval::new_unchecked(5, 10);
        let found = detect(
            objects(&[t0(), t1], &[(t0(), 6, 6), (t1, 6, 6)]),
            2,
            everything(),
            TimeInterval::new_unchecked(0, 10),
        )
        .await;
        assert_eq!(
            boxes(&found),
            vec![([5., 8., 5., 8.], t0()), ([5., 8., 5., 8.], t1)]
        );
    }

    #[tokio::test]
    async fn it_returns_the_boxes_that_intersect_the_query() {
        let source = || {
            objects(
                &[t0()],
                &[
                    (t0(), 1, 1),
                    (t0(), 1, 6),
                    (t0(), 6, 1),
                    (t0(), 6, 9),
                    (t0(), 12, 12),
                ],
            )
        };
        let all = boxes(&detect(source(), 2, everything(), t0()).await);
        assert_eq!(all.len(), 5);

        // cuts through the cores of the second column
        let query = world([0., 8., 0., 5.5]);
        let found = boxes(&detect(source(), 2, query, t0()).await);
        let expected = all
            .into_iter()
            .filter(|(bounds, _)| world(*bounds).intersects_bbox(&query))
            .collect::<Vec<_>>();
        assert_eq!(found, expected);
        assert_eq!(found.len(), 3);
    }

    #[tokio::test]
    async fn it_rejects_more_than_256_classes() {
        let result = OnnxObjectDetection {
            params: OnnxObjectDetectionParams {
                num_classes: 257,
                ..params(0)
            },
            sources: SingleRasterSource {
                raster: objects(&[t0()], &[]),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx(4))
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn it_rejects_models_larger_than_the_largest_tile() {
        let mut exe_ctx = exe_ctx(4);
        let model = exe_ctx.ml_models.get_mut(&model_name()).unwrap();
        model.metadata.input_shape = MlTensorShape3D::new_y_x_bands(5000, 5000, 1);
        let result = OnnxObjectDetection {
            params: params(0),
            sources: SingleRasterSource {
                raster: objects(&[t0()], &[]),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn it_rejects_sources_and_models_that_do_not_fit() {
        let two_bands = source(
            [16, 16],
            4,
            &[t0()],
            2,
            |_, _, _, _| Some(0.),
            |_| CacheHint::no_cache(),
        );
        let (f32, u8) = (RasterDataType::F32, RasterDataType::U8);
        // the source, the model input and output types
        let cases = [
            // the model reads one band
            (two_bands, f32, f32),
            (objects(&[t0()], &[]), u8, f32),
            (objects(&[t0()], &[]), f32, u8),
        ];
        for (case, (source, input_type, output_type)) in cases.into_iter().enumerate() {
            let mut exe_ctx = exe_ctx(4);
            let metadata = &mut exe_ctx.ml_models.get_mut(&model_name()).unwrap().metadata;
            metadata.input_type = input_type;
            metadata.output_type = output_type;
            let result = OnnxObjectDetection {
                params: params(0),
                sources: SingleRasterSource { raster: source },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await;
            assert!(result.is_err(), "case {case}");
        }
    }

    #[tokio::test]
    async fn it_rejects_a_resolution_that_is_not_positive_and_a_negative_epsilon() {
        for (expected_resolution, resolution_epsilon) in [(-1., 0.01), (1., -0.1)] {
            let result = OnnxObjectDetection {
                params: OnnxObjectDetectionParams {
                    expected_resolution,
                    resolution_epsilon,
                    ..params(0)
                },
                sources: SingleRasterSource {
                    raster: objects(&[t0()], &[]),
                },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx(4))
            .await;
            assert!(
                result.is_err(),
                "{expected_resolution}, {resolution_epsilon}"
            );
        }
    }

    #[tokio::test]
    async fn it_feeds_no_data_as_the_no_data_value_of_the_model() {
        // the model detects pixels of value 1, which is its no-data value here
        let source = source(
            [16, 16],
            4,
            &[t0()],
            1,
            |_, _, y, x| ((y, x) != (5, 5)).then_some(0.),
            |_| CacheHint::no_cache(),
        );
        let mut exe_ctx = exe_ctx(4);
        exe_ctx
            .ml_models
            .get_mut(&model_name())
            .unwrap()
            .metadata
            .input_no_data_handling =
            MlModelInputNoDataHandling::EncodedNoData { no_data_value: 1. };
        let found: Vec<MultiPolygonCollection> = OnnxObjectDetection {
            params: params(0),
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .multi_polygon()
        .unwrap()
        .vector_query(
            VectorQueryRectangle::new(everything(), t0(), ColumnSelection::all()),
            &exe_ctx.mock_query_context_test_default(),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
        assert_eq!(boxes(&found), vec![([4., 7., 4., 7.], t0())]);
    }

    #[tokio::test]
    async fn it_keeps_the_cache_hint_of_the_window() {
        // the window of the core at the origin covers the source tiles 0..2 × 0..2
        let source = source(
            [16, 16],
            4,
            &[t0()],
            1,
            |_, _, y, x| Some(if (y, x) == (1, 1) { 1. } else { 0. }),
            |tile| {
                CacheHint::seconds(if tile == TileIdx::new_y_x(1, 1) {
                    60
                } else {
                    600
                })
            },
        );
        let found = detect(source, 0, everything(), t0()).await;
        assert_eq!(found.len(), 1);
        let ttl = found[0].cache_hint.total_ttl_seconds().seconds();
        assert!((1..=60).contains(&ttl), "{ttl}");
    }

    #[tokio::test]
    async fn it_reads_nothing_for_a_query_far_outside_the_data() {
        let exe_ctx = exe_ctx(4);
        let source = objects(&[t0()], &[(t0(), 6, 6)])
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let operator = OnnxObjectDetection {
            params: params(2),
            sources: SingleRasterSource {
                raster: objects(&[t0()], &[(t0(), 6, 6)]),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let processor = OnnxObjectDetectionProcessor::new(
            RecordingProcessor {
                source: source.query_processor().unwrap().get_f32().unwrap(),
                queries: queries.clone(),
            }
            .boxed(),
            operator.result_descriptor().clone(),
            exe_ctx.ml_models[&model_name()].clone(),
            params(2),
            TileSize::new_unchecked(4, 4),
            test_ort_environment(),
        );

        let found: Vec<MultiPolygonCollection> = processor
            .vector_query(
                VectorQueryRectangle::new(
                    world([1000., 1100., 1000., 1100.]),
                    t0(),
                    ColumnSelection::all(),
                ),
                &exe_ctx.mock_query_context_test_default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(found.len(), 0);
        assert!(queries.lock().unwrap().is_empty());
    }
}
