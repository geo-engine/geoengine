use std::collections::HashMap;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use geoengine_datatypes::collections::{MultiPolygonCollection, VectorDataType};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_datatypes::primitives::{
    BandSelection, BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, FeatureData,
    FeatureDataType, Measurement, MultiPolygon, RasterQueryRectangle, SpatialResolution,
    VectorQueryRectangle,
};
use geoengine_datatypes::raster::{
    GridBounds, GridIntersection, GridShape2D, GridSize, RasterDataType, RasterTile2D,
    TileInformation, TileSize, TilingStrategy,
};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::sync::Arc;

use crate::adapters::{FeatureCollectionStreamExt, RasterSubQueryAdapter};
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
    detection_decoder::{Detection, decode_yolo, nms, num_channels, output_fits},
    error::{InputResolutionMismatch, InputTypeMismatch, UnsupportedDetectionOutputShape},
    inference::{InferenceEnvironment, RemoteModel},
    model_checks::{check_model_input_features, check_model_shape_limits},
    onnx::{ModelInput, model_input, window_bands},
};
use crate::optimization::OptimizationError;
use crate::processing::ReTileSubQuery;
use crate::util::Result;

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
    /// Whether the model's raw output `[4 (+1) + classes, candidates]` has an objectness score at
    /// channel 4 (YOLOv5/v6/v7) or starts with the class scores there (YOLOv8/v9/11). Exports
    /// with built-in NMS (e.g. the end-to-end export of `YOLOv10`) are not supported.
    pub objectness: bool,
    /// Number of object classes the model can predict, 1 to 256.
    pub num_classes: u32,
    /// Confidence threshold applied to decoded detections, in [0, 1].
    pub conf_threshold: f32,
    /// `IoU` threshold for non-maximum suppression, in [0, 1].
    pub iou_threshold: f32,
    /// How far each model window reaches beyond its core on each side, in pixels `[y, x]`;
    /// neighbouring windows share twice as many.
    /// Less than half the model input per axis.
    #[serde(default)]
    pub overlap: [u32; 2],
}

/// Applies an object-detection ONNX model to a raster and emits the detected
/// bounding boxes as `MultiPolygon` rectangle features.
///
/// The model runs on windows of its input size. Each window reaches `overlap` beyond its core on
/// each side, so neighbours share 2 × `overlap`; the cores tile the source grid. A detection is
/// kept only by the window whose core contains the centre of its box, so an object is usually
/// reported once: there is no non-maximum suppression across windows, which see different
/// surroundings.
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
        // shortcut: the candidates of the output count as columns, which rejects exports of more than the largest tile, e.g. YOLO's 8400; drop when the metadata describes detections
        check_model_shape_limits(
            metadata,
            context.tiling_specification().max_tile_size_pixels,
        )?;

        // the cores between the overlaps must not be empty
        let core = TileSize::new(
            (metadata.input_shape.y as usize).saturating_sub(2 * params.overlap[0] as usize),
            (metadata.input_shape.x as usize).saturating_sub(2 * params.overlap[1] as usize),
        )
        .map_err(|_| error::Error::InvalidOperatorSpec {
            reason: format!(
                "The overlap {:?} must be less than half the model input {:?} per axis.",
                params.overlap, metadata.input_shape
            ),
        })?;

        // class ids are stored as `u8`
        ensure!(
            (1..=256).contains(&params.num_classes),
            error::InvalidOperatorSpec {
                reason: format!(
                    "The number of classes must be 1 to 256, found {}.",
                    params.num_classes
                ),
            }
        );
        ensure!(
            (0. ..=1.).contains(&params.conf_threshold)
                && (0. ..=1.).contains(&params.iou_threshold),
            error::InvalidOperatorSpec {
                reason: format!(
                    "The thresholds must be in [0, 1], found {} and {}.",
                    params.conf_threshold, params.iou_threshold
                ),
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
                actual_x: actual.x().get(),
                actual_y: actual.y().get(),
                epsilon,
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
        check_model_input_features(
            metadata,
            GridShape2D::new([
                metadata.input_shape.y as usize,
                metadata.input_shape.x as usize,
            ]),
            in_descriptor.bands.count(),
        )?;
        ensure!(
            metadata.input_type == in_descriptor.data_type,
            InputTypeMismatch {
                model_input_type: metadata.input_type,
                source_type: in_descriptor.data_type,
            }
        );
        // detectors export `[channels, N]` or `[1, channels, N]`, both `y = channels, x = N`;
        // other channels would decode garbage
        let expected_channels = num_channels(params.num_classes as usize, params.objectness);
        ensure!(
            metadata.output_shape.y as usize == expected_channels
                && metadata.output_shape.bands == 1,
            UnsupportedDetectionOutputShape {
                shape: [
                    metadata.output_shape.y,
                    metadata.output_shape.x,
                    metadata.output_shape.bands,
                ]
                .map(i64::from)
                .to_vec(),
                expected_channels,
            }
        );

        let columns = HashMap::from([
            (
                "class".to_string(),
                VectorColumnInfo {
                    data_type: FeatureDataType::Category,
                    measurement: Measurement::Unitless,
                },
            ),
            (
                "score".to_string(),
                VectorColumnInfo {
                    data_type: FeatureDataType::Float,
                    measurement: Measurement::Unitless,
                },
            ),
        ]);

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
            inference_environment: context.inference_environment().clone(),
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
    inference_environment: InferenceEnvironment,
}

#[async_trait]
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
            OnnxObjectDetectionProcessor {
                source,
                result_descriptor: self.result_descriptor.clone(),
                model_loading_info: self.model_loading_info.clone(),
                params: self.params.clone(),
                core: self.core,
                inference_environment: self.inference_environment.clone(),
            }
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

    async fn optimize(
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
    inference_environment: InferenceEnvironment,
}

impl OnnxObjectDetectionProcessor {
    /// Runs the model on the window of all `bands` and returns the detections it keeps, if any.
    async fn detect(
        &self,
        remote_model: &RemoteModel,
        bands: Vec<RasterTile2D<f32>>,
        query_bounds: BoundingBox2D,
    ) -> Result<Option<MultiPolygonCollection>> {
        let core = &bands[0];
        let time = core.time;
        let window = TileInformation::new(core.tile_position, self.core, core.global_geo_transform)
            .global_pixel_bounds()
            .grown_by(self.params.overlap.map(|overlap| overlap as usize));
        let cache_hint = bands
            .iter()
            .fold(CacheHint::max_duration(), |mut cache_hint, band| {
                cache_hint.merge_with(&band.cache_hint);
                cache_hint
            });

        let metadata = self.model_loading_info.metadata.clone();
        let (core_shape, overlap) = (
            self.core.grid_shape(),
            self.params.overlap.map(|overlap| overlap as usize),
        );
        let no_data = metadata
            .input_no_data_handling
            .no_data_value_encoding()
            .unwrap_or(0.);
        let input = crate::util::spawn_blocking(move || {
            model_input(&bands, &metadata, core_shape, overlap, no_data)
        })
        .await?;
        let Some(ModelInput { shape, pixels, .. }) = input else {
            return Ok(None);
        };

        let detections = self.run_model(remote_model, &shape, pixels).await?;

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

        let (mut geometries, mut classes, mut scores) = (Vec::new(), Vec::new(), Vec::new());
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
            geometries.push(MultiPolygon::new(vec![vec![ring]])?);
            classes.push(detection.class_id as u8);
            scores.push(f64::from(detection.score));
        }

        if geometries.is_empty() {
            return Ok(None);
        }
        let collection = MultiPolygonCollection::from_data(
            geometries,
            vec![time; classes.len()],
            HashMap::from([
                ("class".to_string(), FeatureData::Category(classes)),
                ("score".to_string(), FeatureData::Float(scores)),
            ]),
            cache_hint,
        )?;
        Ok(Some(collection))
    }

    /// Runs the model on one window and returns its decoded detections above the confidence
    /// threshold, after the non-maximum suppression.
    async fn run_model(
        &self,
        remote_model: &RemoteModel,
        shape: &[i64],
        pixels: Vec<f32>,
    ) -> Result<Vec<Detection>> {
        let outputs = self
            .inference_environment
            .infer(
                remote_model,
                &self.model_loading_info,
                shape,
                pixels,
                &[remote_model.output_name.as_str()],
            )
            .await?;
        let output = &outputs[0];
        let (num_classes, objectness) = (self.params.num_classes as usize, self.params.objectness);
        let expected_channels = num_channels(num_classes, objectness);
        // a dynamic channel dimension passes the model checks
        ensure!(
            output_fits(&output.shape, expected_channels),
            UnsupportedDetectionOutputShape {
                shape: output.shape.clone(),
                expected_channels,
            }
        );
        let raw = output.values::<f32>()?;
        let (conf_threshold, iou_threshold) =
            (self.params.conf_threshold, self.params.iou_threshold);
        Ok(crate::util::spawn_blocking(move || {
            let detections = decode_yolo(&raw, num_classes, objectness)
                .into_iter()
                .filter(|detection| detection.score >= conf_threshold)
                .collect::<Vec<_>>();
            nms(&detections, iou_threshold)
        })
        .await?)
    }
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
        let query_pixels = geo_transform
            .bounding_box_2d_to_intersecting_grid_bounds(&query.spatial_bounds())
            .grown_by([input_shape.y, input_shape.x].map(|size| (size / 2) as usize));
        let overlap = self.params.overlap.map(|overlap| overlap as usize);
        // a window reads data if its core is at most the overlap away from it
        let data_pixels = tiling_grid.tiling_grid_bounds().grown_by(overlap);
        let Some(visited) = query_pixels.intersection(&data_pixels) else {
            return Ok(stream::empty().boxed());
        };

        // pushes the model to the worker, if it does not have it yet, as `Onnx` does
        let remote_model = Arc::new(
            self.inference_environment
                .model(&self.model_loading_info)
                .await?,
        );
        let query_bounds = query.spatial_bounds();

        // the model windows, all bands of each, in the order time, tile, band
        let bands = source_descriptor.bands.count();
        Ok(RasterSubQueryAdapter::<'a, f32, _, _, _>::new(
            &self.source,
            RasterQueryRectangle::new(
                visited,
                query.time_interval(),
                BandSelection::new((0..bands).collect())?,
            ),
            TilingStrategy::new(self.core, geo_transform),
            ctx,
            ReTileSubQuery::new(overlap),
            self.source.time_query(query.time_interval(), ctx).await?,
        )
        .chunks(bands as usize)
        .map(move |chunk| {
            let remote_model = remote_model.clone();
            async move {
                self.detect(
                    &remote_model,
                    window_bands(chunk, bands as usize)?,
                    query_bounds,
                )
                .await
            }
        })
        // the windows' round trips to the worker overlap; `buffered` keeps their order
        .buffered(self.inference_environment.requests_per_query())
        .try_filter_map(|collection| async move { Ok(collection) })
        .merge_chunks(ctx.chunk_byte_size().into())
        .boxed())
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        &self.result_descriptor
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
    use crate::machine_learning::inference::test_worker_environment;
    use crate::machine_learning::onnx::window_tests::{
        RecordingProcessor, model_name, source, source_at, t0,
    };
    use crate::machine_learning::{
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use crate::util::Result;
    use futures::TryStreamExt;
    use geoengine_datatypes::collections::{
        FeatureCollectionInfos, IntoGeometryIterator, MultiPolygonCollection,
    };
    use geoengine_datatypes::machine_learning::MlTensorShape3D;
    use geoengine_datatypes::primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, FeatureDataRef, Measurement,
        MultiPolygonAccess, TimeInterval, VectorQueryRectangle,
    };
    use geoengine_datatypes::raster::{RasterDataType, TileIdx, TileSize};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;
    use std::sync::{Arc, Mutex};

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
                    output_measurement: Measurement::Unitless,
                    input_dim_order: MlModelInputDimOrder::BandsLast,
                    resolution_independent: false,
                    detection: None,
                },
            },
        );
        exe_ctx.inference_environment = test_worker_environment();
        exe_ctx
    }

    fn params(overlap: u32) -> OnnxObjectDetectionParams {
        OnnxObjectDetectionParams {
            model: model_name(),
            expected_resolution: 1.,
            resolution_epsilon: 0.01,
            objectness: false,
            num_classes: 2,
            conf_threshold: 0.5,
            iou_threshold: 0.5,
            overlap: [overlap, overlap],
        }
    }

    /// 16×16 pixels in tiles of 4, with the objects `(time, y, x)`.
    fn objects(
        times: &[TimeInterval],
        objects: &[(TimeInterval, isize, isize)],
    ) -> TypedRasterOperator {
        objects_in_tiles(4, times, objects)
    }

    /// [`objects`] in tiles of `tile_size`.
    fn objects_in_tiles(
        tile_size: usize,
        times: &[TimeInterval],
        objects: &[(TimeInterval, isize, isize)],
    ) -> TypedRasterOperator {
        source(
            [16, 16],
            tile_size,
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
        detect_with(source, params(overlap), &exe_ctx(4), bounds, time)
            .await
            .unwrap()
    }

    async fn detect_with(
        source: TypedRasterOperator,
        params: OnnxObjectDetectionParams,
        exe_ctx: &MockExecutionContext,
        bounds: BoundingBox2D,
        time: TimeInterval,
    ) -> Result<Vec<MultiPolygonCollection>> {
        OnnxObjectDetection {
            params,
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
        .await?
        .query_processor()?
        .multi_polygon()
        .expect("detections are polygons")
        .vector_query(
            VectorQueryRectangle::new(bounds, time, ColumnSelection::all()),
            &exe_ctx.mock_query_context_test_default(),
        )
        .await?
        .try_collect()
        .await
    }

    /// The `class` and `score` columns of all features.
    fn classes_and_scores(collections: &[MultiPolygonCollection]) -> Vec<(u8, f64)> {
        collections
            .iter()
            .flat_map(|collection| {
                let (FeatureDataRef::Category(classes), FeatureDataRef::Float(scores)) = (
                    collection.data("class").unwrap(),
                    collection.data("score").unwrap(),
                ) else {
                    panic!("class is a category and score a float column");
                };
                classes
                    .as_ref()
                    .iter()
                    .copied()
                    .zip(scores.as_ref().iter().copied())
                    .collect::<Vec<_>>()
            })
            .collect()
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
        // the pixel value is the score of class 0
        assert_eq!(classes_and_scores(&found), vec![(0, 1.)]);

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
    async fn it_detects_the_same_in_source_tiles_of_other_sizes() {
        let objects = [(t0(), 0, 0), (t0(), 3, 4), (t0(), 7, 8), (t0(), 15, 9)];
        let reference = boxes(
            &detect(
                objects_in_tiles(4, &[t0()], &objects),
                2,
                everything(),
                t0(),
            )
            .await,
        );
        assert_eq!(reference.len(), 4);
        for tile_size in [3, 16] {
            let found = detect_with(
                objects_in_tiles(tile_size, &[t0()], &objects),
                params(2),
                &exe_ctx(tile_size),
                everything(),
                t0(),
            )
            .await
            .unwrap();
            assert_eq!(boxes(&found), reference, "source tiles of {tile_size}");
        }
    }

    #[tokio::test]
    async fn it_rejects_invalid_classes_and_thresholds() {
        for (num_classes, conf_threshold, iou_threshold) in [
            (0, 0.5, 0.5),
            (257, 0.5, 0.5),
            (2, f32::NAN, 0.5),
            (2, 1.5, 0.5),
            (2, 0.5, -0.1),
            (2, 0.5, f32::INFINITY),
        ] {
            let result = OnnxObjectDetection {
                params: OnnxObjectDetectionParams {
                    num_classes,
                    conf_threshold,
                    iou_threshold,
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
                "{num_classes}, {conf_threshold}, {iou_threshold}"
            );
        }
    }

    /// The model emits 6 channels for 2 classes: another class count would decode garbage.
    #[tokio::test]
    async fn it_rejects_a_num_classes_that_disagrees_with_the_model() {
        let result = detect_with(
            objects(&[t0()], &[(t0(), 6, 6)]),
            OnnxObjectDetectionParams {
                num_classes: 5,
                ..params(0)
            },
            &exe_ctx(4),
            everything(),
            t0(),
        )
        .await;
        let Err(error) = result else {
            panic!("the class count must be rejected")
        };
        assert!(error.to_string().contains("numClasses"), "{error}");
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
    async fn it_reports_both_axes_of_a_resolution_that_does_not_match() {
        use crate::engine::{
            RasterBandDescriptors, RasterOperator, RasterResultDescriptor, SpatialGridDescriptor,
            TimeDescriptor,
        };
        use crate::mock::{MockRasterSource, MockRasterSourceParams};
        use geoengine_datatypes::raster::{GeoTransform, GridBoundingBox2D};
        use geoengine_datatypes::spatial_reference::SpatialReference;

        // pixels of 1 × 2
        let source = MockRasterSource::<f32> {
            params: MockRasterSourceParams {
                data: vec![],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(t0())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_with_coordinate_x_y_unchecked(0., 1., 0., -2.),
                        GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        let result = OnnxObjectDetection {
            params: params(0),
            sources: SingleRasterSource { raster: source },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx(4))
        .await;
        let Err(error) = result else {
            panic!("the resolution must be rejected")
        };
        assert!(error.to_string().contains("(x 1, y 2)"), "{error}");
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
        let found = detect_with(source, params(0), &exe_ctx, everything(), t0())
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
        let processor = OnnxObjectDetectionProcessor {
            source: RecordingProcessor {
                source: source.query_processor().unwrap().get_f32().unwrap(),
                queries: queries.clone(),
            }
            .boxed(),
            result_descriptor: operator.result_descriptor().clone(),
            model_loading_info: exe_ctx.ml_models[&model_name()].clone(),
            params: params(2),
            core: TileSize::new_unchecked(4, 4),
            inference_environment: exe_ctx.inference_environment.clone(),
        };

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
