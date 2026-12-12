use crate::{
    engine::{
        BoxRasterQueryProcessor, CanonicOperatorName, ExecutionContext, InitializedRasterOperator,
        InitializedSources, Operator, OperatorName, ProcessingGraphOperatorPath, QueryContext,
        QueryProcessor, RasterBandDescriptor, RasterOperator, RasterQueryProcessor,
        RasterResultDescriptor, SingleRasterSource, TypedRasterOperator, TypedRasterQueryProcessor,
    },
    error,
    machine_learning::{
        MlModelInputNoDataHandling, MlModelLoadingInfo, ModelTiling,
        error::{
            InputTypeMismatch, InvalidInputTensorShape, Ort, UnsupportedNumberOfOutputAttributes,
        },
        onnx_util::{OrtEnvironment, load_onnx_model_from_loading_info, read_model_input},
    },
    optimization::OptimizationError,
    processing::{Downsampling, DownsamplingMethod, DownsamplingParams, DownsamplingResolution},
    util::Result,
};
use async_trait::async_trait;
use float_cmp::approx_eq;
use futures::stream::BoxStream;
use futures::{StreamExt, stream};
use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, Measurement, RasterQueryRectangle, SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::{
    EmptyGrid2D, Grid2D, GridBoundingBox2D, GridIntersection, MaskedGrid, Pixel, RasterTile2D,
    TileInformation, TileInformationIter, TileSize,
};
use ndarray::{Array4, ArrayView2, Axis, s};
use ort::session::Session;
use ort::value::{IntoTensorElementType, PrimitiveTensorElementType, TensorRef};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};

/// The Onnx operator applies an onnx model to a stack of raster bands and produces a single output tile from each stack.
/// *Each of the bands might be empty.*
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnnxParams {
    /// the name of the model
    pub model: MlModelName,
    /// The size of the output tiles: the central part of the model output that is kept.
    /// The whole model output if `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tile_size: Option<TileSize>,
}

impl OnnxParams {
    pub fn new(model: MlModelName) -> Self {
        Self {
            model,
            tile_size: None,
        }
    }
}

/// This `QueryProcessor` applies a ml model in Onnx format on all bands of its input raster series.
///
/// The model reads its input with a sub-query per output tile: the tile's pixels and the halo
/// around them that the model needs, see [`crate::machine_learning::MlModelMetadata::tiling`].
pub type Onnx = Operator<OnnxParams, SingleRasterSource>;

impl OperatorName for Onnx {
    const TYPE_NAME: &'static str = "Onnx";
}

#[async_trait]
impl RasterOperator for Onnx {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let name = CanonicOperatorName::from(&self);
        let source_operator = self.sources.raster.clone();

        let source = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?
            .raster;

        let in_descriptor = source.result_descriptor();

        let model_loading_info = context.ml_model_loading_info(&self.params.model).await?;
        let metadata = &model_loading_info.metadata;

        let tiling =
            metadata.tiling(self.params.tile_size, in_descriptor.spatial_grid.tile_size)?;

        // check that the number of input bands fits the model input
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
        ensure!(
            metadata.output_is_single_attribute(),
            UnsupportedNumberOfOutputAttributes {
                output_attributes: metadata.num_output_bands()
            }
        );

        // check that input type fits model input type
        ensure!(
            metadata.input_type == in_descriptor.data_type,
            InputTypeMismatch {
                model_input_type: metadata.input_type,
                source_type: in_descriptor.data_type,
            }
        );

        let out_descriptor = RasterResultDescriptor {
            data_type: metadata.output_type,
            spatial_reference: in_descriptor.spatial_reference,
            time: in_descriptor.time,
            spatial_grid: in_descriptor.spatial_grid.with_tile_size(tiling.tile),
            bands: vec![RasterBandDescriptor::new(
                "prediction".to_string(), // TODO: parameter of the operator?
                Measurement::Unitless,    // TODO: get output measurement from model metadata
            )]
            .try_into()?,
        };

        Ok(Box::new(InitializedOnnx {
            name,
            path,
            params: self.params,
            result_descriptor: out_descriptor,
            source,
            source_operator,
            model_loading_info,
            tiling,
            ort_environment: context.ort_environment().clone(),
        }))
    }

    span_fn!(Onnx);
}

pub struct InitializedOnnx {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: OnnxParams,
    result_descriptor: RasterResultDescriptor,
    source: Box<dyn InitializedRasterOperator>,
    /// the source as given, for `optimize` of a model that must run on the full resolution
    source_operator: TypedRasterOperator,
    model_loading_info: MlModelLoadingInfo,
    tiling: ModelTiling,
    ort_environment: OrtEnvironment,
}

impl InitializedRasterOperator for InitializedOnnx {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source = self.source.query_processor()?;

        Ok(call_on_generic_raster_processor!(
            source, input => {
                call_generic_raster_processor!(
                    self.model_loading_info.metadata.output_type,
                    OnnxProcessor::new(
                        input,
                        self.result_descriptor.clone(),
                        self.model_loading_info.clone(),
                        self.tiling,
                        self.ort_environment.clone(),
                    )
                    .boxed()
                )
            }
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        Onnx::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        if self.model_loading_info.metadata.resolution_independent {
            return Ok(Onnx {
                params: self.params.clone(),
                sources: SingleRasterSource {
                    raster: self.source.optimize(target_resolution)?,
                },
            }
            .typed());
        }

        // the model runs on the full resolution and its output is downsampled, so that the
        // operators above get the resolution they asked for
        let onnx = Onnx {
            params: self.params.clone(),
            sources: SingleRasterSource {
                raster: self.source_operator.clone(),
            },
        }
        .typed();
        if target_resolution == self.result_descriptor.spatial_grid.spatial_resolution() {
            return Ok(onnx);
        }
        Ok(Downsampling {
            params: DownsamplingParams {
                sampling_method: DownsamplingMethod::NearestNeighbor,
                output_resolution: DownsamplingResolution::Resolution(target_resolution),
                output_origin_reference: None,
            },
            sources: SingleRasterSource { raster: onnx },
        }
        .typed())
    }
}

pub(crate) struct OnnxProcessor<TIn, TOut> {
    source: BoxRasterQueryProcessor<TIn>, // as most ml algorithms work on f32 we use this as input type
    result_descriptor: RasterResultDescriptor,
    model_loading_info: MlModelLoadingInfo,
    phantom: std::marker::PhantomData<TOut>,
    tiling: ModelTiling,
    ort_environment: OrtEnvironment,
}

impl<TIn, TOut> OnnxProcessor<TIn, TOut> {
    pub fn new(
        source: BoxRasterQueryProcessor<TIn>,
        result_descriptor: RasterResultDescriptor,
        model_loading_info: MlModelLoadingInfo,
        tiling: ModelTiling,
        ort_environment: OrtEnvironment,
    ) -> Self {
        Self {
            source,
            result_descriptor,
            model_loading_info,
            phantom: Default::default(),
            tiling,
            ort_environment,
        }
    }
}

/// The state of the output stream: the next output tile is the next tile of `tiles` at `time`.
struct QueryState<'a> {
    session: Session,
    times: BoxStream<'a, Result<TimeInterval>>,
    tiles: TileInformationIter,
    time: Option<TimeInterval>,
}

impl<TIn, TOut> OnnxProcessor<TIn, TOut>
where
    TIn: Pixel + NoDataValueIn + IntoTensorElementType + PrimitiveTensorElementType,
    TOut: Pixel + NoDataValueOut + IntoTensorElementType + PrimitiveTensorElementType,
{
    /// Computes one output tile. Returns the session, which the blocking model run borrows.
    #[allow(clippy::too_many_lines)]
    async fn output_tile(
        &self,
        mut session: Session,
        time: TimeInterval,
        tile: TileInformation,
        ctx: &dyn QueryContext,
    ) -> Result<(RasterTile2D<TOut>, Session)> {
        let metadata = &self.model_loading_info.metadata;
        let source_descriptor = self.source.raster_result_descriptor();
        let shape = tile.tile_size.grid_shape();
        let [height, width] = tile.tile_size.into_inner();
        let [halo_y, halo_x] = self.tiling.halo;

        let tile_bounds = tile.global_pixel_bounds();
        let window = GridBoundingBox2D::new_unchecked(
            [
                tile_bounds.y_min() - halo_y as isize,
                tile_bounds.x_min() - halo_x as isize,
            ],
            [
                tile_bounds.y_max() + halo_y as isize,
                tile_bounds.x_max() + halo_x as isize,
            ],
        );
        let empty_tile = |cache_hint| {
            RasterTile2D::new_with_tile_info(
                time,
                tile,
                0,
                EmptyGrid2D::new(shape).into(),
                cache_hint,
            )
        };

        if !window.intersects(
            &source_descriptor
                .tiling_grid_definition()
                .tiling_grid_bounds(),
        ) {
            return Ok((empty_tile(CacheHint::max_duration()), session));
        }

        let in_no_data_value = metadata
            .input_no_data_handling
            .no_data_value_encoding()
            .map_or(TIn::NO_DATA_IN_FALLBACK, |v| TIn::from_(v));
        let input = read_model_input(
            &self.source,
            window,
            time,
            source_descriptor.bands.count(),
            in_no_data_value,
            ctx,
        )
        .await?;

        // a band counts as empty if it has no valid pixel inside the tile, the halo does not count
        let tile_valid = input
            .valid
            .slice(s![halo_y..halo_y + height, halo_x..halo_x + width, ..]);
        let mut band_has_data = tile_valid
            .axis_iter(Axis(2))
            .map(|band| band.iter().any(|&valid| valid));
        let (skip_tile, mut output_mask) = match metadata.input_no_data_handling {
            // the model is not called if all bands are empty, it can handle missing data
            MlModelInputNoDataHandling::EncodedNoData { .. } => (
                !band_has_data.any(|has_data| has_data),
                tile_valid.map_axis(Axis(2), |pixel| pixel.iter().any(|&valid| valid)),
            ),
            // the model is not called if any band is empty, it can't handle missing data
            MlModelInputNoDataHandling::SkipIfNoData => (
                !band_has_data.all(|has_data| has_data),
                tile_valid.map_axis(Axis(2), |pixel| pixel.iter().all(|&valid| valid)),
            ),
        };

        if skip_tile || !output_mask.iter().any(|&valid| valid) {
            tracing::trace!("Skipping Tile {:?}", tile.tile_position);
            return Ok((empty_tile(input.cache_hint), session));
        }

        let input_name = session.inputs()[0].name().to_string();
        let per_pixel = metadata.input_is_single_pixel();
        let (session, output) = crate::util::spawn_blocking(move || {
            let output = run_model::<TIn, TOut>(&mut session, &input_name, input.data, per_pixel);
            (session, output)
        })
        .await?;
        let output = output?;

        // cut the crop off the model output
        let out_shape = if per_pixel {
            (height, width)
        } else {
            (
                metadata.output_shape.y as usize,
                metadata.output_shape.x as usize,
            )
        };
        let [crop_y, crop_x] = self.tiling.crop;
        let output = ArrayView2::from_shape(out_shape, &output).map_err(|_| {
            error::Error::MustNotHappen {
                message: "the model output has the shape of its metadata".to_string(),
            }
        })?;
        let output = output
            .slice(s![crop_y..crop_y + height, crop_x..crop_x + width])
            .iter()
            .copied()
            .collect::<Vec<TOut>>();

        // update the mask based on out no data value
        let out_no_data_value = metadata
            .output_no_data_handling
            .no_data_value_encoding()
            .map(|v| TOut::from_(v))
            .or(TOut::NO_DATA_OUT_FALLBACK); // Int types return Some or None while float types fallback to Some(NaN)
        if let Some(out_no_data) = out_no_data_value {
            for (valid, value) in output_mask.iter_mut().zip(&output) {
                *valid = *valid && !out_no_data.is_no_data(*value);
            }
        }

        if !output_mask.iter().any(|&valid| valid) {
            return Ok((empty_tile(input.cache_hint), session));
        }

        let grid = MaskedGrid::new(
            Grid2D::new(shape, output)?,
            Grid2D::new(shape, output_mask.iter().copied().collect())?,
        )?;

        Ok((
            RasterTile2D::new_with_tile_info(time, tile, 0, grid.into(), input.cache_hint),
            session,
        ))
    }
}

/// Runs the model on one input and returns its first output, flattened.
fn run_model<TIn, TOut>(
    session: &mut Session,
    input_name: &str,
    data: Array4<TIn>,
    per_pixel: bool,
) -> Result<Vec<TOut>>
where
    TIn: Pixel + IntoTensorElementType + PrimitiveTensorElementType,
    TOut: Pixel + IntoTensorElementType + PrimitiveTensorElementType,
{
    let outputs = if per_pixel {
        // a per-pixel model gets one sample per pixel: [pixels, bands]
        let (_, height, width, bands) = data.dim();
        let samples = data
            .into_shape_with_order((height * width, bands))
            .map_err(|_| error::Error::MustNotHappen {
                message: "the model input is contiguous".to_string(),
            })?;
        session
            .run(ort::inputs![input_name => TensorRef::from_array_view(&samples).context(Ort)?])
            .context(Ort)?
    } else {
        session
            .run(ort::inputs![input_name => TensorRef::from_array_view(&data).context(Ort)?])
            .context(Ort)?
    };

    // assume the first output is the prediction and ignore the other outputs (e.g. probabilities for classification)
    // we don't access the output by name because it can vary, e.g. "output_label" vs "variable"
    let (_shape, predictions) = outputs[0].try_extract_tensor::<TOut>().context(Ort)?;
    Ok(predictions.to_vec())
}

#[async_trait]
impl<TIn, TOut> QueryProcessor for OnnxProcessor<TIn, TOut>
where
    TIn: Pixel + NoDataValueIn + IntoTensorElementType + PrimitiveTensorElementType,
    TOut: Pixel + NoDataValueOut + IntoTensorElementType + PrimitiveTensorElementType,
{
    type Output = RasterTile2D<TOut>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<RasterTile2D<TOut>>>> {
        // TODO: re-use session accross queries?
        // TODO: use another method: https://github.com/pykeio/ort/issues/402#issuecomment-2949993914
        let session = load_onnx_model_from_loading_info(
            self.ort_environment.get().await?,
            &self.model_loading_info,
        )?;

        let state = QueryState {
            session,
            times: self.source.time_query(query.time_interval(), ctx).await?,
            tiles: self
                .result_descriptor
                .tiling_grid_definition()
                .generate_data_tiling_strategy()
                .tile_information_iterator_from_pixel_bounds(query.spatial_bounds()),
            time: None,
        };

        // one output tile at a time, in the order time, then tile
        let stream = stream::try_unfold(state, move |mut state| async move {
            let (time, tile) = loop {
                if let Some(time) = state.time
                    && let Some(tile) = state.tiles.next()
                {
                    break (time, tile);
                }
                match state.times.next().await {
                    Some(time) => {
                        state.time = Some(time?);
                        state.tiles.reset();
                    }
                    None => return Ok(None),
                }
            };

            let (tile, session) = self.output_tile(state.session, time, tile, ctx).await?;
            state.session = session;
            Ok(Some((tile, state)))
        });

        Ok(stream.boxed())
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        &self.result_descriptor
    }
}

#[async_trait]
impl<TIn, TOut> RasterQueryProcessor for OnnxProcessor<TIn, TOut>
where
    TIn: Pixel + NoDataValueIn + IntoTensorElementType + PrimitiveTensorElementType,
    TOut: Pixel + NoDataValueOut + IntoTensorElementType + PrimitiveTensorElementType,
{
    type RasterType = TOut;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.source.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<'a, Result<crate::engine::Footprint>>> {
        // the model gives no data where its input has none: the output mask comes from the
        // input's validity, so the footprints are those of all input bands
        let bands = self.source.raster_result_descriptor().bands.count();
        self.source
            .footprint_query(
                query.select_attributes(BandSelection::new((0..bands).collect())?),
                detail,
                ctx,
            )
            .await
    }
}

// Trait to handle mapping masked pixels to model inputs for all datatypes.
pub(crate) trait NoDataValueIn {
    const NO_DATA_IN_FALLBACK: Self;
}

impl NoDataValueIn for f32 {
    const NO_DATA_IN_FALLBACK: Self = f32::NAN;
}

impl NoDataValueIn for f64 {
    const NO_DATA_IN_FALLBACK: Self = f64::NAN;
}

// Define a macro to implement NoDataValue for various types with NO_DATA as 0
macro_rules! impl_no_data_value_zero {
    ($($t:ty),*) => {
        $(
            impl NoDataValueIn for $t {
                const NO_DATA_IN_FALLBACK: Self = 0;
            }
        )*
    };
}

// Use the macro to implement NoDataValue for i8, u8, i16, u16, etc.
impl_no_data_value_zero!(i8, u8, i16, u16, i32, u32, i64, u64);

// Trait to handle mapping model outputs to masked pixels for all datatypes.
pub(crate) trait NoDataValueOut
where
    Self: Sized + PartialEq,
{
    const NO_DATA_OUT_FALLBACK: Option<Self>;

    fn is_no_data(&self, value: Self) -> bool {
        *self == value
    }
}

impl NoDataValueOut for f32 {
    const NO_DATA_OUT_FALLBACK: Option<Self> = Some(f32::NAN);

    fn is_no_data(&self, value: Self) -> bool {
        f32::is_nan(value) || approx_eq!(f32, *self, value)
    }
}

impl NoDataValueOut for f64 {
    const NO_DATA_OUT_FALLBACK: Option<Self> = Some(f64::NAN);

    fn is_no_data(&self, value: Self) -> bool {
        f64::is_nan(value) || approx_eq!(f64, *self, value)
    }
}

// Define a macro to implement NoDataValue for various types with NO_DATA as 0
macro_rules! impl_no_data_value_none {
    ($($t:ty),*) => {
        $(
            impl NoDataValueOut for $t {
                const NO_DATA_OUT_FALLBACK: Option<Self> = None;
            }
        )*
    };
}

// Use the macro to implement NoDataValue for i8, u8, i16, u16, etc.
impl_no_data_value_none!(i8, u8, i16, u16, i32, u32, i64, u64);

#[cfg(test)]
mod tests {

    use crate::engine::TimeDescriptor;
    use crate::machine_learning::MlModelInputNoDataHandling;
    use crate::machine_learning::MlModelLoadingInfo;
    use crate::machine_learning::MlModelMetadata;
    use crate::machine_learning::MlModelOutputNoDataHandling;
    use crate::machine_learning::onnx::Onnx;
    use crate::machine_learning::onnx::OnnxParams;
    use crate::util::test::test_ort_environment;
    use crate::{
        engine::{
            MockExecutionContext, MultipleRasterSources, ProcessingGraphOperatorPath,
            RasterBandDescriptors, RasterOperator, RasterResultDescriptor, SingleRasterSource,
            SpatialGridDescriptor,
        },
        mock::{MockRasterSource, MockRasterSourceParams},
        processing::{RasterStacker, RasterStackerParams},
        util::Result,
    };
    use approx::assert_abs_diff_eq;
    use futures::StreamExt;
    use geoengine_datatypes::primitives::TimeStep;
    use geoengine_datatypes::raster::{
        GridBoundingBox2D, RasterTile2D, SpatialGridDefinition, TileIdx,
        TilesEqualIgnoringCacheHint,
    };
    use geoengine_datatypes::{
        machine_learning::{MlModelName, MlTensorShape3D},
        primitives::{CacheHint, RasterQueryRectangle, TimeInterval},
        raster::{Grid, GridOrEmpty, RasterDataType, RenameBands, TileSize},
        spatial_reference::SpatialReference,
        test_data,
        util::test::TestDefault,
    };
    use ndarray::{Array1, Array2, arr2, array};
    use ort::value::TensorRef;

    #[tokio::test]
    async fn ort() {
        let ort_environment = test_ort_environment();
        let mut session = ort::session::Session::builder(ort_environment.get().await.unwrap())
            .unwrap()
            .commit_from_file(test_data!("ml/onnx/test_classification.onnx"))
            .unwrap();

        let input_name = &session.inputs()[0].name().to_string();

        let new_samples = arr2(&[[0.1f32, 0.2], [0.2, 0.3], [0.2, 0.2], [0.3, 0.1]]);

        let outputs = session
            .run(ort::inputs![input_name => TensorRef::from_array_view(&new_samples).unwrap()])
            .unwrap();

        let (_shape, data) = outputs["output_label"]
            .try_extract_tensor::<i64>()
            .unwrap()
            .to_owned();

        assert_eq!(data, &[33i64, 33, 42, 42]);
    }

    #[tokio::test]
    async fn ort_dynamic() {
        let ort_environment = test_ort_environment();
        let mut session = ort::session::Session::builder(ort_environment.get().await.unwrap())
            .unwrap()
            .commit_from_file(test_data!("ml/onnx/test_classification.onnx"))
            .unwrap();

        let input_name = &session.inputs()[0].name().to_string();

        let pixels = vec![
            vec![0.1f32, 0.2],
            vec![0.2, 0.3],
            vec![0.2, 0.2],
            vec![0.3, 0.1],
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<f32>>();

        let rows = 4;
        let cols = 2;

        let new_samples = Array2::from_shape_vec((rows, cols), pixels).unwrap();

        let outputs = session
            .run(ort::inputs![input_name =>  TensorRef::from_array_view(&new_samples).unwrap()])
            .unwrap();

        let (_shape, data) = outputs["output_label"]
            .try_extract_tensor::<i64>()
            .unwrap()
            .to_owned();

        assert_eq!(data, &[33i64, 33, 42, 42]);
    }

    #[tokio::test]
    async fn regression() {
        let ort_environment = test_ort_environment();
        let mut session = ort::session::Session::builder(ort_environment.get().await.unwrap())
            .unwrap()
            .commit_from_file(test_data!("ml/onnx/test_regression.onnx"))
            .unwrap();

        let input_name = &session.inputs()[0].name().to_string();

        let pixels = vec![
            vec![0.1f32, 0.1, 0.2],
            vec![0.1, 0.2, 0.2],
            vec![0.2, 0.2, 0.2],
            vec![0.2, 0.2, 0.1],
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<f32>>();

        let rows = 4;
        let cols = 3;

        let new_samples = Array2::from_shape_vec((rows, cols), pixels).unwrap();

        let outputs = session
            .run(ort::inputs![input_name =>  TensorRef::from_array_view(&new_samples).unwrap()])
            .unwrap();

        let predictions: Array1<f32> = outputs["variable"]
            .try_extract_array::<f32>()
            .unwrap()
            .to_owned()
            .to_shape((4,))
            .unwrap()
            .to_owned();

        assert!(predictions.abs_diff_eq(&array![0.4f32, 0.5, 0.6, 0.5], 1e-6));
    }

    // TOODO: add test using neural network model

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_classifies_tiles() {
        let data: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.1f32, 0.1, 0.2, 0.2])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.2f32, 0.2, 0.1, 0.1])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let data2: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.2f32, 0.2, 0.1, 0.1])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.1f32, 0.1, 0.2, 0.2])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let mrs1 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data.clone(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let mrs2 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data2.clone(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let stacker = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![mrs1, mrs2],
            },
        }
        .typed();

        // load a very simple model that checks whether the first band is greater than the second band
        let model_name = MlModelName {
            namespace: None,
            name: "test_classification".into(),
        };

        let onnx = Onnx {
            params: OnnxParams::new(model_name.clone()),
            sources: SingleRasterSource { raster: stacker },
        }
        .typed();

        let ml_model_loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context_test_default();

        let op = onnx
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let qp = op.query_processor().unwrap().get_i64().unwrap();

        let result = qp
            .raster_query(query_rect, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let result = result.into_iter().collect::<Result<Vec<_>>>().unwrap();

        let expected: Vec<RasterTile2D<i64>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![33i64, 33, 42, 42])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![42i64, 42, 33, 33])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        assert!(expected.tiles_equal_ignoring_cache_hint(&result));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_regresses_tiles() {
        let data: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.1f32, 0.2, 0.3, 0.4])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.5f32, 0.6, 0.7, 0.8])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let data2: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.9f32, 0.8, 0.7, 0.6])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.5f32, 0.4, 0.3, 0.22])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let data3: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.1f32, 0.2, 0.3, 0.4])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![0.5f32, 0.6, 0.7, 0.8])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let mrs1 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data.clone(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let mrs2 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data2.clone(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let mrs3 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data3.clone(),
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let stacker = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![mrs1, mrs2, mrs3],
            },
        }
        .typed();

        // load a very simple model that performs regression to predict the sum of the three bands
        let model_name = MlModelName {
            namespace: None,
            name: "test_regression".into(),
        };

        let onnx = Onnx {
            params: OnnxParams::new(model_name.clone()),
            sources: SingleRasterSource { raster: stacker },
        }
        .typed();

        let ml_model_loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_regression.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(3),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::F32,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(-2, -1, 0, 3).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context_test_default();

        let op = onnx
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let qp = op.query_processor().unwrap().get_f32().unwrap();

        let result = qp
            .raster_query(query_rect, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let result = result.into_iter().collect::<Result<Vec<_>>>().unwrap();

        assert_eq!(result.len(), 2);

        let expected = vec![vec![1.1f32, 1.2, 1.3, 1.4], vec![1.5f32, 1.6, 1.7, 1.8]];

        for (tile, expected) in result.iter().zip(expected) {
            let GridOrEmpty::Grid(result_array) = &tile.grid_array else {
                panic!("no result array")
            };

            assert_abs_diff_eq!(
                result_array.inner_grid.data.as_slice(),
                expected.as_slice(),
                epsilon = 0.1
            );
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_adds_tiles_3d() {
        let data: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![0.1f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![1.0f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let data2: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![0.2f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![2.0f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::F32,
            spatial_reference: SpatialReference::epsg_4326().into(),
            spatial_grid: SpatialGridDescriptor::new_source(
                SpatialGridDefinition::new(
                    TestDefault::test_default(),
                    GridBoundingBox2D::new_min_max(-512, -1, 0, 1023).unwrap(),
                ),
                TileSize::new_unchecked(256, 256),
            ),
            time: TimeDescriptor::new_regular_with_epoch(None, TimeStep::millis(5).unwrap()),
            bands: RasterBandDescriptors::new_single_band(),
        };

        let mrs1 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data.clone(),
                result_descriptor: result_descriptor.clone(),
            },
        }
        .typed();

        let mrs2 = MockRasterSource {
            params: MockRasterSourceParams {
                data: data2.clone(),
                result_descriptor,
            },
        }
        .typed();

        let stacker = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![mrs1, mrs2],
            },
        }
        .typed();

        // load a very simple model that checks whether the first band is greater than the second band
        let model_name = MlModelName {
            namespace: None,
            name: "test_a_plus_b".into(),
        };

        let onnx = Onnx {
            params: OnnxParams::new(model_name.clone()),
            sources: SingleRasterSource { raster: stacker },
        }
        .typed();

        let ml_model_loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_a_plus_b.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(512, 512, 2),
                output_shape: MlTensorShape3D::new_y_x_bands(512, 512, 1),
                output_type: RasterDataType::F32,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(512, 512);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(-512, -1, 0, 1023).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );

        let query_ctx = exe_ctx.mock_query_context_test_default();

        let op = onnx
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let qp = op.query_processor().unwrap().get_f32().unwrap();

        let result = qp
            .raster_query(query_rect, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await;
        let result = result.into_iter().collect::<Result<Vec<_>>>().unwrap();

        let expected: Vec<RasterTile2D<f32>> = vec![
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![0.3f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: TimeInterval::new_unchecked(0, 5),
                tile_position: TileIdx::new_y_x(-1, 1),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([512, 512].into(), vec![3.0f32; 512 * 512])
                    .unwrap()
                    .into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        assert!(expected.tiles_equal_ignoring_cache_hint(&result));
    }
}

/// Tests of the model windows: halo, crop and tile sizes other than the input's.
#[cfg(test)]
pub(crate) mod window_tests {
    use super::{Onnx, OnnxParams, OnnxProcessor};
    use crate::engine::{
        BoxRasterQueryProcessor, Footprint, FootprintDetail, MockExecutionContext,
        ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterBandDescriptor,
        RasterBandDescriptors, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
        SingleRasterSource, SpatialGridDescriptor, TimeDescriptor, TypedRasterOperator,
    };
    use crate::machine_learning::{
        MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::util::Result;
    use crate::util::test::test_ort_environment;
    use async_trait::async_trait;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
    use geoengine_datatypes::primitives::{
        BandSelection, CacheHint, Coordinate2D, RasterQueryRectangle, TimeInterval, TimeStep,
    };
    use geoengine_datatypes::raster::{
        GeoTransform, Grid2D, GridBoundingBox2D, GridOrEmpty, MaskedGrid2D, RasterDataType,
        RasterTile2D, TileIdx, TileSize, TilesEqualIgnoringCacheHint,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;
    use std::sync::{Arc, Mutex};

    fn t0() -> TimeInterval {
        TimeInterval::new_unchecked(0, 5)
    }

    fn model_name() -> MlModelName {
        MlModelName {
            namespace: None,
            name: "model".into(),
        }
    }

    /// `test_conv_overlap.onnx`: a 4×4 window (a 2×2 tile and a halo of 1) to 2×2, output pixel
    /// `i` (row-major) is the sum of window row `i`. No-data in the window is 0.
    fn conv_model(in_yx: u32, out_yx: u32) -> MlModelLoadingInfo {
        MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_conv_overlap.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(in_yx, in_yx, 1),
                output_shape: MlTensorShape3D::new_y_x_bands(out_yx, out_yx, 1),
                input_no_data_handling: MlModelInputNoDataHandling::EncodedNoData {
                    no_data_value: 0.,
                },
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        }
    }

    /// `test_a_plus_b.onnx`: 512×512 pixels of two bands to their sum.
    fn a_plus_b(input_no_data_handling: MlModelInputNoDataHandling) -> MlModelLoadingInfo {
        MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_a_plus_b.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(512, 512, 2),
                output_shape: MlTensorShape3D::new_y_x_bands(512, 512, 1),
                output_type: RasterDataType::F32,
                input_no_data_handling,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        }
    }

    /// The value of pixel (y, x) of the test data.
    fn value(y: isize, x: isize) -> f32 {
        (y * 6 + x + 1) as f32
    }

    /// A source of `height`×`width` pixels from the origin in tiles of `tile_size`, with one
    /// tile per band and time step. `pixel` gives the value of (time, band, y, x), `None` is
    /// no-data.
    pub(crate) fn source(
        size: [usize; 2],
        tile_size: usize,
        times: &[TimeInterval],
        bands: u32,
        pixel: impl Fn(TimeInterval, u32, isize, isize) -> Option<f32>,
        cache_hint: impl Fn(TileIdx) -> CacheHint,
    ) -> TypedRasterOperator {
        source_at(
            Coordinate2D::new(0., 0.),
            size,
            tile_size,
            times,
            bands,
            pixel,
            cache_hint,
        )
    }

    /// [`source`] with its upper left pixel corner at `origin` and pixels of 1×1. `pixel` gets
    /// the pixel (y, x) from the upper left of the data; the tiles start at the pixel edge
    /// nearest to (0, 0).
    pub(crate) fn source_at(
        origin: Coordinate2D,
        [height, width]: [usize; 2],
        tile_size: usize,
        times: &[TimeInterval],
        bands: u32,
        pixel: impl Fn(TimeInterval, u32, isize, isize) -> Option<f32>,
        cache_hint: impl Fn(TileIdx) -> CacheHint,
    ) -> TypedRasterOperator {
        let spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new(origin, 1., -1.).unwrap(),
            GridBoundingBox2D::new_min_max(0, height as isize - 1, 0, width as isize - 1).unwrap(),
            TileSize::new_unchecked(tile_size, tile_size),
        );
        let tiling_grid = spatial_grid.tiling_grid_definition();
        let tiling_bounds = tiling_grid.tiling_grid_bounds();
        let (offset_y, offset_x) = (tiling_bounds.y_min(), tiling_bounds.x_min());

        let mut data = Vec::new();
        for &time in times {
            for tile in tiling_grid
                .generate_data_tiling_strategy()
                .tile_information_iterator_from_pixel_bounds(tiling_bounds)
            {
                let tile_bounds = tile.global_pixel_bounds();
                for band in 0..bands {
                    let pixels = (tile_bounds.y_min()..=tile_bounds.y_max())
                        .flat_map(|y| {
                            (tile_bounds.x_min()..=tile_bounds.x_max()).map(move |x| (y, x))
                        })
                        .map(|(y, x)| (y - offset_y, x - offset_x))
                        .map(|(y, x)| {
                            let inside = (0..height as isize).contains(&y)
                                && (0..width as isize).contains(&x);
                            inside.then(|| pixel(time, band, y, x)).flatten()
                        })
                        .collect::<Vec<_>>();
                    let shape = [tile_size, tile_size].into();
                    let grid = MaskedGrid2D::new(
                        Grid2D::new(shape, pixels.iter().map(|p| p.unwrap_or(0.)).collect())
                            .unwrap(),
                        Grid2D::new(shape, pixels.iter().map(Option::is_some).collect()).unwrap(),
                    )
                    .unwrap();
                    data.push(RasterTile2D {
                        time,
                        tile_position: tile.tile_position,
                        band,
                        global_geo_transform: tile.global_geo_transform,
                        grid_array: if pixels.iter().any(Option::is_some) {
                            GridOrEmpty::from(grid)
                        } else {
                            GridOrEmpty::new_empty_shape(shape)
                        },
                        properties: Default::default(),
                        cache_hint: cache_hint(tile.tile_position),
                    });
                }
            }
        }

        MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::F32,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        None,
                        TimeStep::millis(5).unwrap(),
                    ),
                    spatial_grid,
                    bands: RasterBandDescriptors::new(
                        (0..bands)
                            .map(|band| RasterBandDescriptor::new_unitless(format!("band{band}")))
                            .collect(),
                    )
                    .unwrap(),
                },
            },
        }
        .typed()
    }

    /// The 6×6 test data in tiles of `tile_size`.
    fn data_source(tile_size: usize) -> TypedRasterOperator {
        source(
            [6, 6],
            tile_size,
            &[t0()],
            1,
            |_, _, y, x| Some(value(y, x)),
            |_| CacheHint::no_cache(),
        )
    }

    fn exe_ctx(source_tile_size: usize, model: MlModelLoadingInfo) -> MockExecutionContext {
        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size =
            TileSize::new_unchecked(source_tile_size, source_tile_size);
        exe_ctx.ml_models.insert(model_name(), model);
        exe_ctx
    }

    fn onnx(source: TypedRasterOperator, tile_size: Option<usize>) -> TypedRasterOperator {
        Onnx {
            params: OnnxParams {
                model: model_name(),
                tile_size: tile_size.map(|size| TileSize::new_unchecked(size, size)),
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed()
    }

    async fn query(
        operator: TypedRasterOperator,
        exe_ctx: &MockExecutionContext,
        [y_min, y_max, x_min, x_max]: [isize; 4],
        time: TimeInterval,
    ) -> Vec<RasterTile2D<f32>> {
        let processor = operator
            .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_f32()
            .unwrap();
        processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(y_min, y_max, x_min, x_max).unwrap(),
                    time,
                    [0].try_into().unwrap(),
                ),
                &exe_ctx.mock_query_context_test_default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    /// The output of the conv model for the 2×2 tile `(tile_y, tile_x)` of [`value`]: the sums
    /// of the rows of its 4×4 window, no-data outside the 6×6 data is 0.
    fn conv_output(tile_y: isize, tile_x: isize) -> Vec<f32> {
        (tile_y * 2 - 1..tile_y * 2 + 3)
            .map(|y| {
                (tile_x * 2 - 1..tile_x * 2 + 3)
                    .filter(|&x| (0..6).contains(&y) && (0..6).contains(&x))
                    .map(|x| value(y, x))
                    .sum()
            })
            .collect()
    }

    fn data(tile: &RasterTile2D<f32>) -> Option<Vec<Option<f32>>> {
        match &tile.grid_array {
            GridOrEmpty::Empty(_) => None,
            GridOrEmpty::Grid(grid) => Some(
                grid.inner_grid
                    .data
                    .iter()
                    .zip(&grid.validity_mask.data)
                    .map(|(&value, &valid)| valid.then_some(value))
                    .collect(),
            ),
        }
    }

    #[tokio::test]
    async fn it_reads_the_halo_of_each_tile() {
        // the query reaches beyond the data on every side: tiles -2..=4
        let tiles = query(
            onnx(data_source(2), None),
            &exe_ctx(2, conv_model(4, 2)),
            [-4, 9, -4, 9],
            t0(),
        )
        .await;

        assert_eq!(tiles.len(), 7 * 7);
        for tile in &tiles {
            let [tile_y, tile_x] = *tile.tile_position.grid_idx().inner();
            if (0..3).contains(&tile_y) && (0..3).contains(&tile_x) {
                assert_eq!(
                    data(tile),
                    Some(conv_output(tile_y, tile_x).into_iter().map(Some).collect()),
                    "tile {tile_y}, {tile_x}"
                );
            } else {
                assert_eq!(data(tile), None, "tile {tile_y}, {tile_x}");
            }
        }

        // a window outside the data reads nothing
        let far = tiles
            .iter()
            .find(|tile| tile.tile_position == TileIdx::new_y_x(-2, -2))
            .unwrap();
        assert!(far.cache_hint.may_cache());
    }

    #[tokio::test]
    async fn it_reads_inputs_of_other_tile_sizes() {
        let bounds = [0, 5, 0, 5];
        let reference = query(
            onnx(data_source(2), None),
            &exe_ctx(2, conv_model(4, 2)),
            bounds,
            t0(),
        )
        .await;
        assert_eq!(reference.len(), 9);

        for source_tile_size in [1, 3] {
            let tiles = query(
                onnx(data_source(source_tile_size), None),
                &exe_ctx(source_tile_size, conv_model(4, 2)),
                bounds,
                t0(),
            )
            .await;
            assert!(
                reference.tiles_equal_ignoring_cache_hint(&tiles),
                "source tile size {source_tile_size}"
            );
        }
    }

    #[tokio::test]
    async fn it_reads_a_grid_whose_origin_is_far_from_zero() {
        // like NDVI: the data starts at (-180, 90), its pixel (0, 0) is pixel (-90, -180) of the
        // tiling grid; the source tiles of 4 start at a pixel edge nearest to (0, 0), not at the
        // data, and the output tiles of 2 differ from them
        let source = source_at(
            Coordinate2D::new(-180., 90.),
            [6, 6],
            4,
            &[t0()],
            1,
            |_, _, y, x| Some(value(y, x)),
            |_| CacheHint::no_cache(),
        );
        let tiles = query(
            onnx(source, None),
            &exe_ctx(4, conv_model(4, 2)),
            [-90, -85, -180, -175],
            t0(),
        )
        .await;

        assert_eq!(tiles.len(), 9);
        for tile in &tiles {
            let [tile_y, tile_x] = *tile.tile_position.grid_idx().inner();
            assert_eq!(tile.global_geo_transform, TestDefault::test_default());
            assert_eq!(
                data(tile),
                Some(
                    conv_output(tile_y + 45, tile_x + 90)
                        .into_iter()
                        .map(Some)
                        .collect()
                ),
                "tile {tile_y}, {tile_x}"
            );
        }
    }

    #[tokio::test]
    async fn it_keeps_the_centre_of_the_model_output() {
        let source = || {
            source(
                [512, 512],
                256,
                &[t0()],
                2,
                |_, band, y, x| Some(if band == 0 { (y * 512 + x) as f32 } else { 1. }),
                |_| CacheHint::no_cache(),
            )
        };
        let exe_ctx = exe_ctx(256, a_plus_b(MlModelInputNoDataHandling::SkipIfNoData));
        let bounds = [0, 511, 0, 511];

        let uncropped = query(onnx(source(), None), &exe_ctx, bounds, t0()).await;
        assert_eq!(uncropped.len(), 1);
        let uncropped = data(&uncropped[0]).unwrap();

        // a 512 window around each 256 tile: a halo and a crop of 128
        let cropped = query(onnx(source(), Some(256)), &exe_ctx, bounds, t0()).await;
        assert_eq!(cropped.len(), 4);
        for tile in &cropped {
            let [tile_y, tile_x] = *tile.tile_position.grid_idx().inner();
            let expected = (0..256)
                .flat_map(|y| (0..256).map(move |x| (y, x)))
                .map(|(y, x)| {
                    uncropped[(tile_y as usize * 256 + y) * 512 + tile_x as usize * 256 + x]
                })
                .collect::<Vec<_>>();
            assert_eq!(data(tile).unwrap(), expected, "tile {tile_y}, {tile_x}");
        }
        assert_eq!(uncropped[513], Some(514.));
    }

    #[tokio::test]
    async fn it_merges_the_cache_hints_of_the_window() {
        // two source tiles of 4×4 side by side, the second expires earlier
        let source = source(
            [4, 8],
            4,
            &[t0()],
            1,
            |_, _, y, x| Some(value(y, x)),
            |tile| {
                CacheHint::seconds(if tile == TileIdx::new_y_x(0, 0) {
                    600
                } else {
                    60
                })
            },
        );
        let tiles = query(
            onnx(source, None),
            &exe_ctx(4, conv_model(4, 2)),
            [0, 1, 0, 3],
            t0(),
        )
        .await;

        // the window of tile 0 lies in the first source tile, the one of tile 1 in both
        let ttl = |tile: &RasterTile2D<f32>| tile.cache_hint.total_ttl_seconds().seconds();
        assert!(ttl(&tiles[0]) > 60);
        assert!(ttl(&tiles[1]) <= 60);
    }

    /// Records the queries of its source.
    pub(crate) struct RecordingProcessor {
        pub(crate) source: BoxRasterQueryProcessor<f32>,
        pub(crate) queries: Arc<Mutex<Vec<GridBoundingBox2D>>>,
    }

    #[async_trait]
    impl QueryProcessor for RecordingProcessor {
        type Output = RasterTile2D<f32>;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<RasterTile2D<f32>>>> {
            self.queries.lock().unwrap().push(query.spatial_bounds());
            self.source.raster_query(query, ctx).await
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            self.source.raster_result_descriptor()
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for RecordingProcessor {
        type RasterType = f32;

        async fn _time_query<'a>(
            &'a self,
            query: TimeInterval,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            self.source.time_query(query, ctx).await
        }

        async fn _footprint_query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            detail: FootprintDetail,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Footprint>>> {
            self.source.footprint_query(query, detail, ctx).await
        }
    }

    #[tokio::test]
    async fn it_queries_whole_source_tiles() {
        let exe_ctx = exe_ctx(2, conv_model(4, 2));
        let initialize = |operator: TypedRasterOperator| {
            operator.initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        };
        let source = initialize(data_source(2)).await.unwrap();
        let descriptor = initialize(onnx(data_source(2), None))
            .await
            .unwrap()
            .result_descriptor()
            .clone();
        let model = conv_model(4, 2);
        let tiling = model
            .metadata
            .tiling(None, TileSize::new_unchecked(2, 2))
            .unwrap();
        let queries = Arc::new(Mutex::new(Vec::new()));
        let processor = OnnxProcessor::<f32, f32>::new(
            RecordingProcessor {
                source: source.query_processor().unwrap().get_f32().unwrap(),
                queries: queries.clone(),
            }
            .boxed(),
            descriptor,
            model,
            tiling,
            test_ort_environment(),
        );

        // two neighbouring tiles; the window of the second ends outside the data
        let tiles: Vec<RasterTile2D<f32>> = processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(2, 3, 2, 5).unwrap(),
                    t0(),
                    [0].try_into().unwrap(),
                ),
                &exe_ctx.mock_query_context_test_default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tiles.len(), 2);

        // 3×3 source tiles under the first window, 3×2 under the second
        let queries = queries.lock().unwrap();
        assert_eq!(queries.len(), 9 + 6);
        for bounds in queries.iter() {
            assert_eq!(bounds.y_min() % 2, 0, "{bounds:?}");
            assert_eq!(bounds.x_min() % 2, 0, "{bounds:?}");
            assert_eq!(bounds.y_max(), bounds.y_min() + 1, "{bounds:?}");
            assert_eq!(bounds.x_max(), bounds.x_min() + 1, "{bounds:?}");
        }
    }

    #[tokio::test]
    async fn it_computes_each_time_step() {
        let t1 = TimeInterval::new_unchecked(5, 10);
        let source = source(
            [6, 6],
            2,
            &[t0(), t1],
            1,
            |time, _, y, x| Some(value(y, x) + if time == t0() { 0. } else { 100. }),
            |_| CacheHint::no_cache(),
        );
        let tiles = query(
            onnx(source, None),
            &exe_ctx(2, conv_model(4, 2)),
            [0, 1, 0, 3],
            TimeInterval::new_unchecked(0, 10),
        )
        .await;

        assert_eq!(
            tiles
                .iter()
                .map(|tile| (tile.time, tile.tile_position))
                .collect::<Vec<_>>(),
            vec![
                (t0(), TileIdx::new_y_x(0, 0)),
                (t0(), TileIdx::new_y_x(0, 1)),
                (t1, TileIdx::new_y_x(0, 0)),
                (t1, TileIdx::new_y_x(0, 1)),
            ]
        );
        assert_ne!(data(&tiles[0]), data(&tiles[2]));
    }

    #[tokio::test]
    async fn it_rejects_unsupported_model_geometries() {
        for (model, tile_size) in [
            // an odd difference between the output and the tile
            (conv_model(4, 2), Some(1)),
            // an output larger than the input
            (conv_model(2, 4), None),
        ] {
            let result = onnx(data_source(2), tile_size)
                .initialize(
                    ProcessingGraphOperatorPath::initialize_root(),
                    &exe_ctx(2, model),
                )
                .await;
            let Err(error) = result else {
                panic!("the model must be rejected")
            };
            assert!(error.to_string().contains("not supported"), "{error}");
        }
    }

    #[tokio::test]
    async fn it_forwards_the_footprints_of_all_input_bands() {
        // data only in band 1 of the upper left of 2×2 source tiles
        let source = || {
            source(
                [1024, 1024],
                512,
                &[t0()],
                2,
                |_, band, y, x| (band == 1 && y < 512 && x < 512).then_some(1.),
                |_| CacheHint::no_cache(),
            )
        };
        let exe_ctx = exe_ctx(
            512,
            a_plus_b(MlModelInputNoDataHandling::EncodedNoData { no_data_value: 0. }),
        );
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let footprints = |operator: TypedRasterOperator, bands: Vec<u32>| {
            let exe_ctx = &exe_ctx;
            let query_ctx = &query_ctx;
            async move {
                let processor = operator
                    .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
                    .await
                    .unwrap()
                    .query_processor()
                    .unwrap()
                    .get_f32()
                    .unwrap();
                processor
                    .footprint_query(
                        RasterQueryRectangle::new(
                            GridBoundingBox2D::new_min_max(0, 1023, 0, 1023).unwrap(),
                            t0(),
                            BandSelection::new(bands).unwrap(),
                        ),
                        FootprintDetail::Areas,
                        query_ctx,
                    )
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap()
            }
        };

        let onnx_footprints = footprints(onnx(source(), None), vec![0]).await;
        assert_eq!(onnx_footprints, footprints(source(), vec![0, 1]).await);
        assert!(!onnx_footprints[0].bounds.is_empty());

        let tiles = query(onnx(source(), None), &exe_ctx, [0, 1023, 0, 1023], t0()).await;
        assert_eq!(tiles.len(), 4);
        for tile in &tiles {
            let outside = !onnx_footprints[0]
                .bounds
                .intersects(&tile.tile_information().global_pixel_bounds());
            if outside {
                assert_eq!(data(tile), None, "{:?}", tile.tile_position);
            }
        }
        assert!(tiles.iter().any(|tile| data(tile).is_some()));
    }

    #[tokio::test]
    async fn it_binds_rows_and_columns_of_a_non_square_model() {
        // `test_non_square.onnx`: [1, 64, 128, 3] to [1, 64, 128], the sum of the bands
        let model = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_non_square.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(64, 128, 3),
                output_shape: MlTensorShape3D::new_y_x_bands(64, 128, 1),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        };
        let session = crate::machine_learning::onnx_util::load_onnx_model_from_loading_info(
            test_ort_environment().get().await.unwrap(),
            &model,
        )
        .unwrap();
        crate::machine_learning::onnx_util::check_onnx_model_matches_metadata(
            &session,
            &model.metadata,
        )
        .unwrap();

        let source = source(
            [64, 128],
            64,
            &[t0()],
            3,
            |_, band, y, x| Some(if band == 0 { (y * 128 + x) as f32 } else { 0. }),
            |_| CacheHint::no_cache(),
        );
        let tiles = query(
            onnx(source, None),
            &exe_ctx(64, model),
            [0, 63, 0, 127],
            t0(),
        )
        .await;
        assert_eq!(tiles.len(), 1);
        assert_eq!(
            tiles[0].tile_information().tile_size.into_inner(),
            [64, 128]
        );
        let expected = (0..64 * 128).map(|i| Some(i as f32)).collect::<Vec<_>>();
        assert_eq!(data(&tiles[0]), Some(expected));
    }

    #[tokio::test]
    async fn it_rejects_models_larger_than_the_largest_tile_at_registration() {
        // `test_huge.onnx` declares [1, 5000, 5000, 1]: one run would allocate 100 MB per window
        let model = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_huge.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(5000, 5000, 1),
                output_shape: MlTensorShape3D::new_y_x_bands(5000, 5000, 1),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        };
        let session = crate::machine_learning::onnx_util::load_onnx_model_from_loading_info(
            test_ort_environment().get().await.unwrap(),
            &model,
        )
        .unwrap();
        let result = crate::machine_learning::onnx_util::check_onnx_model_matches_metadata(
            &session,
            &model.metadata,
        );
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn it_runs_on_overview_levels_only_if_resolution_independent() {
        use crate::source::{GdalSource, GdalSourceParameters};
        use crate::util::gdal::add_ndvi_dataset;
        use geoengine_datatypes::primitives::SpatialResolution;

        for resolution_independent in [true, false] {
            let mut exe_ctx = MockExecutionContext::test_default();
            let ndvi = add_ndvi_dataset(&mut exe_ctx);
            exe_ctx.ml_models.insert(
                model_name(),
                MlModelLoadingInfo {
                    storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
                    metadata: MlModelMetadata {
                        input_type: RasterDataType::U8,
                        output_type: RasterDataType::F32,
                        input_shape: MlTensorShape3D::new_single_pixel_bands(1),
                        output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                        input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                        output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                        resolution_independent,
                    },
                },
            );
            let gdal = GdalSource {
                params: GdalSourceParameters {
                    data: ndvi,
                    overview_level: None,
                },
            }
            .typed();

            let optimized = onnx(gdal.clone(), None)
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
                .await
                .unwrap()
                .optimize(SpatialResolution::new(0.8, 0.8).unwrap())
                .unwrap();

            let optimized = serde_json::to_value(&optimized).unwrap();
            if resolution_independent {
                assert_eq!(optimized["sources"]["raster"]["params"]["overviewLevel"], 8);
            } else {
                // the model runs on the full resolution, its output is downsampled
                assert_eq!(optimized["type"], "Downsampling");
                assert_eq!(
                    optimized["sources"]["raster"]["sources"]["raster"],
                    serde_json::to_value(&gdal).unwrap()
                );
            }
        }
    }

    #[tokio::test]
    async fn it_outputs_the_optimized_resolution_if_not_resolution_independent() {
        use crate::engine::MultipleRasterSources;
        use crate::processing::{RasterStacker, RasterStackerParams};
        use crate::source::{GdalSource, GdalSourceParameters};
        use crate::util::gdal::add_ndvi_dataset;
        use geoengine_datatypes::primitives::SpatialResolution;
        use geoengine_datatypes::raster::RenameBands;

        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        exe_ctx.ml_models.insert(
            model_name(),
            MlModelLoadingInfo {
                storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
                metadata: MlModelMetadata {
                    input_type: RasterDataType::U8,
                    output_type: RasterDataType::U8,
                    input_shape: MlTensorShape3D::new_single_pixel_bands(1),
                    output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                    input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                    output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                    resolution_independent: false,
                },
            },
        );
        let gdal = GdalSource {
            params: GdalSourceParameters {
                data: ndvi,
                overview_level: None,
            },
        }
        .typed();

        // the stacker needs both inputs on the grid of 0.8
        let resolution = SpatialResolution::new(0.8, 0.8).unwrap();
        let optimized = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![onnx(gdal.clone(), None), gdal],
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .optimize(resolution)
        .unwrap()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();
        assert_eq!(
            optimized
                .result_descriptor()
                .spatial_grid
                .spatial_resolution(),
            resolution
        );
    }
}
