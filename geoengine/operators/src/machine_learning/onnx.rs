use crate::{
    adapters::RasterSubQueryAdapter,
    engine::{
        BoxRasterQueryProcessor, CanonicOperatorName, ExecutionContext, InitializedRasterOperator,
        InitializedSources, Operator, OperatorName, ProcessingGraphOperatorPath, QueryContext,
        QueryProcessor, RasterBandDescriptor, RasterOperator, RasterQueryProcessor,
        RasterResultDescriptor, SingleRasterSource, TypedRasterOperator, TypedRasterQueryProcessor,
    },
    error,
    machine_learning::{
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        error::{DetectionModelInOnnx, InputTypeMismatch},
        inference::{InferenceEnvironment, pod_bytes},
        model_checks::{check_model_input_features, model_tile_size},
    },
    optimization::{OptimizationError, OptimizationNotSupported},
    processing::ReTileSubQuery,
    util::Result,
};
use async_trait::async_trait;
use bytes::Bytes;
use float_cmp::approx_eq;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, RasterQueryRectangle, SpatialResolution, TimeInterval,
};
use geoengine_datatypes::raster::{
    EmptyGrid2D, GeoTransform, Grid2D, GridIdx2D, GridIndexAccess, GridOrEmpty2D, GridShape2D,
    GridSize, MaskedGrid, Pixel, RasterTile2D, TileIdx, TilingStrategy, UpdateIndexedElements,
};
use geoengine_datatypes::{machine_learning::MlModelName, raster::GridBoundingBox2D};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::sync::Arc;

/// The Onnx operator applies an onnx model to a stack of raster bands and produces a single output tile from each stack.
/// *Each of the bands might be empty.*
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OnnxParams {
    /// the name of the model
    pub model: MlModelName,
}

impl OnnxParams {
    pub fn new(model: MlModelName) -> Self {
        Self { model }
    }
}

/// This `QueryProcessor` applies a ml model in Onnx format on all bands of its input raster series.
///
/// The model reads its input with a sub-query per output tile: the tile's pixels and the halo
/// around them that the model needs, see [`MlModelMetadata::halo`].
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

        let source = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?
            .raster;

        let in_descriptor = source.result_descriptor();

        let model_loading_info = context.ml_model_loading_info(&self.params.model).await?;
        ensure!(
            model_loading_info.metadata.detection.is_none(),
            DetectionModelInOnnx
        );

        let tile_size = model_tile_size(
            &model_loading_info.metadata,
            in_descriptor.spatial_grid.tile_size(),
            context.tiling_specification().max_tile_size_pixels,
        )?;
        let [halo_y, halo_x] = model_loading_info.metadata.halo();
        check_model_input_features(
            &model_loading_info.metadata,
            GridShape2D::new([
                tile_size.axis_size_y() + 2 * halo_y,
                tile_size.axis_size_x() + 2 * halo_x,
            ]),
            in_descriptor.bands.count(),
        )?;

        // check that input type fits model input type
        ensure!(
            model_loading_info.metadata.input_type == in_descriptor.data_type,
            InputTypeMismatch {
                model_input_type: model_loading_info.metadata.input_type,
                source_type: in_descriptor.data_type,
            }
        );

        let out_descriptor = RasterResultDescriptor {
            data_type: model_loading_info.metadata.output_type,
            spatial_reference: in_descriptor.spatial_reference,
            time: in_descriptor.time,
            spatial_grid: in_descriptor.spatial_grid.with_tile_size(tile_size),
            bands: vec![RasterBandDescriptor::new(
                // without the namespace, which is a user id for private models
                self.params.model.name.clone(),
                model_loading_info.metadata.output_measurement.clone(),
            )]
            .try_into()?,
        };

        Ok(Box::new(InitializedOnnx {
            name,
            path,
            model_name: self.params.model,
            result_descriptor: out_descriptor,
            source,
            model_loading_info,
            tile_shape: tile_size.grid_shape(),
            inference_environment: context.inference_environment().clone(),
        }))
    }

    span_fn!(Onnx);
}

pub struct InitializedOnnx {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    model_name: MlModelName,
    result_descriptor: RasterResultDescriptor,
    source: Box<dyn InitializedRasterOperator>,
    model_loading_info: MlModelLoadingInfo,
    tile_shape: GridShape2D,
    inference_environment: InferenceEnvironment,
}

#[async_trait::async_trait]
impl InitializedRasterOperator for InitializedOnnx {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source = self.source.query_processor()?;

        let input = call_on_generic_raster_processor!(
            source, input => Box::new(ModelInputProcessor {
                source: input,
                metadata: self.model_loading_info.metadata.clone(),
                tile_shape: self.tile_shape,
                tiling_strategy: self
                    .result_descriptor
                    .tiling_grid_definition()
                    .generate_data_tiling_strategy(),
            }) as Box<dyn ModelInputSource>
        );

        Ok(call_generic_raster_processor!(
            self.model_loading_info.metadata.output_type,
            OnnxProcessor::new(
                input,
                self.result_descriptor.clone(),
                self.model_loading_info.clone(),
                self.tile_shape,
                self.inference_environment.clone(),
            )
            .boxed()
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

    async fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        ensure!(
            self.model_loading_info.metadata.resolution_independent,
            OptimizationNotSupported {
                operator: Onnx::TYPE_NAME
            }
        );
        Ok(Onnx {
            params: OnnxParams {
                model: self.model_name.clone(),
            },
            sources: SingleRasterSource {
                raster: self.source.optimize(target_resolution).await?,
            },
        }
        .typed())
    }
}

/// The model input of one tile, as bytes, with what the output tile needs from the input.
struct PreparedTile {
    time: TimeInterval,
    tile_position: TileIdx,
    global_geo_transform: GeoTransform,
    cache_hint: CacheHint,
    /// `None` if the tile is skipped
    input: Option<PreparedInput>,
}

struct PreparedInput {
    shape: Vec<i64>,
    data: Bytes,
    output_mask: Grid2D<bool>,
}

/// The input side of the model, generic over the input pixel type only, behind a trait object.
/// So the processor is compiled once per input and once per output type, not once per pair.
#[async_trait]
trait ModelInputSource: Send + Sync {
    /// The prepared tiles of a query, as futures not yet polled, so that the consumer decides how many run at once.
    async fn prepared_tiles<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, BoxFuture<'a, Result<PreparedTile>>>>;

    async fn time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>>;

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>>;
}

struct ModelInputProcessor<TIn> {
    source: BoxRasterQueryProcessor<TIn>,
    metadata: MlModelMetadata,
    tile_shape: GridShape2D,
    /// The tiles of the output
    tiling_strategy: TilingStrategy,
}

#[async_trait]
impl<TIn> ModelInputSource for ModelInputProcessor<TIn>
where
    TIn: Pixel + NoDataValueIn,
{
    async fn prepared_tiles<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, BoxFuture<'a, Result<PreparedTile>>>> {
        let num_bands = self.source.raster_result_descriptor().bands.count() as usize;

        let in_no_data_value = self
            .metadata
            .input_no_data_handling
            .no_data_value_encoding()
            .map_or(TIn::NO_DATA_IN_FALLBACK, |v| TIn::from_(v));

        // the windows of the output tiles, one query per window and band
        let windows = RasterSubQueryAdapter::<'a, TIn, _, _, _>::new(
            &self.source,
            query.select_attributes((0..num_bands as u32).collect::<Vec<u32>>().try_into()?),
            self.tiling_strategy,
            ctx,
            ReTileSubQuery::new(self.metadata.halo()),
            self.source.time_query(query.time_interval(), ctx).await?,
        );

        let stream = windows
            .chunks(num_bands) // chunk the tiles to get all bands for a spatial index at once
            // TODO: this does not scale for large number of bands.
            //       In that case we would need to collect only a fixed number of pixel from each each,
            //       and repeat the process until the whole tile is finished
            .map(move |chunk| {
                async move {
                    // TODO: collect into a ndarray directly
                    let tiles = window_bands(chunk, num_bands)?;

                    let first_tile = &tiles[0];
                    let time = first_tile.time;
                    let tile_position = first_tile.tile_position;
                    let global_geo_transform = first_tile.global_geo_transform;
                    let cache_hint = first_tile.cache_hint;
                    let tile_shape = self.tile_shape;

                    // the pixel loops take tens of milliseconds per tile; outside the query's task, the tiles that
                    // the consumer keeps in flight (`buffered` in `OnnxProcessor`) are prepared at the same time
                    let metadata = self.metadata.clone();
                    let input = crate::util::spawn_blocking(move || {
                        model_input(
                            &tiles,
                            &metadata,
                            tile_shape,
                            metadata.halo(),
                            in_no_data_value,
                        )
                    })
                    .await?;

                    Ok(PreparedTile {
                        time,
                        tile_position,
                        global_geo_transform,
                        cache_hint,
                        input: input.map(
                            |ModelInput {
                                 shape,
                                 pixels,
                                 output_mask,
                             }| PreparedInput {
                                shape,
                                data: pod_bytes(pixels),
                                output_mask,
                            },
                        ),
                    })
                }
                .boxed()
            });

        Ok(stream.boxed())
    }

    async fn time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.source.time_query(query, ctx).await
    }

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
        self.source.footprint_query(query, detail, ctx).await
    }
}

pub(crate) struct OnnxProcessor<TOut> {
    input: Box<dyn ModelInputSource>,
    result_descriptor: RasterResultDescriptor,
    model_loading_info: MlModelLoadingInfo,
    phantom: std::marker::PhantomData<TOut>,
    tile_shape: GridShape2D,
    inference_environment: InferenceEnvironment,
}

impl<TOut> OnnxProcessor<TOut> {
    fn new(
        input: Box<dyn ModelInputSource>,
        result_descriptor: RasterResultDescriptor,
        model_loading_info: MlModelLoadingInfo,
        tile_shape: GridShape2D,
        inference_environment: InferenceEnvironment,
    ) -> Self {
        Self {
            input,
            result_descriptor,
            model_loading_info,
            phantom: Default::default(),
            tile_shape,
            inference_environment,
        }
    }
}

#[async_trait]
impl<TOut> QueryProcessor for OnnxProcessor<TOut>
where
    TOut: Pixel + NoDataValueOut,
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
        let out_no_data_value = self
            .model_loading_info
            .metadata
            .output_no_data_handling
            .no_data_value_encoding()
            .map(|v| TOut::from_(v))
            .or(TOut::NO_DATA_OUT_FALLBACK); // Int types return Some or None while float types fallback to Some(NaN)

        // pushes the model to the worker, if it does not have it yet; not at initialization, so that a graph's
        // metadata is available while the worker is down
        let remote_model = Arc::new(
            self.inference_environment
                .model(&self.model_loading_info)
                .await?,
        );

        let valid_pixels_only = self.model_loading_info.metadata.input_is_single_pixel();
        let tile_shape = self.tile_shape;

        let stream = self
            .input
            .prepared_tiles(query, ctx)
            .await?
            .map(move |prepared| {
                let remote_model = remote_model.clone();
                async move {
                    let PreparedTile {
                        time,
                        tile_position,
                        global_geo_transform,
                        cache_hint,
                        input,
                    } = prepared.await?;

                    let Some(PreparedInput {
                        shape,
                        data,
                        output_mask,
                    }) = input
                    else {
                        tracing::trace!("Skipping Tile {tile_position:?}");
                        return Ok(RasterTile2D::new(
                            time,
                            tile_position,
                            0,
                            global_geo_transform,
                            EmptyGrid2D::new(tile_shape).into(),
                            cache_hint,
                        ));
                    };

                    // the first output is the prediction (e.g. not the probabilities of a classification)
                    let outputs = self
                        .inference_environment
                        .infer_bytes(
                            &remote_model,
                            &self.model_loading_info,
                            &shape,
                            data,
                            &[remote_model.output_name.as_str()],
                        )
                        .await?;
                    let out_tensor_data: Vec<TOut> = outputs[0].values()?;

                    let final_grid = crate::util::spawn_blocking(move || {
                        output_grid(
                            out_tensor_data,
                            output_mask,
                            out_no_data_value,
                            tile_shape,
                            valid_pixels_only,
                        )
                    })
                    .await??;

                    Ok(RasterTile2D::new(
                        time,
                        tile_position,
                        0,
                        global_geo_transform,
                        final_grid,
                        cache_hint,
                    ))
                }
            })
            // works on several tiles at once, so that their preparation and their round trips to the worker overlap;
            // `buffered` keeps the order of the tiles
            .buffered(self.inference_environment.requests_per_query());

        Ok(stream.boxed())
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        &self.result_descriptor
    }
}

#[async_trait]
impl<TOut> RasterQueryProcessor for OnnxProcessor<TOut>
where
    TOut: Pixel + NoDataValueOut,
{
    type RasterType = TOut;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.input.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<'a, Result<crate::engine::Footprint>>> {
        if self.model_loading_info.metadata.input_no_data_handling
            == MlModelInputNoDataHandling::SkipIfNoData
        {
            // assume that the footprint of the output is the same as the footprint of the input, since we skip tiles with no data
            return self.input.footprint_query(query, detail, ctx).await;
        }
        // no matter what the input footprint is, the model might produce valid pixels even if the input is empty. However thats a really unreasoable. So better log a warning and return an unknown footprint.
        tracing::debug!(
            "footprint query for Onnx operator with model {} returns unknown footprint",
            self.model_loading_info.storage_path.to_string_lossy()
        );
        Ok(crate::engine::unknown_footprints(
            self.time_query(query.time_interval(), ctx).await?,
        ))
    }
}

// Trait to handle mapping masked pixels to model inputs for all datatypes.
trait NoDataValueIn {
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
trait NoDataValueOut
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

/// The tiles of all `num_bands` bands of one window from a chunk of a stream in the order time, tile, band.
pub(super) fn window_bands<T>(
    chunk: Vec<Result<RasterTile2D<T>>>,
    num_bands: usize,
) -> Result<Vec<RasterTile2D<T>>> {
    if chunk.len() != num_bands {
        // if there are not exactly N tiles, it should mean the last tile was an error and the chunker ended prematurely
        if let Some(Err(e)) = chunk.into_iter().next_back() {
            return Err(e);
        }
        // if there is no error, the source did not produce all bands, which likely means a bug in an operator
        return Err(error::Error::MustNotHappen {
            message: "source did not produce all bands".to_string(),
        });
    }
    chunk.into_iter().collect()
}

/// The model input of one tile, and which output pixels are valid.
/// A model of single pixels gets only the valid ones, a tile model the whole window of the tile.
pub(super) struct ModelInput<TIn> {
    pub(super) shape: Vec<i64>,
    pub(super) pixels: Vec<TIn>,
    pub(super) output_mask: Grid2D<bool>,
}

/// Builds the model input from the bands of the window of one tile, i.e. the tile and `halo` pixels
/// `[y, x]` around it, or `None` if the tile is skipped.
pub(super) fn model_input<TIn: Pixel>(
    tiles: &[RasterTile2D<TIn>],
    metadata: &MlModelMetadata,
    tile_shape: GridShape2D,
    [halo_y, halo_x]: [usize; 2],
    in_no_data_value: TIn,
) -> Option<ModelInput<TIn>> {
    let num_bands = tiles.len();
    let width = tile_shape.axis_size_x() + 2 * halo_x;
    let height = tile_shape.axis_size_y() + 2 * halo_y;

    // This determines if the tile the operator currently processes can be skipped entirely.
    // The Operator uses a "stack" of bands where each band is represented by a raster tile.
    // Each of the bands might be an empty tile. To determine if the processing should be skipped (onnx model is not called and output is an empty tile) we use the following match block:
    let skip_tile = match metadata.input_no_data_handling {
        // The production of the output tile is never skipped --> the onnx model is called even if all inputs are empty.
        // The onnx model is not called if all inputs are empty. This is usefull if the onnx model can handle missing data.
        MlModelInputNoDataHandling::EncodedNoData { no_data_value: _ } => tiles
            .iter()
            .all(geoengine_datatypes::raster::BaseTile::is_empty),
        // The onnx model is not called if any band is empty. This is usefull if the onnx model can't handle missing data.
        MlModelInputNoDataHandling::SkipIfNoData => tiles
            .iter()
            .any(geoengine_datatypes::raster::BaseTile::is_empty),
    };
    tracing::debug!("skip_tile is set to {skip_tile} after evaluating input empty tiles.");

    // If the model was applied, we need to handle single pixels based on the input pixel validity (mask).
    // The validity mask is a positive mask (0 == no-data, 1 == valid data).
    // To generate the output mask, we fold over the input masks starting with an appropriate accu value which is genernated as follows:
    let output_mask_fill_value = match metadata.input_no_data_handling {
        MlModelInputNoDataHandling::EncodedNoData { no_data_value: _ } => false,
        MlModelInputNoDataHandling::SkipIfNoData => true,
    };

    let mut output_mask = Grid2D::new_filled(tile_shape, output_mask_fill_value);
    if !(skip_tile) {
        for c in tiles {
            if let Some(mg) = c.grid_array.as_masked_grid() {
                output_mask.update_indexed_elements(|idx: GridIdx2D, value| {
                    // the output mask comes from the tile's pixels, the halo does not count
                    let mask_value = mg
                        .mask_ref()
                        .get_at_grid_index_unchecked(idx + [halo_y as isize, halo_x as isize]);
                    match metadata.input_no_data_handling {
                        MlModelInputNoDataHandling::EncodedNoData { no_data_value: _ } => {
                            mask_value || value
                        } // if any pixel is valid this sticks to true
                        MlModelInputNoDataHandling::SkipIfNoData => mask_value && value, // if any pixel is invalid, this sticks to false
                    }
                });
            }
        }
    }

    let skip_tile = skip_tile || output_mask.data.iter().all(|&v| !v);
    tracing::debug!("skip_tile is set to {skip_tile} after merging all input masks.");

    // if the tile is skipable or the output mask has no valid pixels:
    if skip_tile {
        return None;
    }

    // a tile model with the bands first takes the bands one after the other,
    // all others get the bands of each pixel next to each other; missing values get the no data value
    let bands_first = !metadata.input_is_single_pixel()
        && metadata.input_dim_order == MlModelInputDimOrder::BandsFirst;
    let mut pixels = vec![in_no_data_value; width * height * num_bands];
    for (band, tile) in tiles.iter().enumerate() {
        if let Some(grid) = tile.grid_array.as_masked_grid() {
            let values = grid
                .masked_element_deref_iterator()
                .map(|value| value.unwrap_or(in_no_data_value));
            let band_pixels = pixels.iter_mut();
            if bands_first {
                let band_pixels = band_pixels.skip(band * width * height).take(width * height);
                band_pixels
                    .zip(values)
                    .for_each(|(pixel, value)| *pixel = value);
            } else {
                let band_pixels = band_pixels.skip(band).step_by(num_bands);
                band_pixels
                    .zip(values)
                    .for_each(|(pixel, value)| *pixel = value);
            }
        }
    }

    let shape = if metadata.input_is_single_pixel() {
        // the model does not compute pixels whose output is masked anyway
        let mut index = 0;
        pixels.retain(|_| {
            let valid = output_mask.data[index / num_bands];
            index += 1;
            valid
        });
        vec![(pixels.len() / num_bands) as i64, num_bands as i64]
    } else if bands_first {
        vec![1, num_bands as i64, height as i64, width as i64]
    } else {
        vec![1, height as i64, width as i64, num_bands as i64] // y,x, attributes
    };

    Some(ModelInput {
        shape,
        pixels,
        output_mask,
    })
}

/// Turns the model output of one tile into its grid, masked by `output_mask` and the no-data value of the output.
/// With `valid_pixels_only`, the output has no values for the pixels that `output_mask` excludes.
fn output_grid<TOut: Pixel + NoDataValueOut>(
    out_tensor_data: Vec<TOut>,
    mut output_mask: Grid2D<bool>,
    out_no_data_value: Option<TOut>,
    tile_shape: GridShape2D,
    valid_pixels_only: bool,
) -> Result<GridOrEmpty2D<TOut>> {
    let num_pixels = if valid_pixels_only {
        output_mask.data.iter().filter(|&&valid| valid).count()
    } else {
        tile_shape.number_of_elements()
    };

    // one prediction per pixel; this works for 1d tensors as well as 2d tensors with a single column
    if out_tensor_data.len() != num_pixels {
        return Err(error::Error::MustNotHappen {
            message: format!(
                "the model returned {} values for {num_pixels} pixels",
                out_tensor_data.len(),
            ),
        });
    }

    // transform the output into a grid
    let out_grid = if valid_pixels_only {
        let mut values = out_tensor_data.into_iter();
        let pixels = output_mask
            .data
            .iter()
            .map(|&valid| if valid { values.next() } else { None }.unwrap_or_else(TOut::zero));
        Grid2D::new(tile_shape, pixels.collect())?
    } else {
        Grid2D::new(tile_shape, out_tensor_data)?
    };

    // update the mask based on out no data value
    if let Some(out_no_data) = out_no_data_value {
        // For float types this will always be Some(NaN) while int might be None!
        output_mask.update_indexed_elements(|idx: GridIdx2D, validity_mask| {
            let out_value = out_grid.get_at_grid_index_unchecked(idx);
            validity_mask && !out_no_data.is_no_data(out_value) // Impl for f32 and f64 will always set NaN as invalid
        });
    }

    // if the validity mask has valid pixels --> return the model output + mask. Otherwise return empty tile.
    let final_grid: GridOrEmpty2D<TOut> = if output_mask.data.iter().any(|&v| v) {
        MaskedGrid::new(out_grid, output_mask)?.into()
    } else {
        EmptyGrid2D::new(out_grid.shape).into()
    };

    Ok(final_grid)
}

#[cfg(test)]
mod tests {

    use crate::engine::TimeDescriptor;
    use crate::machine_learning::MlModelInputDimOrder;
    use crate::machine_learning::MlModelInputNoDataHandling;
    use crate::machine_learning::MlModelLoadingInfo;
    use crate::machine_learning::MlModelMetadata;
    use crate::machine_learning::MlModelOutputNoDataHandling;
    use crate::machine_learning::inference::test_worker_environment;
    use crate::machine_learning::onnx::Onnx;
    use crate::machine_learning::onnx::OnnxParams;
    use crate::machine_learning::onnx::{model_input, output_grid};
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
    use geoengine_datatypes::raster::GridBoundingBox2D;
    use geoengine_datatypes::raster::RasterTile2D;
    use geoengine_datatypes::raster::SpatialGridDefinition;
    use geoengine_datatypes::raster::TileIdx;
    use geoengine_datatypes::raster::TileSize;
    use geoengine_datatypes::raster::TilesEqualIgnoringCacheHint;
    use geoengine_datatypes::{
        machine_learning::{MlModelName, MlTensorShape3D},
        primitives::{CacheHint, Measurement, RasterQueryRectangle, TimeInterval},
        raster::{
            Grid, GridOrEmpty, GridOrEmpty2D, GridShape, MaskedGrid, RasterDataType, RenameBands,
        },
        spatial_reference::SpatialReference,
        test_data,
        util::test::TestDefault,
    };

    #[test]
    fn it_sends_only_valid_pixels_to_pixel_models() {
        let shape = GridShape::new([2, 2]);
        let tile = |values: Vec<f32>, mask: Vec<bool>| {
            RasterTile2D::new(
                TimeInterval::default(),
                TileIdx::new_y_x(0, 0),
                0,
                TestDefault::test_default(),
                MaskedGrid::new(
                    Grid::new(shape, values).unwrap(),
                    Grid::new(shape, mask).unwrap(),
                )
                .unwrap()
                .into(),
                CacheHint::no_cache(),
            )
        };
        let tiles = [
            tile(vec![1., 2., 3., 4.], vec![true, false, true, false]),
            tile(vec![5., 6., 7., 8.], vec![true, true, true, false]),
        ];
        let input = |input_shape, input_no_data_handling| {
            let metadata = MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape,
                output_shape: MlTensorShape3D {
                    bands: 1,
                    ..input_shape
                },
                output_type: RasterDataType::F32,
                input_no_data_handling,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            };
            model_input(&tiles, &metadata, shape, metadata.halo(), -1.).unwrap()
        };
        let pixel_shape = MlTensorShape3D::new_single_pixel_bands(2);
        let skip = MlModelInputNoDataHandling::SkipIfNoData;

        // only the pixels that are complete
        let skipped = input(pixel_shape, skip);
        assert_eq!(skipped.shape, vec![2, 2]);
        assert_eq!(skipped.pixels, vec![1., 5., 3., 7.]);

        // the results are put back in their places
        let grid: GridOrEmpty2D<f32> = output_grid(
            vec![10., 30.],
            skipped.output_mask,
            Some(f32::NAN),
            shape,
            true,
        )
        .unwrap();
        let GridOrEmpty::Grid(grid) = grid else {
            panic!("the grid must not be empty")
        };
        assert_eq!(
            grid.masked_element_deref_iterator().collect::<Vec<_>>(),
            vec![Some(10.), None, Some(30.), None]
        );

        // a model that handles missing values also gets the pixel where only one band is valid
        let encoded = input(
            pixel_shape,
            MlModelInputNoDataHandling::EncodedNoData { no_data_value: -1. },
        );
        assert_eq!(encoded.shape, vec![3, 2]);
        assert_eq!(encoded.pixels, vec![1., 5., -1., 6., 3., 7.]);

        // a tile model needs the whole tile
        let whole = input(
            MlTensorShape3D {
                y: 2,
                x: 2,
                bands: 2,
            },
            skip,
        );
        assert_eq!(whole.shape, vec![1, 2, 2, 2]);
        assert_eq!(whole.pixels, vec![1., 5., -1., 6., 3., 7., -1., -1.]);
    }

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

        let output_measurement = Measurement::classification(
            "comparison".to_owned(),
            [(33, "class a".to_owned()), (42, "class b".to_owned())].into(),
        );

        let ml_model_loading_info = MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx/test_classification.onnx").to_owned(),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(2),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                output_type: RasterDataType::I64,
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: output_measurement.clone(),
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);
        exe_ctx.inference_environment = test_worker_environment();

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

        assert_eq!(op.result_descriptor().bands[0].name, "test_classification");
        assert_eq!(
            op.result_descriptor().bands[0].measurement,
            output_measurement
        );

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
                output_measurement: Default::default(),
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);
        exe_ctx.inference_environment = test_worker_environment();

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
    async fn it_runs_a_model_with_the_bands_first_and_dynamic_sizes() {
        let tile = |values: Vec<f32>| RasterTile2D {
            time: TimeInterval::new_unchecked(0, 5),
            tile_position: [-1, 0].into(),
            band: 0,
            global_geo_transform: TestDefault::test_default(),
            grid_array: Grid::new([2, 2].into(), values).unwrap().into(),
            properties: Default::default(),
            cache_hint: CacheHint::no_cache(),
        };
        let source = |values: Vec<f32>| {
            MockRasterSource {
                params: MockRasterSourceParams {
                    data: vec![tile(values)],
                    result_descriptor: RasterResultDescriptor {
                        data_type: RasterDataType::F32,
                        spatial_reference: SpatialReference::epsg_4326().into(),
                        time: TimeDescriptor::new_regular_with_epoch(
                            None,
                            TimeStep::millis(5).unwrap(),
                        ),
                        spatial_grid: SpatialGridDescriptor::source_from_parts(
                            TestDefault::test_default(),
                            GridBoundingBox2D::new_min_max(-2, -1, 0, 1).unwrap(),
                        ),
                        bands: RasterBandDescriptors::new_single_band(),
                    },
                },
            }
            .typed()
        };

        let stacker = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![
                    source(vec![1., 2., 3., 4.]),
                    source(vec![10., 20., 30., 40.]),
                ],
            },
        }
        .typed();

        // band 0 minus band 1, with the input `[batch, 2, -1, -1]` and the output `[batch, 1, -1, -1]`
        let model_name = MlModelName {
            namespace: None,
            name: "test_bands_first_difference".into(),
        };
        let onnx = Onnx {
            params: OnnxParams::new(model_name.clone()),
            sources: SingleRasterSource { raster: stacker },
        }
        .typed();

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        exe_ctx.inference_environment = test_worker_environment();
        exe_ctx.ml_models.insert(
            model_name,
            MlModelLoadingInfo {
                storage_path: test_data!("ml/onnx/test_bands_first_difference.onnx").to_owned(),
                metadata: MlModelMetadata {
                    input_type: RasterDataType::F32,
                    input_shape: MlTensorShape3D::new_y_x_bands(2, 2, 2),
                    output_shape: MlTensorShape3D::new_y_x_bands(2, 2, 1),
                    output_type: RasterDataType::F32,
                    input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                    output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                    output_measurement: Default::default(),
                    input_dim_order: MlModelInputDimOrder::BandsFirst,
                    resolution_independent: false,
                    detection: None,
                },
            },
        );

        let op = onnx
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let qp = op.query_processor().unwrap().get_f32().unwrap();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(-2, -1, 0, 1).unwrap(),
            TimeInterval::new_unchecked(0, 5),
            [0].try_into().unwrap(),
        );
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let result = qp
            .raster_query(query_rect, &query_ctx)
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()
            .unwrap();

        assert!(vec![tile(vec![-9., -18., -27., -36.])].tiles_equal_ignoring_cache_hint(&result));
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
            spatial_grid: SpatialGridDescriptor::new_source(SpatialGridDefinition::new(
                TestDefault::test_default(),
                GridBoundingBox2D::new_min_max(-512, -1, 0, 1023).unwrap(),
            )),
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
                output_measurement: Default::default(),
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };

        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(512, 512);
        exe_ctx.ml_models.insert(model_name, ml_model_loading_info);
        exe_ctx.inference_environment = test_worker_environment();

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

    #[test]
    fn it_builds_the_output_grid_of_a_non_square_tile() {
        // 2 rows, 3 columns
        let tile_shape = GridShape::new([2, 3]);
        let mask = Grid::new_filled(tile_shape, true);

        let grid =
            super::output_grid(vec![1i64, 2, 3, 4, 5, 6], mask, None, tile_shape, false).unwrap();

        let GridOrEmpty::Grid(grid) = grid else {
            panic!("the grid should not be empty");
        };
        assert_eq!(grid.inner_grid.shape, tile_shape);
        assert_eq!(grid.inner_grid.data, vec![1, 2, 3, 4, 5, 6]);
    }
}

/// Tests of the model windows: halo and tile sizes other than the input's.
#[cfg(test)]
pub(crate) mod window_tests {
    use super::{ModelInputProcessor, Onnx, OnnxParams, OnnxProcessor};
    use crate::engine::{
        BoxRasterQueryProcessor, Footprint, FootprintDetail, MockExecutionContext,
        MultipleRasterSources, ProcessingGraphOperatorPath, QueryContext, QueryProcessor,
        RasterBandDescriptor, RasterBandDescriptors, RasterOperator, RasterQueryProcessor,
        RasterResultDescriptor, SingleRasterSource, SpatialGridDescriptor, TimeDescriptor,
        TypedRasterOperator,
    };
    use crate::machine_learning::inference::test_worker_environment;
    use crate::machine_learning::{
        MlModelInputDimOrder, MlModelInputNoDataHandling, MlModelLoadingInfo, MlModelMetadata,
        MlModelOutputNoDataHandling,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::processing::{
        RasterStacker, RasterStackerParams, RasterTypeConversion, RasterTypeConversionParams,
    };
    use crate::source::{GdalSource, GdalSourceParameters};
    use crate::util::gdal::add_ndvi_dataset;
    use crate::util::{AdaptToGrid, Result, TargetGrid, WarpMethods};
    use async_trait::async_trait;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
    use geoengine_datatypes::primitives::{
        BandSelection, BoundingBox2D, CacheHint, Coordinate2D, Measurement, RasterQueryRectangle,
        SpatialResolution, TimeInterval, TimeStep,
    };
    use geoengine_datatypes::raster::{
        GeoTransform, Grid2D, GridBoundingBox2D, GridOrEmpty, MaskedGrid2D, RasterDataType,
        RasterTile2D, RenameBands, TileIdx, TileSize, TilesEqualIgnoringCacheHint,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;
    use std::sync::{Arc, Mutex};

    pub(crate) fn t0() -> TimeInterval {
        TimeInterval::new_unchecked(0, 5)
    }

    pub(crate) fn model_name() -> MlModelName {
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
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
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
        )
        .with_tile_size(TileSize::new_unchecked(tile_size, tile_size));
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
        exe_ctx.inference_environment = test_worker_environment();
        exe_ctx
    }

    fn onnx(source: TypedRasterOperator) -> TypedRasterOperator {
        Onnx {
            params: OnnxParams::new(model_name()),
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
            onnx(data_source(2)),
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
    async fn it_feeds_nan_to_a_model_without_no_data_value_where_the_halo_leaves_the_data() {
        let mut model = conv_model(4, 2);
        model.metadata.input_no_data_handling = MlModelInputNoDataHandling::SkipIfNoData;
        let tiles = query(onnx(data_source(2)), &exe_ctx(2, model), [0, 1, 2, 3], t0()).await;

        // the window of tile (0, 1) has the rows -1..=2: the sum of row -1 is NaN, so no data
        let expected = conv_output(0, 1);
        assert_eq!(
            data(&tiles[0]),
            Some(vec![
                None,
                Some(expected[1]),
                Some(expected[2]),
                Some(expected[3])
            ])
        );
    }

    #[tokio::test]
    async fn it_reads_inputs_of_other_tile_sizes() {
        let bounds = [0, 5, 0, 5];
        let reference = query(
            onnx(data_source(2)),
            &exe_ctx(2, conv_model(4, 2)),
            bounds,
            t0(),
        )
        .await;
        assert_eq!(reference.len(), 9);

        for source_tile_size in [1, 3] {
            let tiles = query(
                onnx(data_source(source_tile_size)),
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
            onnx(source),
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
    async fn it_queries_the_window_of_each_tile() {
        // source tiles of 4, output tiles of 2 with a halo of 1
        let exe_ctx = exe_ctx(4, conv_model(4, 2));
        let initialize = |operator: TypedRasterOperator| {
            operator.initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        };
        let source = initialize(data_source(4)).await.unwrap();
        let descriptor = initialize(onnx(data_source(4)))
            .await
            .unwrap()
            .result_descriptor()
            .clone();
        let model = conv_model(4, 2);
        let queries = Arc::new(Mutex::new(Vec::new()));
        let input = ModelInputProcessor {
            source: RecordingProcessor {
                source: source.query_processor().unwrap().get_f32().unwrap(),
                queries: queries.clone(),
            }
            .boxed(),
            metadata: model.metadata.clone(),
            tile_shape: TileSize::new_unchecked(2, 2).grid_shape(),
            tiling_strategy: descriptor
                .tiling_grid_definition()
                .generate_data_tiling_strategy(),
        };
        let processor = OnnxProcessor::<f32>::new(
            Box::new(input),
            descriptor,
            model,
            TileSize::new_unchecked(2, 2).grid_shape(),
            test_worker_environment(),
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

        // one query per window and band
        assert_eq!(
            *queries.lock().unwrap(),
            vec![
                GridBoundingBox2D::new_min_max(1, 4, 1, 4).unwrap(),
                GridBoundingBox2D::new_min_max(1, 4, 3, 6).unwrap(),
            ]
        );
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
            onnx(source),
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
        for (model, message) in [
            (conv_model(5, 2), "asymmetric"),
            (conv_model(2, 4), "change the resolution"),
        ] {
            let result = onnx(data_source(2))
                .initialize(
                    ProcessingGraphOperatorPath::initialize_root(),
                    &exe_ctx(2, model),
                )
                .await;
            let Err(error) = result else {
                panic!("the model must be rejected")
            };
            assert!(error.to_string().contains(message), "{error}");
        }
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
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent: false,
                detection: None,
            },
        };

        let source = source(
            [64, 128],
            64,
            &[t0()],
            3,
            |_, band, y, x| Some(if band == 0 { (y * 128 + x) as f32 } else { 0. }),
            |_| CacheHint::no_cache(),
        );
        let tiles = query(onnx(source), &exe_ctx(64, model), [0, 63, 0, 127], t0()).await;
        assert_eq!(tiles.len(), 1);
        assert_eq!(
            tiles[0].tile_information().tile_size.into_inner(),
            [64, 128]
        );
        let expected = (0..64 * 128).map(|i| Some(i as f32)).collect::<Vec<_>>();
        assert_eq!(data(&tiles[0]), Some(expected));
    }

    /// A model of single pixels of `bands` bands of F32 to one band of F32 from `file`.onnx.
    fn pixel_model(file: &str, bands: u32, resolution_independent: bool) -> MlModelLoadingInfo {
        MlModelLoadingInfo {
            storage_path: test_data!("ml/onnx").join(format!("{file}.onnx")),
            metadata: MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(bands),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                output_measurement: Measurement::Unitless,
                input_dim_order: MlModelInputDimOrder::BandsLast,
                resolution_independent,
                detection: None,
            },
        }
    }

    #[tokio::test]
    async fn it_rejects_a_detection_model() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        let mut model = pixel_model("test_classification", 1, false);
        model.metadata.input_type = RasterDataType::U8;
        model.metadata.detection = Some(crate::machine_learning::MlModelDetection::Yolo {
            objectness: false,
            angle: false,
            coordinates: crate::machine_learning::DetectionCoordinates::Pixels,
        });
        exe_ctx.ml_models.insert(model_name(), model);
        let gdal = GdalSource {
            params: GdalSourceParameters::new(ndvi),
        }
        .typed();

        let Err(error) = onnx(gdal)
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
        else {
            panic!("a detection model must be rejected");
        };
        assert!(error.to_string().contains("OnnxObjectDetection"), "{error}");
    }

    #[tokio::test]
    async fn it_runs_on_overview_levels_only_if_resolution_independent() {
        for resolution_independent in [true, false] {
            let mut exe_ctx = MockExecutionContext::test_default();
            let ndvi = add_ndvi_dataset(&mut exe_ctx);
            let mut model = pixel_model("test_classification", 1, resolution_independent);
            model.metadata.input_type = RasterDataType::U8;
            exe_ctx.ml_models.insert(model_name(), model);
            let gdal = GdalSource {
                params: GdalSourceParameters {
                    data: ndvi,
                    overview_level: None,
                },
            }
            .typed();

            let optimized = onnx(gdal)
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
                .await
                .unwrap()
                .optimize(SpatialResolution::new(0.8, 0.8).unwrap())
                .await;

            if resolution_independent {
                let optimized = serde_json::to_value(optimized.unwrap()).unwrap();
                assert_eq!(optimized["sources"]["raster"]["params"]["overviewLevel"], 8);
            } else {
                assert!(
                    matches!(
                        optimized,
                        Err(
                            crate::optimization::OptimizationError::OptimizationNotSupported { .. }
                        )
                    ),
                    "{optimized:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn it_computes_a_zoomed_out_stack_on_the_full_resolution_if_not_resolution_independent() {
        let mut exe_ctx = MockExecutionContext::test_default();
        exe_ctx.inference_environment = test_worker_environment();
        // the test worker runs 3 pixels at a time, so tiles of 512 would take it over a minute on few CPUs
        exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(16, 16);
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        // `test_regression.onnx`: 3 bands to 1, per pixel
        exe_ctx
            .ml_models
            .insert(model_name(), pixel_model("test_regression", 3, false));
        let ndvi = RasterTypeConversion {
            params: RasterTypeConversionParams {
                output_data_type: RasterDataType::F32,
            },
            sources: SingleRasterSource {
                raster: GdalSource {
                    params: GdalSourceParameters::new(ndvi),
                }
                .typed(),
            },
        }
        .typed();
        let stack = |rasters| {
            RasterStacker {
                params: RasterStackerParams {
                    rename_bands: RenameBands::Default,
                },
                sources: MultipleRasterSources { rasters },
            }
            .typed()
        };
        let graph = stack(vec![
            onnx(stack(vec![ndvi.clone(), ndvi.clone(), ndvi.clone()])),
            ndvi,
        ]);
        let initialized = graph
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let resolution = SpatialResolution::new(0.2, 0.2).unwrap();
        let zoomed_out = AdaptToGrid::new_create_result_descriptor(graph, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: SpatialReference::epsg_4326(),
                    resolution: Some(resolution),
                    origin: None,
                },
                WarpMethods::NEAREST,
                &exe_ctx,
            )
            .await
            .unwrap();
        assert_eq!(
            zoomed_out
                .result_descriptor
                .spatial_grid
                .spatial_resolution(),
            resolution
        );

        // Europe has data in both bands
        let bounds = zoomed_out
            .result_descriptor
            .tiling_grid_definition()
            .tiling_geo_transform()
            .bounding_box_2d_to_intersecting_grid_bounds(
                &BoundingBox2D::new((10., 50.).into(), (11., 51.).into()).unwrap(),
            );
        let tiles: Vec<RasterTile2D<f32>> = zoomed_out
            .initialized_operator
            .query_processor()
            .unwrap()
            .get_f32()
            .unwrap()
            .raster_query(
                RasterQueryRectangle::new(
                    bounds,
                    TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_001),
                    [0, 1].try_into().unwrap(),
                ),
                &exe_ctx.mock_query_context_test_default(),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(tiles.len(), 2);
        assert!(tiles.iter().all(|tile| !tile.is_empty()));
    }
}
