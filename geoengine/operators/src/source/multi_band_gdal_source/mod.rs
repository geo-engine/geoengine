use crate::cache::new_raster_cache::SupportedRasterDataType;
use crate::engine::{
    CanonicOperatorName, Footprint, FootprintBounds, OperatorData, OperatorName,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, SpatialGridDescriptor,
    TypedRasterOperator,
};
use crate::optimization::{
    OptimizableOperator, OptimizationError, SourceOverviewLevelMustBePowerOfTwo,
};
use crate::source::GdalDatasetParameters;
use crate::source::gdal_read::{
    BlockIo, ensure_overview_level_exists, overview_source, tile_stream,
};
use crate::source::gdal_worker_process::{
    GdalReaderMode, OverviewReaderState, ReadStatusListener, ReaderState, noop_read_status_listener,
};
use crate::{
    engine::{
        InitializedRasterOperator, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
        SourceOperator, TypedRasterQueryProcessor,
    },
    util::Result,
};
use async_trait::async_trait;
pub use error::GdalSourceError;
use futures::TryStreamExt as _;
use futures::stream::{self, BoxStream, StreamExt};
use geoengine_datatypes::{
    dataset::NamedData,
    primitives::{
        BandSelection, CacheTtlSeconds, QueryRectangle, RasterQueryRectangle, SpatialPartition2D,
        SpatialResolution, TimeInterval,
    },
    raster::{
        GridBoundingBox2D, GridIntersection, Pixel, RasterDataType, RasterTile2D,
        SpatialGridDefinition, TilingSpatialGridDefinition, TilingSpecification,
    },
};

pub use loading_info::{
    GdalMultiBand, MultiBandGdalLoadingInfo, MultiBandGdalLoadingInfoPart, TileFile,
};
pub use meta_data::{
    MultiBandGdalFootprints, MultiBandGdalMetaData, MultiBandGdalMetaDataProvider, StepFootprint,
};
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, trace};

mod error;
mod item_filter;
mod loading_info;
mod meta_data;

pub use item_filter::{ItemFilter, Percent};

/// Parameters for the GDAL Source Operator
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GdalSourceParameters {
    pub data: NamedData,
    #[serde(default)]
    pub overview_level: Option<NonZeroU32>, // TODO: should also allow a resolution? Add resample method?
    /// Which items of the data to read. A filter that filters nothing (none, `{}` or 100 %) is not
    /// serialized and reads as none, so that it gives the same JSON, id and canonic name as a
    /// graph without it.
    #[serde(
        default,
        skip_serializing_if = "ItemFilter::is_noop",
        deserialize_with = "ItemFilter::deserialize_normalized"
    )]
    pub item_filter: Option<ItemFilter>,
}

impl GdalSourceParameters {
    #[must_use]
    pub fn new(data: NamedData) -> Self {
        Self {
            data,
            overview_level: None,
            item_filter: None,
        }
    }

    #[must_use]
    pub fn new_with_overview_level(data: NamedData, overview_level: NonZeroU32) -> Self {
        Self {
            data,
            overview_level: Some(overview_level),
            item_filter: None,
        }
    }

    #[must_use]
    pub fn with_item_filter(mut self, item_filter: Option<ItemFilter>) -> Self {
        // a filter that filters nothing is none, see `ItemFilter::normalized`
        self.item_filter = ItemFilter::normalized(item_filter);
        self
    }

    #[must_use]
    pub fn with_overview_level(mut self, overview_level: Option<NonZeroU32>) -> Self {
        self.overview_level = overview_level;
        self
    }
}

impl OperatorData for GdalSourceParameters {
    fn data_names_collect(&self, data_names: &mut Vec<NamedData>) {
        data_names.push(self.data.clone());
    }
}

/// A query rectangle on rasters in coordinate (instead of pixel) space. This is used to request
/// tiles that are anchored in coordinates space.
///
/// A provider may answer a long time range in several parts, see [`MultiBandGdalLoadingInfo`].
#[derive(Clone, Debug)]
pub struct MultiBandGdalLoadingInfoQueryRectangle {
    pub query_rectangle: QueryRectangle<SpatialPartition2D, BandSelection>,
    /// The resolution the source produces its tiles in: the native resolution or an
    /// overview level.
    ///
    /// For an overview level, metadata may return files that are coarser than the native
    /// resolution, but not coarser than the level, to read less data.
    pub resolution: LoadingInfoResolution,
    /// Hears about the rate limits of the reads that metadata makes through the GDAL pool, e.g.
    /// header probes of STAC assets, so that they reach the user of the query like those of its
    /// tiles. A no-op by default.
    pub read_status_listener: Arc<dyn ReadStatusListener>,
}

/// The resolution a source produces its tiles in, relative to the native resolution of the data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LoadingInfoResolution {
    /// The native resolution of the data.
    #[default]
    Native,
    /// An overview level: its pixels are this many times larger than the native pixels.
    OverviewLevel(NonZeroU32),
}

impl MultiBandGdalLoadingInfoQueryRectangle {
    pub fn new(
        spatial_bounds: SpatialPartition2D,
        time_interval: TimeInterval,
        attributes: BandSelection,
    ) -> Self {
        Self::with_query_rectangle(
            QueryRectangle::new(spatial_bounds, time_interval, attributes),
            LoadingInfoResolution::Native,
        )
    }

    /// The query for tiles in `resolution`.
    pub fn with_query_rectangle(
        query_rectangle: QueryRectangle<SpatialPartition2D, BandSelection>,
        resolution: LoadingInfoResolution,
    ) -> Self {
        Self {
            query_rectangle,
            resolution,
            read_status_listener: noop_read_status_listener(),
        }
    }

    /// Reports the rate limits of the reads of the metadata to `listener`, see
    /// [`Self::read_status_listener`].
    #[must_use]
    pub fn with_read_status_listener(mut self, listener: Arc<dyn ReadStatusListener>) -> Self {
        self.read_status_listener = listener;
        self
    }
}

/// The query in coordinates of the tiling grid, for the meta data.
fn spatial_query_rectangle(
    raster_query_rectangle: &RasterQueryRectangle,
    tiling_spatial_grid: TilingSpatialGridDefinition,
) -> QueryRectangle<SpatialPartition2D, BandSelection> {
    QueryRectangle::new(
        tiling_spatial_grid
            .tiling_geo_transform()
            .grid_to_spatial_bounds(&raster_query_rectangle.spatial_bounds()),
        raster_query_rectangle.time_interval(),
        raster_query_rectangle.attributes().clone(),
    )
}

pub struct GdalSourceProcessor<T>
where
    T: Pixel,
{
    pub produced_result_descriptor: RasterResultDescriptor,
    pub tiling_specification: TilingSpecification,
    pub meta_data: Box<dyn MultiBandGdalMetaData>,
    pub overview_level: NonZeroU32,
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    pub default_cache_ttl: CacheTtlSeconds,
    pub _phantom_data: PhantomData<T>,
}

impl<T> GdalSourceProcessor<T>
where
    T: gdal::raster::GdalType + Pixel,
{
    /// The resolution this processor produces its tiles in, for the metadata.
    fn loading_info_resolution(&self) -> LoadingInfoResolution {
        self.original_resolution_spatial_grid
            .map(|_| self.overview_level)
            .filter(|level| level.get() > 1)
            .map_or(
                LoadingInfoResolution::Native,
                LoadingInfoResolution::OverviewLevel,
            )
    }

    /// The `parts` of a meta data answer, read ahead. The first part is read before this returns,
    /// so its errors come right away. The next part is read in the background while the caller
    /// works on the current one, so at most two parts are held at a time. Only one part is read
    /// ahead, because a part can cost searches of a remote catalogue that are wasted if the query
    /// ends early.
    async fn read_ahead<Part: Send + 'static>(
        mut parts: BoxStream<'static, Result<Part>>,
        ctx: &dyn QueryContext,
    ) -> Result<BoxStream<'static, Result<Part>>> {
        let Some(first) = parts.try_next().await? else {
            return Ok(parts);
        };
        let rest = crate::util::spawn_stream(&ctx.processing_runtime(), 1, async { Ok(parts) });
        Ok(stream::once(async { Ok(first) }).chain(rest).boxed())
    }
}

#[async_trait]
impl<P> QueryProcessor for GdalSourceProcessor<P>
where
    P: Pixel + gdal::raster::GdalType + FromPrimitive + SupportedRasterDataType,
{
    type Output = RasterTile2D<P>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<BoxStream<Result<Self::Output>>> {
        // TODO: check all bands exist

        tracing::debug!(
            "Querying GdalSourceProcessor<{:?}> with: {:?}.",
            P::TYPE,
            &query
        );
        // this is the result descriptor of the operator. It already incorporates the overview level AND shifts the origin to the tiling origin
        let result_descriptor = self.result_descriptor();

        let grid_produced_by_source_desc = result_descriptor.spatial_grid;
        let grid_produced_by_source = grid_produced_by_source_desc
            .source_spatial_grid_definition()
            .expect("the source grid definition should be present in a source...");
        // A `GeoTransform` maps pixel space to world space.
        // Usually a SRS has axis directions pointing "up" (y-axis) and "up" (y-axis).
        // We are not aware of spatial reference systems where the x-axis points to the right.
        // However, there are spatial reference systems where the y-axis points downwards.
        // The standard "pixel-space" starts at the top-left corner of a `GeoTransform` and points down-right.
        // Therefore, the pixel size on the x-axis is always increasing
        let pixel_size_x = grid_produced_by_source.geo_transform().x_pixel_size().get();
        debug_assert!(pixel_size_x.is_sign_positive());
        // and the y-axis should only be positive if the y-axis of the spatial reference system also "points down".
        // NOTE: at the moment we do not allow "down pointing" y-axis.
        let pixel_size_y = grid_produced_by_source.geo_transform().y_pixel_size().get();
        debug_assert!(pixel_size_y.is_sign_negative());

        // The data origin is not neccessarily the origin of the tileing we want to use.
        // TODO: maybe derive tilling origin reference from the data projection
        let produced_tiling_grid =
            grid_produced_by_source_desc.tiling_grid_definition(self.tiling_specification);

        let tiling_strategy = produced_tiling_grid.generate_data_tiling_strategy();

        // only levels from 2 up have an overview grid, see `overview_level_spatial_grid`
        let reader_mode = match (
            self.original_resolution_spatial_grid,
            std::num::NonZeroUsize::new(self.overview_level.get() as usize),
        ) {
            (Some(original_resolution_spatial_grid), Some(overview_level)) => {
                GdalReaderMode::OverviewLevel(OverviewReaderState {
                    original_dataset_grid: original_resolution_spatial_grid,
                    overview_level,
                })
            }
            _ => GdalReaderMode::OriginalResolution(ReaderState {
                dataset_spatial_grid: grid_produced_by_source,
            }),
        };

        let loading_info_start = tracing::enabled!(tracing::Level::TRACE).then(Instant::now);
        let parts = Self::read_ahead(
            self.meta_data
                .loading_info(
                    MultiBandGdalLoadingInfoQueryRectangle::with_query_rectangle(
                        spatial_query_rectangle(&query, produced_tiling_grid),
                        self.loading_info_resolution(),
                    )
                    .with_read_status_listener(ctx.read_status_listener()),
                )
                .await?,
            ctx,
        )
        .await?;
        if let Some(loading_info_start) = loading_info_start {
            let loading_info_ms = loading_info_start.elapsed().as_millis();
            trace!(loading_info_ms, "loading_info timing");
        }

        let gdal_worker = ctx.get_gdal_worker();
        let read_ahead = ctx.gdal_read_ahead().multi_band_gdal_source;
        let blocks = BlockIo::from_query_context(ctx);
        let bands = query.attributes().clone().as_vec();
        let spatial_tiles = tiling_strategy
            .tile_information_iterator_from_pixel_bounds(query.spatial_bounds())
            .collect::<Vec<_>>();

        // create a stream with a tile for each band of each spatial tile for each time step
        let default_cache_ttl = self.default_cache_ttl;
        let plans = parts
            .map_ok(move |loading_info| {
                let time_steps = loading_info.time_steps().to_vec();
                debug!(
                    "num timesteps: {}, num bands: {}, num spatial tiles: {}",
                    time_steps.len(),
                    bands.len(),
                    spatial_tiles.len()
                );
                let time_tile_band_iter = itertools::iproduct!(
                    time_steps.into_iter(),
                    spatial_tiles.clone().into_iter(),
                    bands.clone().into_iter(),
                );
                stream::iter(time_tile_band_iter).map(move |(time, tile, band)| {
                    Ok(loading_info.tile_plan(time, tile, band, default_cache_ttl))
                })
            })
            .try_flatten();

        Ok(tile_stream(
            plans,
            reader_mode,
            gdal_worker,
            blocks,
            read_ahead,
            |source| GdalSourceError::from(source).into(),
        ))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.produced_result_descriptor
    }
}

#[async_trait]
impl<P> RasterQueryProcessor for GdalSourceProcessor<P>
where
    P: Pixel + gdal::raster::GdalType + FromPrimitive + SupportedRasterDataType,
{
    type RasterType = P;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        _ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.meta_data.time_steps(query).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        let max_boxes = ctx.footprint_boxes_per_step_limit();
        let tiling_grid = self
            .result_descriptor()
            .spatial_grid
            .tiling_grid_definition(self.tiling_specification);
        let geo_transform = tiling_grid.tiling_geo_transform();
        let query_bounds = query.spatial_bounds();

        let parts = Self::read_ahead(
            self.meta_data
                .footprints(spatial_query_rectangle(&query, tiling_grid), detail)
                .await?,
            ctx,
        )
        .await?;

        Ok(parts
            .and_then(move |steps| {
                // merging the boxes of many files is CPU work, which does not run on the async
                // runtime
                let task = crate::util::spawn_blocking(move || {
                    steps
                        .into_iter()
                        .map(|StepFootprint { time, areas }| {
                            let bounds = FootprintBounds::from_boxes(
                                areas.iter().filter_map(|area| {
                                    geo_transform
                                        .spatial_to_grid_bounds(area)
                                        .intersection(&query_bounds)
                                }),
                                max_boxes,
                            );
                            Ok(Footprint { time, bounds })
                        })
                        .collect::<Vec<Result<Footprint>>>()
                });
                async move { Ok(task.await?) }
            })
            .map_ok(stream::iter)
            .try_flatten()
            .boxed())
    }
}

pub type MultiBandGdalSource = SourceOperator<GdalSourceParameters>;

impl OperatorName for MultiBandGdalSource {
    const TYPE_NAME: &'static str = "MultiBandGdalSource";
}

#[async_trait]
impl RasterOperator for MultiBandGdalSource {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn crate::engine::ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let data_id = context.resolve_named_data(&self.params.data).await?;
        let meta_data = context
            .multi_band_gdal_meta_data(&data_id, self.params.item_filter.unwrap_or_default())
            .await?;

        debug!(
            "Initializing MultiBandGdalSource for {:?}.",
            &self.params.data
        );
        debug!("GdalSource path: {:?}", path);

        let meta_data_result_descriptor = meta_data.result_descriptor().await?;

        if let Some(overview_level) = self.params.overview_level {
            ensure_overview_level_exists(
                &self.params.data,
                overview_level,
                meta_data_result_descriptor
                    .spatial_grid
                    .max_overview_level(),
            )?;
        }

        let op_name = CanonicOperatorName::from(&self);
        let item_filter = self.params.item_filter;
        let op = if self.params.overview_level.is_none() {
            InitializedGdalSourceOperator::initialize_original_resolution(
                op_name,
                path,
                self.params.data,
                meta_data,
                meta_data_result_descriptor,
                context.tiling_specification(),
                context.default_cache_ttl(),
            )
        } else {
            // generate a result descriptor with the overview level
            InitializedGdalSourceOperator::initialize_with_overview_level(
                op_name,
                path,
                self.params.data,
                meta_data,
                meta_data_result_descriptor,
                context.tiling_specification(),
                self.params.overview_level.unwrap_or(NonZeroU32::MIN),
                context.default_cache_ttl(),
            )
        };

        Ok(op.with_item_filter(item_filter).boxed())
    }

    span_fn!(MultiBandGdalSource);
}

pub struct InitializedGdalSourceOperator {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    data_name: NamedData,
    /// The item filter of the parameters, which an optimized graph keeps
    item_filter: Option<ItemFilter>,
    pub meta_data: Box<dyn MultiBandGdalMetaData>,
    pub produced_result_descriptor: RasterResultDescriptor,
    pub tiling_specification: TilingSpecification,
    // the overview level to use. 0/1 means the highest resolution
    pub overview_level: NonZeroU32,
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    /// the overview levels the dataset declares, see [`SpatialGridDescriptor::max_overview_level`]
    pub max_overview_level: Option<NonZeroU32>,
    pub default_cache_ttl: CacheTtlSeconds,
}

impl InitializedGdalSourceOperator {
    /// Keeps the item filter of the parameters, so that an optimized graph reads the same items.
    #[must_use]
    pub fn with_item_filter(mut self, item_filter: Option<ItemFilter>) -> Self {
        // a filter that filters nothing is none, see `ItemFilter::normalized`
        self.item_filter = ItemFilter::normalized(item_filter);
        self
    }

    pub fn initialize_original_resolution(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        data_name: NamedData,
        meta_data: Box<dyn MultiBandGdalMetaData>,
        result_descriptor: RasterResultDescriptor,
        tiling_specification: TilingSpecification,
        default_cache_ttl: CacheTtlSeconds,
    ) -> Self {
        InitializedGdalSourceOperator {
            name,
            path,
            data_name,
            item_filter: None,
            max_overview_level: result_descriptor.spatial_grid.max_overview_level(),
            produced_result_descriptor: result_descriptor,
            meta_data,
            tiling_specification,
            overview_level: NonZeroU32::MIN,
            original_resolution_spatial_grid: None,
            default_cache_ttl,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn initialize_with_overview_level(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        data_name: NamedData,
        meta_data: Box<dyn MultiBandGdalMetaData>,
        result_descriptor: RasterResultDescriptor,
        tiling_specification: TilingSpecification,
        overview_level: NonZeroU32,
        default_cache_ttl: CacheTtlSeconds,
    ) -> Self {
        let max_overview_level = result_descriptor.spatial_grid.max_overview_level();
        let source_resolution_spatial_grid = result_descriptor
            .spatial_grid_descriptor()
            .source_spatial_grid_definition()
            .expect("Source data must be a source grid definition...");

        let (result_descriptor, original_grid) = if let Some(ovr_spatial_grid) =
            crate::source::gdal_worker_process::overview_level_spatial_grid(
                source_resolution_spatial_grid,
                overview_level,
            ) {
            let ovr_res = RasterResultDescriptor {
                spatial_grid: SpatialGridDescriptor::new_source(ovr_spatial_grid),
                ..result_descriptor
            };
            (ovr_res, Some(source_resolution_spatial_grid))
        } else {
            (result_descriptor, None)
        };

        InitializedGdalSourceOperator {
            name,
            path,
            data_name,
            item_filter: None,
            produced_result_descriptor: result_descriptor,
            meta_data,
            tiling_specification,
            overview_level,
            original_resolution_spatial_grid: original_grid,
            max_overview_level,
            default_cache_ttl,
        }
    }
}

impl InitializedGdalSourceOperator {
    fn processor<P: Pixel>(&self) -> GdalSourceProcessor<P> {
        GdalSourceProcessor {
            produced_result_descriptor: self.produced_result_descriptor.clone(),
            tiling_specification: self.tiling_specification,
            meta_data: self.meta_data.clone(),
            overview_level: self.overview_level,
            original_resolution_spatial_grid: self.original_resolution_spatial_grid,
            default_cache_ttl: self.default_cache_ttl,
            _phantom_data: PhantomData,
        }
    }
}

impl InitializedRasterOperator for InitializedGdalSourceOperator {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.produced_result_descriptor
    }

    #[allow(clippy::too_many_lines)]
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        Ok(match self.result_descriptor().data_type {
            RasterDataType::U8 => TypedRasterQueryProcessor::U8(self.processor::<u8>().boxed()),
            RasterDataType::U16 => TypedRasterQueryProcessor::U16(self.processor::<u16>().boxed()),
            RasterDataType::U32 => TypedRasterQueryProcessor::U32(self.processor::<u32>().boxed()),
            RasterDataType::U64 => {
                return Err(GdalSourceError::UnsupportedRasterType {
                    raster_type: RasterDataType::U64,
                })?;
            }
            RasterDataType::I8 => {
                return Err(GdalSourceError::UnsupportedRasterType {
                    raster_type: RasterDataType::I8,
                })?;
            }
            RasterDataType::I16 => TypedRasterQueryProcessor::I16(self.processor::<i16>().boxed()),
            RasterDataType::I32 => TypedRasterQueryProcessor::I32(self.processor::<i32>().boxed()),
            RasterDataType::I64 => {
                return Err(GdalSourceError::UnsupportedRasterType {
                    raster_type: RasterDataType::I64,
                })?;
            }
            RasterDataType::F32 => TypedRasterQueryProcessor::F32(self.processor::<f32>().boxed()),
            RasterDataType::F64 => TypedRasterQueryProcessor::F64(self.processor::<f64>().boxed()),
        })
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        MultiBandGdalSource::TYPE_NAME
    }

    fn reads_cached_blocks(&self) -> bool {
        // every level of a file, and every level it lacks, is read from its blocks
        true
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn data(&self) -> Option<String> {
        Some(self.data_name.to_string())
    }

    fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        ensure!(
            self.overview_level.is_power_of_two(),
            SourceOverviewLevelMustBePowerOfTwo {
                data: self.data_name.to_string(),
                overview_level: self.overview_level.get(),
            }
        );

        self.ensure_resolution_is_compatible_for_optimization(target_resolution)?;

        // a source that loads an overview level already is optimized relative to the full resolution,
        // so it continues from its level instead of starting over
        let native_resolution = self.original_resolution_spatial_grid.map_or_else(
            || {
                self.produced_result_descriptor
                    .spatial_grid
                    .spatial_resolution()
            },
            |grid| grid.geo_transform().spatial_resolution(),
        );

        Ok(overview_source(
            native_resolution,
            target_resolution,
            self.max_overview_level,
            |overview_level| {
                MultiBandGdalSource {
                    params: GdalSourceParameters {
                        data: self.data_name.clone(),
                        overview_level: Some(overview_level),
                        item_filter: self.item_filter,
                    },
                }
                .typed()
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::raster::GridBounds;
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use std::str::FromStr;

    use super::*;
    use crate::engine::FootprintDetail;
    use crate::engine::{
        ExecutionContext, MockExecutionContext, RasterBandDescriptor, StaticMetaData,
        TimeDescriptor,
    };
    use crate::source::gdal_read::assemble_tile;
    use crate::source::gdal_worker_process::{DEFAULT_HEADER_CACHE_ENTRIES, WorkerConfig};
    use crate::source::{
        FileNotFoundHandling, GdalDatasetGeoTransform, GdalMetadataMapping, GdalProcessPool,
        GdalProcessPoolAccess,
    };
    use crate::test_data;
    use crate::util::test::raster_tile_from_file;
    use futures::TryStreamExt;
    use geoengine_datatypes::dataset::{DataId, DatasetId};
    use geoengine_datatypes::primitives::{Measurement, SpatialPartition2D, TimeInstance};
    use geoengine_datatypes::raster::{
        GeoTransform, GridBoundingBox2D, GridIdx2D, GridSize, RasterDataType, TileIdx, TileSize,
    };
    use geoengine_datatypes::raster::{RasterPropertiesEntryType, RasterPropertiesKey};
    use geoengine_datatypes::raster::{TileInformation, TilingStrategy};
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::Identifier;
    use geoengine_datatypes::util::test::{TestDefault, assert_eq_two_list_of_tiles};

    #[test]
    fn it_deserializes() {
        let json_string = r#"
            {
                "type": "MultiBandGdalSource",
                "params": {
                    "data": "ns:dataset"
                }
            }"#;

        let operator: MultiBandGdalSource = serde_json::from_str(json_string).unwrap();

        assert_eq!(
            operator,
            MultiBandGdalSource {
                params: GdalSourceParameters::new(NamedData::with_namespaced_name("ns", "dataset")),
            }
        );
    }

    #[test]
    fn it_serializes_without_an_item_filter_as_before() {
        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(NamedData::with_namespaced_name("ns", "dataset")),
        };

        // graphs without an item filter keep their JSON, and so their id
        assert_eq!(
            serde_json::to_value(&operator).unwrap(),
            serde_json::json!({
                "params": {
                    "data": "ns:dataset",
                    "overviewLevel": null
                }
            })
        );
    }

    #[test]
    fn it_deserializes_an_item_filter() {
        let operator: MultiBandGdalSource = serde_json::from_value(serde_json::json!({
            "type": "MultiBandGdalSource",
            "params": {
                "data": "ns:dataset",
                "itemFilter": { "maxCloudCover": 12.5 }
            }
        }))
        .unwrap();

        assert_eq!(
            operator.params.item_filter,
            Some(ItemFilter {
                max_cloud_cover: Some(Percent::new(12.5).unwrap()),
            })
        );

        assert!(
            serde_json::from_value::<MultiBandGdalSource>(serde_json::json!({
                "type": "MultiBandGdalSource",
                "params": {
                    "data": "ns:dataset",
                    "itemFilter": { "maxCloudCover": 100.5 }
                }
            }))
            .is_err()
        );
    }

    #[test]
    fn tiling_strategy_origin() {
        let tile_size = TileSize::new_unchecked(600, 600);
        let dataset_upper_right_coord = (-180.0, 90.0).into();
        let dataset_x_pixel_size = 0.1;
        let dataset_y_pixel_size = -0.1;
        let dataset_geo_transform = GeoTransform::new_unchecked(
            dataset_upper_right_coord,
            dataset_x_pixel_size,
            dataset_y_pixel_size,
        );

        let partition = SpatialPartition2D::new((-180., 90.).into(), (180., -90.).into()).unwrap();

        let origin_split_tileing_strategy = TilingStrategy {
            tile_size,
            geo_transform: dataset_geo_transform,
        };

        assert_eq!(
            origin_split_tileing_strategy
                .geo_transform
                .spatial_to_grid_bounds(&partition)
                .min_index(),
            [0, 0].into()
        );
        assert_eq!(
            origin_split_tileing_strategy
                .geo_transform
                .spatial_to_grid_bounds(&partition)
                .max_index(),
            [1800 - 1, 3600 - 1].into()
        );

        let tile_grid = origin_split_tileing_strategy.tile_grid_box(partition);
        assert_eq!(tile_grid.grid_bounds().axis_size(), [3, 6]);
        assert_eq!(tile_grid.min_index(), [0, 0].into());
        assert_eq!(tile_grid.max_index(), [2, 5].into());
    }

    #[test]
    fn tiling_strategy_zero() {
        let tile_size = TileSize::new_unchecked(600, 600);
        let dataset_x_pixel_size = 0.1;
        let dataset_y_pixel_size = -0.1;
        let central_geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(
            0.0,
            dataset_x_pixel_size,
            0.0,
            dataset_y_pixel_size,
        );

        let partition = SpatialPartition2D::new((-180., 90.).into(), (180., -90.).into()).unwrap();

        let origin_split_tileing_strategy = TilingStrategy {
            tile_size,
            geo_transform: central_geo_transform,
        };

        assert_eq!(
            origin_split_tileing_strategy
                .geo_transform
                .spatial_to_grid_bounds(&partition)
                .min_index(),
            [-900, -1800].into()
        );
        assert_eq!(
            origin_split_tileing_strategy
                .geo_transform
                .spatial_to_grid_bounds(&partition)
                .max_index(),
            [1800 / 2 - 1, 3600 / 2 - 1].into()
        );

        let tile_grid = origin_split_tileing_strategy.tile_grid_box(partition);
        assert_eq!(tile_grid.grid_bounds().axis_size(), [4, 6]);
        assert_eq!(tile_grid.min_index(), [-2, -3].into());
        assert_eq!(tile_grid.max_index(), [1, 2].into());
    }

    #[test]
    fn tile_idx_iterator() {
        let tile_size = TileSize::new_unchecked(600, 600);
        let dataset_x_pixel_size = 0.1;
        let dataset_y_pixel_size = -0.1;
        let central_geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(
            0.0,
            dataset_x_pixel_size,
            0.0,
            dataset_y_pixel_size,
        );

        let grid_bounds = GridBoundingBox2D::new([-900, -1800], [899, 1799]).unwrap();

        let origin_split_tileing_strategy = TilingStrategy {
            tile_size,
            geo_transform: central_geo_transform,
        };

        let vres: Vec<TileIdx> = origin_split_tileing_strategy
            .tile_idx_iterator_from_grid_bounds(grid_bounds)
            .collect();
        assert_eq!(vres.len(), 4 * 6);
        assert_eq!(vres[0], [-2, -3].into());
        assert_eq!(vres[1], [-2, -2].into());
        assert_eq!(vres[2], [-2, -1].into());
        assert_eq!(vres[23], [1, 2].into());
    }

    #[test]
    fn tile_information_iterator() {
        let tile_size = TileSize::new_unchecked(600, 600);
        let dataset_x_pixel_size = 0.1;
        let dataset_y_pixel_size = -0.1;

        let central_geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(
            0.0,
            dataset_x_pixel_size,
            0.0,
            dataset_y_pixel_size,
        );

        let grid_bounds = GridBoundingBox2D::new([-900, -1800], [899, 1799]).unwrap();

        let origin_split_tileing_strategy = TilingStrategy {
            tile_size,
            geo_transform: central_geo_transform,
        };

        let vres: Vec<TileInformation> = origin_split_tileing_strategy
            .tile_information_iterator_from_pixel_bounds(grid_bounds)
            .collect();
        assert_eq!(vres.len(), 4 * 6);
        assert_eq!(
            vres[0],
            TileInformation::new(TileIdx::new_y_x(-2, -3), tile_size, central_geo_transform,)
        );
        assert_eq!(
            vres[1],
            TileInformation::new(TileIdx::new_y_x(-2, -2), tile_size, central_geo_transform,)
        );
        assert_eq!(
            vres[12],
            TileInformation::new(TileIdx::new_y_x(0, -3), tile_size, central_geo_transform,)
        );
        assert_eq!(
            vres[23],
            TileInformation::new(TileIdx::new_y_x(1, 2), tile_size, central_geo_transform,)
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn deserialize_dataset_parameters() {
        let dataset_parameters = GdalDatasetParameters {
            file_path: "path-to-data.tiff".into(),
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-180., 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(f64::NAN),
            properties_mapping: Some(vec![
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: None,
                        key: "AREA_OR_POINT".to_string(),
                    },
                },
                GdalMetadataMapping {
                    source_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                    target_type: RasterPropertiesEntryType::String,
                    target_key: RasterPropertiesKey {
                        domain: Some("IMAGE_STRUCTURE_INFO".to_string()),
                        key: "COMPRESSION".to_string(),
                    },
                },
            ]),
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let dataset_parameters_json = serde_json::to_value(&dataset_parameters).unwrap();

        assert_eq!(
            dataset_parameters_json,
            serde_json::json!({
                "filePath": "path-to-data.tiff",
                "rasterbandChannel": 1,
                "geoTransform": {
                    "originCoordinate": {
                        "x": -180.,
                        "y": 90.
                    },
                    "xPixelSize": 0.1,
                    "yPixelSize": -0.1
                },
                "width": 3600,
                "height": 1800,
                "fileNotFoundHandling": "NoData",
                "noDataValue": "nan",
                "propertiesMapping": [{
                        "source_key": {
                            "domain": null,
                            "key": "AREA_OR_POINT"
                        },
                        "target_key": {
                            "domain": null,
                            "key": "AREA_OR_POINT"
                        },
                        "target_type": "String"
                    },
                    {
                        "source_key": {
                            "domain": "IMAGE_STRUCTURE",
                            "key": "COMPRESSION"
                        },
                        "target_key": {
                            "domain": "IMAGE_STRUCTURE_INFO",
                            "key": "COMPRESSION"
                        },
                        "target_type": "String"
                    }
                ],
                "gdalOpenOptions": null,
                "gdalConfigOptions": null,
                "allowAlphabandAsMask": true,
                "retry": null,
            })
        );

        let deserialized_parameters =
            serde_json::from_value::<GdalDatasetParameters>(dataset_parameters_json).unwrap();

        // since there is NaN in the data, we can't check for equality on the whole object

        assert_eq!(
            deserialized_parameters.file_path,
            dataset_parameters.file_path,
        );
        assert_eq!(
            deserialized_parameters.rasterband_channel,
            dataset_parameters.rasterband_channel,
        );
        assert_eq!(
            deserialized_parameters.geo_transform,
            dataset_parameters.geo_transform,
        );
        assert_eq!(deserialized_parameters.width, dataset_parameters.width);
        assert_eq!(deserialized_parameters.height, dataset_parameters.height);
        assert_eq!(
            deserialized_parameters.file_not_found_handling,
            dataset_parameters.file_not_found_handling,
        );
        assert!(
            deserialized_parameters.no_data_value.unwrap().is_nan()
                && dataset_parameters.no_data_value.unwrap().is_nan()
        );
        assert_eq!(
            deserialized_parameters.properties_mapping,
            dataset_parameters.properties_mapping,
        );
        assert_eq!(
            deserialized_parameters.gdal_open_options,
            dataset_parameters.gdal_open_options,
        );
        assert_eq!(
            deserialized_parameters.gdal_config_options,
            dataset_parameters.gdal_config_options,
        );
    }

    fn add_multi_tile_dataset(
        ctx: &mut MockExecutionContext,
        mut files: Vec<TileFile>,
        time_steps: Vec<TimeInterval>,
    ) -> NamedData {
        let id: DataId = DatasetId::new().into();
        let name = NamedData::with_system_name("multi_tiles");

        // fix the file path because the test runs with a different working directory than the server
        for tile in &mut files {
            tile.params.file_path = test_data!(
                tile.params
                    .file_path
                    .to_string_lossy()
                    .replace("test_data/", "")
            )
            .to_path_buf();
        }

        let time = TimeDescriptor::new_irregular(Some(TimeInterval::new_unchecked(
            time_steps.first().unwrap().start(),
            time_steps.last().unwrap().end(),
        )));

        let meta: Box<dyn MultiBandGdalMetaData> = Box::new(StaticMetaData {
            loading_info: MultiBandGdalLoadingInfoPart::new(time_steps, files, None),
            result_descriptor: RasterResultDescriptor {
                data_type: RasterDataType::U16,
                spatial_reference: SpatialReference::epsg_4326().into(),
                time,
                spatial_grid: SpatialGridDescriptor::source_from_parts(
                    GeoTransform::new_unchecked((-180.0, 90.0).into(), 0.2, -0.2),
                    GridBoundingBox2D::new([0, 0], [899, 1799]).unwrap(),
                ),
                bands: vec![
                    RasterBandDescriptor::new("band 0".to_string(), Measurement::Unitless),
                    RasterBandDescriptor::new("band 1".to_string(), Measurement::Unitless),
                ]
                .try_into()
                .unwrap(),
            },
            phantom: Default::default(),
        });

        ctx.add_multi_band_gdal_meta_data(id, name.clone(), meta);

        name
    }

    fn tile_files() -> Vec<TileFile> {
        serde_json::from_str(
            &std::fs::read_to_string(test_data!("raster/multi_tile/metadata/loading_info.json"))
                .unwrap(),
        )
        .unwrap()
    }

    fn tile_files_rev() -> Vec<TileFile> {
        serde_json::from_str(
            &std::fs::read_to_string(test_data!(
                "raster/multi_tile/metadata/loading_info_rev.json"
            ))
            .unwrap(),
        )
        .unwrap()
    }

    fn tiles_by_file_name(file_names: &[&str]) -> Vec<TileFile> {
        let tile_files = tile_files();

        file_names
            .iter()
            .map(|file_name| {
                tile_files
                    .iter()
                    .find(|tile_file| tile_file.params.file_path.ends_with(*file_name))
                    .cloned()
                    .unwrap()
            })
            .collect()
    }

    fn tiles_by_file_name_rev(file_names: &[&str]) -> Vec<TileFile> {
        let tile_files = tile_files_rev();

        file_names
            .iter()
            .map(|file_name| {
                tile_files
                    .iter()
                    .find(|tile_file| tile_file.params.file_path.ends_with(*file_name))
                    .cloned()
                    .unwrap()
            })
            .collect()
    }

    /// A provider that answers a long time range in parts of three steps, like a STAC provider
    /// that searches in chunks. It has no files and records the times of the parts that were read.
    #[derive(Debug, Clone)]
    struct ChunkedMetaData {
        result_descriptor: RasterResultDescriptor,
        asked: std::sync::Arc<std::sync::Mutex<Vec<TimeInterval>>>,
        /// Answers a query for time steps without files, with data in every second step.
        knows_availability: bool,
    }

    const STEP_MS: i64 = 10;
    const STEPS_PER_ANSWER: usize = 3;

    impl ChunkedMetaData {
        /// The parts of `time`, each of up to three steps, recording the time of each part read.
        fn parts(&self, time: TimeInterval) -> BoxStream<'static, Result<Vec<TimeInterval>>> {
            let first = time.start().inner().div_euclid(STEP_MS);
            let last = (time.end().inner() - 1).div_euclid(STEP_MS);
            let parts = (first..=last)
                .collect::<Vec<_>>()
                .chunks(STEPS_PER_ANSWER)
                .map(<[i64]>::to_vec)
                .collect::<Vec<_>>();
            let asked = self.asked.clone();
            stream::iter(parts)
                .map(move |steps| {
                    let time_steps = steps
                        .iter()
                        .map(|i| TimeInterval::new(i * STEP_MS, (i + 1) * STEP_MS))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    asked.lock().unwrap().push(TimeInterval::new(
                        time_steps[0].start(),
                        time_steps[time_steps.len() - 1].end(),
                    )?);
                    Ok(time_steps)
                })
                .boxed()
        }
    }

    #[async_trait::async_trait]
    impl MultiBandGdalMetaData for ChunkedMetaData {
        async fn result_descriptor(&self) -> Result<RasterResultDescriptor> {
            Ok(self.result_descriptor.clone())
        }

        async fn time_steps(
            &self,
            time: TimeInterval,
        ) -> Result<BoxStream<'static, Result<TimeInterval>>> {
            Ok(self
                .parts(time)
                .map_ok(|steps| stream::iter(steps).map(Ok))
                .try_flatten()
                .boxed())
        }

        async fn loading_info(
            &self,
            query: MultiBandGdalLoadingInfoQueryRectangle,
        ) -> Result<MultiBandGdalLoadingInfo> {
            Ok(self
                .parts(query.query_rectangle.time_interval())
                .map_ok(|steps| MultiBandGdalLoadingInfoPart::new(steps, Vec::new(), None))
                .boxed())
        }

        async fn footprints(
            &self,
            query: QueryRectangle<SpatialPartition2D, BandSelection>,
            detail: FootprintDetail,
        ) -> Result<MultiBandGdalFootprints> {
            let knows_availability =
                detail == FootprintDetail::TimeSteps && self.knows_availability;
            let query_area = query.spatial_bounds();
            Ok(self
                .parts(query.time_interval())
                .map_ok(move |steps| {
                    steps
                        .into_iter()
                        .map(|step| {
                            // with data in every second step; otherwise from the files, of which it has none
                            let areas = if knows_availability
                                && step.start().inner().div_euclid(STEP_MS) % 2 == 0
                            {
                                vec![query_area]
                            } else {
                                vec![]
                            };
                            StepFootprint { time: step, areas }
                        })
                        .collect()
                })
                .boxed())
        }

        fn box_clone(&self) -> Box<dyn MultiBandGdalMetaData> {
            Box::new(self.clone())
        }
    }

    /// A source on the fake provider, the context to query it with and the times of the parts that were read.
    async fn chunked_source(
        knows_availability: bool,
    ) -> Result<(
        crate::engine::BoxRasterQueryProcessor<u16>,
        crate::engine::MockQueryContext,
        std::sync::Arc<std::sync::Mutex<Vec<TimeInterval>>>,
    )> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U16,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(None),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((-180.0, 90.0).into(), 0.2, -0.2),
                GridBoundingBox2D::new([0, 0], [899, 1799]).unwrap(),
            ),
            bands: vec![RasterBandDescriptor::new(
                "band 0".to_string(),
                Measurement::Unitless,
            )]
            .try_into()
            .unwrap(),
        };
        let asked = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let id: DataId = DatasetId::new().into();
        let name = NamedData::with_system_name("chunked");
        let meta: Box<dyn MultiBandGdalMetaData> = Box::new(ChunkedMetaData {
            result_descriptor,
            asked: asked.clone(),
            knows_availability,
        });
        execution_context.add_multi_band_gdal_meta_data(id, name.clone(), meta);

        let processor = MultiBandGdalSource {
            params: GdalSourceParameters::new(name),
        }
        .typed()
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &execution_context,
        )
        .await?
        .query_processor()?
        .get_u16()
        .unwrap();

        Ok((processor, query_ctx, asked))
    }

    fn ten_steps_query() -> RasterQueryRectangle {
        RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [899, 1799]).unwrap(),
            TimeInterval::new(0, 10 * STEP_MS).unwrap(),
            BandSelection::first(),
        )
    }

    #[tokio::test]
    async fn it_asks_for_the_footprints_of_a_long_range_part_by_part() -> Result<()> {
        let (processor, query_ctx, asked) = chunked_source(true).await?;

        // ten steps, so four parts of at most three steps
        let mut stream = processor
            .footprint_query(ten_steps_query(), FootprintDetail::Areas, &query_ctx)
            .await?;

        // only one part ahead of the stream is read, however long the stream waits
        let first = stream.try_next().await?.unwrap();
        assert_eq!(first.time, TimeInterval::new(0, STEP_MS).unwrap());
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(asked.lock().unwrap().len(), 2);

        let mut times = vec![first.time];
        while let Some(footprint) = stream.try_next().await? {
            assert!(footprint.bounds.is_empty());
            times.push(footprint.time);
        }

        assert_eq!(
            times,
            (0..10)
                .map(|i| TimeInterval::new(i * STEP_MS, (i + 1) * STEP_MS).unwrap())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            *asked.lock().unwrap(),
            [(0, 30), (30, 60), (60, 90), (90, 100)]
                .map(|(start, end)| TimeInterval::new(start, end).unwrap())
        );
        Ok(())
    }

    #[tokio::test]
    async fn it_the_data_and_time_streams_read_a_long_range_part_by_part() -> Result<()> {
        let steps = (0..10)
            .map(|i| TimeInterval::new(i * STEP_MS, (i + 1) * STEP_MS).unwrap())
            .collect::<Vec<_>>();
        let parts = [(0, 30), (30, 60), (60, 90), (90, 100)]
            .map(|(start, end)| TimeInterval::new(start, end).unwrap());

        let (processor, query_ctx, asked) = chunked_source(false).await?;
        let times = processor
            .time_query(ten_steps_query().time_interval(), &query_ctx)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(times, steps);
        assert_eq!(*asked.lock().unwrap(), parts);

        // one tile per step, in time order
        let (processor, query_ctx, asked) = chunked_source(false).await?;
        let one_tile = RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, 0], [511, 511]).unwrap(),
            ten_steps_query().time_interval(),
            BandSelection::first(),
        );
        let tiles = processor
            .query(one_tile, &query_ctx)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            tiles.iter().map(|tile| tile.time).collect::<Vec<_>>(),
            steps
        );
        assert_eq!(*asked.lock().unwrap(), parts);
        Ok(())
    }

    #[tokio::test]
    async fn it_gives_the_query_bounds_to_steps_with_data_when_asked_for_time_steps() -> Result<()>
    {
        let (processor, query_ctx, _) = chunked_source(true).await?;
        let query = ten_steps_query();

        let footprints: Vec<Footprint> = processor
            .footprint_query(query.clone(), FootprintDetail::TimeSteps, &query_ctx)
            .await?
            .try_collect()
            .await?;

        // the fake provider says that every second step has data
        assert_eq!(footprints.len(), 10);
        for (i, footprint) in footprints.iter().enumerate() {
            let expected = if i % 2 == 0 {
                FootprintBounds::from_boxes(
                    [query.spatial_bounds()],
                    crate::engine::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
                )
            } else {
                FootprintBounds::empty()
            };
            assert_eq!(footprint.bounds, expected, "step {i}");
        }

        // with boxes asked for, the fake provider does not tell and has no files
        let footprints: Vec<Footprint> = processor
            .footprint_query(query, FootprintDetail::Areas, &query_ctx)
            .await?
            .try_collect()
            .await?;
        assert!(
            footprints
                .iter()
                .all(|footprint| footprint.bounds.is_empty())
        );
        Ok(())
    }

    #[tokio::test]
    async fn it_footprints_cover_the_loaded_tiles_and_tell_empty_steps_and_bands() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let january = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );
        let february = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-03-01T00:00:00Z").unwrap(),
        );

        let files = tiles_by_file_name(&["2025-01-01_tile_x0_y0_b0.tif"]);
        let partition = files[0].spatial_partition;
        let dataset_name =
            add_multi_tile_dataset(&mut execution_context, files, vec![january, february]);

        let processor = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed()
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &execution_context,
        )
        .await?
        .query_processor()?;

        let tiling_grid = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(execution_context.tiling_specification());
        let geo_transform = tiling_grid.tiling_geo_transform();
        let query_bounds = tiling_grid
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ))
            .grid_bounds();
        let query = |band: u32| {
            RasterQueryRectangle::new(
                query_bounds,
                TimeInterval::new_unchecked(january.start(), february.end()),
                BandSelection::new(vec![band]).unwrap(),
            )
        };

        let processor = processor.get_u16().unwrap();

        let footprints: Vec<Footprint> = processor
            .footprint_query(query(0), FootprintDetail::Areas, &query_ctx)
            .await?
            .try_collect()
            .await?;

        assert_eq!(
            footprints,
            [
                Footprint {
                    time: january,
                    bounds: FootprintBounds::from_boxes(
                        [geo_transform.spatial_to_grid_bounds(&partition)],
                        crate::engine::DEFAULT_FOOTPRINT_BOXES_PER_STEP_LIMIT,
                    ),
                },
                Footprint {
                    time: february,
                    bounds: FootprintBounds::empty(),
                },
            ]
        );

        let tiles: Vec<_> = processor
            .query(query(0), &query_ctx)
            .await?
            .try_collect()
            .await?;
        let valid_tiles = tiles.iter().filter(|tile| !tile.is_empty());
        assert!(valid_tiles.clone().next().is_some());
        for tile in valid_tiles {
            assert_eq!(tile.time, january);
            assert!(
                footprints[0]
                    .bounds
                    .intersects(&tile.tile_information().global_pixel_bounds())
            );
        }

        let other_band: Vec<Footprint> = processor
            .footprint_query(query(1), FootprintDetail::Areas, &query_ctx)
            .await?
            .try_collect()
            .await?;
        assert!(other_band.iter().all(|step| step.bounds.is_empty()));

        Ok(())
    }

    #[tokio::test]
    async fn it_loads_multi_band_multi_file_mosaics() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];

        let files = tiles_by_file_name(&[
            "2025-01-01_tile_x0_y0_b0.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x1_y1_b0.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            "2025-01-01_global_b0_tile_0.tif",
            "2025-01-01_global_b0_tile_1.tif",
            "2025-01-01_global_b0_tile_2.tif",
            "2025-01-01_global_b0_tile_3.tif",
            "2025-01-01_global_b0_tile_4.tif",
            "2025-01-01_global_b0_tile_5.tif",
            "2025-01-01_global_b0_tile_6.tif",
            "2025-01-01_global_b0_tile_7.tif",
        ];

        let expected_time = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|f| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    expected_time,
                    0,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[tokio::test]
    async fn it_loads_multi_band_multi_file_mosaics_2_bands() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];

        let files = tiles_by_file_name(&[
            "2025-01-01_tile_x0_y0_b0.tif",
            "2025-01-01_tile_x0_y0_b1.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x0_y1_b1.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x1_y0_b1.tif",
            "2025-01-01_tile_x1_y1_b0.tif",
            "2025-01-01_tile_x1_y1_b1.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32),
            ("2025-01-01_global_b1_tile_0.tif", 1),
            ("2025-01-01_global_b0_tile_1.tif", 0),
            ("2025-01-01_global_b1_tile_1.tif", 1),
            ("2025-01-01_global_b0_tile_2.tif", 0),
            ("2025-01-01_global_b1_tile_2.tif", 1),
            ("2025-01-01_global_b0_tile_3.tif", 0),
            ("2025-01-01_global_b1_tile_3.tif", 1),
            ("2025-01-01_global_b0_tile_4.tif", 0),
            ("2025-01-01_global_b1_tile_4.tif", 1),
            ("2025-01-01_global_b0_tile_5.tif", 0),
            ("2025-01-01_global_b1_tile_5.tif", 1),
            ("2025-01-01_global_b0_tile_6.tif", 0),
            ("2025-01-01_global_b1_tile_6.tif", 1),
            ("2025-01-01_global_b0_tile_7.tif", 0),
            ("2025-01-01_global_b1_tile_7.tif", 1),
        ];

        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    expected_time,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_multi_band_multi_file_mosaics_2_bands_2_timesteps() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-03-01T00:00:00Z").unwrap(),
            ),
        ];

        let files = tiles_by_file_name(&[
            "2025-01-01_tile_x0_y0_b0.tif",
            "2025-01-01_tile_x0_y0_b1.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x0_y1_b1.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x1_y0_b1.tif",
            "2025-01-01_tile_x1_y1_b0.tif",
            "2025-01-01_tile_x1_y1_b1.tif",
            "2025-02-01_tile_x0_y0_b0.tif",
            "2025-02-01_tile_x0_y0_b1.tif",
            "2025-02-01_tile_x0_y1_b0.tif",
            "2025-02-01_tile_x0_y1_b1.tif",
            "2025-02-01_tile_x1_y0_b0.tif",
            "2025-02-01_tile_x1_y0_b1.tif",
            "2025-02-01_tile_x1_y1_b0.tif",
            "2025-02-01_tile_x1_y1_b1.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_time1 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_time2 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32, expected_time1),
            ("2025-01-01_global_b1_tile_0.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_1.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_1.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_2.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_2.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_3.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_3.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_4.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_4.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_5.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_5.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_6.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_6.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_7.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_7.tif", 1, expected_time1),
            ("2025-02-01_global_b0_tile_0.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_0.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_1.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_1.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_2.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_2.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_3.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_3.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_4.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_4.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_5.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_5.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_6.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_6.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_7.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_7.tif", 1, expected_time2),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_multi_band_multi_file_mosaics_with_time_gaps() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![
            TimeInterval::new_unchecked(
                TimeInstance::MIN,
                TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-03-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-03-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-04-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-04-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2025-05-01T00:00:00Z").unwrap(),
            ),
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2025-05-01T00:00:00Z").unwrap(),
                TimeInstance::MAX,
            ),
        ];

        let files = tiles_by_file_name(&[
            "2025-01-01_tile_x0_y0_b0.tif",
            "2025-01-01_tile_x0_y0_b1.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x0_y1_b1.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x1_y0_b1.tif",
            "2025-01-01_tile_x1_y1_b0.tif",
            "2025-01-01_tile_x1_y1_b1.tif",
            "2025-02-01_tile_x0_y0_b0.tif",
            "2025-02-01_tile_x0_y0_b1.tif",
            "2025-02-01_tile_x0_y1_b0.tif",
            "2025-02-01_tile_x0_y1_b1.tif",
            "2025-02-01_tile_x1_y0_b0.tif",
            "2025-02-01_tile_x1_y0_b1.tif",
            "2025-02-01_tile_x1_y1_b0.tif",
            "2025-02-01_tile_x1_y1_b1.tif",
            "2025-04-01_tile_x0_y0_b0.tif",
            "2025-04-01_tile_x0_y0_b1.tif",
            "2025-04-01_tile_x0_y1_b0.tif",
            "2025-04-01_tile_x0_y1_b1.tif",
            "2025-04-01_tile_x1_y0_b0.tif",
            "2025-04-01_tile_x1_y0_b1.tif",
            "2025-04-01_tile_x1_y1_b0.tif",
            "2025-04-01_tile_x1_y1_b1.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        // query a time interval that is greater than the time interval of the tiles and covers a region with a temporal gap
        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2024-12-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-15T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let mut tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        // first 8 (spatial) x 2 (bands) tiles must be no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::MIN,
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data
        let expected_time1 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_time2 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32, expected_time1),
            ("2025-01-01_global_b1_tile_0.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_1.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_1.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_2.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_2.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_3.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_3.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_4.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_4.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_5.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_5.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_6.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_6.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_7.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_7.tif", 1, expected_time1),
            ("2025-02-01_global_b0_tile_0.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_0.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_1.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_1.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_2.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_2.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_3.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_3.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_4.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_4.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_5.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_5.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_6.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_6.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_7.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_7.tif", 1, expected_time2),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // next comes a gap of no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data again
        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-04-01_global_b0_tile_0.tif", 0u32, expected_time),
            ("2025-04-01_global_b1_tile_0.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_1.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_1.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_2.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_2.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_3.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_3.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_4.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_4.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_5.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_5.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_6.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_6.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_7.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_7.tif", 1, expected_time),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // last 8 (spatial) x 2 (bands) tiles must be no data
        for tile in &tiles[..16] {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::MAX
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        Ok(())
    }

    #[tokio::test]
    async fn it_loads_multi_band_multi_file_mosaics_reverse_z_index() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];

        let files = tiles_by_file_name_rev(&[
            "2025-01-01_tile_x1_y1_b0.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x0_y0_b0.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new(dataset_name),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            "2025-01-01_global_b0_tile_0.tif",
            "2025-01-01_global_b0_tile_1.tif",
            "2025-01-01_global_b0_tile_2.tif",
            "2025-01-01_global_b0_tile_3.tif",
            "2025-01-01_global_b0_tile_4.tif",
            "2025-01-01_global_b0_tile_5.tif",
            "2025-01-01_global_b0_tile_6.tif",
            "2025-01-01_global_b0_tile_7.tif",
        ];

        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|f| {
                raster_tile_from_file::<u16>(
                    test_data!(format!(
                        "raster/multi_tile/results/z_index_reversed/tiles/{f}"
                    )),
                    tiling_spatial_grid_definition,
                    expected_time,
                    0,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[tokio::test]
    async fn it_loads_overview_level() -> Result<()> {
        let mut execution_context = MockExecutionContext::test_default();
        let query_ctx = execution_context.mock_query_context_test_default();

        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];

        let files = tiles_by_file_name(&[
            "2025-01-01_tile_x0_y0_b0.tif",
            "2025-01-01_tile_x0_y1_b0.tif",
            "2025-01-01_tile_x1_y0_b0.tif",
            "2025-01-01_tile_x1_y1_b0.tif",
        ]);

        let dataset_name = add_multi_tile_dataset(&mut execution_context, files, time_steps);

        let operator = MultiBandGdalSource {
            params: GdalSourceParameters::new_with_overview_level(
                dataset_name,
                std::num::NonZeroU32::new(2).unwrap(),
            ),
        }
        .typed();

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = operator
            .clone()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?.get_u16().unwrap();

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .query(query_rect.clone(), &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        // // Write geotiff_bytes to disk
        // let mut geotiff_bytes = raster_stream_to_geotiff_bytes(
        //     processor,
        //     query_rect,
        //     query_ctx,
        //     GdalGeoTiffDatasetMetadata {
        //         no_data_value: Some(0.),
        //         spatial_reference: SpatialReference::epsg_4326(),
        //     },
        //     GdalGeoTiffOptions {
        //         as_cog: false,
        //         compression_num_threads: GdalCompressionNumThreads::AllCpus,
        //         force_big_tiff: false,
        //     },
        //     None,
        //     Box::pin(futures::future::pending()),
        // )
        // .await?;

        // std::fs::write("overview_level_2.tif", &geotiff_bytes[0])
        //     .expect("Failed to write GeoTIFF file");

        let expected_tiles = [
            "2025-01-01_global_b0_tile_0.tif",
            "2025-01-01_global_b0_tile_1.tif",
            "2025-01-01_global_b0_tile_2.tif",
            "2025-01-01_global_b0_tile_3.tif",
        ];

        let expected_time = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|f| {
                raster_tile_from_file::<u16>(
                    test_data!(format!(
                        "raster/multi_tile/results/overview_level_2/tiles/{f}"
                    )),
                    tiling_spatial_grid_definition,
                    expected_time,
                    0,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[tokio::test]
    async fn it_combines_partially_overlapping_tiles_with_grid_blit_valid_only() {
        let partition_a = SpatialPartition2D::new_unchecked((0.0, 4.0).into(), (3.0, 0.0).into());
        let partition_b = SpatialPartition2D::new_unchecked((1.0, 4.0).into(), (4.0, 0.0).into());
        assert_overlap_mosaic(partition_a, partition_b, "left.tif", "right.tif", None).await;
    }

    #[tokio::test]
    async fn it_fills_higher_z_no_data_for_identical_footprints_and_skips_occluded_files() {
        let partition = SpatialPartition2D::new_unchecked((0.0, 4.0).into(), (4.0, 0.0).into());
        // A nonexistent lowest-z file must be skipped after both valid masks
        // combine to cover the tile. Either complementary image alone has holes.
        assert_overlap_mosaic(partition, partition, "left.tif", "right.tif", Some((-1, 4))).await;
    }

    #[tokio::test]
    async fn it_skips_lower_z_files_when_the_higher_z_image_is_all_valid() {
        let partition = SpatialPartition2D::new_unchecked((0.0, 4.0).into(), (4.0, 0.0).into());
        assert_overlap_mosaic(partition, partition, "missing.tif", "expected.tif", None).await;
    }

    #[tokio::test]
    async fn it_skips_a_covered_read_window_while_other_pixels_still_have_no_data() {
        let partition = SpatialPartition2D::new_unchecked((0.0, 4.0).into(), (4.0, 0.0).into());
        // Highest-z left.tif covers the missing file's two columns. The output
        // still needs the right-hand pixels from the lowest-z right.tif.
        assert_overlap_mosaic(partition, partition, "right.tif", "left.tif", Some((1, 2))).await;
    }

    /// Loads a fully valid mosaic of 2x2 files whose edges are not aligned to the overview grid.
    /// Every overview pixel that lies completely inside the mosaic must be valid in the loaded tiles.
    ///
    /// Files with overviews are written with different values in the overviews and in the full resolution band.
    /// So the test also checks that GDAL reads from the overviews, which requires aligned read windows.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_unaligned_mosaic_at_overview_levels_without_gaps() {
        use futures::FutureExt;
        use gdal::raster::Buffer;
        use geoengine_datatypes::raster::GridIndexAccess;

        const FILE_SIZE: isize = 101;
        const TILE_SIZE: isize = 16;
        // the value of every overview pixel, and of every full resolution pixel of files without overviews
        const VALUE: u16 = 1;
        // the value of the full resolution pixels of files with overviews
        const FULL_RESOLUTION_VALUE: u16 = 2;

        let temp_dir = tempfile::tempdir().unwrap();

        let time_interval = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );

        let gpp = GdalProcessPool::new(
            2,
            2,
            2,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );

        let mut failures = Vec::new();

        // mosaic origins not aligned to the overview grid, with regular and flipped files, without and with overviews
        for (origin_x, origin_y, flip_y, with_overviews) in [
            (3_isize, 5_isize, false, false),
            (3, -207, false, false),
            (3, 5, false, true),
            (3, -207, false, true),
            (3, 5, true, true),
            (-301, -207, true, true),
        ] {
            let config = format!(
                "origin ({origin_x}, {origin_y}), flip {flip_y}, overviews {with_overviews}"
            );

            let mut files = Vec::new();
            for file_y in 0..2 {
                for file_x in 0..2 {
                    let file_origin_x = (origin_x + file_x * FILE_SIZE) as f64;
                    let file_top_y = (origin_y - file_y * FILE_SIZE) as f64;
                    let file_bottom_y = file_top_y - FILE_SIZE as f64;
                    // a flipped file has its origin at the bottom and a positive y pixel size
                    let (file_origin_y, y_pixel_size) = if flip_y {
                        (file_bottom_y, 1.)
                    } else {
                        (file_top_y, -1.)
                    };

                    let file_path = temp_dir.path().join(format!(
                        "mosaic_{origin_x}_{origin_y}_{flip_y}_{with_overviews}_{file_x}_{file_y}.tif"
                    ));

                    let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
                    let mut dataset = driver
                        .create_with_band_type::<u16, _>(
                            &file_path,
                            FILE_SIZE as usize,
                            FILE_SIZE as usize,
                            1,
                        )
                        .unwrap();
                    dataset
                        .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(4326).unwrap())
                        .unwrap();
                    dataset
                        .set_geo_transform(&[
                            file_origin_x,
                            1.,
                            0.,
                            file_origin_y,
                            0.,
                            y_pixel_size,
                        ])
                        .unwrap();
                    let write_band = |dataset: &gdal::Dataset, value: u16| {
                        let mut band = dataset.rasterband(1).unwrap();
                        band.set_no_data_value(Some(0.)).unwrap();
                        let mut buffer = Buffer::new(
                            (FILE_SIZE as usize, FILE_SIZE as usize),
                            vec![value; (FILE_SIZE * FILE_SIZE) as usize],
                        );
                        band.write(
                            (0, 0),
                            (FILE_SIZE as usize, FILE_SIZE as usize),
                            &mut buffer,
                        )
                        .unwrap();
                    };
                    write_band(&dataset, VALUE);
                    if with_overviews {
                        // GDAL does not update the overviews when the full resolution band changes afterwards
                        dataset.build_overviews("NEAREST", &[2, 4, 8], &[]).unwrap();
                        write_band(&dataset, FULL_RESOLUTION_VALUE);
                    }
                    dataset.close().unwrap();

                    files.push(TileFile {
                        time: time_interval,
                        spatial_partition: SpatialPartition2D::new_unchecked(
                            (file_origin_x, file_top_y).into(),
                            (file_origin_x + FILE_SIZE as f64, file_bottom_y).into(),
                        ),
                        band: 0,
                        z_index: 0,
                        params: GdalDatasetParameters {
                            file_path,
                            rasterband_channel: 1,
                            geo_transform: GdalDatasetGeoTransform {
                                origin_coordinate: (file_origin_x, file_origin_y).into(),
                                x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
                                y_pixel_size: NonZeroFiniteF64::new_unchecked(y_pixel_size),
                            },
                            width: FILE_SIZE as usize,
                            height: FILE_SIZE as usize,
                            file_not_found_handling: FileNotFoundHandling::Error,
                            no_data_value: Some(0.0),
                            properties_mapping: None,
                            gdal_open_options: None,
                            gdal_config_options: None,
                            allow_alphaband_as_mask: true,
                            retry: None,
                        },
                    });
                }
            }

            let mosaic_grid = SpatialGridDefinition::new(
                GeoTransform::new_unchecked((origin_x as f64, origin_y as f64).into(), 1.0, -1.0),
                GridBoundingBox2D::new([0, 0], [2 * FILE_SIZE - 1, 2 * FILE_SIZE - 1]).unwrap(),
            );

            for overview_level in [2_isize, 4, 8] {
                let reader_mode = GdalReaderMode::OverviewLevel(OverviewReaderState {
                    original_dataset_grid: mosaic_grid,
                    overview_level: std::num::NonZeroUsize::new(overview_level as usize).unwrap(),
                });

                // overview pixels that lie completely inside the mosaic, the tiling origin is at (0, 0)
                let x_min = -(-origin_x).div_euclid(overview_level);
                let x_max = (origin_x + 2 * FILE_SIZE).div_euclid(overview_level) - 1;
                let y_min = -origin_y.div_euclid(overview_level);
                let y_max = (2 * FILE_SIZE - origin_y).div_euclid(overview_level) - 1;

                let mut missing = Vec::new();
                let mut full_resolution = Vec::new();

                for tile_y in y_min.div_euclid(TILE_SIZE)..=y_max.div_euclid(TILE_SIZE) {
                    for tile_x in x_min.div_euclid(TILE_SIZE)..=x_max.div_euclid(TILE_SIZE) {
                        let tile_info = TileInformation::new(
                            TileIdx::new_y_x(tile_y, tile_x),
                            TileSize::new_unchecked(TILE_SIZE as usize, TILE_SIZE as usize),
                            GeoTransform::new_unchecked(
                                (0.0, 0.0).into(),
                                overview_level as f64,
                                -overview_level as f64,
                            ),
                        );

                        let tile = std::panic::AssertUnwindSafe(assemble_tile::<u16>(
                            MultiBandGdalLoadingInfoPart::new(
                                vec![time_interval],
                                files.clone(),
                                None,
                            )
                            .tile_plan(
                                time_interval,
                                tile_info,
                                0,
                                CacheTtlSeconds::new(0),
                            ),
                            reader_mode,
                            &gpp.get_gdal_worker(),
                            None,
                        ))
                        .catch_unwind()
                        .await;

                        let tile = match tile {
                            Ok(Ok(tile)) => tile,
                            Ok(Err(error)) => {
                                failures.push(format!(
                                    "level {overview_level}, {config}: error for tile [{tile_y}, {tile_x}]: {error}"
                                ));
                                continue;
                            }
                            Err(_) => {
                                failures.push(format!(
                                    "level {overview_level}, {config}: panic for tile [{tile_y}, {tile_x}]"
                                ));
                                continue;
                            }
                        };

                        for y in 0..TILE_SIZE {
                            for x in 0..TILE_SIZE {
                                let global_y = tile_y * TILE_SIZE + y;
                                let global_x = tile_x * TILE_SIZE + x;
                                if global_y < y_min
                                    || global_y > y_max
                                    || global_x < x_min
                                    || global_x > x_max
                                {
                                    continue;
                                }

                                let value = tile
                                    .grid_array
                                    .get_at_grid_index_unchecked(GridIdx2D::new_y_x(y, x));
                                match value {
                                    Some(VALUE) => {}
                                    Some(FULL_RESOLUTION_VALUE) => {
                                        full_resolution.push((global_y, global_x));
                                    }
                                    _ => missing.push((global_y, global_x)),
                                }
                            }
                        }
                    }
                }

                let pixel_count = (y_max - y_min + 1) * (x_max - x_min + 1);
                if !missing.is_empty() {
                    failures.push(format!(
                        "level {overview_level}, {config}: {} of {pixel_count} overview pixels not valid, e.g. (y, x) {:?}",
                        missing.len(),
                        &missing[..missing.len().min(5)]
                    ));
                }
                if !full_resolution.is_empty() {
                    failures.push(format!(
                        "level {overview_level}, {config}: {} of {pixel_count} overview pixels not read from the overviews, e.g. (y, x) {:?}",
                        full_resolution.len(),
                        &full_resolution[..full_resolution.len().min(5)]
                    ));
                }
            }
        }

        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_places_a_coarser_file_at_an_overview_level() {
        use gdal::raster::Buffer;
        use geoengine_datatypes::raster::GridIndexAccess;

        // the dataset has pixels of 1 unit, the file of 6 units, the tiles of 8 units
        const DATASET_SIZE: isize = 120;
        const FACTOR: isize = 6;
        const FILE_SIZE: isize = DATASET_SIZE / FACTOR;
        const LEVEL: isize = 8;
        const TILE_SIZE: isize = 16;

        let temp_dir = tempfile::tempdir().unwrap();
        let time_interval = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );
        let gpp = GdalProcessPool::new(
            2,
            2,
            2,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );

        let mut failures = Vec::new();
        // an origin aligned to the tiles, and one that is not
        for (origin_x, origin_y) in [(0_isize, 0_isize), (3, -9)] {
            let file_path = temp_dir
                .path()
                .join(format!("coarser_{origin_x}_{origin_y}.tif"));
            let driver = gdal::DriverManager::get_driver_by_name("GTiff").unwrap();
            let mut dataset = driver
                .create_with_band_type::<u16, _>(
                    &file_path,
                    FILE_SIZE as usize,
                    FILE_SIZE as usize,
                    1,
                )
                .unwrap();
            dataset
                .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(4326).unwrap())
                .unwrap();
            dataset
                .set_geo_transform(&[
                    origin_x as f64,
                    FACTOR as f64,
                    0.,
                    origin_y as f64,
                    0.,
                    -FACTOR as f64,
                ])
                .unwrap();
            // every file pixel encodes its row and column
            let values = (0..FILE_SIZE)
                .flat_map(|row| (0..FILE_SIZE).map(move |col| (row * FILE_SIZE + col + 1) as u16))
                .collect();
            {
                let mut band = dataset.rasterband(1).unwrap();
                band.set_no_data_value(Some(0.)).unwrap();
                band.write(
                    (0, 0),
                    (FILE_SIZE as usize, FILE_SIZE as usize),
                    &mut Buffer::new((FILE_SIZE as usize, FILE_SIZE as usize), values),
                )
                .unwrap();
            }
            dataset.close().unwrap();

            let file = TileFile {
                time: time_interval,
                spatial_partition: SpatialPartition2D::new_unchecked(
                    (origin_x as f64, origin_y as f64).into(),
                    (
                        (origin_x + DATASET_SIZE) as f64,
                        (origin_y - DATASET_SIZE) as f64,
                    )
                        .into(),
                ),
                band: 0,
                z_index: 0,
                params: GdalDatasetParameters {
                    file_path,
                    rasterband_channel: 1,
                    geo_transform: GdalDatasetGeoTransform {
                        origin_coordinate: (origin_x as f64, origin_y as f64).into(),
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(FACTOR as f64),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-FACTOR as f64),
                    },
                    width: FILE_SIZE as usize,
                    height: FILE_SIZE as usize,
                    file_not_found_handling: FileNotFoundHandling::Error,
                    no_data_value: Some(0.0),
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: None,
                    allow_alphaband_as_mask: true,
                    retry: None,
                },
            };

            let reader_mode = GdalReaderMode::OverviewLevel(OverviewReaderState {
                original_dataset_grid: SpatialGridDefinition::new(
                    GeoTransform::new_unchecked(
                        (origin_x as f64, origin_y as f64).into(),
                        1.0,
                        -1.0,
                    ),
                    GridBoundingBox2D::new([0, 0], [DATASET_SIZE - 1, DATASET_SIZE - 1]).unwrap(),
                ),
                overview_level: std::num::NonZeroUsize::new(LEVEL as usize).unwrap(),
            });
            let tile_info = TileInformation::new(
                TileIdx::new_y_x(0, 0),
                TileSize::new_unchecked(TILE_SIZE as usize, TILE_SIZE as usize),
                GeoTransform::new_unchecked((0.0, 0.0).into(), LEVEL as f64, -LEVEL as f64),
            );
            let tile =
                assemble_tile::<u16>(
                    MultiBandGdalLoadingInfoPart::new(vec![time_interval], vec![file], None)
                        .tile_plan(time_interval, tile_info, 0, CacheTtlSeconds::new(0)),
                    reader_mode,
                    &gpp.get_gdal_worker(),
                    None,
                )
                .await
                .unwrap();

            // tile pixels that lie completely inside the file
            let x_min = -(-origin_x).div_euclid(LEVEL);
            let x_max = (origin_x + DATASET_SIZE).div_euclid(LEVEL) - 1;
            let y_min = -origin_y.div_euclid(LEVEL);
            let y_max = (DATASET_SIZE - origin_y).div_euclid(LEVEL) - 1;
            for y in y_min..=y_max {
                for x in x_min..=x_max {
                    // the file pixel under the tile pixel's center
                    let expected_col = (x * LEVEL + LEVEL / 2 - origin_x).div_euclid(FACTOR);
                    let expected_row = (origin_y + y * LEVEL + LEVEL / 2).div_euclid(FACTOR);
                    let Some(value) = tile
                        .grid_array
                        .get_at_grid_index_unchecked(GridIdx2D::new_y_x(y, x))
                    else {
                        failures.push(format!(
                            "origin ({origin_x}, {origin_y}): no data at ({y}, {x})"
                        ));
                        continue;
                    };
                    let row = ((value as isize) - 1).div_euclid(FILE_SIZE);
                    let col = ((value as isize) - 1).rem_euclid(FILE_SIZE);
                    // rounding the read window to file pixels moves it by less than one file pixel
                    if (row - expected_row).abs() > 1 || (col - expected_col).abs() > 1 {
                        failures.push(format!(
                            "origin ({origin_x}, {origin_y}): file pixel ({row}, {col}) at ({y}, {x}), expected ({expected_row}, {expected_col})"
                        ));
                    }
                }
            }
        }

        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[allow(clippy::too_many_lines)]
    async fn assert_overlap_mosaic(
        partition_a: SpatialPartition2D,
        partition_b: SpatialPartition2D,
        lower_file: &str,
        higher_file: &str,
        occluded_file: Option<(i64, usize)>,
    ) {
        // Uses persisted test data from test_data/raster/grid_blit_valid_only/
        // File A (left.tif):  valid data (100) in cols 0,1, no-data (0) in cols 2,3
        // File B (right.tif): no-data (0) in cols 0,1, valid data (200) in cols 2,3
        // Expected (expected.tif): all valid, cols 0,1=100, cols 2,3=200
        // See test_data/raster/grid_blit_valid_only/generate_test_data.py

        let width = 4usize;
        let height = 4usize;

        let geo_transform = GdalDatasetGeoTransform {
            origin_coordinate: (0.0, 4.0).into(),
            x_pixel_size: NonZeroFiniteF64::new_unchecked(1.0),
            y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.0),
        };

        let dataset_params = GdalDatasetParameters {
            file_path: test_data!(format!("raster/grid_blit_valid_only/{lower_file}"))
                .to_path_buf(),
            rasterband_channel: 1,
            geo_transform,
            width,
            height,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: Some(0.0),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let mut params_b = dataset_params.clone();
        params_b.file_path =
            test_data!(format!("raster/grid_blit_valid_only/{higher_file}")).to_path_buf();

        let time_interval = TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        );

        let tile_a = TileFile {
            time: time_interval,
            spatial_partition: partition_a,
            band: 0,
            z_index: 0,
            params: dataset_params,
        };

        let tile_b = TileFile {
            time: time_interval,
            spatial_partition: partition_b,
            band: 0,
            z_index: 2,
            params: params_b,
        };

        let mut files = vec![];
        if let Some((z_index, width)) = occluded_file {
            let mut occluded = tile_a.clone();
            occluded.z_index = z_index;
            occluded.params.width = width;
            occluded.params.file_path =
                test_data!("raster/grid_blit_valid_only/missing.tif").to_path_buf();
            files.push(occluded);
        }
        files.extend([tile_a, tile_b]);
        files.sort_by_key(|file| file.z_index);
        let loading_info = MultiBandGdalLoadingInfoPart::new(vec![time_interval], files, None);

        // Both files and tile share the same spatial grid
        let data_grid = SpatialGridDefinition::new(
            GeoTransform::new_unchecked((0.0, 4.0).into(), 1.0, -1.0),
            GridBoundingBox2D::new([0, 0], [height as isize - 1, width as isize - 1]).unwrap(),
        );

        let reader_mode = GdalReaderMode::OriginalResolution(ReaderState {
            dataset_spatial_grid: data_grid,
        });

        let tile_info = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(height, width),
            GeoTransform::new_unchecked((0.0, 4.0).into(), 1.0, -1.0),
        );

        let gpp = GdalProcessPool::new(
            2,
            2,
            2,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        let gw = gpp.get_gdal_worker();

        let tile = assemble_tile::<u16>(
            loading_info.tile_plan(time_interval, tile_info, 0, CacheTtlSeconds::new(0)),
            reader_mode,
            &gw,
            None,
        )
        .await
        .unwrap();

        let grid = tile.grid_array.as_masked_grid().expect("should be a grid");

        let tiling_spec = TilingSpecification::new(TileSize::new_unchecked(height, width));
        let tiling_grid = TilingSpatialGridDefinition::new(data_grid, tiling_spec);

        let expected_tile = raster_tile_from_file::<u16>(
            test_data!("raster/grid_blit_valid_only/expected.tif"),
            tiling_grid,
            time_interval,
            0,
        )
        .unwrap();

        let expected_grid = expected_tile
            .grid_array
            .as_masked_grid()
            .expect("should be a grid");

        assert_eq!(
            grid.inner_grid.data, expected_grid.inner_grid.data,
            "pixel data mismatch"
        );
        assert_eq!(
            grid.validity_mask.data, expected_grid.validity_mask.data,
            "validity mask mismatch"
        );
    }

    #[tokio::test]
    async fn it_optimizes_from_an_overview_level() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];
        let files = tiles_by_file_name(&["2025-01-01_tile_x0_y0_b0.tif"]);
        let data = add_multi_tile_dataset(&mut exe_ctx, files, time_steps);

        let initialized = MultiBandGdalSource {
            params: GdalSourceParameters::new_with_overview_level(
                data,
                NonZeroU32::new(2).unwrap(),
            ),
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        // the full resolution is 0.2, so 0.8 is level 4
        let optimized = initialized
            .optimize(SpatialResolution::new_unchecked(0.8, 0.8))
            .unwrap();

        let TypedRasterOperator::MultiBandGdalSource(optimized) = optimized else {
            panic!("the optimized operator should be a multi-band GDAL source, was {optimized:?}");
        };
        assert_eq!(optimized.params.overview_level, NonZeroU32::new(4));
    }

    #[tokio::test]
    async fn it_rejects_an_item_filter_for_meta_data_without_items() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];
        let files = tiles_by_file_name(&["2025-01-01_tile_x0_y0_b0.tif"]);
        let data = add_multi_tile_dataset(&mut exe_ctx, files, time_steps);

        let source = |max_cloud_cover| MultiBandGdalSource {
            params: GdalSourceParameters::new(data.clone()).with_item_filter(Some(ItemFilter {
                max_cloud_cover: Some(Percent::new(max_cloud_cover).unwrap()),
            })),
        };

        let result = source(20.)
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await;
        assert!(
            matches!(
                result,
                Err(crate::error::Error::ItemFilterNotSupported { .. })
            ),
            "the mock meta data cannot filter items"
        );

        // 100 % filters nothing
        source(100.)
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn it_keeps_the_item_filter_when_optimizing() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let time_steps = vec![TimeInterval::new_unchecked(
            TimeInstance::from_str("2025-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2025-02-01T00:00:00Z").unwrap(),
        )];
        let files = tiles_by_file_name(&["2025-01-01_tile_x0_y0_b0.tif"]);
        let data = add_multi_tile_dataset(&mut exe_ctx, files, time_steps);

        let optimize = |initialized: Box<dyn InitializedRasterOperator>| {
            let optimized = initialized
                .optimize(SpatialResolution::new_unchecked(0.8, 0.8))
                .unwrap();
            let TypedRasterOperator::MultiBandGdalSource(optimized) = optimized else {
                panic!(
                    "the optimized operator should be a multi-band GDAL source, was {optimized:?}"
                );
            };
            assert_eq!(optimized.params.overview_level, NonZeroU32::new(4));
            optimized.params.item_filter
        };

        // 100 % filters nothing, so the optimized graph has no filter, like one without it
        let initialized = MultiBandGdalSource {
            params: GdalSourceParameters {
                item_filter: Some(ItemFilter {
                    max_cloud_cover: Some(Percent::MAX),
                }),
                ..GdalSourceParameters::new(data.clone())
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();
        assert_eq!(optimize(initialized), None);

        // a filter that drops items stays; the mock meta data cannot filter, so the operator is
        // built directly with its meta data
        let item_filter = Some(ItemFilter {
            max_cloud_cover: Some(Percent::new(20.).unwrap()),
        });
        let data_id = exe_ctx.resolve_named_data(&data).await.unwrap();
        let meta_data = exe_ctx
            .multi_band_gdal_meta_data(&data_id, ItemFilter::default())
            .await
            .unwrap();
        let result_descriptor = meta_data.result_descriptor().await.unwrap();
        let initialized = InitializedGdalSourceOperator::initialize_original_resolution(
            CanonicOperatorName::new_unchecked(&"test"),
            ProcessingGraphOperatorPath::initialize_root(),
            data,
            meta_data,
            result_descriptor,
            exe_ctx.tiling_specification(),
            exe_ctx.default_cache_ttl(),
        )
        .with_item_filter(item_filter)
        .boxed();
        assert_eq!(optimize(initialized), item_filter);
    }

    #[test]
    fn it_gives_a_filter_that_filters_nothing_the_json_of_no_filter() {
        let json_of = |params: serde_json::Value| {
            let operator: MultiBandGdalSource = serde_json::from_value(params).unwrap();
            (
                serde_json::to_value(&operator).unwrap(),
                CanonicOperatorName::from(&operator),
            )
        };

        let without = json_of(serde_json::json!({"params": {"data": "ns:dataset"}}));
        for item_filter in [
            serde_json::json!({}),
            serde_json::json!({"maxCloudCover": 100}),
            serde_json::json!(null),
        ] {
            assert_eq!(
                json_of(serde_json::json!({
                    "params": {"data": "ns:dataset", "itemFilter": item_filter}
                })),
                without,
                "{item_filter}"
            );
        }

        // also when the parameters are built in code
        let operator = MultiBandGdalSource {
            params: GdalSourceParameters {
                item_filter: Some(ItemFilter {
                    max_cloud_cover: Some(Percent::MAX),
                }),
                ..GdalSourceParameters::new(NamedData::with_namespaced_name("ns", "dataset"))
            },
        };
        assert_eq!(
            (
                serde_json::to_value(&operator).unwrap(),
                CanonicOperatorName::from(&operator)
            ),
            without
        );
    }
}
