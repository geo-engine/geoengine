use crate::cache::new_raster_cache::SupportedRasterDataType;
use crate::optimization::{
    OptimizableOperator, OptimizationError, SourceOverviewLevelMustBePowerOfTwo,
};
use crate::source::gdal_read::{
    BlockIo, TilePlan, ensure_overview_level_exists, overview_source, tile_stream,
};
use crate::source::gdal_worker_process::{GdalReaderMode, OverviewReaderState, ReaderState};
use crate::{
    engine::{
        CanonicOperatorName, InitializedRasterOperator, MetaData, OperatorData, OperatorName,
        ProcessingGraphOperatorPath, QueryProcessor, RasterOperator, RasterQueryProcessor,
        RasterResultDescriptor, SourceOperator, SpatialGridDescriptor, TypedRasterOperator,
        TypedRasterQueryProcessor,
    },
    util::Result,
};
use async_trait::async_trait;
pub use error::GdalSourceError;
use futures::TryStreamExt;
use futures::{
    Stream,
    stream::{self, BoxStream, StreamExt},
};
use gdal::raster::GdalType;
use geoengine_datatypes::{
    dataset::NamedData,
    primitives::{
        BandSelection, CacheHint, CacheTtlSeconds, RasterQueryRectangle, SpatialResolution,
        TimeInterval, TryIrregularTimeFillIterExt, TryRegularTimeFillIterExt,
    },
    raster::{
        GridBoundingBox2D, Pixel, RasterDataType, RasterTile2D, SpatialGridDefinition,
        TilingSpecification, TilingStrategy,
    },
};
use itertools::Itertools;
pub use loading_info::{
    GdalLoadingInfo, GdalLoadingInfoTemporalSlice, GdalLoadingInfoTemporalSliceIterator,
    GdalMetaDataList, GdalMetaDataRegular, GdalMetaDataStatic, GdalMetadataNetCdfCf,
};
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use tracing::warn;

mod db_types;
pub mod error;
pub mod loading_info;

/// Parameters for the GDAL Source Operator
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GdalSourceParameters {
    pub data: NamedData,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overview_level: Option<NonZeroU32>, // TODO: should also allow a resolution? Add resample method?
}

impl GdalSourceParameters {
    #[must_use]
    pub fn new(data: NamedData) -> Self {
        Self {
            data,
            overview_level: None,
        }
    }

    #[must_use]
    pub fn new_with_overview_level(data: NamedData, overview_level: NonZeroU32) -> Self {
        Self {
            data,
            overview_level: Some(overview_level),
        }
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

type GdalMetaData =
    Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>;

fn resolve_cache_ttl(
    cache_ttl: Option<CacheTtlSeconds>,
    default_cache_ttl: CacheTtlSeconds,
) -> CacheTtlSeconds {
    cache_ttl.unwrap_or(default_cache_ttl)
}

pub struct GdalSourceProcessor<T>
where
    T: Pixel,
{
    pub produced_result_descriptor: RasterResultDescriptor,
    pub meta_data: GdalMetaData,
    pub overview_level: NonZeroU32,
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    pub default_cache_ttl: CacheTtlSeconds,
    pub _phantom_data: PhantomData<T>,
}

impl<T> GdalSourceProcessor<T>
where
    T: gdal::raster::GdalType + Pixel,
{
    pub fn new(
        produced_result_descriptor: RasterResultDescriptor,
        meta_data: GdalMetaData,
        overview_level: NonZeroU32,
        original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    ) -> Self {
        Self {
            produced_result_descriptor,
            meta_data,
            overview_level,
            original_resolution_spatial_grid,
            default_cache_ttl: CacheTtlSeconds::new(0),
            _phantom_data: PhantomData,
        }
    }

    /// A processor for the full resolution of `meta_data`, with the tile size of `tiling_specification`.
    pub fn new_no_overview(
        produced_result_descriptor: RasterResultDescriptor,
        tiling_specification: TilingSpecification,
        meta_data: GdalMetaData,
    ) -> Self {
        let produced_result_descriptor = RasterResultDescriptor {
            spatial_grid: produced_result_descriptor
                .spatial_grid
                .with_tile_size(tiling_specification.tile_size),
            ..produced_result_descriptor
        };
        Self::new(produced_result_descriptor, meta_data, NonZeroU32::MIN, None)
    }
}

impl<T: Pixel> GdalSourceProcessor<T> {
    /// `query` in the pixels of the meta data's own grid (its native origin, full resolution), for
    /// `loading_info`: `query` is in the pixels of the tiling grid, which start near (0, 0) unless a
    /// tile origin is set and, at an overview level, have another size.
    fn meta_data_query(&self, query: &RasterQueryRectangle) -> RasterQueryRectangle {
        let produced = self
            .produced_result_descriptor
            .tiling_grid_definition()
            .tiling_geo_transform();
        let own = self.original_resolution_spatial_grid.map_or_else(
            || self.produced_result_descriptor.spatial_grid.geo_transform(),
            |grid| grid.geo_transform(),
        );
        RasterQueryRectangle::new(
            own.spatial_to_grid_bounds(&produced.grid_to_spatial_bounds(&query.spatial_bounds())),
            query.time_interval(),
            query.attributes().clone(),
        )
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
        ensure!(
            query.attributes().as_slice() == [0],
            crate::error::GdalSourceDoesNotSupportQueryingOtherBandsThanTheFirstOneYet
        );
        tracing::trace!(
            "Querying GdalSourceProcessor<{:?}> with: {:?}.",
            P::TYPE,
            &query
        );
        // this is the result descriptor of the operator. It already incorporates the overview level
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
        let produced_tiling_grid = grid_produced_by_source_desc.tiling_grid_definition();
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

        let loading_info = self
            .meta_data
            .loading_info(self.meta_data_query(&query))
            .await?;

        tracing::trace!(
            "Reader mode: {:?}. Original grid: {:?} and target grid: {:?}. Loadinginfo  start_time_of_output_stream: {:?}, end_time_of_output_stream: {:?}",
            reader_mode,
            self.original_resolution_spatial_grid,
            produced_tiling_grid,
            loading_info.start_time_of_output_stream,
            loading_info.end_time_of_output_stream
        );

        debug_assert!(
            loading_info.start_time_of_output_stream < loading_info.end_time_of_output_stream,
            "Data time validity must not be a TimeInstance. Is ({:?}, {:?}]",
            loading_info.start_time_of_output_stream,
            loading_info.end_time_of_output_stream
        );

        let query_time = query.time_interval();
        let skipping_loading_info = loading_info
            .info
            .filter_ok(move |s: &GdalLoadingInfoTemporalSlice| s.time.intersects(&query_time)); // Check that the time slice intersects the query time

        let filled_loading_info_stream = match self.result_descriptor().time.dimension {
            geoengine_datatypes::primitives::TimeDimension::Regular(regular_time_dimension) => {
                let times_fill_iter = skipping_loading_info
                    .try_time_regular_range_fill(regular_time_dimension, query_time);

                stream::iter(times_fill_iter).boxed()
            }
            geoengine_datatypes::primitives::TimeDimension::Irregular => {
                let time_bounds = TimeInterval::new_unchecked(
                    loading_info
                        .start_time_of_output_stream
                        .expect("must exist"),
                    loading_info.end_time_of_output_stream.expect("must exist"),
                );
                let times_fill_iter =
                    skipping_loading_info.try_time_irregular_range_fill(time_bounds);

                stream::iter(times_fill_iter).boxed()
            }
        };

        let stream = filled_loading_info_stream
                        .inspect_ok(move |r| {
                            tracing::trace!("GdalSource _query now producing time slice: {:?}", r.time);
                            if !r.time.intersects(&query_time) {
                                warn!(
                                    "GdalSource _query producing time slice that does not intersect query time: {:?} vs {:?}",
                                    r.time, query_time
                                );
                            }
                        });

        Ok(load_source_stream::<P, _>(
            stream,
            query.spatial_bounds(),
            tiling_strategy,
            reader_mode,
            self.default_cache_ttl,
            ctx,
        ))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.produced_result_descriptor
    }
}

#[async_trait]
impl<T> RasterQueryProcessor for GdalSourceProcessor<T>
where
    T: Pixel + gdal::raster::GdalType + FromPrimitive + SupportedRasterDataType,
{
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        _ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        let rdt = self.raster_result_descriptor().time;

        let q_bounds = self
            .raster_result_descriptor()
            .tiling_grid_definition()
            .tiling_grid_bounds();
        let q_rect = RasterQueryRectangle::new(q_bounds, query, BandSelection::first());
        let ldif = self
            .meta_data
            .loading_info(self.meta_data_query(&q_rect))
            .await?;
        let unique_times = ldif.info.map(|s| s.map(|s| s.time));

        let res_stream = match rdt.dimension {
            geoengine_datatypes::primitives::TimeDimension::Regular(regular_time_dimension) => {
                let times_fill_iter = unique_times.try_time_regular_range_fill(
                    regular_time_dimension,
                    TimeInterval::new_unchecked(
                        ldif.start_time_of_output_stream
                            .expect("start time must be set for irregular time dimension"), // TODO: make this a requirement of the meta data trait
                        ldif.end_time_of_output_stream
                            .expect("end time must be set for irregular time dimension"),
                    ),
                );
                stream::iter(times_fill_iter).boxed()
            }
            geoengine_datatypes::primitives::TimeDimension::Irregular => {
                let times_fill_iter =
                    unique_times.try_time_irregular_range_fill(TimeInterval::new_unchecked(
                        ldif.start_time_of_output_stream
                            .expect("start time must be set for regular time dimension"), // TODO: make this a requirement of the meta data trait
                        ldif.end_time_of_output_stream
                            .expect("end time must be set for regular time dimension"),
                    ));
                stream::iter(times_fill_iter).boxed()
            }
        };

        Ok(res_stream
            .inspect_ok(|ti| {
                tracing::trace!("GdalSource time_query producing time interval: {:?}", ti);
            })
            .boxed())
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        _detail: crate::engine::FootprintDetail,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<'a, Result<crate::engine::Footprint>>> {
        // shortcut: data anywhere, it could tell the bounds of the files of each step, as the multi
        // band GDAL source does
        Ok(crate::engine::unknown_footprints(
            self.time_query(query.time_interval(), ctx).await?,
        ))
    }
}

pub type GdalSource = SourceOperator<GdalSourceParameters>;

impl OperatorName for GdalSource {
    const TYPE_NAME: &'static str = "GdalSource";
}

/// Plans one tile per spatial tile of each time slice and assembles them.
fn load_source_stream<'a, P, S>(
    source_stream: S,
    spatial_query: GridBoundingBox2D,
    tiling_strategy: TilingStrategy,
    reader_mode: GdalReaderMode,
    default_cache_ttl: CacheTtlSeconds,
    ctx: &dyn crate::engine::QueryContext,
) -> BoxStream<'a, Result<RasterTile2D<P>>>
where
    P: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    S: Stream<Item = Result<GdalLoadingInfoTemporalSlice>> + Send + 'a,
{
    let plans = source_stream
        .map_ok(move |info| {
            let cache_hint: CacheHint = resolve_cache_ttl(info.cache_ttl, default_cache_ttl).into();
            stream::iter(tiling_strategy.tile_information_iterator_from_pixel_bounds(spatial_query))
                .map(move |tile| {
                    Ok(TilePlan {
                        tile,
                        time: info.time,
                        band: 0,
                        // a time slice without a file yields empty tiles
                        files: info.params.clone().into_iter().collect(),
                        cache_hint,
                    })
                })
        })
        .try_flatten();

    tile_stream(
        plans,
        reader_mode,
        ctx.get_gdal_worker(),
        BlockIo::from_query_context(ctx),
        ctx.gdal_read_ahead().gdal_source,
        |source| GdalSourceError::from(source).into(),
    )
}

#[async_trait]
impl RasterOperator for GdalSource {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn crate::engine::ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let data_id = context.resolve_named_data(&self.params.data).await?;
        let meta_data: GdalMetaData = context.meta_data(&data_id).await?;

        tracing::trace!(
            "Initializing GdalSource for {:?}. GdalSource path: {:?}",
            &self.params.data,
            path
        );

        let mut meta_data_result_descriptor = meta_data.result_descriptor().await?;

        if let Some(overview_level) = self.params.overview_level {
            ensure_overview_level_exists(
                &self.params.data,
                overview_level,
                meta_data_result_descriptor
                    .spatial_grid
                    .max_overview_level(),
            )?;
        }

        meta_data_result_descriptor.spatial_grid = meta_data_result_descriptor
            .spatial_grid
            .with_tile_size(
                meta_data
                    .tile_size()
                    .unwrap_or_else(|| context.tiling_specification().tile_size),
            )
            .with_tile_origin(meta_data.tile_origin());
        let op_name = CanonicOperatorName::from(&self);
        let op = if self.params.overview_level.is_none() {
            InitializedGdalSourceOperator::initialize_original_resolution(
                op_name,
                path,
                self.params.data,
                meta_data,
                meta_data_result_descriptor,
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
                self.params.overview_level.unwrap_or(NonZeroU32::MIN),
                context.default_cache_ttl(),
            )
        };

        Ok(op.boxed())
    }

    span_fn!(GdalSource);
}

#[derive(Clone)]
pub struct InitializedGdalSourceOperator {
    pub name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    pub meta_data: GdalMetaData,
    pub produced_result_descriptor: RasterResultDescriptor,
    pub data_name: NamedData,
    // the overview level to use. 0/1 means the highest resolution
    pub overview_level: NonZeroU32,
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    /// the overview levels the dataset declares, see [`SpatialGridDescriptor::max_overview_level`]
    pub max_overview_level: Option<NonZeroU32>,
    pub default_cache_ttl: CacheTtlSeconds,
}

impl InitializedGdalSourceOperator {
    pub fn initialize_original_resolution(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        data_name: NamedData,
        meta_data: GdalMetaData,
        result_descriptor: RasterResultDescriptor,
        default_cache_ttl: CacheTtlSeconds,
    ) -> Self {
        InitializedGdalSourceOperator {
            name,
            path,
            data_name,
            max_overview_level: result_descriptor.spatial_grid.max_overview_level(),
            produced_result_descriptor: result_descriptor,
            meta_data,
            overview_level: NonZeroU32::MIN,
            original_resolution_spatial_grid: None,
            default_cache_ttl,
        }
    }

    /// Initializes the operator with a result descriptor that incorporates the overview level. The original resolution spatial grid is stored in the operator for later use in the query processor when reading the data.
    /// If the overview level is 0 or 1, this method behaves the same as `initialize_original_resolution`.
    ///
    /// # Panics
    /// Panics if the result descriptor does not contain a source spatial grid definition or if the overview level is greater than 1 but the overview level spatial grid could not be created.
    /// The latter can only happen if the overview level is greater than 1 but the source spatial grid is smaller than the overview level, which should not happen in practice.
    #[allow(clippy::too_many_arguments)]
    pub fn initialize_with_overview_level(
        name: CanonicOperatorName,
        path: ProcessingGraphOperatorPath,
        data_name: NamedData,
        meta_data: GdalMetaData,
        result_descriptor: RasterResultDescriptor,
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
            // the tile origin is snapped on the overview level's grid, never moved
            let ovr_res = RasterResultDescriptor {
                spatial_grid: SpatialGridDescriptor::new_source(ovr_spatial_grid)
                    .with_tile_size(result_descriptor.spatial_grid.tile_size())
                    .with_tile_origin(result_descriptor.spatial_grid.tile_origin()),
                ..result_descriptor
            };
            (ovr_res, Some(source_resolution_spatial_grid))
        } else {
            (result_descriptor, None)
        };

        InitializedGdalSourceOperator {
            name,
            path,
            produced_result_descriptor: result_descriptor,
            meta_data,
            data_name,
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
        GdalSource::TYPE_NAME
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
                GdalSource {
                    params: GdalSourceParameters {
                        data: self.data_name.clone(),
                        overview_level: Some(overview_level),
                    },
                }
                .typed()
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{MockExecutionContext, MockQueryContext};
    use crate::source::gdal_read::assemble_tile;
    use crate::source::gdal_worker_process::GdalDatasetParameters;
    use crate::source::gdal_worker_process::GdalPoolDispatcher;
    use crate::source::gdal_worker_process::{
        DEFAULT_HEADER_CACHE_ENTRIES, FileNotFoundHandling, GdalDatasetGeoTransform,
        GdalMetadataMapping, GdalProcessPool, GdalProcessPoolAccess, GdalSourceTimePlaceholder,
        TimeReference, WorkerConfig,
    };
    use crate::util::Result;
    use crate::util::gdal::add_ndvi_dataset;
    use geoengine_datatypes::hashmap;
    use geoengine_datatypes::primitives::DateTimeParseFormat;
    use geoengine_datatypes::primitives::{AxisAlignedRectangle, SpatialPartition2D, TimeInstance};
    use geoengine_datatypes::raster::{
        BoundedGrid, EmptyGrid2D, GeoTransform, GridBounds, GridShape2D, GridSize,
        RasterPropertiesEntryType, RasterPropertiesKey, SpatialGridDefinition, TileIdx,
        TileInformation, TileSize, TilesEqualIgnoringCacheHint, TilingStrategy,
    };
    use geoengine_datatypes::util::NonZeroFiniteF64;
    use geoengine_datatypes::util::{gdal::hide_gdal_errors, test::TestDefault};

    async fn query_gdal_source(
        exe_ctx: &MockExecutionContext,
        query_ctx: &MockQueryContext,
        name: NamedData,
        spatial_query: GridBoundingBox2D,
        time_interval: TimeInterval,
    ) -> Vec<Result<RasterTile2D<u8>>> {
        let op = GdalSource {
            params: GdalSourceParameters::new(name.clone()),
        }
        .typed();

        let o = op
            .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
            .await
            .unwrap();

        o.query_processor()
            .unwrap()
            .get_u8()
            .unwrap()
            .raster_query(
                RasterQueryRectangle::new(spatial_query, time_interval, BandSelection::first()),
                query_ctx,
            )
            .await
            .unwrap()
            .collect()
            .await
    }

    #[test]
    fn it_deserializes() {
        let json_string = r#"
            {
                "type": "GdalSource",
                "params": {
                    "data": "ns:dataset"
                }
            }"#;

        let operator: GdalSource = serde_json::from_str(json_string).unwrap();

        assert_eq!(
            operator,
            GdalSource {
                params: GdalSourceParameters::new(NamedData::with_namespaced_name("ns", "dataset")),
            }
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
    fn replace_time_placeholder() {
        let params = GdalDatasetParameters {
            file_path: "/foo/bar_%TIME%.tiff".into(),
            rasterband_channel: 0,
            geo_transform: TestDefault::test_default(),
            width: 360,
            height: 180,
            file_not_found_handling: FileNotFoundHandling::NoData,
            no_data_value: Some(0.),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };
        let replaced = params
            .replace_time_placeholders(
                &hashmap! {
                    "%TIME%".to_string() => GdalSourceTimePlaceholder {
                        format: DateTimeParseFormat::custom("%f".to_string()),
                        reference: TimeReference::Start,
                    },
                },
                TimeInterval::new_instant(TimeInstance::from_millis_unchecked(22)).unwrap(),
            )
            .unwrap();
        assert_eq!(
            replaced.file_path.to_string_lossy(),
            "/foo/bar_022000000.tiff".to_string()
        );
        assert_eq!(params.rasterband_channel, replaced.rasterband_channel);
        assert_eq!(params.geo_transform, replaced.geo_transform);
        assert_eq!(params.width, replaced.width);
        assert_eq!(params.height, replaced.height);
        assert_eq!(
            params.file_not_found_handling,
            replaced.file_not_found_handling
        );
    }

    #[tokio::test]
    async fn test_query_single_time_slice() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let id = add_ndvi_dataset(&mut exe_ctx);
        let spatial_query = GridBoundingBox2D::new([-256, -256], [255, 255]).unwrap();

        let time_interval = TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_001); // 2014-01-01

        let c = query_gdal_source(&exe_ctx, &query_ctx, id, spatial_query, time_interval).await;
        let c: Vec<RasterTile2D<u8>> = c.into_iter().map(Result::unwrap).collect();

        assert_eq!(c.len(), 4);

        assert_eq!(
            c[0].time,
            TimeInterval::new_unchecked(1_388_534_400_000, 1_391_212_800_000)
        );

        assert_eq!(c[0].tile_information().tile_position(), [-1, -1].into());

        assert_eq!(c[1].tile_information().tile_position(), [-1, 0].into());

        assert_eq!(c[2].tile_information().tile_position(), [0, -1].into());

        assert_eq!(c[3].tile_information().tile_position(), [0, 0].into());
    }

    #[tokio::test]
    async fn test_query_multi_time_slices() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let id = add_ndvi_dataset(&mut exe_ctx);

        let spatial_query = GridBoundingBox2D::new([-256, -256], [255, 255]).unwrap();

        let time_interval = TimeInterval::new_unchecked(1_388_534_400_000, 1_393_632_000_000); // 2014-01-01 - 2014-03-01

        let c = query_gdal_source(&exe_ctx, &query_ctx, id, spatial_query, time_interval).await;
        let c: Vec<RasterTile2D<u8>> = c.into_iter().map(Result::unwrap).collect();

        assert_eq!(c.len(), 8);

        assert_eq!(
            c[0].time,
            TimeInterval::new_unchecked(1_388_534_400_000, 1_391_212_800_000)
        );

        assert_eq!(
            c[5].time,
            TimeInterval::new_unchecked(1_391_212_800_000, 1_393_632_000_000)
        );
    }

    #[tokio::test]
    async fn test_query_before_data() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let id = add_ndvi_dataset(&mut exe_ctx);

        let spatial_query = GridBoundingBox2D::new([-256, -256], [255, 255]).unwrap();
        let time_interval = TimeInterval::new_unchecked(1_380_585_600_000, 1_380_585_600_000); // 2013-10-01 - 2013-10-01

        let c = query_gdal_source(&exe_ctx, &query_ctx, id, spatial_query, time_interval).await;
        let c: Vec<RasterTile2D<u8>> = c.into_iter().map(Result::unwrap).collect();

        assert_eq!(c.len(), 4);

        assert_eq!(
            c[0].time,
            TimeInterval::new_unchecked(TimeInstance::MIN, 1_388_534_400_000) // bot - 2014-01-01
        );
    }

    #[tokio::test]
    async fn test_query_after_data() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let id = add_ndvi_dataset(&mut exe_ctx);

        let spatial_query = GridBoundingBox2D::new([-256, -256], [255, 255]).unwrap();
        let time_interval = TimeInterval::new_unchecked(1_420_074_000_000, 1_420_074_000_000); // 2015-01-01 - 2015-01-01

        let c = query_gdal_source(&exe_ctx, &query_ctx, id, spatial_query, time_interval).await;
        let c: Vec<RasterTile2D<u8>> = c.into_iter().map(Result::unwrap).collect();

        assert_eq!(c.len(), 4);

        assert_eq!(
            c[0].time,
            TimeInterval::new_unchecked(1_404_172_800_000, TimeInstance::MAX) // 2014-07-01 - eot
        );
    }

    #[tokio::test]
    async fn test_nodata() {
        hide_gdal_errors();

        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let id = add_ndvi_dataset(&mut exe_ctx);

        let spatial_query = GridBoundingBox2D::new([-256, -256], [255, 255]).unwrap();
        let time_interval = TimeInterval::new_unchecked(1_385_856_000_000, 1_388_534_400_000); // 2013-12-01 - 2014-01-01

        let c = query_gdal_source(&exe_ctx, &query_ctx, id, spatial_query, time_interval).await;
        let c: Vec<RasterTile2D<u8>> = c.into_iter().map(Result::unwrap).collect();

        assert_eq!(c.len(), 4);

        let tile_1 = &c[0];

        assert_eq!(
            tile_1.time,
            TimeInterval::new_unchecked(TimeInstance::MIN, 1_388_534_400_000)
        );

        assert!(tile_1.is_empty());
    }

    fn tile_information_with_partition_and_shape(
        partition: SpatialPartition2D,
        shape: GridShape2D,
    ) -> TileInformation {
        let real_geotransform = GeoTransform::new_unchecked(
            partition.upper_left(),
            partition.size_x() / shape.axis_size_x() as f64,
            -partition.size_y() / shape.axis_size_y() as f64,
        );

        TileInformation {
            tile_size: TileSize::new_unchecked(shape.y(), shape.x()),
            tile_position: TileIdx::new_y_x(0, 0),
            global_geo_transform: real_geotransform,
        }
    }

    #[tokio::test]
    async fn timestep_without_params() {
        let output_bounds =
            SpatialPartition2D::new_unchecked((-90., 90.).into(), (90., -90.).into());
        let output_shape: GridShape2D = [256, 256].into();

        let tile_info = tile_information_with_partition_and_shape(output_bounds, output_shape);
        let time_interval = TimeInterval::new_unchecked(1_388_534_400_000, 1_391_212_800_000); // 2014-01-01 - 2014-01-15
        let reader_mode = GdalReaderMode::OriginalResolution(ReaderState {
            dataset_spatial_grid: SpatialGridDefinition::new(
                tile_info.global_geo_transform,
                GridShape2D::new([3600, 1800]).bounding_box(),
            ),
        });

        let gpp = GdalProcessPool::new(
            2,
            2,
            2,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        let gw: GdalPoolDispatcher = gpp.get_gdal_worker();

        let tile = assemble_tile::<f64>(
            TilePlan {
                tile: tile_info,
                time: time_interval,
                band: 0,
                files: vec![],
                cache_hint: CacheHint::no_cache(),
            },
            reader_mode,
            &gw,
            None,
        )
        .await;

        assert!(tile.is_ok());

        let expected = RasterTile2D::<f64>::new_with_tile_info(
            time_interval,
            tile_info,
            0,
            EmptyGrid2D::new(output_shape).into(),
            CacheHint::no_cache(),
        );

        assert!(tile.unwrap().tiles_equal_ignoring_cache_hint(&expected));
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

    #[test]
    fn cache_ttl_uses_context_default_unless_overridden() {
        assert_eq!(
            resolve_cache_ttl(None, CacheTtlSeconds::new(17)).seconds(),
            17
        );
        assert_eq!(
            resolve_cache_ttl(Some(CacheTtlSeconds::new(31)), CacheTtlSeconds::new(17)).seconds(),
            31
        );
        assert_eq!(
            resolve_cache_ttl(Some(CacheTtlSeconds::new(0)), CacheTtlSeconds::new(17)).seconds(),
            0
        );
    }

    #[tokio::test]
    async fn it_attaches_cache_hint() {
        let output_bounds =
            SpatialPartition2D::new_unchecked((-90., 90.).into(), (90., -90.).into());
        let output_shape: GridShape2D = [256, 256].into();

        let tile_info = tile_information_with_partition_and_shape(output_bounds, output_shape);
        let time_interval = TimeInterval::new_unchecked(1_388_534_400_000, 1_391_212_800_000); // 2014-01-01 - 2014-01-15

        let gpp = GdalProcessPool::new(
            2,
            2,
            2,
            DEFAULT_HEADER_CACHE_ENTRIES,
            WorkerConfig::default(),
        );
        let gw: GdalPoolDispatcher = gpp.get_gdal_worker();

        let tile = assemble_tile::<f64>(
            TilePlan {
                tile: tile_info,
                time: time_interval,
                band: 0,
                files: vec![],
                cache_hint: CacheHint::seconds(1234),
            },
            GdalReaderMode::OriginalResolution(ReaderState {
                dataset_spatial_grid: SpatialGridDefinition::new(
                    tile_info.global_geo_transform,
                    GridShape2D::new([3600, 1800]).bounding_box(),
                ),
            }),
            &gw,
            None,
        )
        .await;

        assert!(tile.is_ok());

        let expected = RasterTile2D::<f64>::new_with_tile_info(
            time_interval,
            tile_info,
            0,
            EmptyGrid2D::new(output_shape).into(),
            CacheHint::seconds(1234),
        );

        assert!(tile.unwrap().tiles_equal_ignoring_cache_hint(&expected));
    }

    async fn initialize_gdal_source(
        exe_ctx: &MockExecutionContext,
        data: NamedData,
        overview_level: Option<u32>,
    ) -> Box<dyn InitializedRasterOperator> {
        GdalSource {
            params: GdalSourceParameters {
                data,
                overview_level: overview_level.map(|level| NonZeroU32::new(level).unwrap()),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn it_starts_the_tiles_at_the_pixel_edge_nearest_to_zero_and_keeps_the_native_origin() {
        use geoengine_datatypes::raster::GridIndexAccess;

        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);

        let initialized = initialize_gdal_source(&exe_ctx, ndvi.clone(), None).await;
        let grid = initialized
            .result_descriptor()
            .spatial_grid
            .spatial_grid_definition();
        assert_eq!(grid.geo_transform().origin_coordinate, (-180., 90.).into());
        assert_eq!(
            grid.grid_bounds(),
            GridBoundingBox2D::new([0, 0], [1799, 3599]).unwrap()
        );
        let tiling_grid = initialized.result_descriptor().tiling_grid_definition();
        assert_eq!(
            tiling_grid.tiling_geo_transform().origin_coordinate,
            (0., 0.).into()
        );
        assert_eq!(
            tiling_grid.tiling_grid_bounds(),
            GridBoundingBox2D::new([-900, -1800], [899, 1799]).unwrap()
        );

        // the tile right below and east of (0, 0) holds the pixels of the file from its centre
        let tiles = query_gdal_source(
            &exe_ctx,
            &query_ctx,
            ndvi,
            GridBoundingBox2D::new([0, 0], [511, 511]).unwrap(),
            TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_001),
        )
        .await;
        assert_eq!(tiles.len(), 1);
        let tile = tiles.into_iter().next().unwrap().unwrap();

        let file = gdal::Dataset::open(geoengine_datatypes::test_data!(
            "raster/modis_ndvi/MOD13A2_M_NDVI_2014-01-01.TIFF"
        ))
        .unwrap();
        let expected = file
            .rasterband(1)
            .unwrap()
            .read_as::<u8>((1800, 900), (512, 512), (512, 512), None)
            .unwrap();
        for y in 0..512 {
            for x in 0..512 {
                let value = expected.data()[y * 512 + x];
                let read = tile.get_at_grid_index_unchecked([y as isize, x as isize]);
                assert_eq!(read, (value != 0).then_some(value), "pixel [{y}, {x}]");
            }
        }
    }

    /// A 64 × 16 pixel file at x = −179.9 with a resolution of 0.1, whose blocks of 8 × 8 pixels have the
    /// values 1, 2, 3, …, so that the pixels of its levels 2 and 8 have the values of single blocks.
    fn add_blocks_off_the_zero_grid(
        exe_ctx: &mut MockExecutionContext,
        dir: &std::path::Path,
    ) -> NamedData {
        use geoengine_datatypes::dataset::{DataId, DatasetId};
        use geoengine_datatypes::spatial_reference::SpatialReference;
        use geoengine_datatypes::util::Identifier;

        let file_path = dir.join("blocks.tif");
        let values: Vec<u8> = (0..16_u8)
            .flat_map(|y| (0..64_u8).map(move |x| 1 + x / 8 + 8 * (y / 8)))
            .collect();
        let mut dataset = gdal::DriverManager::get_driver_by_name("GTiff")
            .unwrap()
            .create_with_band_type::<u8, _>(&file_path, 64, 16, 1)
            .unwrap();
        dataset
            .set_spatial_ref(&gdal::spatial_ref::SpatialRef::from_epsg(4326).unwrap())
            .unwrap();
        dataset
            .set_geo_transform(&[-179.9, 0.1, 0., 90., 0., -0.1])
            .unwrap();
        dataset
            .rasterband(1)
            .unwrap()
            .write(
                (0, 0),
                (64, 16),
                &mut gdal::raster::Buffer::new((64, 16), values),
            )
            .unwrap();
        dataset.close().unwrap();

        let params = GdalDatasetParameters {
            file_path,
            rasterband_channel: 1,
            geo_transform: GdalDatasetGeoTransform {
                origin_coordinate: (-179.9, 90.).into(),
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 64,
            height: 16,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: Some(0.),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: false,
            retry: None,
        };
        let meta_data = GdalMetaDataStatic {
            time: None,
            result_descriptor: RasterResultDescriptor {
                data_type: RasterDataType::U8,
                spatial_reference: SpatialReference::epsg_4326().into(),
                time: crate::engine::TimeDescriptor::new_irregular(None),
                spatial_grid: SpatialGridDescriptor::new_source(params.spatial_grid_definition()),
                bands: crate::engine::RasterBandDescriptors::new_single_band(),
            },
            params,
            cache_ttl: None,
            tile_size: None,
            tile_origin: None,
        };
        let name = NamedData::with_system_name("blocks");
        exe_ctx.add_meta_data(
            DataId::from(DatasetId::new()),
            name.clone(),
            Box::new(meta_data),
        );
        name
    }

    #[tokio::test]
    async fn it_keeps_the_georeference_of_a_file_off_the_zero_grid_at_overview_levels() {
        use geoengine_datatypes::raster::GridIndexAccess;

        let dir = tempfile::tempdir().unwrap();
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let blocks = add_blocks_off_the_zero_grid(&mut exe_ctx, dir.path());
        let file = gdal::Dataset::open(dir.path().join("blocks.tif")).unwrap();
        let file_values = file
            .rasterband(1)
            .unwrap()
            .read_as::<u8>((0, 0), (64, 16), (64, 16), None)
            .unwrap();

        for level in [2_u32, 8] {
            let initialized = initialize_gdal_source(&exe_ctx, blocks.clone(), Some(level)).await;
            let grid = initialized
                .result_descriptor()
                .spatial_grid
                .spatial_grid_definition();
            let file_level = GeoTransform::new_unchecked(
                (-179.9, 90.).into(),
                0.1 * f64::from(level),
                -0.1 * f64::from(level),
            );
            assert!(
                file_level.is_valid_pixel_edge(grid.geo_transform().origin_coordinate),
                "level {level}: the origin {:?} is no pixel edge of the file's level",
                grid.geo_transform().origin_coordinate
            );

            let tiles: Vec<RasterTile2D<u8>> = initialized
                .query_processor()
                .unwrap()
                .get_u8()
                .unwrap()
                .raster_query(
                    RasterQueryRectangle::new(
                        initialized
                            .result_descriptor()
                            .tiling_grid_definition()
                            .tiling_grid_bounds(),
                        TimeInterval::default(),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .map(Result::unwrap)
                .collect()
                .await;

            let mut compared = 0;
            for tile in &tiles {
                let geo_transform = tile.tile_geo_transform();
                let tile_size = tile.tile_information().tile_size;
                for y in 0..tile_size.axis_size_y() as isize {
                    for x in 0..tile_size.axis_size_x() as isize {
                        let Some(value) = tile.get_at_grid_index_unchecked([y, x]) else {
                            continue;
                        };
                        let centre =
                            geo_transform.grid_idx_to_pixel_center_coordinate_2d([y, x].into());
                        let file_x = ((centre.x + 179.9) / 0.1).floor() as usize;
                        let file_y = ((90. - centre.y) / 0.1).floor() as usize;
                        assert_eq!(
                            value,
                            file_values.data()[file_y * 64 + file_x],
                            "level {level}: pixel at {centre:?}"
                        );
                        compared += 1;
                    }
                }
            }
            assert_eq!(
                compared,
                64 * 16 / (level * level) as usize,
                "level {level}"
            );
        }
    }

    #[tokio::test]
    async fn it_nests_the_tiles_of_different_tile_sizes() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);

        let mut tilings = vec![];
        for tile_size in [512, 1024, 4096] {
            exe_ctx.tiling_specification.tile_size = TileSize::new_unchecked(tile_size, tile_size);
            let initialized = initialize_gdal_source(&exe_ctx, ndvi.clone(), None).await;
            let at_level_2 = initialize_gdal_source(&exe_ctx, ndvi.clone(), Some(2)).await;
            for source in [&initialized, &at_level_2] {
                assert_eq!(
                    source.result_descriptor().spatial_grid.tile_size(),
                    exe_ctx.tiling_specification.tile_size
                );
            }
            tilings.push(
                initialized
                    .result_descriptor()
                    .tiling_grid_definition()
                    .generate_data_tiling_strategy(),
            );
        }

        // every tile edge of a larger tile size is a tile edge of the smaller ones
        for tiling in &tilings {
            assert_eq!(tiling.geo_transform, tilings[0].geo_transform);
        }
        for tile in tilings[2].tile_information_iterator_from_pixel_bounds(
            GridBoundingBox2D::new([-900, -1800], [899, 1799]).unwrap(),
        ) {
            for smaller in &tilings[..2] {
                let upper_left = tile.global_upper_left_pixel_idx();
                assert_eq!(
                    smaller.pixel_idx_to_tile_idx(upper_left).grid_idx()
                        * [
                            smaller.tile_size.axis_size_y() as isize,
                            smaller.tile_size.axis_size_x() as isize
                        ],
                    upper_left
                );
            }
        }
    }

    /// The NDVI's meta data, recording the queries of `loading_info`
    #[derive(Debug, Clone)]
    struct RecordingMetaData {
        inner: GdalMetaDataRegular,
        queries: std::sync::Arc<std::sync::Mutex<Vec<RasterQueryRectangle>>>,
    }

    #[async_trait]
    impl MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle> for RecordingMetaData {
        async fn loading_info(&self, query: RasterQueryRectangle) -> Result<GdalLoadingInfo> {
            self.queries.lock().unwrap().push(query.clone());
            self.inner.loading_info(query).await
        }

        async fn result_descriptor(&self) -> Result<RasterResultDescriptor> {
            self.inner.result_descriptor().await
        }

        fn box_clone(
            &self,
        ) -> Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>
        {
            Box::new(self.clone())
        }
    }

    #[tokio::test]
    async fn it_queries_the_meta_data_in_the_pixels_of_its_own_grid() {
        use geoengine_datatypes::dataset::{DataId, DatasetId};
        use geoengine_datatypes::util::Identifier;

        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let meta_data = RecordingMetaData {
            inner: crate::util::gdal::create_ndvi_meta_data(),
            queries: Default::default(),
        };
        let native = meta_data
            .inner
            .result_descriptor
            .spatial_grid
            .spatial_grid_definition();
        let queries = meta_data.queries.clone();
        let name = NamedData::with_system_name("recorded_ndvi");
        exe_ctx.add_meta_data(
            DataId::from(DatasetId::new()),
            name.clone(),
            Box::new(meta_data),
        );

        for overview_level in [None, Some(2)] {
            let initialized = initialize_gdal_source(&exe_ctx, name.clone(), overview_level).await;
            // the query is in the pixels of the tiling grid, whose origin is not the file's
            let produced = initialized
                .result_descriptor()
                .tiling_grid_definition()
                .tiling_geo_transform();
            let query = GridBoundingBox2D::new([-10, 5], [9, 24]).unwrap();
            initialized
                .query_processor()
                .unwrap()
                .get_u8()
                .unwrap()
                .raster_query(
                    RasterQueryRectangle::new(
                        query,
                        TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_001),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await;

            let recorded = queries.lock().unwrap().pop().unwrap();
            assert_eq!(
                native
                    .geo_transform()
                    .grid_to_spatial_bounds(&recorded.spatial_bounds()),
                produced.grid_to_spatial_bounds(&query),
                "overview level {overview_level:?}"
            );
        }
    }

    async fn initialize_ndvi_at_overview_level(
        exe_ctx: &MockExecutionContext,
        data: NamedData,
        overview_level: u32,
    ) -> Box<dyn InitializedRasterOperator> {
        GdalSource {
            params: GdalSourceParameters::new_with_overview_level(
                data,
                NonZeroU32::new(overview_level).unwrap(),
            ),
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn it_optimizes_from_an_overview_level() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        let initialized = initialize_ndvi_at_overview_level(&exe_ctx, ndvi, 2).await;

        // the full resolution is 0.1, so 0.4 is level 4
        let optimized = initialized
            .optimize(SpatialResolution::new_unchecked(0.4, 0.4))
            .unwrap();

        let TypedRasterOperator::GdalSource(optimized) = optimized else {
            panic!("the optimized operator should be a GDAL source, was {optimized:?}");
        };
        assert_eq!(optimized.params.overview_level, NonZeroU32::new(4));
    }

    #[tokio::test]
    async fn it_downsamples_from_an_overview_level_beyond_the_declared_levels() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let mut meta_data = crate::util::gdal::create_ndvi_meta_data();
        meta_data.result_descriptor.spatial_grid = meta_data
            .result_descriptor
            .spatial_grid
            .with_max_overview_level(NonZeroU32::new(4));
        let ndvi = NamedData::with_system_name("ndvi");
        let id: geoengine_datatypes::dataset::DataId =
            geoengine_datatypes::dataset::DatasetId::from_u128(1).into();
        exe_ctx.add_meta_data(id, ndvi.clone(), Box::new(meta_data));
        let initialized = initialize_ndvi_at_overview_level(&exe_ctx, ndvi, 2).await;

        // level 16 is not declared, so level 4 is read and downsampled
        let optimized = initialized
            .optimize(SpatialResolution::new_unchecked(1.6, 1.6))
            .unwrap();

        let TypedRasterOperator::Downsampling(downsampling) = optimized else {
            panic!("the optimized operator should be a downsampling, was {optimized:?}");
        };
        let TypedRasterOperator::GdalSource(source) = downsampling.sources.raster else {
            panic!("the downsampling should read a GDAL source");
        };
        assert_eq!(source.params.overview_level, NonZeroU32::new(4));
    }

    #[tokio::test]
    async fn it_does_not_optimize_from_an_overview_level_to_a_resolution_that_is_no_multiple_of_it()
    {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        let initialized = initialize_ndvi_at_overview_level(&exe_ctx, ndvi, 2).await;

        // 0.3 is a multiple of the full resolution 0.1, but not of level 2
        let result = initialized.optimize(SpatialResolution::new_unchecked(0.3, 0.3));

        assert!(
            matches!(
                result,
                Err(OptimizationError::TargetResolutionMustBeDivisibleBySourceResolution { .. })
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn it_does_not_optimize_from_an_overview_level_that_is_no_power_of_two() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = add_ndvi_dataset(&mut exe_ctx);
        // the dataset declares no levels, so level 3 is accepted
        let initialized = initialize_ndvi_at_overview_level(&exe_ctx, ndvi, 3).await;

        // no coarser power-of-two level is a multiple of level 3
        let result = initialized.optimize(SpatialResolution::new_unchecked(0.6, 0.6));

        assert!(
            matches!(
                result,
                Err(OptimizationError::SourceOverviewLevelMustBePowerOfTwo {
                    overview_level: 3,
                    ..
                })
            ),
            "{result:?}"
        );
    }
}
