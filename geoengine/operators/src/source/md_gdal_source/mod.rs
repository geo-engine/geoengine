use crate::cache::new_raster_cache::SupportedRasterDataType;
use crate::engine::SpatialGridDescriptor;
use crate::engine::{
    CanonicOperatorName, InitializedRasterOperator, MetaData, OperatorData, OperatorName,
    ProcessingGraphOperatorPath, QueryContext, QueryProcessor, RasterOperator,
    RasterQueryProcessor, RasterResultDescriptor, SourceOperator, TypedRasterOperator,
    TypedRasterQueryProcessor,
};
use crate::error::Error;
use crate::optimization::SourceOverviewLevelMustBePowerOfTwo;
use crate::optimization::{OptimizableOperator, OptimizationError};
use crate::source::gdal_read::{BlockIo, ensure_overview_level_exists, overview_source};
use crate::source::gdal_worker_process::{
    GdalReaderMode, ReaderState, TILE_READ_CONCURRENCY, overview_level_spatial_grid,
};
use crate::source::md_gdal_source::reader::{MdTileRequest, load_md_tile_from_files_async};
use crate::util::Result;
use async_trait::async_trait;
use futures::stream::{self, BoxStream, StreamExt};
use geoengine_datatypes::{
    dataset::NamedData,
    primitives::{
        AxisAlignedRectangle, BandSelection, CacheTtlSeconds, RasterQueryRectangle, TimeInterval,
    },
    raster::{
        ChangeGridBounds, EmptyGrid, GridOrEmpty, Pixel, RasterProperties, RasterTile2D,
        SpatialGridDefinition, TileInformation, TilingSpecification,
    },
};
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::marker::PhantomData;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

mod db_types;
mod error;
mod loading_info;
mod presentation;
mod reader;

pub use error::MdGdalSourceError;
pub use loading_info::{
    GdalMdMetaData, MdDatasetFile, MdFileTimes, MdLoadingInfo, MdLoadingInfoQueryRectangle,
    MdVariable,
};
pub use presentation::MdPresentation;

/// Parameters for the MD GDAL Source Operator.
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MdGdalSourceParameters {
    pub data: NamedData,
    /// How many times coarser than the native resolution the data is read, `None` or `1` for the
    /// native resolution. An MD array has no overviews: each pixel of a level is the pixel of the
    /// full resolution under its center.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overview_level: Option<NonZeroU32>,
}

impl MdGdalSourceParameters {
    #[must_use]
    pub fn new(data: NamedData) -> Self {
        Self {
            data,
            overview_level: None,
        }
    }
}

impl OperatorData for MdGdalSourceParameters {
    fn data_names_collect(&self, data_names: &mut Vec<NamedData>) {
        data_names.push(self.data.clone());
    }
}

type MdMetaData =
    Box<dyn MetaData<MdLoadingInfo, RasterResultDescriptor, MdLoadingInfoQueryRectangle>>;

/// A `RasterOperator` that reads n-dimensional GDAL arrays (netCDF/Zarr) and emits one 2D
/// raster tile per z-slice.
pub type MdGdalSource = SourceOperator<MdGdalSourceParameters>;

pub struct MdGdalSourceProcessor<T>
where
    T: Pixel,
{
    pub produced_result_descriptor: RasterResultDescriptor,
    pub tiling_specification: TilingSpecification,
    pub meta_data: MdMetaData,
    pub default_cache_ttl: CacheTtlSeconds,
    /// the grid of the full resolution if the source reads a coarser level, see
    /// [`MdGdalSourceParameters::overview_level`]
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    /// how many times coarser than the full resolution the tiles are, 1 at the full resolution
    pub level_factor: NonZeroUsize,
    pub _phantom_data: PhantomData<T>,
}

#[async_trait]
impl<P> QueryProcessor for MdGdalSourceProcessor<P>
where
    P: Pixel + gdal::raster::GdalType + FromPrimitive + SupportedRasterDataType,
{
    type Output = RasterTile2D<P>;
    type SpatialBounds = geoengine_datatypes::raster::GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    #[allow(clippy::too_many_lines)]
    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<BoxStream<Result<Self::Output>>> {
        tracing::debug!(
            "Querying MdGdalSourceProcessor<{:?}> with: {:?}.",
            P::TYPE,
            &query
        );

        let result_descriptor = self.result_descriptor();
        let produced_source = result_descriptor
            .spatial_grid
            .source_spatial_grid_definition()
            .expect("the source grid definition should be present in a source...");

        let produced_tiling_grid = result_descriptor
            .spatial_grid
            .tiling_grid_definition(self.tiling_specification);
        let tiling_strategy = produced_tiling_grid.generate_data_tiling_strategy();

        // A coarser level picks its pixels from the full resolution: files and reads are in the
        // full resolution's grid, the tiles in the level's.
        let dataset_spatial_grid = self
            .original_resolution_spatial_grid
            .unwrap_or(produced_source);
        let level_factor = self.level_factor;
        let reader_mode = GdalReaderMode::OriginalResolution(ReaderState {
            dataset_spatial_grid,
        });

        // `query.spatial_bounds` are pixels of the tiling lattice, which is anchored at the
        // World Mercator-style origin (0, 0), while the dataset metadata looks up files in the
        // source grid's own pixel space. Translate the query into that space first, otherwise a
        // source grid that does not start at (0, 0) would filter out every stored tile.
        let query_in_source_grid = query.select_spatial_bounds(
            dataset_spatial_grid
                .geo_transform()
                .bounding_box_2d_to_intersecting_grid_bounds(
                    &SpatialGridDefinition::new(
                        produced_tiling_grid.tiling_geo_transform(),
                        query.spatial_bounds(),
                    )
                    .spatial_partition()
                    .as_bbox(),
                ),
        );
        let loading_info = self
            .meta_data
            .loading_info(MdLoadingInfoQueryRectangle {
                query_rectangle: query_in_source_grid,
                fetch_files: true,
            })
            .await?;
        let gdal_worker = ctx.get_gdal_worker();
        let blocks = BlockIo::from_query_context(ctx);
        let default_cache_ttl = self.default_cache_ttl;

        let global_z = loading_info.z_indices_in_time(query.time_interval());

        // each selected variable becomes its own output band and reads only its own files
        let band_groups = output_band_groups(result_descriptor.bands.count(), query.attributes())?;

        let spatial_tiles = tiling_strategy
            .tile_information_iterator_from_pixel_bounds(query.spatial_bounds())
            .collect::<Vec<_>>();

        tracing::debug!(
            "parsed loading_info with {} z-slices, {} spatial tiles",
            global_z.len(),
            spatial_tiles.len(),
        );

        let mut per_band: Vec<Vec<(usize, MdRequest)>> = Vec::with_capacity(band_groups.len());
        for sel_band in band_groups {
            let (slices, missing) = loading_info.z_slices(&global_z, sel_band);
            let mut reqs = Vec::with_capacity(slices.len() + missing.len());
            for (gz, requests) in slices {
                reqs.push((gz, MdRequest::Read(requests)));
            }
            for gz in missing {
                reqs.push((
                    gz,
                    MdRequest::Gap(MdGapRequest {
                        global_z: gz,
                        output_band: sel_band,
                    }),
                ));
            }
            // reads and gaps are collected separately; the merge below needs one list
            // ascending in its key, and a hole in the middle of the axis would otherwise
            // put every gap after every read
            reqs.sort_by_key(|(z, _)| *z);
            per_band.push(reqs);
        }

        // merge the per-band lists by global z; a stable sort of the concatenation keeps band
        // order within a z, which is the fastest axis of the output
        let mut requests: Vec<(usize, MdRequest)> = per_band.into_iter().flatten().collect();
        requests.sort_by_key(|(z, _)| *z);

        // Canonical output order: `band` fastest, `space` (row by row) next, `time` slowest.
        // Groups are one z slice each, and within a group the tiles come before the requests,
        // so the order is (space, band) per time step.
        let groups: Vec<Vec<MdRequest>> = requests
            .chunk_by(|a, b| a.0 == b.0)
            .map(|group| group.iter().map(|(_, request)| request.clone()).collect())
            .collect();
        let loading_info = Arc::new(loading_info);

        // lazy: the (slice, tile) pairs are produced as the stream is polled, so a long time
        // range costs one group at a time, not one request per tile up front
        let stream = stream::iter(groups)
            .flat_map(move |group| {
                stream::iter(spatial_tiles.clone()).flat_map(move |tile_info| {
                    stream::iter(group.clone()).map(move |request| (request, tile_info))
                })
            })
            .map(move |(request, tile_info)| {
                let gdal_worker = gdal_worker.clone();
                let blocks = blocks.clone();
                let loading_info = Arc::clone(&loading_info);
                async move {
                    match request {
                        MdRequest::Read(reads) => load_md_tile_from_files_async::<P>(
                            &loading_info,
                            &reads,
                            reader_mode,
                            level_factor,
                            tile_info,
                            &gdal_worker,
                            blocks.as_ref(),
                            default_cache_ttl,
                        )
                        .await
                        .map_err(Error::from),
                        MdRequest::Gap(gap) => Ok(Some(empty_tile(
                            &loading_info,
                            gap,
                            tile_info,
                            default_cache_ttl,
                        ))),
                    }
                }
            })
            // Concurrency, not buffering: at most this many tiles are in flight, and each one
            // is a single z slice. Deliberately *not* `slices x tiles`, which is what a reorder
            // buffer would have needed and what makes long spatial rows untenable.
            .buffered(TILE_READ_CONCURRENCY)
            .filter_map(|res: Result<Option<RasterTile2D<P>>>| {
                futures::future::ready(res.transpose())
            })
            .boxed();

        Ok(stream)
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.produced_result_descriptor
    }
}

/// One unit of work in the query stream: either a real read or a z slice that no file
/// covers and therefore becomes an empty tile.
#[derive(Debug, Clone)]
enum MdRequest {
    /// every file holding the z slice; they are mosaicked into one tile
    Read(Vec<MdTileRequest>),
    Gap(MdGapRequest),
}

/// A z slice that no file covers; it still needs a tile so that the temporal axis is
/// gap-free.
#[derive(Debug, Clone, Copy)]
struct MdGapRequest {
    global_z: usize,
    /// the Geo Engine output band this tile belongs to
    output_band: u32,
}

fn empty_tile<P: Pixel>(
    loading_info: &MdLoadingInfo,
    gap: MdGapRequest,
    tile_info: TileInformation,
    default_cache_ttl: CacheTtlSeconds,
) -> RasterTile2D<P> {
    let time_steps = loading_info.time_steps();

    // a gap index outside `time_steps` would panic; an empty tile with a degenerate interval
    // is recoverable, a panic in a query task is not
    let time = time_steps
        .get(gap.global_z)
        .copied()
        .unwrap_or_else(TimeInterval::default);

    RasterTile2D::new_with_properties(
        time,
        tile_info.global_tile_position,
        gap.output_band,
        tile_info.global_geo_transform,
        GridOrEmpty::from(EmptyGrid::new(tile_info.global_pixel_bounds())).unbounded(),
        RasterProperties::default(),
        loading_info.cache_hint(default_cache_ttl),
    )
}

/// The output-band groups to query: one per selected band, each reading only its own files.
fn output_band_groups(band_count: u32, attributes: &BandSelection) -> Result<Vec<u32>> {
    // an out-of-range band would otherwise reach `empty_tile`/`z_slices` as a missing index
    // and panic on `time_steps[global_z]`
    for &b in attributes.as_slice() {
        if b >= band_count {
            return Err(Error::from(MdGdalSourceError::UnsupportedBandRequest {
                message: format!("band {b} does not exist, there are {band_count} bands"),
            }));
        }
    }
    Ok(attributes.as_vec())
}

#[async_trait]
impl<P> RasterQueryProcessor for MdGdalSourceProcessor<P>
where
    P: Pixel + gdal::raster::GdalType + FromPrimitive + SupportedRasterDataType,
{
    type RasterType = P;

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        _detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
        // shortcut: data anywhere, it could tell the grid of the files of each step, as the multi
        // band GDAL source does
        Ok(crate::engine::unknown_footprints(
            self.time_query(query.time_interval(), ctx).await?,
        ))
    }

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        // only the time steps are needed, so no file is loaded
        let q_bounds = self
            .result_descriptor()
            .tiling_grid_definition(ctx.tiling_specification())
            .tiling_grid_bounds();
        let time_steps = self
            .meta_data
            .loading_info(MdLoadingInfoQueryRectangle {
                query_rectangle: RasterQueryRectangle::new(q_bounds, query, BandSelection::first()),
                fetch_files: false,
            })
            .await?
            .time_steps()
            .to_vec();

        Ok(stream::iter(time_steps).map(Result::Ok).boxed())
    }
}

impl OperatorName for MdGdalSource {
    const TYPE_NAME: &'static str = "MdGdalSource";
}

#[async_trait]
impl RasterOperator for MdGdalSource {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn crate::engine::ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let data_id = context.resolve_named_data(&self.params.data).await?;
        let meta_data: MdMetaData = context.meta_data(&data_id).await?;

        tracing::debug!("Initializing MdGdalSource for {:?}.", &self.params.data);
        tracing::debug!("MdGdalSource path: {:?}", path);

        let meta_data_result_descriptor = meta_data.result_descriptor().await?;
        let overview_level = self.params.overview_level.unwrap_or(NonZeroU32::MIN);
        let max_overview_level = meta_data_result_descriptor
            .spatial_grid
            .max_overview_level();
        ensure_overview_level_exists(&self.params.data, overview_level, max_overview_level)?;

        let op_name = CanonicOperatorName::from(&self);

        // a coarser level has the grid of the level, and reads the full resolution's
        let full_resolution_grid = meta_data_result_descriptor
            .spatial_grid
            .source_spatial_grid_definition()
            .expect("the source grid definition should be present in a source...");
        let (produced_result_descriptor, original_resolution_spatial_grid) =
            match overview_level_spatial_grid(full_resolution_grid, overview_level) {
                Some(level_grid) => (
                    RasterResultDescriptor {
                        spatial_grid: SpatialGridDescriptor::new_source(level_grid),
                        ..meta_data_result_descriptor
                    },
                    Some(full_resolution_grid),
                ),
                None => (meta_data_result_descriptor, None),
            };

        let op = InitializedMdGdalSourceOperator {
            name: op_name,
            path,
            data_name: self.params.data,
            meta_data,
            produced_result_descriptor,
            tiling_specification: context.tiling_specification(),
            default_cache_ttl: context.default_cache_ttl(),
            overview_level,
            original_resolution_spatial_grid,
            max_overview_level,
        };

        Ok(op.boxed())
    }

    span_fn!(MdGdalSource);
}

/// An initialized source operator for an MD GDAL array.
pub struct InitializedMdGdalSourceOperator {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    data_name: NamedData,
    pub meta_data: MdMetaData,
    pub produced_result_descriptor: RasterResultDescriptor,
    pub tiling_specification: TilingSpecification,
    /// Fallback TTL for tiles of a dataset that does not carry its own.
    pub default_cache_ttl: CacheTtlSeconds,
    /// the level read, 1 for the full resolution, see [`MdGdalSourceParameters::overview_level`]
    pub overview_level: NonZeroU32,
    /// the grid of the full resolution if a coarser level is read
    pub original_resolution_spatial_grid: Option<SpatialGridDefinition>,
    /// the levels the dataset declares, as a level's grid does not keep them
    pub max_overview_level: Option<NonZeroU32>,
}

impl InitializedRasterOperator for InitializedMdGdalSourceOperator {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.produced_result_descriptor
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        Ok(call_generic_raster_processor!(
            self.result_descriptor().data_type,
            MdGdalSourceProcessor {
                produced_result_descriptor: self.produced_result_descriptor.clone(),
                tiling_specification: self.tiling_specification,
                meta_data: self.meta_data.clone(),
                default_cache_ttl: self.default_cache_ttl,
                original_resolution_spatial_grid: self.original_resolution_spatial_grid,
                level_factor: NonZeroUsize::new(self.overview_level.get() as usize)
                    .unwrap_or(NonZeroUsize::MIN),
                _phantom_data: PhantomData,
            }
            .boxed()
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        MdGdalSource::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn data(&self) -> Option<String> {
        Some(self.data_name.to_string())
    }

    fn optimize(
        &self,
        target_resolution: geoengine_datatypes::primitives::SpatialResolution,
    ) -> crate::util::Result<TypedRasterOperator, OptimizationError> {
        ensure!(
            self.overview_level.is_power_of_two(),
            SourceOverviewLevelMustBePowerOfTwo {
                data: self.data_name.to_string(),
                overview_level: self.overview_level.get(),
            }
        );

        self.ensure_resolution_is_compatible_for_optimization(target_resolution)?;

        // a source that loads an overview level already is optimized relative to the full
        // resolution, so it continues from its level instead of starting over
        let native_resolution = self.original_resolution_spatial_grid.map_or_else(
            || {
                self.produced_result_descriptor
                    .spatial_grid
                    .spatial_resolution()
            },
            |grid| grid.geo_transform().spatial_resolution(),
        );

        // An MD array has no overviews, but a coarser level picks the pixels of the full
        // resolution as cheaply as a `Downsampling` would, without reading every tile of it.
        Ok(overview_source(
            native_resolution,
            target_resolution,
            self.max_overview_level,
            |overview_level| {
                MdGdalSource {
                    params: MdGdalSourceParameters {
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
#[allow(clippy::float_cmp)] // fixture values are exact integers in f32
mod tests {
    use super::*;
    use crate::engine::{
        MockExecutionContext, MockQueryContext, ProcessingGraphOperatorPath, RasterBandDescriptor,
        RasterBandDescriptors, SourceOperator, SpatialGridDescriptor, StaticMetaData,
    };
    use crate::source::MdAxisMapping;
    use crate::test_data;
    use futures::TryStreamExt;
    use geoengine_datatypes::{
        dataset::{DataId, DatasetId, NamedData},
        primitives::{BandSelection, Measurement, TimeInterval},
        raster::{GridBoundingBox2D, GridBounds, GridOrEmpty, RasterTile2D},
        util::Identifier,
        util::test::TestDefault,
    };
    use std::marker::PhantomData;

    /// One MD array file, declared the way an importer declares it.
    ///
    /// Nothing here is read from the file: MD metadata is always stated, so a read-path test
    /// builds it by hand - the same construction that
    /// `python/examples/md_gdal_source_dataset.ipynb` performs. Every constant is
    /// transcribed from the fixture manifest in `test_data/md/generate_md_fixtures.py`,
    /// which stays the single source of truth.
    #[derive(Clone)]
    struct MdFile {
        path: &'static str,
        array_name: &'static str,
        group: Option<&'static str>,
        band: u32,
        /// first z slice of this file in the dataset's concatenated z axis
        z_start: usize,
        slices: usize,
        axis_mapping: Vec<MdAxisMapping>,
    }

    impl MdFile {
        fn of(path: &'static str, array_name: &'static str, z_start: usize, slices: usize) -> Self {
            Self {
                path,
                array_name,
                group: None,
                band: 0,
                z_start,
                slices,
                axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X],
            }
        }
    }

    /// A whole MD dataset, declared the way an importer notebook declares one.
    struct MdDataset {
        files: Vec<MdFile>,
        /// the *stored* grid, as it is in the file: `(origin x, origin y, x pixel, y pixel)`
        grid: (f64, f64, f64, f64),
        width: usize,
        height: usize,
        wrap: bool,
        /// the global time axis as `origin + i * step`, or `None` for an array without a time
        /// axis, whose slices get synthetic `[k, k+1)` unit steps
        time: Option<(i64, i64)>,
        bands: Vec<&'static str>,
    }

    impl MdDataset {
        /// The 8x8 `time_series` grid: edges lon 0..240 (30 degree pixels), lat 0..-8,
        /// daily slices from 2000-01-01. Shared by `time_series.nc`, its ZARR twin and its
        /// split halves.
        fn daily_series(path: &'static str, slices: usize) -> Self {
            Self {
                files: vec![MdFile::of(path, "temperature", 0, slices)],
                grid: (0.0, 0.0, 30.0, -1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: Some((EPOCH_2000, DAY)),
                bands: vec!["temperature"],
            }
        }

        /// A 0..360 stored longitude grid, re-presented as -180..180.
        fn wrapped(
            path: &'static str,
            width: usize,
            height: usize,
            grid: (f64, f64, f64, f64),
            slices: usize,
        ) -> Self {
            Self {
                files: vec![MdFile::of(path, "temperature", 0, slices)],
                grid,
                width,
                height,
                wrap: true,
                time: Some((EPOCH_2000, DAY)),
                bands: vec!["temperature"],
            }
        }

        /// Ascending latitudes (row 0 = south) with `minutes since 1900-01-01`, so the read
        /// path has to flip y and the times are minute steps from 1900.
        fn ascending_lat_minutes() -> Self {
            Self {
                files: vec![MdFile::of(
                    "md/cf_time_units_minutes.nc",
                    "temperature",
                    0,
                    8,
                )],
                grid: (0.0, -8.0, 30.0, 1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: Some((-2_208_988_800_000, 60_000)),
                bands: vec!["temperature"],
            }
        }

        /// The `reflectance` array read as four variables, one per fixed index on its band
        /// dimension: each is a single-slice `(Fixed{k}, y, x)` array on its own output band,
        /// all sharing one synthetic unit time step.
        fn fixed_axis_variables() -> Self {
            Self {
                files: (0..4)
                    .map(|band| MdFile {
                        path: "md/bands.nc",
                        array_name: "reflectance",
                        group: None,
                        band,
                        z_start: 0,
                        slices: 1,
                        axis_mapping: vec![
                            MdAxisMapping::Fixed {
                                index: i64::from(band),
                            },
                            MdAxisMapping::Y,
                            MdAxisMapping::X,
                        ],
                    })
                    .collect(),
                grid: (0.0, 0.0, 30.0, -1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: None,
                bands: vec!["band 0", "band 1", "band 2", "band 3"],
            }
        }

        /// One file holding several `(time, y, x)` arrays: one band per array, in the given
        /// order, all sharing the file's time axis. `group` addresses a subgroup.
        fn one_array_per_band(
            path: &'static str,
            group: Option<&'static str>,
            arrays: &[(&'static str, u32)],
        ) -> Self {
            Self {
                files: arrays
                    .iter()
                    .map(|(array_name, band)| MdFile {
                        path,
                        array_name,
                        group,
                        band: *band,
                        z_start: 0,
                        slices: 8,
                        axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X],
                    })
                    .collect(),
                grid: (0.0, 0.0, 30.0, -1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: Some((EPOCH_2000, DAY)),
                bands: vec!["temperature", "precipitation", "cloud_area_fraction"],
            }
        }

        /// Two spatial pieces of one time step on the same 8x8 grid: the west file is valid
        /// for columns 0..4 and the east file for 4..8, each nodata elsewhere.
        fn mosaic_halves() -> Self {
            let half = |path| MdFile {
                path,
                array_name: "radiance",
                group: Some("data/band_hr/measured"),
                band: 0,
                z_start: 0,
                slices: 1,
                axis_mapping: vec![MdAxisMapping::Y, MdAxisMapping::X],
            };
            Self {
                files: vec![half("md/mosaic_west.nc"), half("md/mosaic_east.nc")],
                grid: (0.0, 0.0, 1.0, -1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: Some((EPOCH_2000, DAY)),
                bands: vec!["radiance"],
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    fn add_md_dataset(ctx: &mut MockExecutionContext, name: &str, spec: MdDataset) -> NamedData {
        let MdDataset {
            files,
            grid,
            width,
            height,
            wrap,
            time,
            bands,
        } = spec;

        // the global axis, from which each file's own slices are carved
        let time_steps: Vec<TimeInterval> = match time {
            Some((origin, step)) => (0..files.iter().map(|f| f.z_start + f.slices).max().unwrap())
                .map(|i| {
                    TimeInterval::new_unchecked(
                        origin + i as i64 * step,
                        origin + (i as i64 + 1) * step,
                    )
                })
                .collect(),
            // no time axis: each slice gets the unit interval `[k, k+1)`
            None => (0..files.iter().map(|f| f.z_start + f.slices).max().unwrap())
                .map(|i| TimeInterval::new(i as i64, i as i64 + 1).unwrap())
                .collect(),
        };

        // one variable per output band, taken from the first file of that band
        let mut variables: Vec<MdVariable> = Vec::new();
        for f in &files {
            if f.band as usize == variables.len() {
                variables.push(MdVariable {
                    name: bands[f.band as usize].to_owned(),
                    axis_mapping: f.axis_mapping.clone(),
                });
            }
        }

        let md_files = files
            .iter()
            .map(|f| MdDatasetFile {
                params: crate::source::gdal_worker_process::GdalDatasetParameters {
                    file_path: test_data!(f.path).to_path_buf(),
                    rasterband_channel: 1,
                    geo_transform: crate::source::gdal_worker_process::GdalDatasetGeoTransform {
                        origin_coordinate: (grid.0, grid.1).into(),
                        x_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(
                            grid.2,
                        ),
                        y_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(
                            grid.3,
                        ),
                    },
                    width,
                    height,
                    file_not_found_handling:
                        crate::source::gdal_worker_process::FileNotFoundHandling::NoData,
                    no_data_value: Some(-9999.0),
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: None,
                    allow_alphaband_as_mask: false,
                    retry: None,
                },
                array_name: f.array_name.to_owned(),
                group: f.group.map(str::to_string),
                z_start: f.z_start,
                z_end: f.z_start + f.slices,
                local_offset: 0,
                times: MdFileTimes::from_intervals(
                    time_steps[f.z_start..f.z_start + f.slices].to_vec(),
                ),
                output_band: f.band,
            })
            .collect::<Vec<_>>();

        let presented = MdPresentation::from_wrap(wrap).presented_geo_transform(
            crate::source::gdal_worker_process::GdalDatasetGeoTransform {
                origin_coordinate: (grid.0, grid.1).into(),
                x_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(grid.2),
                y_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(grid.3),
            },
            height,
        );
        let result_descriptor = RasterResultDescriptor::new(
            geoengine_datatypes::raster::RasterDataType::F32,
            geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326().into(),
            MdLoadingInfo::new(
                time_steps.clone(),
                md_files.clone(),
                variables.clone(),
                None,
                wrap,
            )
            .unwrap()
            .time_descriptor(),
            SpatialGridDescriptor::source_from_parts(
                presented,
                GridBoundingBox2D::new_unchecked([0, 0], [height as isize - 1, width as isize - 1]),
            ),
            RasterBandDescriptors::new(
                bands
                    .iter()
                    .map(|name| RasterBandDescriptor::new(name.to_string(), Measurement::Unitless))
                    .collect(),
            )
            .unwrap(),
        );

        let id: DataId = DatasetId::new().into();
        let named = NamedData::with_system_name(name);
        ctx.add_meta_data(
            id,
            named.clone(),
            Box::new(StaticMetaData {
                loading_info: MdLoadingInfo::new(time_steps, md_files, variables, None, wrap)
                    .unwrap(),
                result_descriptor,
                phantom: PhantomData::<MdLoadingInfoQueryRectangle>,
            }),
        );
        named
    }

    async fn query_md_source(
        exe_ctx: &MockExecutionContext,
        query_ctx: &MockQueryContext,
        name: NamedData,
        spatial_query: GridBoundingBox2D,
        time_interval: TimeInterval,
        attributes: BandSelection,
    ) -> Vec<RasterTile2D<f32>> {
        query_md_level(
            exe_ctx,
            query_ctx,
            name,
            spatial_query,
            time_interval,
            attributes,
            None,
        )
        .await
    }

    async fn query_md_level(
        exe_ctx: &MockExecutionContext,
        query_ctx: &MockQueryContext,
        name: NamedData,
        spatial_query: GridBoundingBox2D,
        time_interval: TimeInterval,
        attributes: BandSelection,
        overview_level: Option<NonZeroU32>,
    ) -> Vec<RasterTile2D<f32>> {
        let op: MdGdalSource = SourceOperator {
            params: MdGdalSourceParameters {
                data: name.clone(),
                overview_level,
            },
        };
        let o = op
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
            .await
            .unwrap();

        o.query_processor()
            .unwrap()
            .get_f32()
            .unwrap()
            .raster_query(
                RasterQueryRectangle::new(spatial_query, time_interval, attributes),
                query_ctx,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    }

    fn grid_value(tile: &RasterTile2D<f32>, row: usize, col: usize) -> f32 {
        let GridOrEmpty::Grid(grid) = &tile.grid_array else {
            panic!("tile is empty");
        };
        let width = grid.inner_grid.shape.x();
        grid.inner_grid.data[row * width + col]
    }

    const DAY: i64 = 86_400_000;
    const EPOCH_2000: i64 = 946_684_800_000;

    fn ts_grid_bounds() -> GridBoundingBox2D {
        // the 8x8 time_series grid spans global lattice cols 0..7, rows 0..7 (edges 0..240, 0..-8)
        GridBoundingBox2D::new_unchecked([0, 0], [7, 7])
    }

    /// The same array through the netCDF and the ZARR driver.
    #[tokio::test]
    async fn test_query_time_series_slices() {
        for path in ["md/time_series.nc", "md/time_series.zarr"] {
            query_time_series_slices(path).await;
        }
    }

    async fn query_time_series_slices(path: &'static str) {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_time_series",
            MdDataset::daily_series(path, 8),
        );

        // window over z-slices 2..6 (4 slices), one read per slice
        let time = TimeInterval::new_unchecked(EPOCH_2000 + 2 * DAY, EPOCH_2000 + 6 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first(),
        )
        .await;

        assert_eq!(tiles.len(), 4);
        for (k, tile) in tiles.iter().enumerate() {
            let t = (2 + k) as i64;
            assert_eq!(
                tile.time,
                TimeInterval::new_unchecked(EPOCH_2000 + t * DAY, EPOCH_2000 + (t + 1) * DAY)
            );
            assert_eq!(tile.band, 0);
            for (y, x) in [(0, 0), (3, 5), (7, 7)] {
                assert_eq!(
                    grid_value(tile, y, x),
                    (t * 1000 + (y as i64) * 10) as f32 + x as f32,
                    "value at y={y}, x={x} of slice t={t} in {path}"
                );
            }
        }
    }

    /// The end-to-end check for 4D: `depth` is held fixed while `time` is sliced, and each
    /// slice must come back with the `depth` offset in its values. A read that dropped or
    /// mis-set the prefix would return another depth's data, not an error.
    /// A query past a wrapped dataset's presented extent still gets one empty tile per tile
    /// position, as `GdalSource` does: raster streams are gap-free, so downstream operators
    /// that zip several inputs stay aligned. This fixture stores lat 1..0 only, so rows below
    /// -1 in the tiling frame are outside the data.
    #[tokio::test]
    async fn test_query_wrap_beyond_extent_returns_empty_tiles() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_wrap_outside",
            // edges lon 0..360 at 0.25 degree (1440 cols), lat 1..0
            MdDataset::wrapped(
                "md/wrap_0_360_multitile.nc",
                1440,
                4,
                (0.0, 1.0, 0.25, -0.25),
                2,
            ),
        );

        // The stored rows are -4..-1 in the tiling frame, i.e. inside tile row -1 (y -512..-1).
        // Rows -1000..-600 snap to tile row -2 (y -1024..-513) alone, which cannot reach the
        // data at all -- so all four tile columns of that row come back empty.
        let spatial = GridBoundingBox2D::new_unchecked([-1000, -720], [-600, 719]);
        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            spatial,
            time,
            BandSelection::first(),
        )
        .await;

        assert_eq!(tiles.len(), 4, "one tile per tile position");
        assert!(
            tiles.iter().all(|tile| tile.grid_array.is_empty()),
            "a query entirely outside the wrapped extent must return only empty tiles"
        );
    }

    /// A wrapped dataset whose longitude axis is wider than one 512 px tile column.
    ///
    /// At 0.25 deg the 1440 columns span several tile columns, which is the layout of
    /// NEX-GDDP-CMIP6 and ERA5; a 1 deg world would fit inside one tile column and could not
    /// exercise the per-column stored<->presented mapping.
    ///
    /// Checks that every presented column maps back to the right stored column across all
    /// three tile columns, including the seam at world longitude 0. Also for ERA5's layout,
    /// whose stored edge is half a pixel west of 0° (longitudes are pixel centres from 0°): it
    /// is presented from −180.125, and the tile lattice follows it.
    #[tokio::test]
    async fn test_query_wrap_across_multiple_tile_columns() {
        for origin_x in [0.0, -0.125] {
            query_wrap_across_multiple_tile_columns(origin_x).await;
        }
    }

    /// Reads through file blocks give the same tiles as direct reads, also for a south-up array,
    /// which is flipped after its blocks are composed, and for a wrapped one, whose tiles read
    /// two windows of the file.
    #[tokio::test]
    async fn test_query_through_blocks_equals_direct_reads() {
        use crate::cache::new_raster_cache::{BlockReadMode, NewRasterCacheEnum};

        let cases = [
            (
                "md_cf_minutes",
                MdDataset::ascending_lat_minutes(),
                ts_grid_bounds(),
                TimeInterval::new_unchecked(-2_208_988_800_000, -2_208_988_800_000 + 60_000),
            ),
            (
                "md_wrap_multitile",
                MdDataset::wrapped(
                    "md/wrap_0_360_multitile.nc",
                    1440,
                    4,
                    (-0.125, 1.0, 0.25, -0.25),
                    2,
                ),
                GridBoundingBox2D::new_unchecked([-4, -720], [-1, 719]),
                TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + DAY),
            ),
        ];

        for (name, dataset, spatial, time) in cases {
            let mut exe_ctx = MockExecutionContext::test_default();
            let name = add_md_dataset(&mut exe_ctx, name, dataset);
            let mut tiles = Vec::new();
            for mode in [BlockReadMode::Off, BlockReadMode::On] {
                let mut query_ctx = exe_ctx.mock_query_context_test_default();
                query_ctx.new_raster_cache = Some(Arc::new(
                    NewRasterCacheEnum::new_lru(100_000_000).with_block_read_mode(mode),
                ));
                tiles.push(
                    query_md_source(
                        &exe_ctx,
                        &query_ctx,
                        name.clone(),
                        spatial,
                        time,
                        BandSelection::first(),
                    )
                    .await,
                );
            }

            assert!(!tiles[0].is_empty(), "{name}");
            assert_eq!(tiles[0].len(), tiles[1].len(), "{name}");
            // field by field: a whole 512² tile in the message hides what differs, and the
            // pixels under the mask are no data either way
            for (direct, block) in tiles[0].iter().zip(&tiles[1]) {
                let at = format!("{name} tile {:?} at {}", direct.tile_position, direct.time);
                assert_eq!(direct.time, block.time, "{at}");
                assert_eq!(direct.tile_position, block.tile_position, "{at}");
                assert_eq!(direct.band, block.band, "{at}");
                assert_eq!(
                    direct.global_geo_transform, block.global_geo_transform,
                    "{at}"
                );
                assert_eq!(direct.properties, block.properties, "{at}: properties");
                // `created` and `expires` are times of each query, only the TTL can match
                assert_eq!(
                    direct.cache_hint.total_ttl_seconds(),
                    block.cache_hint.total_ttl_seconds(),
                    "{at}: cache TTL"
                );
                let bounds = direct.tile_information().global_pixel_bounds();
                for row in bounds.y_min()..=bounds.y_max() {
                    for col in bounds.x_min()..=bounds.x_max() {
                        let (direct, block) = (
                            pixel_at(std::slice::from_ref(direct), row, col),
                            pixel_at(std::slice::from_ref(block), row, col),
                        );
                        assert_eq!(direct, block, "{at}: pixel ({row}, {col})");
                    }
                }
            }
        }
    }

    /// The pixel at the global `(row, col)` of `tiles`, `None` if it is no data.
    fn pixel_at(tiles: &[RasterTile2D<f32>], row: isize, col: isize) -> Option<f32> {
        let tile = tiles
            .iter()
            .find(|t| {
                let b = t.tile_information().global_pixel_bounds();
                b.y_min() <= row && row <= b.y_max() && b.x_min() <= col && col <= b.x_max()
            })
            .unwrap_or_else(|| panic!("no tile covers ({row}, {col})"));
        let GridOrEmpty::Grid(grid) = &tile.grid_array else {
            return None;
        };
        let min = tile.tile_information().global_pixel_bounds().min_index();
        let index = (row - min.y()) as usize * grid.inner_grid.shape.x() + (col - min.x()) as usize;
        grid.validity_mask.data[index].then(|| grid.inner_grid.data[index])
    }

    #[tokio::test]
    async fn it_optimizes_from_an_overview_level() {
        let mut exe_ctx = MockExecutionContext::test_default();
        // the full resolution is 0.25
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_wrap_multitile",
            MdDataset::wrapped(
                "md/wrap_0_360_multitile.nc",
                1440,
                4,
                (-0.125, 1.0, 0.25, -0.25),
                2,
            ),
        );

        let source = |overview_level| MdGdalSource {
            params: MdGdalSourceParameters {
                data: name.clone(),
                overview_level: NonZeroU32::new(overview_level),
            },
        };
        let initialize = |overview_level| {
            source(overview_level)
                .typed()
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        };

        // level 2 reads 0.5, so 1.0 is level 4 of the full resolution
        let optimized = initialize(2)
            .await
            .unwrap()
            .optimize(geoengine_datatypes::primitives::SpatialResolution::new_unchecked(1.0, 1.0))
            .unwrap();
        let TypedRasterOperator::MdGdalSource(optimized) = optimized else {
            panic!("the optimized operator should be an MD GDAL source, was {optimized:?}");
        };
        assert_eq!(optimized.params.overview_level, NonZeroU32::new(4));

        // coarser levels are powers of two, so level 3 has none to continue from
        let error = initialize(3)
            .await
            .unwrap()
            .optimize(geoengine_datatypes::primitives::SpatialResolution::new_unchecked(1.0, 1.0))
            .expect_err("level 3 is no power of two");
        assert!(
            matches!(
                error,
                OptimizationError::SourceOverviewLevelMustBePowerOfTwo { .. }
            ),
            "{error:?}"
        );
    }

    /// A coarser level takes the pixel of the full resolution under the center of each of its
    /// pixels, through blocks and without, also for a south-up array and for a wrapped one whose
    /// tiles read two windows.
    #[tokio::test]
    async fn test_query_overview_level_picks_the_center_pixels() {
        use crate::cache::new_raster_cache::{BlockReadMode, NewRasterCacheEnum};
        const LEVEL: isize = 2;

        let cases = [
            (
                "md_cf_minutes",
                MdDataset::ascending_lat_minutes(),
                ts_grid_bounds(),
                TimeInterval::new_unchecked(-2_208_988_800_000, -2_208_988_800_000 + 60_000),
            ),
            (
                "md_wrap_multitile",
                MdDataset::wrapped(
                    "md/wrap_0_360_multitile.nc",
                    1440,
                    4,
                    (-0.125, 1.0, 0.25, -0.25),
                    2,
                ),
                GridBoundingBox2D::new_unchecked([-4, -720], [-1, 719]),
                TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + DAY),
            ),
        ];

        for (name, dataset, spatial, time) in cases {
            let mut exe_ctx = MockExecutionContext::test_default();
            let name = add_md_dataset(&mut exe_ctx, name, dataset);
            let full = query_md_source(
                &exe_ctx,
                &exe_ctx.mock_query_context_test_default(),
                name.clone(),
                spatial,
                time,
                BandSelection::first(),
            )
            .await;
            let level_spatial = GridBoundingBox2D::new_unchecked(
                [
                    spatial.y_min().div_euclid(LEVEL),
                    spatial.x_min().div_euclid(LEVEL),
                ],
                [
                    spatial.y_max().div_euclid(LEVEL),
                    spatial.x_max().div_euclid(LEVEL),
                ],
            );

            for mode in [BlockReadMode::Off, BlockReadMode::On] {
                let mut query_ctx = exe_ctx.mock_query_context_test_default();
                query_ctx.new_raster_cache = Some(Arc::new(
                    NewRasterCacheEnum::new_lru(100_000_000).with_block_read_mode(mode),
                ));
                let level = query_md_level(
                    &exe_ctx,
                    &query_ctx,
                    name.clone(),
                    level_spatial,
                    time,
                    BandSelection::first(),
                    NonZeroU32::new(LEVEL as u32),
                )
                .await;
                assert!(!level.is_empty(), "{name} {mode:?}");

                // each lattice has its origin at the pixel edge nearest to 0, so the level's can
                // be a whole full resolution pixel off the full resolution's (wrapped: -0.125 vs
                // 0.125), and its pixel `c` then covers full resolution pixels `2c + shift ..`
                let full_gt = full[0].tile_information().global_geo_transform;
                let level_origin = level[0]
                    .tile_information()
                    .global_geo_transform
                    .origin_coordinate();
                let shift = |level: f64, full: f64, pixel_size: f64| {
                    let pixels = (level - full) / pixel_size;
                    let shift = pixels.round() as isize;
                    // both lattices are pixel edges near 0, less than a level pixel apart
                    assert!(
                        (pixels - shift as f64).abs() < 1e-9 && shift.abs() < LEVEL,
                        "{name} {mode:?}: level origin {level} vs full resolution origin {full}"
                    );
                    shift
                };
                let shift_x = shift(
                    level_origin.x,
                    full_gt.origin_coordinate().x,
                    full_gt.x_pixel_size().get(),
                );
                let shift_y = shift(
                    level_origin.y,
                    full_gt.origin_coordinate().y,
                    full_gt.y_pixel_size().get(),
                );

                for row in level_spatial.y_min()..=level_spatial.y_max() {
                    for col in level_spatial.x_min()..=level_spatial.x_max() {
                        assert_eq!(
                            pixel_at(&level, row, col),
                            pixel_at(
                                &full,
                                LEVEL * row + LEVEL / 2 + shift_y,
                                LEVEL * col + LEVEL / 2 + shift_x
                            ),
                            "{name} {mode:?} at ({row}, {col})"
                        );
                    }
                }
            }
        }
    }

    async fn query_wrap_across_multiple_tile_columns(origin_x: f64) {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_wrap_multitile",
            MdDataset::wrapped(
                "md/wrap_0_360_multitile.nc",
                1440,
                4,
                (origin_x, 1.0, 0.25, -0.25),
                2,
            ),
        );

        // presented grid: world lon -180..180 (1440 columns at 0.25 deg), lat 0..-1 (4 rows)
        let spatial = GridBoundingBox2D::new_unchecked([-4, -720], [-1, 719]);
        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            spatial,
            time,
            BandSelection::first(),
        )
        .await;

        // 1440 presented columns span the seam at world lon 0, so they need four 512 px tile
        // columns: -2 and -1 for lon -180..-0.25, 0 and 1 for lon 0..180
        let mut xs: Vec<_> = tiles
            .iter()
            .map(|t| t.tile_information().global_tile_position().x())
            .collect();
        xs.sort_unstable();
        xs.dedup();
        assert_eq!(xs, [-2, -1, 0, 1], "expected four tile columns");

        // the tile lattice is the stored grid's own: its origin is a whole pixel off origin_x
        let lattice_x = tiles[0]
            .tile_information()
            .global_geo_transform
            .origin_coordinate()
            .x;
        let shift = ((lattice_x - origin_x) / 0.25).round() as isize;
        assert!(
            ((lattice_x - origin_x) / 0.25 - shift as f64).abs() < 1e-9,
            "{lattice_x}"
        );

        // value at world col c = t * 100_000 + row * 10 + stored col; world col c has its west
        // edge at lattice_x + 0.25 c, stored col s at origin_x + 0.25 s (mod 360°). Sample both
        // hemispheres, the seam column itself and the last column inside both extents
        for (row, col) in [
            (-4_isize, -720_isize),
            (-4, -1),
            (-4, 0),
            (-4, 1),
            (-4, 359),
            (-4, 360),
            (-4, 718),
        ] {
            let tile = tiles
                .iter()
                .find(|t| {
                    let b = t.tile_information().global_pixel_bounds();
                    b.y_min() <= row && row <= b.y_max() && b.x_min() <= col && col <= b.x_max()
                })
                .unwrap_or_else(|| panic!("no tile covers world ({row}, {col})"));
            let local = tile.tile_information().global_pixel_bounds().min_index();
            let stored_col = (col + shift).rem_euclid(1440);
            assert_eq!(
                grid_value(tile, (row - local.y()) as usize, (col - local.x()) as usize),
                stored_col as f32,
                "world col {col} of origin {origin_x}"
            );
        }
    }

    /// A wrapped dataset that stores latitudes ASCENDING (south-up) and is queried with a
    /// PARTIAL cell window inside one tile, i.e. a read advise whose `read_window_bounds`
    /// no longer covers a full tile. NEX-GDDP-CMIP6 has exactly this shape: south-up 0..360
    /// stored, a query that touches one tile column and one cell row.
    #[tokio::test]
    async fn test_query_wrap_south_up_partial_window() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_wrap_south_up_partial",
            // stored lon 0..360 at 0.25 deg (1440 cols), lat -1..0 ascending (stored row 0 = south)
            MdDataset::wrapped(
                "md/wrap_0_360_multitile.nc",
                1440,
                4,
                (0.0, -1.0, 0.25, 0.25),
                2,
            ),
        );

        // partial window: one row block (rows 0..3 = the full 4 stored row-equivalents) and a
        // cell column strip 100..257 entirely inside tile column 0
        let spatial = GridBoundingBox2D::new_unchecked([0, 100], [3, 257]);
        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            spatial,
            time,
            BandSelection::first(),
        )
        .await;

        assert_eq!(
            tiles.len(),
            1,
            "expected a single tile for the partial window"
        );
        for (row, col) in [(0, 100), (1, 157), (3, 257), (2, 200)] {
            let local = tiles[0]
                .tile_information()
                .global_pixel_bounds()
                .min_index();
            // stored row r = 3 - row (stored row 0 is the south edge), value = t*100000 + r*10 + col
            let expected = ((3 - row) * 10 + col) as f32;
            assert_eq!(
                grid_value(
                    &tiles[0],
                    (row - local.y()) as usize,
                    (col - local.x()) as usize
                ),
                expected,
                "value at tiling cell ({row}, {col})"
            );
        }
    }

    #[tokio::test]
    async fn test_query_cf_ascending_lat_flips() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_cf_minutes",
            MdDataset::ascending_lat_minutes(),
        );

        // the cf fixture stores latitudes ASCENDING (array row 0 = south); the tile must
        // be presented north-up: tile row 0 = lat -0.5 (array row 7), tile row 7 = array row 0
        let time = TimeInterval::new_unchecked(-2_208_988_800_000, -2_208_988_800_000 + 60_000);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first(),
        )
        .await;

        assert_eq!(tiles.len(), 1);
        let tile = &tiles[0];
        assert_eq!(tile.time.start().inner(), -2_208_988_800_000);
        assert_eq!(grid_value(tile, 0, 0), 70.0);
        assert_eq!(grid_value(tile, 0, 7), 77.0);
        assert_eq!(grid_value(tile, 7, 0), 0.0);
        assert_eq!(grid_value(tile, 7, 7), 7.0);
    }

    /// Packed netCDF (int16 plus CF `scale_factor`/`add_offset`) must hand the scale and
    /// offset on with the tile; without them the raw integers cannot be turned into values.
    #[tokio::test]
    async fn test_query_packed_array_carries_scale_and_offset() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_packed",
            MdDataset {
                // `packed.nc` stores latitudes ascending, like `cf_time_units_minutes.nc`
                files: vec![MdFile {
                    axis_mapping: vec![MdAxisMapping::Y, MdAxisMapping::X],
                    ..MdFile::of("md/packed.nc", "Band1", 0, 1)
                }],
                grid: (0.0, -8.0, 30.0, 1.0),
                width: 8,
                height: 8,
                wrap: false,
                time: None,
                bands: vec!["ndvi"],
            },
        );

        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            TimeInterval::new_instant(0).unwrap(),
            BandSelection::first(),
        )
        .await;

        assert_eq!(tiles.len(), 1);
        assert_eq!(tiles[0].properties.scale_option(), Some(0.5));
        assert_eq!(tiles[0].properties.offset_option(), Some(10.0));
    }

    #[tokio::test]
    async fn test_query_fixed_axis_variables() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(&mut exe_ctx, "md_bands", MdDataset::fixed_axis_variables());

        let time = TimeInterval::new_instant(0).unwrap();

        // one variable per fixed index on the band dimension, each on its own output band;
        // `grid_value` panics on an empty tile, so no gap tiles may appear here
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name.clone(),
            ts_grid_bounds(),
            time,
            BandSelection::new(vec![0, 1, 2, 3]).unwrap(),
        )
        .await;

        assert_eq!(tiles.len(), 4);
        for tile in &tiles {
            assert_eq!(grid_value(tile, 0, 0), tile.band as f32 * 100.0);
            assert_eq!(
                grid_value(tile, 7, 7),
                tile.band as f32 * 100.0 + (7 * 10 + 7) as f32
            );
        }

        // selecting only variable 2 reads exactly its fixed index
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::new_single(2),
        )
        .await;

        assert_eq!(tiles.len(), 1);
        let tile = &tiles[0];
        assert_eq!(tile.band, 2);
        assert_eq!(grid_value(tile, 0, 0), 200.0);
        assert_eq!(grid_value(tile, 7, 7), 200.0 + (7 * 10 + 7) as f32);
    }

    #[tokio::test]
    async fn test_query_mosaic_blends_spatial_pieces() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(&mut exe_ctx, "md_mosaic", MdDataset::mosaic_halves());

        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            TimeInterval::new_instant(EPOCH_2000).unwrap(),
            BandSelection::first(),
        )
        .await;

        // value = row * 10 + col; both halves are present, so no nodata (-9999) is left
        assert_eq!(value_at(&tiles, 0, 0), 0.0);
        assert_eq!(value_at(&tiles, 3, 3), 33.0);
        assert_eq!(value_at(&tiles, 3, 4), 34.0);
        assert_eq!(value_at(&tiles, 7, 7), 77.0);
    }

    /// The 8x16 global grid (lat 48..-48, lon -180..180 presented) in global pixel
    /// indices, where the lattice origin is (0, 0): rows -4..3, columns -8..7. The window
    /// straddles the tile lattice, so it is split over four tiles.
    fn pressure_level_grid_bounds() -> GridBoundingBox2D {
        GridBoundingBox2D::new_unchecked([-4, -8], [3, 7])
    }

    /// The value at global pixel `(row, col)`, looked up in whichever tile covers it.
    fn value_at(tiles: &[RasterTile2D<f32>], row: isize, col: isize) -> f32 {
        tiles
            .iter()
            .find_map(|tile| {
                let GridOrEmpty::Grid(grid) = &tile.grid_array else {
                    return None;
                };
                let origin = tile.tile_information().global_pixel_bounds().min_index();
                let (r, c) = (row - origin.y(), col - origin.x());
                let shape = grid.inner_grid.shape;
                let covered =
                    (0..shape.y() as isize).contains(&r) && (0..shape.x() as isize).contains(&c);
                covered.then(|| grid_value(tile, r as usize, c as usize))
            })
            .expect("pixel is not covered by any tile")
    }

    /// ERA5-shaped: one variable per pressure level (1000, 850, 500 hPa), each a `Fixed`
    /// slice of `(time, level, y, x)`, plus a `(time, y, x)` surface variable from the same
    /// file as band 3.
    #[tokio::test]
    async fn test_query_pressure_levels_and_surface() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();

        let mut files: Vec<MdFile> = (0..3_u32)
            .map(|level| MdFile {
                band: level,
                axis_mapping: vec![
                    MdAxisMapping::Time,
                    MdAxisMapping::Fixed {
                        index: i64::from(level),
                    },
                    MdAxisMapping::Y,
                    MdAxisMapping::X,
                ],
                ..MdFile::of("md/pressure_level_synthetic.nc", "temperature_3d", 0, 4)
            })
            .collect();
        files.push(MdFile {
            band: 3,
            ..MdFile::of("md/pressure_level_synthetic.nc", "temperature_2d", 0, 4)
        });
        let dataset = MdDataset {
            files,
            grid: (0.0, 48.0, 22.5, -12.0),
            width: 16,
            height: 8,
            wrap: true,
            time: Some((EPOCH_2000, DAY)),
            bands: vec![
                "temperature_3d 1000",
                "temperature_3d 850",
                "temperature_3d 500",
                "temperature_2d",
            ],
        };
        let name = add_md_dataset(&mut exe_ctx, "md_pressure_level", dataset);

        // time step 2, all four bands
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            pressure_level_grid_bounds(),
            TimeInterval::new_instant(EPOCH_2000 + 2 * DAY).unwrap(),
            BandSelection::first_n(4),
        )
        .await;

        assert_eq!(tiles.len(), 16, "four tiles per band");
        // levels: t * 10_000 + p * 1000 + stored row * 10 + stored col; surface:
        // t * 1000 + stored row * 10 + stored col. Global (-4, -8) is lat 48, lon -180, i.e.
        // stored (0, 8)
        for (band, base) in [(0, 20_000.0), (1, 21_000.0), (2, 22_000.0), (3, 2_000.0)] {
            let band_tiles: Vec<_> = tiles.iter().filter(|t| t.band == band).cloned().collect();
            assert_eq!(value_at(&band_tiles, -4, -8), base + 8.0, "band {band}");
            assert_eq!(value_at(&band_tiles, 3, 7), base + 77.0, "band {band}");
        }
    }

    #[test]
    fn out_of_range_requested_band_is_rejected() {
        // an index past the band count would otherwise reach `empty_tile`/`z_slices` as a
        // missing index and panic on `time_steps[global_z]`
        assert!(
            output_band_groups(4, &BandSelection::new_single(5)).is_err(),
            "band 5 of a 4-band dataset must be rejected"
        );
        assert!(output_band_groups(4, &BandSelection::new_single(3)).is_ok());
    }

    #[tokio::test]
    async fn test_query_variables_bands() {
        // explicit variable order -> band order: 0 = temperature (x1), 1 = precipitation (x2)
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_variables",
            MdDataset::one_array_per_band(
                "md/variables.nc",
                None,
                &[("temperature", 0), ("precipitation", 1)],
            ),
        );

        // slices t = 1, 2 (2 time steps) x bands [0, 1] x one spatial tile = 4 tiles
        let time = TimeInterval::new_unchecked(EPOCH_2000 + DAY, EPOCH_2000 + 3 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first_n(2),
        )
        .await;

        assert_eq!(tiles.len(), 4);
        let mut tiles = tiles;
        tiles.sort_by_key(|t| (t.band, t.time.start().inner()));
        for (i, tile) in tiles.iter().enumerate() {
            let b = (i / 2) as u32;
            let t = 1 + (i % 2) as i64;
            assert_eq!(tile.band, b);
            assert_eq!(
                tile.time,
                TimeInterval::new_unchecked(EPOCH_2000 + t * DAY, EPOCH_2000 + (t + 1) * DAY)
            );
            let multiplier = 1.0 + b as f32;
            assert_eq!(
                grid_value(tile, 3, 5),
                multiplier * (t * 100 + 35) as f32,
                "band {b}, slice {t}"
            );
            assert_eq!(
                grid_value(tile, 7, 7),
                multiplier * (t * 100 + 77) as f32,
                "band {b}, slice {t}"
            );
        }
    }

    #[tokio::test]
    async fn test_query_grouped_variables_bands() {
        // variables.nc with the data arrays inside the `analysis` subgroup:
        // auto-selected -> band 0 = cloud_area_fraction (x1), band 1 = precipitation (x2)
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let name = add_md_dataset(
            &mut exe_ctx,
            "md_grouped",
            MdDataset::one_array_per_band(
                "md/variables.nc",
                Some("analysis"),
                &[("cloud_area_fraction", 0), ("precipitation", 1)],
            ),
        );

        let time = TimeInterval::new_unchecked(EPOCH_2000 + DAY, EPOCH_2000 + 2 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first_n(2),
        )
        .await;

        // 1 time step x bands [0, 1] x one spatial tile = 2 tiles read from the subgroup
        assert_eq!(tiles.len(), 2);
        let mut tiles = tiles;
        tiles.sort_by_key(|t| t.band);
        for tile in &tiles {
            assert_eq!(
                tile.time,
                TimeInterval::new_unchecked(EPOCH_2000 + DAY, EPOCH_2000 + 2 * DAY)
            );
        }
        // auto-selected, name-sorted: band 0 = cloud_area_fraction (x3), band 1 = precipitation (x2)
        assert_eq!(tiles[0].band, 0);
        assert_eq!(tiles[1].band, 1);
        assert_eq!(grid_value(&tiles[0], 3, 5), 3.0 * (100 + 35) as f32);
        assert_eq!(grid_value(&tiles[0], 7, 7), 3.0 * (100 + 77) as f32);
        assert_eq!(grid_value(&tiles[1], 3, 5), 2.0 * (100 + 35) as f32);
        assert_eq!(grid_value(&tiles[1], 7, 7), 2.0 * (100 + 77) as f32);
    }

    // --- the output order: band fastest, space next, time slowest ---

    /// `band` before `space` is the bug the fix exists for: with several bands *and* several
    /// tiles the two orderings differ, and only this shape can tell them apart.
    #[tokio::test]
    async fn test_emits_band_inside_space() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        // the order does not depend on the values, so one array serves as both bands
        let mut spec = MdDataset::wrapped(
            "md/wrap_0_360_multitile.nc",
            1440,
            4,
            (0.0, 1.0, 0.25, -0.25),
            2,
        );
        spec.files.push(MdFile {
            band: 1,
            ..MdFile::of("md/wrap_0_360_multitile.nc", "temperature", 0, 2)
        });
        spec.bands = vec!["temperature", "temperature copy"];
        let name = add_md_dataset(&mut exe_ctx, "md_order_band_space", spec);

        // three tile columns, two time steps, two bands
        let spatial = GridBoundingBox2D::new_unchecked([-4, -720], [-1, 719]);
        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + 2 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            spatial,
            time,
            BandSelection::first_n(2),
        )
        .await;

        assert!(tiles.len() >= 6, "need several tiles, got {}", tiles.len());
        // group the emitted tiles into runs of identical (time, space); a correct stream has
        // one run per (time, space) holding every band, in band order
        let mut runs: Vec<((i64, isize, isize), Vec<u32>)> = Vec::new();
        for t in &tiles {
            let idx = t.tile_information().global_pixel_bounds().min_index();
            let key = (t.time.start().inner(), idx.y(), idx.x());
            match runs.last_mut() {
                Some((k, bands)) if *k == key => bands.push(t.band),
                _ => runs.push((key, vec![t.band])),
            }
        }
        for (key, bands) in &runs {
            let mut ascending = bands.clone();
            ascending.sort_unstable();
            assert_eq!(
                bands, &ascending,
                "the bands of one (time, tile) must be emitted together and in order,                  got {bands:?} at {key:?}"
            );
        }
        let keys: Vec<_> = runs.iter().map(|(k, _)| *k).collect();
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted, "(time, space) must be non-decreasing");
        assert_ne!(
            keys[0].0,
            keys[keys.len() - 1].0,
            "the fixture must span two time steps"
        );
    }

    /// Band order must follow the global z, not each file's local z (which restarts at every
    /// file boundary). Band 0 is split across two files at gz 4, band 1 is a single file.
    #[tokio::test]
    async fn test_emits_band_fastest_across_mismatched_file_splits() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let mut spec = MdDataset::daily_series("md/time_series_split_a.nc", 4);
        spec.files
            .push(MdFile::of("md/time_series_split_b.nc", "temperature", 4, 4));
        spec.files.push(MdFile {
            path: "md/variables.nc",
            array_name: "precipitation",
            group: None,
            band: 1,
            z_start: 0,
            slices: 8,
            axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X],
        });
        spec.bands = vec!["temperature", "precipitation"];
        let name = add_md_dataset(&mut exe_ctx, "md_order_mismatched_splits", spec);

        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + 8 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first_n(2),
        )
        .await;

        let keys: Vec<_> = tiles
            .iter()
            .map(|t| (t.time.start().inner(), t.band))
            .collect();
        let expected: Vec<_> = (0..8)
            .flat_map(|t| [0u32, 1].map(|b| (EPOCH_2000 + t * DAY, b)))
            .collect();
        assert_eq!(
            keys, expected,
            "band fastest, then time; a file boundary in one band only must not reorder the stream"
        );
        // band 0 crosses from file a to file b between t = 3 and t = 4
        for t in [3, 4] {
            assert_eq!(grid_value(&tiles[t * 2], 0, 0), (t * 1000) as f32, "t={t}");
        }
    }

    /// A z index no file covers is a gap-filled empty tile, and it belongs at its own time
    /// position - not appended after every real slice of the band.
    #[tokio::test]
    async fn test_emits_gap_at_its_time_position() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let mut spec = MdDataset::daily_series("md/time_series_split_a.nc", 2);
        // hole at gz 2: the two files cover 0..2 and 3..5
        spec.files
            .push(MdFile::of("md/time_series_split_b.nc", "temperature", 3, 2));
        let name = add_md_dataset(&mut exe_ctx, "md_order_gap", spec);

        let time = TimeInterval::new_unchecked(EPOCH_2000, EPOCH_2000 + 5 * DAY);
        let tiles = query_md_source(
            &exe_ctx,
            &query_ctx,
            name,
            ts_grid_bounds(),
            time,
            BandSelection::first(),
        )
        .await;

        let keys: Vec<_> = tiles
            .iter()
            .map(|t| (t.time.start().inner(), t.band))
            .collect();
        let expected: Vec<_> = (0..5).map(|t| (EPOCH_2000 + t * DAY, 0)).collect();
        assert_eq!(
            keys, expected,
            "the gap tile must sit at t=2, not after t=4"
        );
        assert!(
            tiles[2].grid_array.is_empty(),
            "the gap at gz 2 must be an empty tile"
        );
    }

    #[test]
    fn params_serde_round_trips() {
        let params: MdGdalSourceParameters = serde_json::from_str(r#"{"data": "ns:ds"}"#).unwrap();
        assert_eq!(
            params,
            MdGdalSourceParameters::new(NamedData::with_namespaced_name("ns", "ds"))
        );
        assert!(serde_json::to_value(params).is_ok());
    }
}
