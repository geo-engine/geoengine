use super::common;
use super::{
    StacClient, StacDataProvider, StacItemTime, StacProviderDataset, StacProviderS3Config,
    asset_probe,
    cache::{DatasetKey, StacQueryCache},
    coordinator::step_has_items,
    grid::{ProjectedStacGrid, StacGrid, StacGridCells},
};
use crate::error::Result;
use crate::util::format_stac_wgs84_bbox;
use crate::util::join_base_url_and_path;
use crate::util::retry::RetryPolicy;
use async_trait::async_trait;
use chrono::DateTime as ChronoDateTime;
use futures::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture, stream::BoxStream};
use geoengine_datatypes::dataset::DataId;
use geoengine_datatypes::operations::reproject::ReprojectClipped;
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, BandSelection, BoundingBox2D, CacheTtlSeconds, QueryRectangle,
    RasterQueryRectangle, RegularTimeDimension, SpatialPartition2D, SpatialResolution,
    TimeDimension, TimeInstance, TimeInterval, TimeStep, TimeStepIter, VectorQueryRectangle,
};
use geoengine_datatypes::raster::{GeoTransform, GridBoundingBox2D, GridIdx2D};
use geoengine_datatypes::spatial_reference::{
    CoordinateProjection, DefaultCoordinateProjector, SpatialReference, SpatialReferenceAuthority,
};
use geoengine_datatypes::util::NonZeroFiniteF64;
use geoengine_operators::engine::{
    FootprintDetail, MetaData, MetaDataProvider, RasterBandDescriptors, RasterResultDescriptor,
    TimeDescriptor, VectorResultDescriptor,
};
use geoengine_operators::mock::MockDatasetDataSourceLoadingInfo;
use geoengine_operators::source::gdal_worker_process::{
    ReadStatusListener, noop_read_status_listener,
};
use geoengine_operators::source::{
    FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters, GdalLoadingInfo,
    GdalRetryOptions, ItemFilter, LoadingInfoResolution, MultiBandGdalFootprints,
    MultiBandGdalLoadingInfo, MultiBandGdalLoadingInfoPart, MultiBandGdalLoadingInfoQueryRectangle,
    MultiBandGdalMetaData, MultiBandGdalMetaDataProvider, OgrSourceDataset, StepFootprint,
    TileFile,
};
use itertools::Itertools;
use stac::Item;
use std::collections::HashMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use tracing::debug;
use typed_floats::tf64::NonNaN;
use url::Url;

/// Multi-band raster metadata queried from a STAC provider.
#[derive(Debug, Clone)]
pub struct StacMultiBandMetaData {
    api_url: String,
    collection_name: String,
    s3_config: Option<StacProviderS3Config>,
    time_dimension: TimeDimension,
    dataset: StacProviderDataset,
    page_limit: i64,
    client: StacClient,
    cache_ttl_secs: Option<CacheTtlSeconds>,
    /// Shared query-result cache from the provider.
    query_cache: Arc<StacQueryCache>,
    /// Upper bound of STAC cell searches one loading info request runs in parallel.
    max_concurrent_cell_searches: NonZeroUsize,
    /// Upper bound of asset file headers one STAC search reads in parallel.
    max_concurrent_asset_probes: NonZeroUsize,
    item_time: StacItemTime,
    /// Whether the server answers `datetime_frequency` aggregations in the size asked for.
    datetime_frequency_aggregation: bool,
    /// The time of the datasets, from the provider definition or else the collection, see
    /// [`StacDataProvider::time_bounds`].
    time_bounds: Option<TimeInterval>,
    grid: StacGrid,
    asset_prober: asset_probe::AssetProber,
    /// The cloud cover filter of the items, from the item filter of the source; none for no
    /// filter and for 100 %
    cloud_cover_filter: Option<common::CloudCoverFilter>,
}

#[derive(Debug, Clone)]
enum StacQueryState {
    FirstPage {
        query_url: Url,
        query_params: Vec<(String, String)>,
    },
    NextPage {
        next_url: Url,
    },
    Finished,
}

/// Fetches one page of a STAC search, telling `listener` while the STAC API rate limits it.
async fn query_stac_item_collection(
    client: &StacClient,
    query_state: &StacQueryState,
    listener: &dyn ReadStatusListener,
) -> geoengine_operators::util::Result<(stac::ItemCollection, StacQueryState)> {
    let request_policy = RetryPolicy::new().stop_on_status(&[400, 404]);

    match query_state {
        StacQueryState::FirstPage {
            query_url,
            query_params,
        } => {
            debug!("STAC query first page with parameters: {:?}", query_params);

            let request_started = std::time::Instant::now();

            let request = client.get(query_url.clone()).query(query_params);
            let item_collection: stac::ItemCollection = client
                .execute_json(request, &request_policy, listener)
                .await
                .map_err(
                    |e| geoengine_operators::error::Error::QueryingProcessorFailed {
                        source: Box::new(e),
                    },
                )?;

            debug!(
                "STAC response received in {:?} s",
                request_started.elapsed().as_secs_f64()
            );

            let next_state = item_collection
                .links
                .iter()
                .find(|link| link.rel == "next")
                .and_then(|link| Url::parse(&link.href).ok())
                .map_or(StacQueryState::Finished, |next_url| {
                    StacQueryState::NextPage { next_url }
                });

            Ok((item_collection, next_state))
        }
        StacQueryState::NextPage { next_url } => {
            debug!("STAC query next page with url: {}", next_url);

            let request_started = std::time::Instant::now();

            let request = client.get(next_url.clone());
            let item_collection: stac::ItemCollection = client
                .execute_json(request, &request_policy, listener)
                .await
                .map_err(
                    |e| geoengine_operators::error::Error::QueryingProcessorFailed {
                        source: Box::new(e),
                    },
                )?;

            debug!(
                "STAC response received in {:?} s",
                request_started.elapsed().as_secs_f64()
            );

            let next_state = item_collection
                .links
                .iter()
                .find(|link| link.rel == "next")
                .and_then(|link| Url::parse(&link.href).ok())
                .map_or(StacQueryState::Finished, |next_url| {
                    StacQueryState::NextPage { next_url }
                });

            Ok((item_collection, next_state))
        }
        StacQueryState::Finished => {
            Err(geoengine_operators::error::Error::QueryingProcessorFailed {
                source: "no more STAC pages to query".into(),
            })
        }
    }
}

#[async_trait]
impl MultiBandGdalMetaData for StacMultiBandMetaData {
    async fn result_descriptor(&self) -> geoengine_operators::util::Result<RasterResultDescriptor> {
        let bands = RasterBandDescriptors::new(
            self.dataset
                .bands
                .iter()
                .map(|b| b.band_descriptor.clone())
                .collect(),
        )?;

        Ok(RasterResultDescriptor {
            data_type: self.dataset.data_type,
            spatial_reference: self.dataset.projection.into(),
            time: TimeDescriptor {
                bounds: self.time_bounds,
                dimension: self.time_dimension,
            },
            spatial_grid: self.dataset.spatial_grid,
            bands,
        })
    }

    async fn time_steps(
        &self,
        time: TimeInterval,
    ) -> geoengine_operators::util::Result<
        BoxStream<'static, geoengine_operators::util::Result<TimeInterval>>,
    > {
        // Regular layers expose every step, including steps without any assets.
        // Their time axis is defined by the provider, so no STAC search is needed.
        let time = stac_query_time_interval(time, self.time_dimension)?;
        Ok(futures::stream::iter(regular_time_steps(self.time_dimension, time)?).boxed())
    }

    async fn loading_info(
        &self,
        query: MultiBandGdalLoadingInfoQueryRectangle,
    ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfo> {
        let bounds = query.query_rectangle.spatial_bounds();
        let metadata = self.clone();
        Ok(self
            .chunks(query.query_rectangle.time_interval())?
            .and_then(move |chunk| {
                let metadata = metadata.clone();
                let listener = query.read_status_listener.clone();
                async move {
                    let cells = metadata.chunk_cells(bounds, chunk)?;
                    metadata
                        .files_part(bounds, cells, query.resolution, KnownSteps::new(), listener)
                        .await
                }
            })
            .boxed())
    }

    async fn footprints(
        &self,
        query: QueryRectangle<SpatialPartition2D, BandSelection>,
        detail: FootprintDetail,
    ) -> geoengine_operators::util::Result<MultiBandGdalFootprints> {
        let bounds = query.spatial_bounds();
        let bands = query.attributes().as_vec();
        let one_step_request = self.is_one_step(query.time_interval())?;
        let metadata = self.clone();
        Ok(self
            .chunks(query.time_interval())?
            .and_then(move |chunk| {
                let metadata = metadata.clone();
                let bands = bands.clone();
                async move {
                    let cells = metadata.chunk_cells(bounds, chunk)?;
                    if detail == FootprintDetail::TimeSteps
                        && let Some(has_data) = metadata.availability(bounds, &cells).await?
                    {
                        return Ok(cells
                            .time_steps
                            .into_iter()
                            .zip(has_data)
                            .map(|(time, has_data)| StepFootprint {
                                time,
                                // an aggregation tells no areas, so the one of the query
                                areas: if has_data { vec![bounds] } else { Vec::new() },
                            })
                            .collect());
                    }
                    let part = metadata
                        .footprint_files(bounds, cells, one_step_request)
                        .await?;
                    Ok(part.footprints(&bands))
                }
            })
            .boxed())
    }

    fn box_clone(&self) -> Box<dyn MultiBandGdalMetaData> {
        Box::new(self.clone())
    }
}

#[async_trait]
impl MetaDataProvider<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>
    for StacDataProvider
{
    async fn meta_data(
        &self,
        _id: &DataId,
    ) -> Result<
        Box<dyn MetaData<GdalLoadingInfo, RasterResultDescriptor, RasterQueryRectangle>>,
        geoengine_operators::error::Error,
    > {
        Err(geoengine_operators::error::Error::NotImplemented)
    }
}

#[async_trait]
impl MetaDataProvider<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>
    for StacDataProvider
{
    async fn meta_data(
        &self,
        _id: &DataId,
    ) -> Result<
        Box<dyn MetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>>,
        geoengine_operators::error::Error,
    > {
        Err(geoengine_operators::error::Error::NotImplemented)
    }
}

#[async_trait]
impl
    MetaDataProvider<MockDatasetDataSourceLoadingInfo, VectorResultDescriptor, VectorQueryRectangle>
    for StacDataProvider
{
    async fn meta_data(
        &self,
        _id: &DataId,
    ) -> Result<
        Box<
            dyn MetaData<
                    MockDatasetDataSourceLoadingInfo,
                    VectorResultDescriptor,
                    VectorQueryRectangle,
                >,
        >,
        geoengine_operators::error::Error,
    > {
        Err(geoengine_operators::error::Error::NotImplemented)
    }
}

/// The files of a span, split into its time steps by the step of each file. A search ends one
/// microsecond before the span's end (see [`common::closed_end`]), so no file of the next step is
/// among them.
fn files_per_step(
    time_dimension: TimeDimension,
    span: TimeInterval,
    files: &[StacTileFile],
) -> geoengine_operators::util::Result<Vec<(TimeInterval, Vec<StacTileFile>)>> {
    regular_time_steps(time_dimension, span)?
        .map(|step| {
            let step = step?;
            let step_files = files
                .iter()
                .filter(|file| file.file.time == step)
                .cloned()
                .collect();
            Ok((step, step_files))
        })
        .collect()
}

/// What a window search found, per cell and time step. The part of the loading info reads it
/// before the cache, so the searches it counted are all that run, whatever the cache keeps.
type KnownSteps = HashMap<(GridIdx2D, TimeInterval), Arc<Vec<StacTileFile>>>;

/// A chunk of a query: its time steps and the grid cells of its bounds.
struct ChunkCells {
    time: TimeInterval,
    time_steps: Vec<TimeInterval>,
    cell_bboxes: Vec<(GridIdx2D, BoundingBox2D)>,
    /// the search box of the view itself, for the aggregation of the calendar
    view_bbox: Option<BoundingBox2D>,
}

impl StacMultiBandMetaData {
    /// A long time range is answered one chunk at a time, each when the caller gets there. A
    /// query of one step, like a map tile's, fits into one chunk.
    fn chunks(
        &self,
        time: TimeInterval,
    ) -> geoengine_operators::util::Result<
        BoxStream<'static, geoengine_operators::util::Result<TimeInterval>>,
    > {
        let time = stac_query_time_interval(time, self.time_dimension)?;
        let metadata = self.clone();
        Ok(futures::stream::try_unfold(Some(time), move |rest| {
            let chunk = rest.map(|rest| metadata.first_chunk(rest)).transpose();
            async move { chunk }
        })
        .boxed())
    }

    /// Whether `time` is one step. Decided for the whole request, not for each of its chunks: a
    /// window that a chunk border cuts into parts of one step is still a window.
    fn is_one_step(&self, time: TimeInterval) -> geoengine_operators::util::Result<bool> {
        let time = stac_query_time_interval(time, self.time_dimension)?;
        Ok(regular_time_steps(self.time_dimension, time)?
            .take(2)
            .count()
            <= 1)
    }

    /// The time steps of `chunk` and the grid cells of `spatial_bounds`.
    fn chunk_cells(
        &self,
        spatial_bounds: SpatialPartition2D,
        chunk: TimeInterval,
    ) -> geoengine_operators::util::Result<ChunkCells> {
        let time_steps = regular_time_steps(self.time_dimension, chunk)?
            .collect::<geoengine_operators::util::Result<Vec<_>>>()?;
        let (grid, cells) = self.grid_cells(spatial_bounds)?;
        if cells.clone().next().is_none() {
            // queries outside the CRS area of use have no files
            return Ok(ChunkCells {
                time: chunk,
                time_steps,
                cell_bboxes: Vec::new(),
                view_bbox: None,
            });
        }
        Ok(ChunkCells {
            time: chunk,
            time_steps,
            view_bbox: grid.clip_cell_to_extent(spatial_bounds.as_bbox()),
            cell_bboxes: self.cell_bboxes(grid, cells)?,
        })
    }

    /// Which steps of `cells` have items, from one aggregation over the view, with no search.
    /// `None` if the server cannot tell it.
    async fn availability(
        &self,
        spatial_bounds: SpatialPartition2D,
        cells: &ChunkCells,
    ) -> geoengine_operators::util::Result<Option<Vec<bool>>> {
        let Some(view_bbox) = cells.view_bbox else {
            return Ok(None);
        };
        let Some(view_bbox) = stac_query_bbox(view_bbox, self.dataset.projection)? else {
            return Ok(None);
        };
        Ok(self
            .steps_with_items(
                &self.items_url()?,
                cells.time,
                &cells.time_steps,
                &cells.cell_bboxes,
                spatial_bounds,
                view_bbox,
            )
            .await)
    }

    /// The files of `cells` for their footprints. Unlike the files of a data query, the searches
    /// they need are limited by `max_footprint_searches`.
    async fn footprint_files(
        &self,
        spatial_bounds: SpatialPartition2D,
        cells: ChunkCells,
        one_step_request: bool,
    ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfoPart> {
        // Items with a time range are matched against the step a search asks for, so a search
        // over several steps cannot tell them apart; such items are searched step by step, like
        // a request of one step.
        let known = if one_step_request || self.item_time == StacItemTime::Range {
            // the hits counted here are the ones used, even if the cache drops them meanwhile
            let known = self
                .cached_steps(&cells.time_steps, &cells.cell_bboxes)
                .await;
            self.reject_too_many_searches(
                cells.time_steps.len() * cells.cell_bboxes.len() - known.len(),
            )?;
            known
        } else {
            self.prepare_window_search(
                &self.items_url()?,
                cells.time,
                cells.time_steps.len(),
                &cells.cell_bboxes,
            )
            .await?
        };
        // a footprint query has no listener for the rate limits of its searches
        self.files_part(
            spatial_bounds,
            cells,
            LoadingInfoResolution::Native,
            known,
            noop_read_status_listener(),
        )
        .await
    }

    /// The files of `cells`: each search of a step and cell that `known` does not answer goes
    /// through the cache.
    async fn files_part(
        &self,
        spatial_bounds: SpatialPartition2D,
        cells: ChunkCells,
        resolution: LoadingInfoResolution,
        known: KnownSteps,
        read_status_listener: Arc<dyn ReadStatusListener>,
    ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfoPart> {
        let items_url = self.items_url()?;

        // Searches are created lazily and are independent; the result is sorted and deduplicated below.
        let searches = cells
            .time_steps
            .iter()
            .copied()
            .cartesian_product(cells.cell_bboxes);
        let mut tile_files = futures::stream::iter(searches)
            .map(|(step, (cell, bbox))| {
                let found = known.get(&(cell, step)).cloned();
                let metadata = self.clone();
                let url = items_url.clone();
                let listener = read_status_listener.clone();
                async move {
                    // the window search found it, which the limit counted; the cache may not have kept it
                    if let Some(found) = found {
                        return Ok(found);
                    }
                    metadata
                        .query_cache
                        .clone()
                        .get_or_fetch(
                            metadata.dataset_key(),
                            cell,
                            step,
                            listener,
                            move |listener| async move {
                                metadata.search_bbox(url, bbox, step, &listener).await
                            },
                        )
                        .await
                }
            })
            .buffer_unordered(self.max_concurrent_cell_searches.get())
            .map_err(
                |error| geoengine_operators::error::Error::QueryingProcessorFailed {
                    source: Box::new(error),
                },
            )
            .try_fold(Vec::new(), |mut files, output| async move {
                files.extend(output.iter().cloned());
                Ok(files)
            })
            .await?;

        tile_files.retain(|file| {
            cells.time.intersects(&file.file.time)
                && file.file.spatial_partition.intersects(&spatial_bounds)
        });
        let tile_files = self.select_files(tile_files, resolution);

        Ok(MultiBandGdalLoadingInfoPart::new(
            cells.time_steps,
            tile_files,
            self.cache_ttl_secs,
        ))
    }

    fn items_url(&self) -> geoengine_operators::util::Result<Url> {
        let base_url = Url::from_str(&self.api_url).map_err(|e| {
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: format!("invalid STAC API URL: {e}"),
            }
        })?;
        join_base_url_and_path(
            &base_url,
            &format!("collections/{}/items", self.collection_name),
        )
        .map_err(
            |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: format!("could not construct STAC items URL: {e}"),
            },
        )
    }

    /// Sorts the found files, keeps one resolution per item and band for `resolution`, and
    /// removes duplicates.
    fn select_files(
        &self,
        mut tile_files: Vec<StacTileFile>,
        resolution: LoadingInfoResolution,
    ) -> Vec<TileFile> {
        tile_files.sort_by(|left, right| {
            StacTileIdentity::from(&left.file).cmp(&StacTileIdentity::from(&right.file))
        });
        // Selection comes first: it keeps one resolution per item, so a file that another item
        // shares must still be there for each of them.
        let mut tile_files = if self
            .dataset
            .bands
            .iter()
            .any(|band| !band.coarser_assets.is_empty())
        {
            let level = match resolution {
                LoadingInfoResolution::Native => NonZeroU32::MIN,
                LoadingInfoResolution::OverviewLevel(level) => level,
            };
            select_file_resolution(tile_files, level)
        } else {
            tile_files.into_iter().map(|file| file.file).collect()
        };
        dedup_tile_files(&mut tile_files);
        tile_files
    }

    /// Create metadata for a dataset using the provider's shared client and cache.
    pub fn new(provider: &StacDataProvider, dataset: StacProviderDataset) -> Self {
        Self {
            api_url: provider.api_url.clone(),
            collection_name: provider.collection_name.clone(),
            s3_config: provider.s3_config.clone(),
            time_dimension: provider.time_dimension,
            dataset,
            page_limit: provider.page_limit,
            client: provider.client.clone(),
            cache_ttl_secs: provider.cache_ttl_secs,
            query_cache: provider.query_cache.clone(),
            max_concurrent_cell_searches: provider.max_concurrent_cell_searches,
            datetime_frequency_aggregation: provider.datetime_frequency_aggregation,
            time_bounds: provider.time_bounds,
            max_concurrent_asset_probes: provider.max_concurrent_asset_probes,
            item_time: provider.item_time,
            grid: provider.grid,
            asset_prober: provider.asset_prober.clone(),
            cloud_cover_filter: None,
        }
    }

    /// The key of the dataset and its item filter in the query cache.
    fn dataset_key(&self) -> DatasetKey {
        self.query_cache.dataset_key(
            self.dataset.clone(),
            self.cloud_cover_filter.as_ref().map(|filter| filter.max),
        )
    }

    /// Estimate the metadata cache weight of a complete query result, in bytes.
    pub fn cache_weight(files: &[StacTileFile]) -> usize {
        super::cache::result_bytes(files)
    }

    /// Projects the dataset area of use and selects all grid cells touching the query.
    fn grid_cells(
        &self,
        spatial_bounds: SpatialPartition2D,
    ) -> geoengine_operators::util::Result<(ProjectedStacGrid, StacGridCells)> {
        let projected_extent = self
            .dataset
            .projection
            .area_of_use_projected::<geoengine_datatypes::primitives::BoundingBox2D>()
            .map_err(
                |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!("could not get STAC CRS projected area of use: {e}"),
                },
            )?;

        let grid = self.grid.for_extent(projected_extent).map_err(|reason| {
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: reason.to_owned(),
            }
        })?;
        let cells = grid
            .cells_for_bbox(spatial_bounds.as_bbox())
            .map_err(
                |reason| geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: reason.to_owned(),
                },
            )?;

        Ok((grid, cells))
    }

    /// The search boxes of the cells in WGS84. They do not depend on the time step, so they are
    /// projected once.
    fn cell_bboxes(
        &self,
        grid: ProjectedStacGrid,
        cells: StacGridCells,
    ) -> geoengine_operators::util::Result<Vec<(GridIdx2D, BoundingBox2D)>> {
        let mut cell_bboxes = Vec::new();
        for cell in cells {
            let Some(clipped) = grid.clip_cell_to_extent(cell.bbox) else {
                continue;
            };
            let Some(bbox) = stac_query_bbox(clipped, self.dataset.projection)? else {
                continue;
            };
            cell_bboxes.push((cell.index, bbox));
        }
        Ok(cell_bboxes)
    }

    /// Searches the steps of a part of a window that are not known yet, refuses a window that
    /// needs too many searches, and returns what is known of each cell and step. It also fills the
    /// cache for later requests.
    ///
    /// Not called for a request of one time step, nor for items with a time range. That has no window to prepare: it runs the
    /// searches the map tiles of that step run, with the same cache entries. It is only limited
    /// by the searches it still needs, see `cached_steps`.
    async fn prepare_window_search(
        &self,
        items_url: &Url,
        time_interval: TimeInterval,
        number_of_steps: usize,
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
    ) -> geoengine_operators::util::Result<KnownSteps> {
        if !self.query_cache.stores_results() {
            // Without a cache the loading info searches every step of every cell, one by one.
            // These are the searches the limit has to count.
            self.reject_too_many_searches(number_of_steps * cell_bboxes.len())?;
            return Ok(KnownSteps::new());
        }
        self.search_missing_steps(items_url, time_interval, cell_bboxes)
            .await
    }

    /// For each step whether an item of the view's cells lies in the view, from the cache alone:
    /// `None` unless every cell and step is cached, e.g. because the map has loaded the view.
    async fn cached_steps_with_items(
        &self,
        time_steps: &[TimeInterval],
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
        spatial_bounds: SpatialPartition2D,
    ) -> Option<Vec<bool>> {
        let dataset_key = self.dataset_key();
        let mut has_data = Vec::with_capacity(time_steps.len());
        for step in time_steps {
            let mut step_has_data = false;
            for (cell, _) in cell_bboxes {
                let files = self.query_cache.get(dataset_key, *cell, *step).await?;
                // the files of this step, matched like in `files_per_step`
                step_has_data |= files.iter().any(|file| {
                    file.file.time == *step
                        && file.file.spatial_partition.intersects(&spatial_bounds)
                });
            }
            has_data.push(step_has_data);
        }
        Some(has_data)
    }

    /// For each step whether an item lies in the view, from the cache or else from one aggregation
    /// over the view's search box `view_bbox`, if the server can tell. Nothing is searched. A step
    /// without items is empty for every cell inside that box, so it is stored as such for them,
    /// unless they are so many that storing them would flood the cache.
    async fn steps_with_items(
        &self,
        items_url: &Url,
        time_interval: TimeInterval,
        time_steps: &[TimeInterval],
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
        spatial_bounds: SpatialPartition2D,
        view_bbox: BoundingBox2D,
    ) -> Option<Vec<bool>> {
        // what is cached already needs no request at all, not even the aggregation
        if let Some(has_data) = self
            .cached_steps_with_items(time_steps, cell_bboxes, spatial_bounds)
            .await
        {
            return Some(has_data);
        }
        let TimeDimension::Regular(regular) = self.time_dimension else {
            return None;
        };
        // the whole chunk, so that the parts of a window share one aggregation
        let chunk = self
            .chunk_dimension(regular)
            .intersecting_intervals(time_interval)
            .ok()?
            .next()
            .unwrap_or(time_interval);
        let dataset_key = self.dataset_key();
        let with_items = self
            .query_cache
            .get_or_aggregate(
                dataset_key,
                view_bbox,
                chunk,
                self.intervals_with_items(items_url, regular.step, chunk, view_bbox),
            )
            .await?;
        let inside: Vec<_> = cell_bboxes
            .iter()
            .filter(|(_, bbox)| view_bbox.contains_bbox(bbox))
            .copied()
            .collect();
        if inside.len() <= self.query_cache.max_footprint_searches() {
            self.store_empty_steps(dataset_key, time_steps, &with_items, &inside)
                .await;
        }
        Some(
            time_steps
                .iter()
                .map(|step| step_has_items(*step, &with_items))
                .collect(),
        )
    }

    /// The intervals of `range` with at least one item in the search box `bbox` (WGS84), if the
    /// provider says that its server can tell.
    fn intervals_with_items(
        &self,
        items_url: &Url,
        step: TimeStep,
        range: TimeInterval,
        bbox: BoundingBox2D,
    ) -> BoxFuture<'static, Option<Vec<TimeInterval>>> {
        // An aggregation counts an item at its `datetime`, for items with a time range their start.
        // A step without one is stored as empty, so an item must lie within one time step.
        // shortcut: a source whose items are longer than a step, like the 10-day composites of
        // Sentinel-3 SYN V10 on daily steps, must not set `datetime_frequency_aggregation`;
        // `item_time_and_z_index` rejects such an item. A shorter item that crosses the border of
        // a step, like 4 of 87 orbit passes of Sentinel-3 SYN VGP in three days (measured
        // 2026-12-03), is not rejected: its part in the later step reads as empty where no other
        // item starts. Upgrade by marking the steps of an item's whole range if that matters.
        let request = self
            .datetime_frequency_aggregation
            .then(|| items_url.join("aggregate").ok())
            .flatten()
            .map(|aggregate_url| (self.client.clone(), aggregate_url));
        // the aggregation counts the same items as the searches
        let filter_params =
            common::CloudCoverFilter::query_params(self.cloud_cover_filter.as_ref());
        async move {
            let (client, aggregate_url) = request?;
            client
                .datetime_frequency(aggregate_url, bbox, range, step, filter_params)
                .await
        }
        .boxed()
    }

    /// Stores a complete, empty result for every cell and each step without items. These steps
    /// need no search, neither now nor for the map tiles that read them later.
    async fn store_empty_steps(
        &self,
        dataset_key: DatasetKey,
        steps: &[TimeInterval],
        intervals_with_items: &[TimeInterval],
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
    ) {
        for step in steps
            .iter()
            .filter(|step| !step_has_items(**step, intervals_with_items))
        {
            for (cell, _) in cell_bboxes {
                if !self.query_cache.contains(dataset_key, *cell, *step) {
                    self.query_cache
                        .insert(dataset_key, *cell, *step, Vec::new())
                        .await;
                }
            }
        }
    }

    /// The time steps of one search: `search_chunk_steps` steps, aligned to the same origin.
    fn chunk_dimension(&self, regular: RegularTimeDimension) -> RegularTimeDimension {
        RegularTimeDimension::new(
            regular.origin,
            TimeStep {
                granularity: regular.step.granularity,
                step: regular
                    .step
                    .step
                    .saturating_mul(self.query_cache.search_chunk_steps().get()),
            },
        )
    }

    /// The first chunk of a time range and the rest of it, so that a long range is answered part
    /// by part, for data as for footprints. A range inside one chunk has no rest.
    fn first_chunk(
        &self,
        time_interval: TimeInterval,
    ) -> geoengine_operators::util::Result<(TimeInterval, Option<TimeInterval>)> {
        let TimeDimension::Regular(regular) = self.time_dimension else {
            return Ok((time_interval, None));
        };
        let Some(first) = self
            .chunk_dimension(regular)
            .intersecting_intervals(time_interval)?
            .next()
        else {
            return Ok((time_interval, None));
        };
        if first.end() >= time_interval.end() {
            return Ok((time_interval, None));
        }
        Ok((
            TimeInterval::new(time_interval.start(), first.end())?,
            Some(TimeInterval::new(first.end(), time_interval.end())?),
        ))
    }

    /// What the cache holds for each cell and step. Every other cell and step needs a search. A
    /// request of one time step counts these, so the coverage of a date costs nothing where its
    /// map tiles were loaded, and a view that nobody has looked at cannot use up the rate limit of
    /// the STAC server with one request.
    async fn cached_steps(
        &self,
        time_steps: &[TimeInterval],
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
    ) -> KnownSteps {
        let dataset_key = self.dataset_key();
        let mut known = KnownSteps::new();
        for (step, (cell, _)) in time_steps.iter().cartesian_product(cell_bboxes) {
            if let Some(files) = self.query_cache.get(dataset_key, *cell, *step).await {
                known.insert((*cell, *step), files);
            }
        }
        known
    }

    /// The limit counts the searches of one part (one chunk of `search_chunk_steps` steps), not of
    /// the whole request. The whole request is bounded by its number of time steps.
    fn reject_too_many_searches(&self, searches: usize) -> geoengine_operators::util::Result<()> {
        let limit = self.query_cache.max_footprint_searches();
        if searches > limit {
            return Err(geoengine_operators::error::Error::FootprintQueryTooLarge {
                searches,
                limit,
            });
        }
        Ok(())
    }

    /// Finds the files of every cell and step of one part of a time window with at most one search
    /// per cell. The part lies in one chunk of `search_chunk_steps` steps (see `first_chunk`), and
    /// the whole chunk is looked at, so that requests for different parts of it share their
    /// searches. A cell whose steps are all cached costs no request; otherwise only the span from
    /// its first to its last missing step is searched.
    ///
    /// What is found is returned, not only cached: the cache may refuse or drop an entry, and the
    /// loading info would then search that step again, which the limit did not count.
    async fn search_missing_steps(
        &self,
        items_url: &Url,
        time_interval: TimeInterval,
        cell_bboxes: &[(GridIdx2D, BoundingBox2D)],
    ) -> geoengine_operators::util::Result<KnownSteps> {
        let mut known = KnownSteps::new();
        let TimeDimension::Regular(regular) = self.time_dimension else {
            return Ok(known);
        };
        let Some(chunk) = self
            .chunk_dimension(regular)
            .intersecting_intervals(time_interval)?
            .next()
        else {
            return Ok(known);
        };
        let dataset_key = self.dataset_key();
        let steps = regular_time_steps(self.time_dimension, chunk)?
            .collect::<geoengine_operators::util::Result<Vec<_>>>()?;

        known.extend(self.cached_steps(&steps, cell_bboxes).await);
        // A warm view needs no request at all, not even the one that plans the searches.
        if known.len() == steps.len() * cell_bboxes.len() {
            return Ok(known);
        }

        // More cells than the limit of searches are not planned: storing their empty steps would
        // flood the cache, as in `steps_with_items`, and the window is most likely refused below.
        if cell_bboxes.len() <= self.query_cache.max_footprint_searches()
            // over the union of the cells, so that an interval without items is empty for every cell
            && let Some(union) = cell_bboxes
                .iter()
                .map(|(_, bbox)| *bbox)
                .reduce(|union, bbox| union.union(&bbox))
            && let Some(with_items) = self
                .intervals_with_items(items_url, regular.step, chunk, union)
                .await
        {
            self.store_empty_steps(dataset_key, &steps, &with_items, cell_bboxes)
                .await;
            let empty = Arc::new(Vec::new());
            for step in steps
                .iter()
                .filter(|step| !step_has_items(**step, &with_items))
            {
                for (cell, _) in cell_bboxes {
                    known.entry((*cell, *step)).or_insert_with(|| empty.clone());
                }
            }
        }

        let mut searches = Vec::new();
        for (cell, bbox) in cell_bboxes.iter().copied() {
            let missing = steps
                .iter()
                .filter(|step| !known.contains_key(&(cell, **step)))
                .collect::<Vec<_>>();
            if let (Some(first), Some(last)) = (missing.first(), missing.last()) {
                let span = TimeInterval::new(first.start(), last.end())?;
                searches.push((cell, bbox, span, first == last));
            }
        }

        self.reject_too_many_searches(searches.len())?;
        known.extend(self.search_spans(items_url, dataset_key, searches).await?);
        Ok(known)
    }

    /// Runs the searches of spans of missing steps, each for one cell, stores their results per
    /// step and returns them.
    async fn search_spans(
        &self,
        items_url: &Url,
        dataset_key: DatasetKey,
        searches: Vec<(GridIdx2D, BoundingBox2D, TimeInterval, bool)>,
    ) -> geoengine_operators::util::Result<KnownSteps> {
        let found = futures::stream::iter(searches)
            .map(|(cell, bbox, span, single_step)| {
                let metadata = self.clone();
                let url = items_url.clone();
                let cache = self.query_cache.clone();
                async move {
                    if single_step {
                        // The span is the step itself, so the normal step entry is the shared search.
                        // A map tile for the same step joins it.
                        let files = cache
                            .get_or_fetch(
                                metadata.dataset_key(),
                                cell,
                                span,
                                noop_read_status_listener(),
                                move |listener| async move {
                                    metadata.search_bbox(url, bbox, span, &listener).await
                                },
                            )
                            .await?;
                        return Ok(vec![((cell, span), files)]);
                    }
                    let time_dimension = metadata.time_dimension;
                    // The entry for the span only makes concurrent callers share one search; its
                    // result is the span's files, which every caller splits into steps itself.
                    let result = cache
                        .get_or_fetch(
                            metadata.dataset_key(),
                            cell,
                            span,
                            noop_read_status_listener(),
                            move |listener| async move {
                                let files =
                                    metadata.search_bbox(url, bbox, span, &listener).await?;
                                for (step, step_files) in
                                    files_per_step(time_dimension, span, &files)?
                                {
                                    metadata
                                        .query_cache
                                        .insert(dataset_key, cell, step, step_files)
                                        .await;
                                }
                                Ok(files)
                            },
                        )
                        .await;
                    // Only the step entries count: a stale marker must not hide evicted steps.
                    cache.remove(dataset_key, cell, span).await;
                    let files = result?;
                    files_per_step(time_dimension, span, &files)
                        .map_err(Arc::new)
                        .map(|steps| {
                            steps
                                .into_iter()
                                .map(|(step, step_files)| ((cell, step), Arc::new(step_files)))
                                .collect::<Vec<_>>()
                        })
                }
            })
            .buffer_unordered(self.max_concurrent_cell_searches.get())
            .map_err(
                |error| geoengine_operators::error::Error::QueryingProcessorFailed {
                    source: Box::new(error),
                },
            )
            .try_collect::<Vec<_>>()
            .await?;

        Ok(found.into_iter().flatten().collect())
    }

    /// Search a WGS84 bounding box for a time interval, following all result pages.
    ///
    /// Pagination must finish before this result enters the cache, so failed
    /// pages never publish partial tile files.
    pub async fn search_bbox(
        &self,
        items_url: Url,
        bbox: geoengine_datatypes::primitives::BoundingBox2D,
        time_interval: TimeInterval,
        read_status_listener: &Arc<dyn ReadStatusListener>,
    ) -> geoengine_operators::util::Result<Vec<StacTileFile>> {
        let mut files = Vec::new();
        let mut unprobed_assets = Vec::new();
        let mut state = StacQueryState::FirstPage {
            query_url: items_url,
            query_params: self.create_stac_query_params(bbox, time_interval)?,
        };

        while !matches!(state, StacQueryState::Finished) {
            let (collection, next_state) =
                query_stac_item_collection(&self.client, &state, read_status_listener.as_ref())
                    .await?;

            for item in collection.items {
                self.collect_stac_item(
                    &item,
                    Some(time_interval),
                    &mut files,
                    &mut unprobed_assets,
                )
                .map_err(|error| {
                    geoengine_operators::error::Error::LoadingInfo {
                        source: Box::new(error),
                    }
                })?;
            }
            state = next_state;
        }

        let probed_assets = unprobed_assets.len();
        self.add_probed_assets(unprobed_assets, &mut files, read_status_listener)
            .await?;
        debug!(
            dataset = %self.dataset.name,
            %bbox,
            ?time_interval,
            probed_assets,
            tile_files = files.len(),
            "STAC search finished"
        );

        Ok(files)
    }

    fn create_stac_query_params(
        &self,
        bbox: geoengine_datatypes::primitives::BoundingBox2D,
        time_interval: TimeInterval,
    ) -> geoengine_operators::util::Result<Vec<(String, String)>> {
        let time_start = time_interval.start();
        let time_end = common::closed_end(time_interval);

        let query_params = vec![
            ("bbox".to_owned(), format_stac_wgs84_bbox(bbox)),
            (
                "datetime".to_owned(),
                format!(
                    "{}/{}",
                    time_start
                        .as_date_time()
                        .ok_or_else(|| {
                            geoengine_operators::error::Error::InvalidDataProviderConfig {
                                reason: "query time start is not representable as a datetime"
                                    .to_owned(),
                            }
                        })?
                        .to_datetime_string_with_millis(),
                    time_end.ok_or_else(|| {
                        geoengine_operators::error::Error::InvalidDataProviderConfig {
                            reason: "query time end is not representable as a datetime".to_owned(),
                        }
                    })?,
                ),
            ),
            ("limit".to_owned(), self.page_limit.to_string()),
            (
                "fields".to_owned(),
                common::CloudCoverFilter::item_fields(self.cloud_cover_filter.as_ref()),
            ),
        ];

        Ok([
            query_params,
            common::CloudCoverFilter::query_params(self.cloud_cover_filter.as_ref()),
        ]
        .concat())
    }

    /// Append matching assets from a STAC item to the dataset's tile file list.
    ///
    /// Assets whose grid metadata must be read from their file header, such as `NetCDF` assets
    /// without `proj:transform`, are skipped; [`Self::search_bbox`] probes them.
    pub fn process_stac_item(&self, item: &Item, files: &mut Vec<StacTileFile>) -> Result<()> {
        self.collect_stac_item(item, None, files, &mut Vec::new())
    }

    /// Append the tiles of an item for the layer time step `step`, which the item time range
    /// is compared with for [`StacItemTime::Range`]. Assets that need a header probe are
    /// collected in `unprobed_assets`.
    fn collect_stac_item(
        &self,
        item: &Item,
        step: Option<TimeInterval>,
        files: &mut Vec<StacTileFile>,
        unprobed_assets: &mut Vec<UnprobedAsset>,
    ) -> Result<()> {
        // the server filters by the cloud cover, unless it ignores the filter
        if let Some(filter) = &self.cloud_cover_filter
            && !filter.admits(item)
        {
            debug!(
                item = %item.id,
                property = %filter.property,
                max = %filter.max,
                "Skipping STAC item above the maximum cloud cover or without one"
            );
            return Ok(());
        }

        let Some((time, z_index)) = self.item_time_and_z_index(item, step)? else {
            return Ok(());
        };

        let item_context = StacItemContext {
            item,
            id: item.id.as_str().into(),
            epsg: common::epsg_code_from_item(item, common::StacExtensionMajorVersion::V2),
            time,
            z_index,
        };
        let mut item_files = Vec::new();
        for asset in item.assets.values() {
            self.process_stac_asset(&item_context, asset, &mut item_files, unprobed_assets)?;
        }
        files.extend(item_files.into_iter().map(|(factor, file)| StacTileFile {
            item_id: item_context.id.clone(),
            factor,
            file,
        }));

        Ok(())
    }

    fn item_time_and_z_index(
        &self,
        item: &Item,
        step: Option<TimeInterval>,
    ) -> Result<Option<(TimeInterval, i64)>> {
        if item.version != stac::Version::v1_1_0 {
            tracing::warn!(
                "Skipping STAC item with unsupported version: {:?}",
                item.version
            );
            return Ok(None);
        }

        let item_range = match (
            self.item_time,
            step,
            item.properties.start_datetime,
            item.properties.end_datetime,
        ) {
            (StacItemTime::Range, Some(step), Some(start), Some(end)) => Some((step, start, end)),
            _ => None,
        };

        let Some(item_datetime) = item
            .properties
            .datetime
            .or(item_range.map(|(_, start, _)| start))
        else {
            tracing::warn!("Skipping STAC item without datetime: {}", item.id);
            return Ok(None);
        };

        let z_index = item
            .properties
            .updated
            .as_deref()
            .and_then(|updated| ChronoDateTime::parse_from_rfc3339(updated).ok())
            .map_or_else(
                || item_datetime.timestamp_millis(),
                |updated| updated.timestamp_millis(),
            );

        if let Some((step, start, end)) = item_range {
            // the item belongs to every step its closed range overlaps
            let invalid =
                |reason: String| geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!("STAC item {} has an invalid time range: {reason}", item.id),
                };
            let range = TimeInterval::new(
                TimeInstance::from_millis(start.timestamp_millis())
                    .map_err(|e| invalid(e.to_string()))?,
                common::half_open_end(end.timestamp_millis())
                    .ok_or_else(|| invalid("its end is too late".to_owned()))?,
            )
            .map_err(|e| invalid(e.to_string()))?;
            // An aggregation counts an item only in the step of its start, so the later steps of
            // such an item would read as empty.
            let item_ms = end.timestamp_millis() - start.timestamp_millis();
            let invalid_config =
                |reason| geoengine_operators::error::Error::InvalidDataProviderConfig { reason };
            if self.datetime_frequency_aggregation
                && u64::try_from(item_ms).is_ok_and(|item_ms| item_ms > step.duration_ms())
            {
                return Err(invalid_config(format!(
                    "STAC item {} covers more than one time step, so \
                     `datetimeFrequencyAggregation` must not be set for its source",
                    item.id
                ))
                .into());
            }
            return Ok(range.intersects(&step).then_some((step, z_index)));
        }

        let item_time =
            TimeInstance::from_millis(item_datetime.timestamp_millis()).map_err(|e| {
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!("could not convert STAC item datetime to Geo Engine time: {e}"),
                }
            })?;

        // Shared with the STAC harvester so both produce identical intervals.
        let time =
            common::snap_time_interval(item_time, &self.time_dimension).ok_or_else(|| {
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: "could not snap STAC item datetime to configured time dimension"
                        .to_owned(),
                }
            })?;

        Ok(Some((time, z_index)))
    }

    /// How many times coarser than the dataset an asset of this resolution is, if the dataset
    /// reads such assets: 1 for its own resolution, or the factor of a coarser asset.
    fn asset_factor(&self, resolution: SpatialResolution) -> Option<NonZeroU32> {
        let factor =
            resolution.integer_multiple_of(self.dataset.spatial_grid.spatial_resolution())?;
        (factor.get() == 1
            || self.dataset.bands.iter().any(|band| {
                band.coarser_assets
                    .iter()
                    .any(|coarser| coarser.factor == factor)
            }))
        .then_some(factor)
    }

    /// The asset band a dataset band reads at this factor: the native asset, or a coarser
    /// asset of the same band.
    fn asset_band(
        dataset_band: &super::StacProviderDatasetBand,
        factor: NonZeroU32,
    ) -> Option<&super::StacAssetBand> {
        if factor.get() == 1 {
            return Some(&dataset_band.asset_band);
        }
        dataset_band
            .coarser_assets
            .iter()
            .find(|coarser| coarser.factor == factor)
            .map(|coarser| &coarser.asset_band)
    }

    fn process_stac_asset(
        &self,
        item: &StacItemContext<'_>,
        asset: &stac::Asset,
        files: &mut Vec<(NonZeroU32, TileFile)>,
        unprobed_assets: &mut Vec<UnprobedAsset>,
    ) -> Result<()> {
        let metadata = common::AssetGridMetadata::from_asset_or_item(asset, item.item, item.epsg);
        let common::AssetGridMetadata {
            data_type,
            epsg: asset_epsg,
            geo_transform,
            shape,
        } = metadata;

        if metadata.needs_header_probe(asset) {
            // complete the missing metadata from the file header, unless the known metadata
            // already excludes the asset from this dataset
            if data_type.is_none_or(|data_type| data_type == self.dataset.data_type)
                && asset_epsg.is_none_or(|epsg| self.is_dataset_projection(epsg))
                && self.is_dataset_asset(asset)
            {
                unprobed_assets.push(UnprobedAsset {
                    file_path: asset_file_path(&asset.href)?,
                    item_id: item.id.clone(),
                    asset: asset.clone(),
                    asset_epsg,
                    time: item.time,
                    z_index: item.z_index,
                });
            }
            return Ok(());
        }

        if data_type != Some(self.dataset.data_type) {
            return Ok(());
        }

        let Some(asset_epsg) = asset_epsg else {
            return Ok(());
        };

        if !self.is_dataset_projection(asset_epsg) {
            return Ok(());
        }

        let Some(geo_transform) = geo_transform else {
            tracing::warn!(
                "Skipping asset with href {} due to missing geo transform",
                asset.href
            );
            return Ok(());
        };

        let Some((height, width)) = shape else {
            tracing::warn!(
                "Skipping asset with href {} due to missing projection shape",
                asset.href
            );
            return Ok(());
        };
        let (Some(height), Some(width)) = (NonZeroUsize::new(height), NonZeroUsize::new(width))
        else {
            return Err(
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!(
                        "STAC asset {} has an empty projection shape ({height}, {width})",
                        asset.href
                    ),
                }
                .into(),
            );
        };

        self.push_asset_tiles(
            asset,
            AssetGrid {
                geo_transform,
                width,
                height,
                no_data_value: None,
            },
            item.time,
            item.z_index,
            files,
        )
    }

    fn is_dataset_projection(&self, epsg: u32) -> bool {
        SpatialReference::new(SpatialReferenceAuthority::Epsg, epsg) == self.dataset.projection
    }

    /// Whether a band of the dataset reads the asset, natively or as a coarser asset, so assets
    /// that no band uses are not probed.
    fn is_dataset_asset(&self, asset: &stac::Asset) -> bool {
        asset.title.as_deref().is_some_and(|title| {
            self.dataset.bands.iter().any(|band| {
                band.asset_band.asset_title == title
                    || band
                        .coarser_assets
                        .iter()
                        .any(|coarser| coarser.asset_band.asset_title == title)
            })
        })
    }

    /// Read the headers of the assets that lack grid metadata and append their tiles.
    ///
    /// Each file is read once, however many items, steps or bands refer to it. A file that
    /// cannot be read fails the search, so an incomplete result never enters the query cache.
    async fn add_probed_assets(
        &self,
        unprobed_assets: Vec<UnprobedAsset>,
        files: &mut Vec<StacTileFile>,
        read_status_listener: &Arc<dyn ReadStatusListener>,
    ) -> geoengine_operators::util::Result<()> {
        if unprobed_assets.is_empty() {
            return Ok(());
        }

        let file_paths = unprobed_assets
            .iter()
            .map(|asset| asset.file_path.clone())
            .collect::<std::collections::BTreeSet<_>>();

        // stops at the first failed probe, without waiting for the others and their retries
        let probes = futures::stream::iter(file_paths)
            .map(|file_path| async move {
                self.asset_prober
                    .probe(
                        file_path.clone(),
                        self.s3_config.as_ref(),
                        self.cache_ttl_secs,
                        read_status_listener.clone(),
                    )
                    .await
                    .map(|probe| (file_path, probe))
            })
            .buffer_unordered(self.max_concurrent_asset_probes.get())
            .try_collect::<std::collections::HashMap<_, _>>()
            .await
            .map_err(|error| geoengine_operators::error::Error::LoadingInfo {
                source: Box::new(error),
            })?;

        for unprobed in unprobed_assets {
            let Some(probe) = probes.get(&unprobed.file_path) else {
                continue;
            };

            if probe.data_type != self.dataset.data_type {
                continue;
            }

            let spatial_reference = unprobed
                .asset_epsg
                .map(|epsg| SpatialReference::new(SpatialReferenceAuthority::Epsg, epsg))
                .or(probe.spatial_reference);
            let Some(spatial_reference) = spatial_reference else {
                tracing::warn!(
                    "Skipping asset with href {} because its file declares no CRS",
                    unprobed.asset.href
                );
                continue;
            };
            if spatial_reference != self.dataset.projection {
                continue;
            }

            let mut asset_files = Vec::new();
            self.push_asset_tiles(
                &unprobed.asset,
                AssetGrid {
                    geo_transform: probe.geo_transform,
                    width: probe.width,
                    height: probe.height,
                    no_data_value: probe.no_data_value,
                },
                unprobed.time,
                unprobed.z_index,
                &mut asset_files,
            )
            .map_err(|error| geoengine_operators::error::Error::LoadingInfo {
                source: Box::new(error),
            })?;
            for (_, file) in &asset_files {
                self.asset_prober.cache_header_for_tile(
                    &file.params,
                    self.s3_config.as_ref(),
                    self.cache_ttl_secs,
                );
            }
            files.extend(asset_files.into_iter().map(|(factor, file)| StacTileFile {
                item_id: unprobed.item_id.clone(),
                factor,
                file,
            }));
        }

        Ok(())
    }

    /// Append one tile per dataset band that reads `asset`, located by `grid`, with the factor
    /// of its resolution.
    fn push_asset_tiles(
        &self,
        asset: &stac::Asset,
        grid: AssetGrid,
        time: TimeInterval,
        z_index: i64,
        files: &mut Vec<(NonZeroU32, TileFile)>,
    ) -> Result<()> {
        let AssetGrid {
            geo_transform,
            width,
            height,
            no_data_value,
        } = grid;

        let Some(factor) = self.asset_factor(geo_transform.spatial_resolution()) else {
            return Ok(());
        };
        // the grid, not `resolution`: tiles have its pixel size, and harvested datasets store
        // a square `resolution` next to a grid whose pixels are not exactly square
        let geo_transform = snap_pixel_size(
            geo_transform,
            self.dataset.spatial_grid.spatial_resolution().times(factor),
            &asset.href,
        )?;

        let Some(asset_title) = asset.title.as_deref() else {
            tracing::warn!(
                "Skipping asset with href {} due to missing title",
                asset.href
            );
            return Ok(());
        };

        let grid_bounds = stac_asset_grid_bounds(height.get(), width.get())?;
        let spatial_partition = geo_transform.grid_to_spatial_bounds(&grid_bounds);

        let file_path = asset_file_path(&asset.href)?;

        let gdal_config_options =
            common::gdal_config_options_for_file_path(&file_path, self.s3_config.as_ref(), None);
        // one JP2 tile becomes one GDAL block, so cached block reads decode each tile once
        let gdal_open_options = common::is_jp2_media_type(asset.r#type.as_deref())
            .then(|| vec!["USE_TILE_AS_BLOCK=YES".to_string()]);

        for (dataset_band_idx, dataset_band) in self.dataset.bands.iter().enumerate() {
            let asset_band = Self::asset_band(dataset_band, factor);
            let Some(asset_band) = asset_band.filter(|band| band.asset_title == asset_title) else {
                continue;
            };

            let Some(rasterband_channel) =
                common::rasterband_channel_for_dataset_band(asset, asset_band.band_name.as_deref())
            else {
                continue;
            };

            files.push((
                factor,
                TileFile {
                    time,
                    spatial_partition,
                    band: dataset_band_idx as u32,
                    z_index,
                    params: GdalDatasetParameters {
                        file_path: file_path.clone(),
                        rasterband_channel,
                        geo_transform: GdalDatasetGeoTransform {
                            origin_coordinate: geo_transform.origin_coordinate(),
                            x_pixel_size: geo_transform.x_pixel_size().into(),
                            y_pixel_size: geo_transform.y_pixel_size().into(),
                        },
                        width: width.get(),
                        height: height.get(),
                        file_not_found_handling: FileNotFoundHandling::Error,
                        no_data_value: common::no_data_value_for_rasterband(
                            asset,
                            rasterband_channel,
                        )
                        .or(no_data_value),
                        properties_mapping: None,
                        gdal_open_options: gdal_open_options.clone(),
                        gdal_config_options: gdal_config_options.clone(),
                        allow_alphaband_as_mask: false,
                        retry: Some(GdalRetryOptions { max_retries: 99 }), // TODO: make configurable?
                    },
                },
            ));
        }

        Ok(())
    }
}

/// The grid of an asset file and its no-data value, from STAC metadata or the file header.
#[derive(Clone, Copy)]
struct AssetGrid {
    geo_transform: GeoTransform,
    width: NonZeroUsize,
    height: NonZeroUsize,
    /// The file's no-data value, used when the STAC metadata declares none.
    no_data_value: Option<f64>,
}

/// The values of a STAC item that all of its assets share.
struct StacItemContext<'a> {
    item: &'a Item,
    id: Arc<str>,
    /// The CRS the item declares, which its assets inherit unless they declare their own.
    epsg: Option<u32>,
    /// The time of the item's tiles.
    time: TimeInterval,
    z_index: i64,
}

/// An asset of a search result whose grid metadata must be read from its file header.
struct UnprobedAsset {
    file_path: PathBuf,
    /// The item the asset belongs to.
    item_id: Arc<str>,
    asset: stac::Asset,
    /// The CRS the STAC metadata declares, which takes precedence over the file's.
    asset_epsg: Option<u32>,
    time: TimeInterval,
    z_index: i64,
}

/// Ordered borrowed key containing every field used to identify a returned tile.
/// Ordered float fields keep ordering and equality consistent for signed zero.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct StacTileIdentity<'a> {
    time_start: i64,
    time_end: i64,
    band: u32,
    z_index: i64,
    file_path: &'a Path,
    rasterband_channel: usize,
    width: usize,
    height: usize,
    origin_coordinate: [Option<NonNaN>; 2],
    pixel_size: [NonZeroFiniteF64; 2],
    spatial_bounds: [Option<NonNaN>; 4],
}

/// A total order key for a coordinate: `NaN` is `None`, and `0.0 == -0.0`.
fn coordinate_key(value: f64) -> Option<NonNaN> {
    NonNaN::new(value).ok()
}

impl<'a> From<&'a TileFile> for StacTileIdentity<'a> {
    fn from(file: &'a TileFile) -> Self {
        let lower_left = file.spatial_partition.lower_left();
        let upper_right = file.spatial_partition.upper_right();
        let geo_transform = &file.params.geo_transform;

        Self {
            time_start: file.time.start().inner(),
            time_end: file.time.end().inner(),
            band: file.band,
            z_index: file.z_index,
            file_path: file.params.file_path.as_path(),
            rasterband_channel: file.params.rasterband_channel,
            width: file.params.width,
            height: file.params.height,
            origin_coordinate: [
                coordinate_key(geo_transform.origin_coordinate.x),
                coordinate_key(geo_transform.origin_coordinate.y),
            ],
            pixel_size: [geo_transform.x_pixel_size, geo_transform.y_pixel_size],
            spatial_bounds: [
                coordinate_key(lower_left.x),
                coordinate_key(lower_left.y),
                coordinate_key(upper_right.x),
                coordinate_key(upper_right.y),
            ],
        }
    }
}

/// A file that a STAC search found, with what loading info needs to choose between the
/// resolutions of a band.
#[derive(Clone, Debug)]
pub struct StacTileFile {
    /// The STAC item the file belongs to. Its assets of one band in several resolutions are
    /// alternatives, so loading info reads only one of them.
    pub item_id: Arc<str>,
    /// How many times coarser than the dataset the file is: 1 for the dataset's resolution.
    pub factor: NonZeroU32,
    pub file: TileFile,
}

/// The files of one band of one STAC item, in several resolutions.
///
/// The time and z-index of a file are those of its item, so they need not be part of the key.
#[derive(Debug, PartialEq, Eq, Hash)]
struct StacFileGroup<'a> {
    /// The id of the item, unique within the dataset's collection.
    item_id: &'a str,
    /// The index of the dataset band the files hold.
    band: u32,
}

impl<'a> From<&'a StacTileFile> for StacFileGroup<'a> {
    fn from(file: &'a StacTileFile) -> Self {
        Self {
            item_id: &file.item_id,
            band: file.file.band,
        }
    }
}

/// Keeps, of each item's band, the coarsest file whose factor is not larger than `level`. The
/// files of a band are never coarser than requested: a band whose files are all coarser has no
/// file. The order of the files is kept.
fn select_file_resolution(files: Vec<StacTileFile>, level: NonZeroU32) -> Vec<TileFile> {
    let mut chosen: HashMap<StacFileGroup, NonZeroU32> = HashMap::new();
    for file in files.iter().filter(|file| file.factor <= level) {
        chosen
            .entry(StacFileGroup::from(file))
            .and_modify(|best| *best = (*best).max(file.factor))
            .or_insert(file.factor);
    }
    let keep: Vec<bool> = files
        .iter()
        .map(|file| chosen.get(&StacFileGroup::from(file)) == Some(&file.factor))
        .collect();
    drop(chosen);

    files
        .into_iter()
        .zip(keep)
        .filter_map(|(file, keep)| keep.then_some(file.file))
        .collect()
}

/// Removes consecutive files that read the same data, e.g. those that several searches found.
fn dedup_tile_files(files: &mut Vec<TileFile>) {
    files.dedup_by(|left, right| StacTileIdentity::from(&*left) == StacTileIdentity::from(&*right));
}

/// The path GDAL opens an asset by. Only remote assets are supported.
fn asset_file_path(href: &str) -> geoengine_operators::util::Result<PathBuf> {
    if href.starts_with("http://") || href.starts_with("https://") || href.starts_with("s3://") {
        Ok(PathBuf::from(href))
    } else {
        Err(
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: format!("unsupported STAC asset href scheme in {href:?}"),
            },
        )
    }
}

/// Snaps the pixel size of an asset to `resolution`, a multiple of the dataset grid's pixel size,
/// keeping its origin and signs. The metadata may differ from it by rounding errors, which
/// grids compare more strictly than metadata.
fn snap_pixel_size(
    geo_transform: GeoTransform,
    resolution: SpatialResolution,
    href: &str,
) -> geoengine_operators::util::Result<GeoTransform> {
    GeoTransform::new(
        geo_transform.origin_coordinate(),
        resolution
            .x()
            .get()
            .copysign(geo_transform.x_pixel_size().get()),
        resolution
            .y()
            .get()
            .copysign(geo_transform.y_pixel_size().get()),
    )
    .map_err(
        |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
            reason: format!("could not snap the geo transform of STAC asset {href}: {e}"),
        },
    )
}

fn stac_asset_grid_bounds(
    height: usize,
    width: usize,
) -> geoengine_operators::util::Result<GridBoundingBox2D> {
    GridBoundingBox2D::new(
        GridIdx2D::new([0, 0]),
        GridIdx2D::new([(height as isize) - 1, (width as isize) - 1]),
    )
    .map_err(
        |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
            reason: format!("could not create grid bounds from STAC asset projection shape: {e}"),
        },
    )
}

fn stac_query_bbox(
    bounds: geoengine_datatypes::primitives::BoundingBox2D,
    spatial_reference: SpatialReference,
) -> geoengine_operators::util::Result<Option<geoengine_datatypes::primitives::BoundingBox2D>> {
    let ll = bounds.lower_left();
    let ur = bounds.upper_right();
    if ![ll.x, ll.y, ur.x, ur.y]
        .iter()
        .all(|value| value.is_finite())
    {
        return Err(
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: "STAC query bounds must be finite".to_owned(),
            },
        );
    }
    if spatial_reference == SpatialReference::epsg_4326() {
        if ll.x > ur.x || ll.y > ur.y {
            return Ok(None);
        }

        let world = BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into());
        return Ok(bounds.intersection(&world));
    }
    let projector = DefaultCoordinateProjector::from_known_srs(
        spatial_reference,
        SpatialReference::epsg_4326(),
    )
    .map_err(
        |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
            reason: format!("could not create coordinate projector for STAC bbox: {e}"),
        },
    )?;

    bounds.reproject_clipped(&projector).map_err(|e| {
        geoengine_operators::error::Error::InvalidDataProviderConfig {
            reason: format!("could not reproject query bounds to STAC coordinates: {e}"),
        }
    })
}

/// Lazily converts the datatype time-step iterator into STAC query intervals.
fn regular_time_steps(
    time_dimension: TimeDimension,
    interval: TimeInterval,
) -> geoengine_operators::util::Result<
    impl Iterator<Item = geoengine_operators::util::Result<TimeInterval>>,
> {
    let TimeDimension::Regular(regular) = time_dimension else {
        return Err(
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: "irregular STAC time dimensions are not supported".to_owned(),
            },
        );
    };
    if regular.step.step == 0 {
        return Err(
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: "STAC regular time step must be positive".to_owned(),
            },
        );
    }

    let iter = TimeStepIter::new_with_interval(interval, regular.step).map_err(|error| {
        geoengine_operators::error::Error::InvalidDataProviderConfig {
            reason: format!("could not iterate STAC regular time steps: {error}"),
        }
    })?;
    Ok(iter.map(move |start| {
        let end = (start + regular.step).map_err(|error| {
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: format!("STAC regular time step overflow: {error}"),
            }
        })?;
        if end > interval.end() {
            return Err(
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: "STAC time interval does not end on a regular step boundary".to_owned(),
                },
            );
        }
        TimeInterval::new(start, end).map_err(|error| {
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: format!("invalid STAC time step interval: {error}"),
            }
        })
    }))
}

fn stac_query_time_interval(
    query_time_interval: TimeInterval,
    time_dimension: TimeDimension,
) -> geoengine_operators::util::Result<TimeInterval> {
    match time_dimension {
        TimeDimension::Regular(regular) => {
            if regular.step.step == 0 {
                return Err(
                    geoengine_operators::error::Error::InvalidDataProviderConfig {
                        reason: "STAC regular time step must be positive".to_owned(),
                    },
                );
            }
            let start = regular
                .snap_prev(query_time_interval.start())
                .map_err(
                    |e| geoengine_operators::error::Error::InvalidDataProviderConfig {
                        reason: format!(
                            "could not snap query start to previous regular time step: {e}"
                        ),
                    },
                )?;
            let end = regular.snap_next(query_time_interval.end()).map_err(|e| {
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!("could not snap query end to next regular time step: {e}"),
                }
            })?;

            let end = if end <= start {
                (start + regular.step).map_err(|e| {
                    geoengine_operators::error::Error::InvalidDataProviderConfig {
                        reason: format!(
                            "could not extend empty snapped query interval by one regular step: {e}"
                        ),
                    }
                })?
            } else {
                end
            };

            TimeInterval::new(start, end).map_err(|e| {
                geoengine_operators::error::Error::InvalidDataProviderConfig {
                    reason: format!("could not construct snapped query time interval: {e}"),
                }
            })
        }
        TimeDimension::Irregular => Err(
            geoengine_operators::error::Error::InvalidDataProviderConfig {
                reason: "irregular STAC time dimensions are not supported".to_owned(),
            },
        ),
    }
}

#[async_trait]
impl MultiBandGdalMetaDataProvider for StacDataProvider {
    async fn multi_band_gdal_meta_data(
        &self,
        id: &DataId,
        item_filter: ItemFilter,
    ) -> geoengine_operators::util::Result<Box<dyn MultiBandGdalMetaData>> {
        Ok(Box::new(self.stac_meta_data(id, item_filter).await?))
    }
}

impl StacDataProvider {
    async fn stac_meta_data(
        &self,
        id: &DataId,
        item_filter: ItemFilter,
    ) -> geoengine_operators::util::Result<StacMultiBandMetaData> {
        let dataset = self.dataset_from_data_id(id)?;

        let max_cloud_cover = item_filter.effective_max_cloud_cover();
        let cloud_cover_filter = match (&self.cloud_cover_property, max_cloud_cover) {
            (_, None) => None,
            (Some(property), max) => common::CloudCoverFilter::new(property, max),
            (None, Some(_)) => {
                return Err(geoengine_operators::error::Error::ItemFilterNotSupported {
                    data: id.clone(),
                    reason: "the STAC provider has no `cloudCoverProperty`".to_owned(),
                });
            }
        };

        // like other providers, e.g. Pangaea, the metadata asks the server once when it is created
        Ok(StacMultiBandMetaData {
            time_bounds: self.time_bounds().await,
            cloud_cover_filter,
            ..StacMultiBandMetaData::new(self, dataset.clone())
        })
    }
}

impl StacDataProvider {
    /// The time of the datasets: from the provider definition, or else from the temporal extent of
    /// the collection, kept in the query cache.
    async fn time_bounds(&self) -> Option<TimeInterval> {
        if self.time_bounds.is_some() {
            return self.time_bounds;
        }
        let collection_url = Url::from_str(&self.api_url).ok().and_then(|base| {
            join_base_url_and_path(&base, &format!("collections/{}", self.collection_name)).ok()
        })?;
        let client = self.client.clone();
        self.query_cache
            .get_or_fetch_collection_time(async move {
                client.collection_time_bounds(collection_url).await.ok()
            })
            .await
    }
}

/// The first part of the answer to a query, which is all of it if the queried time lies in one
/// chunk, as for a map tile.
#[cfg(test)]
#[async_trait]
trait FirstPart {
    async fn first_part(
        &self,
        query: MultiBandGdalLoadingInfoQueryRectangle,
    ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfoPart>;
}

#[cfg(test)]
#[async_trait]
impl<M> FirstPart for M
where
    M: MultiBandGdalMetaData + ?Sized,
{
    async fn first_part(
        &self,
        query: MultiBandGdalLoadingInfoQueryRectangle,
    ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfoPart> {
        let part = self.loading_info(query).await?.try_next().await?;
        Ok(part.expect("a loading info has at least one part"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contexts::{ApplicationContext, PostgresContext, SessionContext};
    use crate::layers::storage::LayerProviderDb;
    use crate::util::tests::admin_login;
    use float_cmp::assert_approx_eq;
    use geoengine_datatypes::dataset::{DataProviderId, ExternalDataId};
    use geoengine_datatypes::primitives::{
        BandSelection, DateTime, RegularTimeDimension, SpatialPartition2D, SpatialResolution,
        TimeGranularity, TimeStep,
    };
    use geoengine_datatypes::raster::{
        GeoTransform, GridBoundingBox2D, GridIdx2D, TileIdx, TileInformation, TileSize,
    };
    use geoengine_datatypes::spatial_reference::{SpatialReference, SpatialReferenceAuthority};
    use geoengine_datatypes::util::Identifier;
    use geoengine_operators::engine::SpatialGridDescriptor;
    use geoengine_operators::engine::{ProcessingGraphOperatorPath, RasterBandDescriptor};
    use geoengine_operators::source::MultiBandGdalLoadingInfoQueryRectangle;
    use geoengine_operators::source::gdal_worker_process::{
        NoopReadStatusListener, noop_read_status_listener,
    };
    use httptest::{
        Expectation, Server, all_of,
        matchers::{contains, request, url_decoded},
        responders,
    };
    use std::time::Duration;
    use tokio_postgres::NoTls;

    fn make_stac_provider_def(
        provider_id: DataProviderId,
        api_url: String,
    ) -> crate::datasets::external::stac::StacDataProviderDefinition {
        crate::datasets::external::stac::StacDataProviderDefinition {
            name: "Sentinel 2 L2A from STAC".to_owned(),
            id: provider_id,
            description: String::new(),
            priority: Some(50),
            api_url,
            collection_name: "sentinel-2-l2a".to_owned(),
            s3_config: None,
            authentication: None,
            time_dimension: TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(
                TimeStep {
                    granularity: TimeGranularity::Days,
                    step: 1,
                },
            )),
            datasets: vec![crate::datasets::external::stac::StacProviderDataset {
                name: "Sentinel-2 L2A EPSG:32632 U16 10m".to_owned(),
                description: String::new(),
                data_type: geoengine_datatypes::raster::RasterDataType::U16,
                resolution: SpatialResolution::new_unchecked(10.0, 10.0),
                projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
                spatial_grid: SpatialGridDescriptor::source_from_parts(
                    GeoTransform::new_unchecked((399_960.0, 5_700_000.0).into(), 10.0, -10.0),
                    GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([10979, 10979]))
                        .unwrap(),
                ),
                bands: vec![
                    crate::datasets::external::stac::StacProviderDatasetBand {
                        asset_band: crate::datasets::external::stac::StacAssetBand {
                            asset_title: "NIR 1 (band 8) - 10m".to_owned(),
                            band_name: Some("B08".to_owned()),
                        },
                        band_descriptor: RasterBandDescriptor::new_unitless("B08".to_owned()),
                        coarser_assets: Vec::new(),
                    },
                    crate::datasets::external::stac::StacProviderDatasetBand {
                        asset_band: crate::datasets::external::stac::StacAssetBand {
                            asset_title: "Red (band 4) - 10m".to_owned(),
                            band_name: Some("B04".to_owned()),
                        },
                        band_descriptor: RasterBandDescriptor::new_unitless("B04".to_owned()),
                        coarser_assets: Vec::new(),
                    },
                ],
            }],
            page_limit: 100,
            query_timeout_secs: 60,
            cache_ttl_secs: None,
            stac_grid: None,
            max_concurrent_cell_searches: None,
            datetime_frequency_aggregation: None,
            time_bounds: None,
            item_time: None,
            max_concurrent_asset_probes: None,
            cloud_cover_property: None,
        }
    }

    #[test]
    fn stac_bbox_rejects_nonfinite_bounds_before_clipping() {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let invalid = SpatialPartition2D::new_unchecked((value, 1.).into(), (1., 0.).into());
            for projection in [
                SpatialReference::epsg_4326(),
                SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
            ] {
                assert!(stac_query_bbox(invalid.as_bbox(), projection).is_err());
            }
        }
    }

    #[test]
    fn stac_bbox_clips_queries_to_projection_domain() {
        let srs = SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632);
        let inside =
            SpatialPartition2D::new((500_000., 5_800_000.).into(), (510_000., 5_790_000.).into())
                .unwrap();
        assert!(stac_query_bbox(inside.as_bbox(), srs).unwrap().is_some());

        let outside = SpatialPartition2D::new(
            (-500_000., 5_800_000.).into(),
            (-490_000., 5_790_000.).into(),
        )
        .unwrap();
        assert!(stac_query_bbox(outside.as_bbox(), srs).unwrap().is_none());

        let overlapping = SpatialPartition2D::new(
            (-500_000., 5_800_000.).into(),
            (510_000., 5_790_000.).into(),
        )
        .unwrap();
        let bbox = stac_query_bbox(overlapping.as_bbox(), srs)
            .unwrap()
            .unwrap();
        assert!(bbox.lower_left().x < 9.);
        assert!(bbox.upper_right().x > 9.);
    }

    #[test]
    fn stac_bbox_invalid_projection_is_still_an_error() {
        let bounds = SpatialPartition2D::new((0., 1.).into(), (1., 0.).into()).unwrap();
        assert!(
            stac_query_bbox(
                bounds.as_bbox(),
                SpatialReference::new(SpatialReferenceAuthority::Epsg, 0),
            )
            .is_err()
        );
    }

    #[test]
    fn regular_time_steps_cover_calendar_steps_and_reject_zero_or_overflow() {
        let monthly =
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Months,
                step: 1,
            }));
        let start = DateTime::new_utc(2026, 1, 1, 0, 0, 0);
        let end = DateTime::new_utc(2026, 4, 1, 0, 0, 0);
        let steps = regular_time_steps(monthly, TimeInterval::new(start, end).unwrap())
            .unwrap()
            .collect::<geoengine_operators::util::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(steps.len(), 3);
        assert_eq!(steps.first().unwrap().start(), TimeInstance::from(start));
        assert_eq!(steps.last().unwrap().end(), TimeInstance::from(end));

        let unaligned_end = DateTime::new_utc(2026, 3, 15, 0, 0, 0);
        assert!(
            regular_time_steps(monthly, TimeInterval::new(start, unaligned_end).unwrap())
                .unwrap()
                .collect::<geoengine_operators::util::Result<Vec<_>>>()
                .is_err()
        );

        let zero = TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
            granularity: TimeGranularity::Days,
            step: 0,
        }));
        assert!(regular_time_steps(zero, TimeInterval::new(start, end).unwrap()).is_err());

        let daily = TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
            granularity: TimeGranularity::Days,
            step: 1,
        }));
        let min_end = TimeInstance::from_millis(TimeInstance::MIN.inner() + 1).unwrap();
        let sentinel_interval = TimeInterval::new(TimeInstance::MIN, min_end).unwrap();
        assert!(regular_time_steps(daily, sentinel_interval).is_err());

        let near_max = TimeInstance::from_millis(TimeInstance::MAX.inner() - 86_400_000).unwrap();
        let overflow_interval = TimeInterval::new(near_max, TimeInstance::MAX).unwrap();
        let monthly =
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Months,
                step: 1,
            }));
        assert!(regular_time_steps(monthly, overflow_interval).is_err());
    }

    fn identity_tile() -> TileFile {
        TileFile {
            time: TimeInterval::new_unchecked(0_i64, 10_i64),
            spatial_partition: SpatialPartition2D::new((0., 1.).into(), (1., 0.).into()).unwrap(),
            band: 0,
            z_index: 0,
            params: GdalDatasetParameters {
                file_path: PathBuf::from("/data/tile.tif"),
                rasterband_channel: 1,
                geo_transform: GdalDatasetGeoTransform {
                    origin_coordinate: (0., 1.).into(),
                    x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                },
                width: 10,
                height: 10,
                file_not_found_handling: FileNotFoundHandling::Error,
                no_data_value: None,
                properties_mapping: None,
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: false,
                retry: None,
            },
        }
    }

    #[test]
    fn tile_identity_ord_matches_equality_and_retains_distinct_tiles() {
        let mut positive_zero = identity_tile();
        positive_zero.params.geo_transform.origin_coordinate.x = 0.;
        let mut negative_zero = identity_tile();
        negative_zero.params.geo_transform.origin_coordinate.x = -0.;
        assert_eq!(
            StacTileIdentity::from(&positive_zero),
            StacTileIdentity::from(&negative_zero)
        );
        assert_eq!(
            StacTileIdentity::from(&positive_zero).cmp(&StacTileIdentity::from(&negative_zero)),
            std::cmp::Ordering::Equal
        );

        let mut different_band = identity_tile();
        different_band.band = 1;
        let mut different_channel = identity_tile();
        different_channel.params.rasterband_channel = 2;
        let mut different_transform = identity_tile();
        different_transform.params.geo_transform.x_pixel_size = NonZeroFiniteF64::new_unchecked(2.);
        let mut different_bounds = identity_tile();
        different_bounds.spatial_partition =
            SpatialPartition2D::new((1., 1.).into(), (2., 0.).into()).unwrap();
        let variants = [
            different_band.clone(),
            different_channel,
            different_transform,
            different_bounds,
        ];
        assert!(variants.iter().all(|variant| {
            StacTileIdentity::from(&positive_zero) != StacTileIdentity::from(variant)
        }));

        let mut files = vec![positive_zero.clone(), negative_zero, different_band];
        files.sort_by(|left, right| {
            StacTileIdentity::from(left).cmp(&StacTileIdentity::from(right))
        });
        files.dedup_by(|left, right| {
            StacTileIdentity::from(&*left) == StacTileIdentity::from(&*right)
        });
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].band, 0);
        assert_eq!(files[1].band, 1);
    }

    #[test]
    fn it_selects_the_resolution_per_item_and_band() {
        let file = |item_id: &str, band: u32, factor: u32, path: &str| {
            let mut file = identity_tile();
            file.band = band;
            file.params.file_path = PathBuf::from(path);
            StacTileFile {
                item_id: item_id.into(),
                factor: NonZeroU32::new(factor).unwrap(),
                file,
            }
        };
        // `a` and `b` share time, z-index and origin; only `a` has a coarser file
        let files = vec![
            file("a", 0, 1, "a_10m"),
            file("a", 0, 6, "a_60m"),
            file("a", 1, 1, "a_band_1"),
            file("b", 0, 1, "b_10m"),
            // never read coarser than requested, even if there is no finer file
            file("c", 0, 6, "c_60m"),
        ];
        let paths = |level: u32| {
            select_file_resolution(files.clone(), NonZeroU32::new(level).unwrap())
                .into_iter()
                .map(|file| file.params.file_path.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };

        assert_eq!(paths(1), ["a_10m", "a_band_1", "b_10m"]);
        assert_eq!(paths(4), ["a_10m", "a_band_1", "b_10m"]);
        assert_eq!(paths(8), ["a_60m", "a_band_1", "b_10m", "c_60m"]);
    }

    #[test]
    fn it_deduplicates_shared_files_after_selecting_the_resolution() {
        let file = |item_id: &str, factor: u32, path: &str| {
            let mut file = identity_tile();
            file.params.file_path = PathBuf::from(path);
            file.params.width = 10 / factor as usize;
            StacTileFile {
                item_id: item_id.into(),
                factor: NonZeroU32::new(factor).unwrap(),
                file,
            }
        };
        // `a` and `b` share their native file, but only `a` has a coarser one
        let files = vec![
            file("a", 1, "shared_10m"),
            file("b", 1, "shared_10m"),
            file("a", 2, "a_20m"),
        ];
        let paths = |level: u32| {
            let mut files = select_file_resolution(files.clone(), NonZeroU32::new(level).unwrap());
            dedup_tile_files(&mut files);
            files
                .into_iter()
                .map(|file| file.params.file_path.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };

        assert_eq!(paths(1), ["shared_10m"]);
        assert_eq!(paths(2), ["shared_10m", "a_20m"]);
    }

    #[test]
    fn tile_identity_orders_time_then_band_then_z_index() {
        let mut later_time = identity_tile();
        later_time.time = TimeInterval::new_unchecked(10_i64, 20_i64);
        let mut higher_band = identity_tile();
        higher_band.band = 1;
        let mut higher_z = identity_tile();
        higher_z.z_index = 1;

        let ordered = [later_time, higher_band, higher_z, identity_tile()];
        let mut sorted = ordered.clone();
        sorted.sort_by(|left, right| {
            StacTileIdentity::from(left).cmp(&StacTileIdentity::from(right))
        });
        assert_eq!(sorted[0].time.start().inner(), 0);
        assert_eq!(sorted[0].band, 0);
        assert_eq!(sorted[0].z_index, 0);
        assert_eq!(sorted[1].band, 0);
        assert_eq!(sorted[1].z_index, 1);
        assert_eq!(sorted[2].band, 1);
        assert_eq!(sorted[3].time.start().inner(), 10);
    }

    #[test]
    fn instant_query_snaps_to_its_containing_layer_step() {
        let dimension =
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Days,
                step: 1,
            }));
        let instant = DateTime::new_utc(2026, 1, 4, 12, 0, 0);
        let snapped =
            stac_query_time_interval(TimeInterval::new_unchecked(instant, instant), dimension)
                .unwrap();
        assert_eq!(
            snapped.start(),
            TimeInstance::from(DateTime::new_utc(2026, 1, 4, 0, 0, 0))
        );
        assert_eq!(
            snapped.end(),
            TimeInstance::from(DateTime::new_utc(2026, 1, 5, 0, 0, 0))
        );
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_preserves_sentinel_no_data_in_loading_info_and_cache() {
        use geoengine_datatypes::raster::RasterDataType;

        for (collection, data_type, stac_data_type, no_data, band_names) in [
            (
                "sentinel-1-global-mosaics",
                RasterDataType::F32,
                "float32",
                -32768.,
                vec!["VV", "VH"],
            ),
            (
                "sentinel-2-l2a",
                RasterDataType::U16,
                "uint16",
                0.,
                vec!["B04", "B08"],
            ),
            (
                "sentinel-2-l2a",
                RasterDataType::U8,
                "uint8",
                0.,
                vec!["B04", "B03", "B02"],
            ),
        ] {
            let server = Server::run();
            let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
            let mut dataset = definition.datasets[0].clone();
            dataset.data_type = data_type;
            dataset.bands = band_names
                .iter()
                .map(
                    |name| crate::datasets::external::stac::StacProviderDatasetBand {
                        asset_band: crate::datasets::external::stac::StacAssetBand {
                            asset_title: "Sentinel raster".to_owned(),
                            band_name: Some((*name).to_owned()),
                        },
                        band_descriptor: RasterBandDescriptor::new_unitless((*name).to_owned()),
                        coarser_assets: Vec::new(),
                    },
                )
                .collect();
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("GET", format!("/collections/{collection}/items")),
                    request::query(url_decoded(contains(("fields", common::STAC_ITEM_FIELDS)))),
                ])
                .times(1)
                .respond_with(responders::json_encoded(serde_json::json!({
                    "type": "FeatureCollection",
                    "features": [{
                        "type": "Feature",
                        "stac_version": "1.1.0",
                        "id": "sentinel-no-data",
                        "geometry": null,
                        "properties": {"datetime": "2026-04-01T00:00:00Z"},
                        "links": [],
                        "assets": {"raster": {
                            "href": "s3://example/sentinel.jp2",
                            "title": "Sentinel raster",
                            "data_type": stac_data_type,
                            "nodata": no_data,
                            "bands": band_names.iter().map(|name| serde_json::json!({"name": name})).collect::<Vec<_>>(),
                            "proj:code": "EPSG:32632",
                            "proj:shape": [2, 2],
                            "proj:transform": [10, 0, 500_000, 0, -10, 5_800_000],
                        }},
                    }],
                    "links": [],
                }))),
            );
            let meta = StacMultiBandMetaData {
                api_url: definition.api_url,
                collection_name: collection.to_owned(),
                s3_config: None,
                time_dimension: definition.time_dimension,
                dataset,
                page_limit: definition.page_limit,
                client: StacClient::new(
                    reqwest::Client::new(),
                    &server.url_str("/"),
                    crate::datasets::external::stac::StacRequestRegistry::new(),
                )
                .unwrap(),
                query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
                max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
                max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
                item_time: StacItemTime::Datetime,
                datetime_frequency_aggregation: false,
                time_bounds: None,
                cache_ttl_secs: None,
                grid: StacGrid::default(),
                asset_prober: asset_probe::AssetProber::new(
                    crate::util::tests::gdal_process_pool_without_workers(),
                ),
                cloud_cover_filter: None,
            };
            let bounds = SpatialPartition2D::new(
                (500_000., 5_800_000.).into(),
                (500_020., 5_799_980.).into(),
            )
            .unwrap();
            let time = TimeInterval::new(
                DateTime::new_utc(2026, 4, 1, 0, 0, 0),
                DateTime::new_utc(2026, 4, 2, 0, 0, 0),
            )
            .unwrap();
            let tile = TileInformation::new(
                TileIdx::new_y_x(0, 0),
                TileSize::new_unchecked(2, 2),
                GeoTransform::new_unchecked(bounds.upper_left(), 10., -10.),
            );
            // The second lookup must reuse the cached file parameters without another request.
            for _ in 0..2 {
                let info = meta
                    .first_part(MultiBandGdalLoadingInfoQueryRectangle::new(
                        bounds,
                        time,
                        BandSelection::first(),
                    ))
                    .await
                    .unwrap();
                for band in 0..band_names.len() {
                    let files = info.tile_files(time, tile, band as u32);
                    assert_eq!(files.len(), 1);
                    assert_eq!(files[0].rasterband_channel, band + 1);
                    assert_eq!(files[0].no_data_value, Some(no_data));
                }
            }
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn it_reads_the_coarsest_asset_not_coarser_than_the_query() {
        let server = Server::run();
        let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
        let mut dataset = definition.datasets[0].clone();
        let coarser_asset =
            |factor: u32, title: &str| crate::datasets::external::stac::StacCoarserAsset {
                factor: NonZeroU32::new(factor).unwrap(),
                asset_band: crate::datasets::external::stac::StacAssetBand {
                    asset_title: title.to_owned(),
                    band_name: Some("B04".to_owned()),
                },
            };
        dataset.bands = vec![crate::datasets::external::stac::StacProviderDatasetBand {
            asset_band: crate::datasets::external::stac::StacAssetBand {
                asset_title: "Red (band 4) - 10m".to_owned(),
                band_name: Some("B04".to_owned()),
            },
            band_descriptor: RasterBandDescriptor::new_unitless("B04".to_owned()),
            coarser_assets: vec![
                coarser_asset(2, "Red (band 4) - 20m"),
                coarser_asset(6, "Red (band 4) - 60m"),
            ],
        }];
        let asset = |resolution: u32, size: u32, title: &str| {
            serde_json::json!({
                "href": format!("s3://example/B04_{resolution}m.jp2"),
                "title": title,
                "data_type": "uint16",
                "bands": [{"name": "B04"}],
                "proj:code": "EPSG:32632",
                "proj:shape": [size, size],
                "proj:transform": [resolution, 0, 500_000, 0, -f64::from(resolution), 5_800_000],
            })
        };
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/collections/sentinel-2-l2a/items",
            ))
            .times(1)
            .respond_with(responders::json_encoded(serde_json::json!({
                "type": "FeatureCollection",
                "features": [{
                    "type": "Feature",
                    "stac_version": "1.1.0",
                    "id": "coarser-assets",
                    "geometry": null,
                    "properties": {"datetime": "2026-04-01T00:00:00Z"},
                    "links": [],
                    "assets": {
                        "B04_10m": asset(10, 12, "Red (band 4) - 10m"),
                        "B04_20m": asset(20, 6, "Red (band 4) - 20m"),
                        "B04_60m": asset(60, 2, "Red (band 4) - 60m"),
                        "B08_60m": asset(60, 2, "NIR 1 (band 8) - 60m"),
                    },
                }],
                "links": [],
            }))),
        );
        let meta = StacMultiBandMetaData {
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: None,
            time_dimension: definition.time_dimension,
            dataset,
            page_limit: definition.page_limit,
            client: StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap(),
            query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
            max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
            max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
            item_time: StacItemTime::Datetime,
            datetime_frequency_aggregation: false,
            time_bounds: None,
            cache_ttl_secs: None,
            grid: StacGrid::default(),
            asset_prober: asset_probe::AssetProber::new(
                crate::util::tests::gdal_process_pool_without_workers(),
            ),
            cloud_cover_filter: None,
        };
        let bounds =
            SpatialPartition2D::new((500_000., 5_800_000.).into(), (500_120., 5_799_880.).into())
                .unwrap();
        let time = TimeInterval::new(
            DateTime::new_utc(2026, 4, 1, 0, 0, 0),
            DateTime::new_utc(2026, 4, 2, 0, 0, 0),
        )
        .unwrap();

        // `None` is the native resolution, otherwise the overview level
        for (level, expected) in [
            (None, 10.),
            (Some(2), 20.),
            (Some(4), 20.),
            (Some(8), 60.),
            (Some(64), 60.),
        ] {
            let query = MultiBandGdalLoadingInfoQueryRectangle::with_query_rectangle(
                QueryRectangle::new(bounds, time, BandSelection::first()),
                level.map_or(LoadingInfoResolution::Native, |level| {
                    LoadingInfoResolution::OverviewLevel(NonZeroU32::new(level).unwrap())
                }),
            );
            let info = meta.first_part(query).await.unwrap();
            let tile = TileInformation::new(
                TileIdx::new_y_x(0, 0),
                TileSize::new_unchecked(2, 2),
                GeoTransform::new_unchecked(bounds.upper_left(), 60., -60.),
            );
            let files = info.tile_files(time, tile, 0);
            assert_eq!(files.len(), 1, "level {level:?}");
            assert_eq!(
                files[0].geo_transform.x_pixel_size.get(),
                expected,
                "level {level:?}"
            );
            assert_eq!(
                files[0].file_path,
                std::path::PathBuf::from(format!("s3://example/B04_{expected}m.jp2")),
                "level {level:?}"
            );
        }
    }

    #[tokio::test]
    async fn outside_projection_domain_returns_empty_tiles_without_stac_requests() {
        // No requests are expected: querying outside the domain must not contact STAC.
        let server = Server::run();
        let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
        let meta = StacMultiBandMetaData {
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: None,
            time_dimension: definition.time_dimension,
            dataset: definition.datasets[0].clone(),
            page_limit: definition.page_limit,
            client: StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap(),
            query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
            max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
            max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
            item_time: StacItemTime::Datetime,
            datetime_frequency_aggregation: false,
            time_bounds: None,
            grid: StacGrid::default(),
            asset_prober: asset_probe::AssetProber::new(
                crate::util::tests::gdal_process_pool_without_workers(),
            ),
            cache_ttl_secs: definition.cache_ttl_secs,
            cloud_cover_filter: None,
        };
        let bounds = SpatialPartition2D::new(
            (-500_000., 5_800_000.).into(),
            (-490_000., 5_790_000.).into(),
        )
        .unwrap();
        let start = DateTime::new_utc(2026, 4, 1, 0, 0, 0);
        let middle = DateTime::new_utc(2026, 4, 2, 0, 0, 0);
        let end = DateTime::new_utc(2026, 4, 3, 0, 0, 0);
        let expected_steps = vec![
            TimeInterval::new(start, middle).unwrap(),
            TimeInterval::new(middle, end).unwrap(),
        ];
        let tile = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(1000, 1000),
            GeoTransform::new_unchecked(bounds.upper_left(), 10., -10.),
        );

        // Exercise the initial query, its cached result, and an instant query.
        for (interval, expected) in [
            (
                TimeInterval::new(start, end).unwrap(),
                expected_steps.as_slice(),
            ),
            (
                TimeInterval::new(start, end).unwrap(),
                expected_steps.as_slice(),
            ),
            (
                TimeInterval::new_instant(start).unwrap(),
                &expected_steps[..1],
            ),
        ] {
            let info = meta
                .first_part(MultiBandGdalLoadingInfoQueryRectangle::new(
                    bounds,
                    interval,
                    BandSelection::first(),
                ))
                .await
                .unwrap();
            assert_eq!(info.time_steps(), expected);
            for step in info.time_steps() {
                assert_eq!(info.tile_files(*step, tile, 0), [] as [_; 0]);
            }
        }
    }

    #[tokio::test]
    async fn it_loads_assets_with_item_level_projection_fields() {
        // CLMS WSI items on CODE-DE declare `proj:code`, `proj:shape` and a 9-element
        // `proj:transform` only in `properties`, not on the assets.
        let server = Server::run();
        let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
        let mut dataset = definition.datasets[0].clone();
        dataset.resolution = SpatialResolution::new_unchecked(100.0, 100.0);
        dataset.projection = SpatialReference::new(SpatialReferenceAuthority::Epsg, 3035);
        dataset.spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked((4_200_000.0, 3_100_000.0).into(), 100.0, -100.0),
            GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([999, 999])).unwrap(),
        );
        dataset.bands = vec![crate::datasets::external::stac::StacProviderDatasetBand {
            asset_band: crate::datasets::external::stac::StacAssetBand {
                asset_title: "WCD".to_owned(),
                band_name: Some("WCD".to_owned()),
            },
            band_descriptor: RasterBandDescriptor::new_unitless("WCD".to_owned()),
            coarser_assets: Vec::new(),
        }];
        let meta = StacMultiBandMetaData {
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: None,
            time_dimension: definition.time_dimension,
            dataset,
            page_limit: definition.page_limit,
            client: StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap(),
            query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
            max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
            max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
            item_time: StacItemTime::Datetime,
            datetime_frequency_aggregation: false,
            time_bounds: None,
            grid: StacGrid::default(),
            asset_prober: asset_probe::AssetProber::new(
                crate::util::tests::gdal_process_pool_without_workers(),
            ),
            cache_ttl_secs: definition.cache_ttl_secs,
            cloud_cover_filter: None,
        };

        let item: Item = serde_json::from_value(serde_json::json!({
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": "CLMS_WSI_WCD_100m_E42N30_20250901P1Y_COMB_V100",
            "geometry": null,
            "properties": {
                "datetime": "2025-09-01T00:00:00Z",
                "proj:code": "EPSG:3035",
                "proj:shape": [1000, 1000],
                "proj:transform": [100, 0, 4_200_000, 0, -100, 3_100_000, 0, 0, 1]
            },
            "links": [],
            "assets": {
                "WCD": {
                    "href": "https://example.com/WCD.tif",
                    "title": "WCD",
                    "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                    "data_type": "uint16"
                },
                // an explicit `null` CRS marks the asset as unlocated, so it must not inherit
                // the item's projection fields even though title and data type match
                "WCD_thumbnail": {
                    "href": "https://example.com/WCD_thumbnail.tif",
                    "title": "WCD",
                    "type": "image/tiff; application=geotiff",
                    "data_type": "uint16",
                    "proj:code": null
                }
            }
        }))
        .unwrap();

        let mut files = Vec::new();
        meta.process_stac_item(&item, &mut files).unwrap();

        assert_eq!(files.len(), 1, "only the located asset yields a file");
        let file = &files[0].file;
        assert_eq!(
            file.params.file_path,
            PathBuf::from("https://example.com/WCD.tif")
        );
        assert_eq!(file.params.width, 1000);
        assert_eq!(file.params.height, 1000);
        assert_eq!(
            file.params.geo_transform.origin_coordinate,
            (4_200_000.0, 3_100_000.0).into()
        );
        assert_eq!(file.params.geo_transform.x_pixel_size.get(), 100.0);
        assert_eq!(file.params.geo_transform.y_pixel_size.get(), -100.0);
        assert_eq!(
            file.spatial_partition,
            SpatialPartition2D::new(
                (4_200_000.0, 3_100_000.0).into(),
                (4_300_000.0, 3_000_000.0).into()
            )
            .unwrap()
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn it_snaps_coarser_assets_and_skips_unconfigured_ones() {
        let server = Server::run();
        let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
        let mut dataset = definition.datasets[0].clone();
        // as harvested: a square `resolution` next to a grid whose y pixel size differs from it
        // by rounding, which tiles have and files must have too
        let grid_y_pixel_size = -9.999_999_999_98;
        dataset.spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked((399_960.0, 5_700_000.0).into(), 10.0, grid_y_pixel_size),
            GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([10979, 10979])).unwrap(),
        );
        dataset.bands = vec![crate::datasets::external::stac::StacProviderDatasetBand {
            asset_band: crate::datasets::external::stac::StacAssetBand {
                asset_title: "Red (band 4) - 10m".to_owned(),
                band_name: Some("B04".to_owned()),
            },
            band_descriptor: RasterBandDescriptor::new_unitless("B04".to_owned()),
            coarser_assets: vec![crate::datasets::external::stac::StacCoarserAsset {
                factor: NonZeroU32::new(6).unwrap(),
                asset_band: crate::datasets::external::stac::StacAssetBand {
                    asset_title: "Red (band 4) - 60m".to_owned(),
                    band_name: Some("B04".to_owned()),
                },
            }],
        }];
        let meta = StacMultiBandMetaData {
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: None,
            time_dimension: definition.time_dimension,
            dataset,
            page_limit: definition.page_limit,
            client: StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap(),
            query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
            max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
            max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
            item_time: StacItemTime::Datetime,
            datetime_frequency_aggregation: false,
            time_bounds: None,
            grid: StacGrid::default(),
            asset_prober: asset_probe::AssetProber::new(
                crate::util::tests::gdal_process_pool_without_workers(),
            ),
            cache_ttl_secs: definition.cache_ttl_secs,
            cloud_cover_filter: None,
        };
        let asset = |href: &str, title: &str, pixel_size: Option<f64>| {
            let mut asset = serde_json::json!({
                "href": href,
                "title": title,
                "data_type": "uint16",
                "bands": [{"name": "B04"}],
            });
            if let Some(pixel_size) = pixel_size {
                asset["proj:shape"] = serde_json::json!([2, 2]);
                asset["proj:transform"] =
                    serde_json::json!([pixel_size, 0, 500_000, 0, -pixel_size, 5_800_000]);
            }
            asset
        };
        let item: Item = serde_json::from_value(serde_json::json!({
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": "snapped",
            "geometry": null,
            "properties": {
                "datetime": "2026-04-01T00:00:00Z",
                "proj:code": "EPSG:32632",
                "proj:shape": [12, 12],
                "proj:transform": [10, 0, 500_000, 0, -10, 5_800_000]
            },
            "links": [],
            "assets": {
                // rounding errors of the metadata
                "B04_60m": asset("s3://example/B04_60m.jp2", "Red (band 4) - 60m", Some(60.000_000_000_6)),
                // the dataset has no coarser asset with factor 2
                "B04_20m": asset("s3://example/B04_20m.jp2", "Red (band 4) - 20m", Some(20.)),
                // without own projection fields, it inherits the item's 10 m grid and is no
                // native asset either, because its title differs
                "B04_60m_item": asset("s3://example/B04_60m_item.jp2", "Red (band 4) - 60m", None),
            }
        }))
        .unwrap();

        let mut files = Vec::new();
        meta.process_stac_item(&item, &mut files).unwrap();

        assert_eq!(files.len(), 1, "{files:?}");
        let file = &files[0].file;
        assert_eq!(
            file.params.file_path,
            PathBuf::from("s3://example/B04_60m.jp2")
        );
        assert_eq!(file.params.geo_transform.x_pixel_size.get(), 60.);
        assert_eq!(
            file.params.geo_transform.y_pixel_size.get(),
            grid_y_pixel_size * 6.
        );
        assert_eq!(
            file.spatial_partition,
            SpatialPartition2D::new(
                (500_000., 5_800_000.).into(),
                (500_120., 5_800_000. + 2. * grid_y_pixel_size * 6.).into()
            )
            .unwrap()
        );
    }

    /// A U8 EPSG:4326 dataset with an `NDVI` band on the 1/112 degree Sentinel-3 SYN grid, with
    /// the origin of the EUROPE region file that discovery samples.
    fn netcdf_meta(
        server: &Server,
        item_time: StacItemTime,
        gdal_process_pool: Arc<geoengine_operators::source::gdal_worker_process::GdalProcessPool>,
    ) -> StacMultiBandMetaData {
        let definition = make_stac_provider_def(DataProviderId::new(), server.url_str("/"));
        let mut dataset = definition.datasets[0].clone();
        dataset.data_type = geoengine_datatypes::raster::RasterDataType::U8;
        dataset.resolution =
            SpatialResolution::new_unchecked(0.008_928_571_428_571, 0.008_928_571_428_571);
        dataset.projection = SpatialReference::epsg_4326();
        dataset.spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked(
                (-10.995_535_714_293_83, 75.004_464_285_714_29).into(),
                0.008_928_571_428_571,
                -0.008_928_571_428_571,
            ),
            GridBoundingBox2D::new(
                GridIdx2D::new([-1680, -18929]),
                GridIdx2D::new([18480, 21391]),
            )
            .unwrap(),
        );
        dataset.bands = vec![crate::datasets::external::stac::StacProviderDatasetBand {
            asset_band: crate::datasets::external::stac::StacAssetBand {
                asset_title: "Normalised difference vegetation index".to_owned(),
                band_name: None,
            },
            band_descriptor: RasterBandDescriptor::new_unitless("NDVI".to_owned()),
            coarser_assets: vec![],
        }];
        StacMultiBandMetaData {
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: None,
            time_dimension: definition.time_dimension,
            dataset,
            page_limit: definition.page_limit,
            client: StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap(),
            query_cache: Arc::new(StacQueryCache::new(1024 * 1024, Duration::from_mins(1))),
            max_concurrent_cell_searches: NonZeroUsize::new(8).unwrap(),
            max_concurrent_asset_probes: NonZeroUsize::new(8).unwrap(),
            item_time,
            datetime_frequency_aggregation: false,
            time_bounds: None,
            grid: StacGrid::default(),
            cache_ttl_secs: definition.cache_ttl_secs,
            asset_prober: asset_probe::AssetProber::new(gdal_process_pool),
            cloud_cover_filter: None,
        }
    }

    /// A Sentinel-3 SYN V10 item: a 10-day composite whose `NetCDF` assets have no projection or
    /// raster metadata.
    fn s3_syn_v10_item(ndvi_href: &str, saa_href: &str) -> serde_json::Value {
        serde_json::json!({
            "type": "Feature",
            "stac_version": "1.1.0",
            "id": "S3B_SY_2_V10____20261101T000000_20261110T235959_EUROPE",
            "geometry": null,
            "properties": {
                "datetime": "2026-11-01T00:00:00Z",
                "start_datetime": "2026-11-01T00:00:00Z",
                "end_datetime": "2026-11-10T23:59:59Z",
                "proj:code": null
            },
            "links": [],
            "assets": {
                "NDVI": {
                    "href": ndvi_href,
                    "title": "Normalised difference vegetation index",
                    "type": "application/netcdf"
                },
                // no dataset band reads the sun azimuth angle, so it must not be probed
                "saa": {
                    "href": saa_href,
                    "title": "Sun azimuth angle",
                    "type": "application/netcdf"
                }
            }
        })
    }

    fn day(day: u8) -> TimeInterval {
        TimeInterval::new(
            DateTime::new_utc(2026, 11, day, 0, 0, 0),
            DateTime::new_utc(2026, 11, day + 1, 0, 0, 0),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn it_reads_the_grid_of_netcdf_assets_from_their_header() {
        let server = Server::run();
        let netcdf =
            std::fs::read(crate::test_data!("raster/netcdf_stac/s3_syn_v10_ndvi.nc")).unwrap();
        let ndvi_href = server.url_str("/data/NDVI.nc");
        let saa_href = server.url_str("/data/saa.nc");
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/collections/sentinel-2-l2a/items",
            ))
            .respond_with(responders::json_encoded(serde_json::json!({
                "type": "FeatureCollection",
                "features": [s3_syn_v10_item(&ndvi_href, &saa_href)],
                "links": []
            }))),
        );
        server.expect(
            Expectation::matching(request::path("/data/NDVI.nc"))
                .times(1..)
                .respond_with(
                    responders::status_code(200)
                        .append_header("Accept-Ranges", "none")
                        .body(netcdf),
                ),
        );
        // no expectation for `/data/saa.nc`: the server fails the test on any request to it

        let gdal_process_pool = crate::util::tests::gdal_process_pool_with_workers(1);
        let mut meta = netcdf_meta(&server, StacItemTime::Datetime, gdal_process_pool.clone());
        // the probed header stays cached only with a cache TTL
        meta.cache_ttl_secs = Some(CacheTtlSeconds::new(60));
        let items_url = Url::parse(&server.url_str("/collections/sentinel-2-l2a/items")).unwrap();
        let bbox = BoundingBox2D::new((-11.0, 74.9).into(), (-10.8, 75.0).into()).unwrap();
        let files = match meta
            .search_bbox(items_url, bbox, day(1), &noop_read_status_listener())
            .await
        {
            Ok(files) => files,
            Err(geoengine_operators::error::Error::LoadingInfo { source })
                if source
                    .downcast_ref::<asset_probe::AssetProbeError>()
                    .is_some_and(asset_probe::AssetProbeError::is_userfaultfd_unavailable) =>
            {
                // e.g. in a container with the default seccomp profile, but CI runs with
                // `seccomp=unconfined`, so this test of the probed assets must not pass there
                assert!(
                    std::env::var_os("CI").is_none(),
                    "userfaultfd must be available in CI: {source}"
                );
                tracing::warn!("skipping the header assertions: {source}");
                return;
            }
            Err(error) => panic!("the search should succeed: {error}"),
        };

        assert_eq!(files.len(), 1, "only the NDVI asset yields a file");
        assert_eq!(files[0].factor.get(), 1);
        let file = &files[0].file;
        assert_eq!(file.params.file_path, PathBuf::from(&ndvi_href));
        assert_eq!((file.params.width, file.params.height), (16, 8));
        assert_eq!(file.params.no_data_value, Some(255.));
        let origin = file.params.geo_transform.origin_coordinate;
        assert_approx_eq!(f64, origin.x, -10.995_535_714_285_715, epsilon = 1e-12);
        assert_approx_eq!(f64, origin.y, 75.004_464_285_714_29, epsilon = 1e-12);
        assert_approx_eq!(
            f64,
            file.params.geo_transform.x_pixel_size.get(),
            0.008_928_571_428_571,
            epsilon = 1e-15
        );
        assert!(
            file.params
                .gdal_config_options
                .as_ref()
                .unwrap()
                .contains(&(
                    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS".to_owned(),
                    ".tif,.tiff,.jp2,.nc".to_owned()
                ))
        );

        // the block reader finds the probed header under the parameters of the tile
        let header = geoengine_operators::source::gdal_worker_process::GdalPoolDispatcher::new(
            gdal_process_pool,
        )
        .cached_header(&geoengine_operators::source::gdal_read::file_id(
            &file.params,
        ))
        .expect("the probed header is cached for the tile");
        assert_eq!((header.levels[0].size_x, header.levels[0].size_y), (16, 8));
    }

    #[test]
    fn it_assigns_range_items_to_every_step_they_overlap() {
        let server = Server::run();
        let item: Item = serde_json::from_value(s3_syn_v10_item(
            "https://example.com/NDVI.nc",
            "https://example.com/saa.nc",
        ))
        .unwrap();

        let range_meta = netcdf_meta(
            &server,
            StacItemTime::Range,
            crate::util::tests::gdal_process_pool_without_workers(),
        );
        assert_eq!(
            range_meta
                .item_time_and_z_index(&item, Some(day(5)))
                .unwrap(),
            Some((day(5), 1_793_491_200_000)),
            "the composite of November 1 to 10 covers November 5"
        );
        assert_eq!(
            range_meta
                .item_time_and_z_index(&item, Some(day(10)))
                .unwrap(),
            Some((day(10), 1_793_491_200_000)),
            "the end of the range is inclusive"
        );
        assert_eq!(
            range_meta
                .item_time_and_z_index(&item, Some(day(11)))
                .unwrap(),
            None
        );

        let datetime_meta = netcdf_meta(
            &server,
            StacItemTime::Datetime,
            crate::util::tests::gdal_process_pool_without_workers(),
        );
        assert_eq!(
            datetime_meta
                .item_time_and_z_index(&item, Some(day(5)))
                .unwrap(),
            Some((day(1), 1_793_491_200_000)),
            "the item datetime snaps to its own step, which the caller filters out"
        );
    }

    #[test]
    fn it_rejects_items_longer_than_a_step_if_the_source_aggregates() {
        let server = Server::run();
        let mut meta = netcdf_meta(
            &server,
            StacItemTime::Range,
            crate::util::tests::gdal_process_pool_without_workers(),
        );
        meta.datetime_frequency_aggregation = true;

        let mut item = s3_syn_v10_item("https://example.com/NDVI.nc", "https://example.com/saa.nc");
        let ten_days: Item = serde_json::from_value(item.clone()).unwrap();
        let error = meta
            .item_time_and_z_index(&ten_days, Some(day(5)))
            .unwrap_err();
        assert!(
            error.to_string().contains("datetimeFrequencyAggregation"),
            "{error}"
        );

        // an orbit pass over midnight is shorter than a day, so it belongs to both days
        item["properties"]["start_datetime"] = "2026-11-04T23:54:00Z".into();
        item["properties"]["end_datetime"] = "2026-11-05T00:39:00Z".into();
        let pass: Item = serde_json::from_value(item).unwrap();
        for step in [day(4), day(5)] {
            assert!(
                meta.item_time_and_z_index(&pass, Some(step))
                    .unwrap()
                    .is_some()
            );
        }
    }

    fn stac_items_response() -> serde_json::Value {
        let json_str =
            include_str!("../../../../../test_data/stac_responses/items/code-de-marburg.json");
        serde_json::from_str(json_str).expect("code-de-marburg.json should be valid JSON")
    }

    fn token_response(
        access_token: &str,
        refresh_token: &str,
        expires_in: u64,
        refresh_expires_in: u64,
    ) -> serde_json::Value {
        serde_json::json!({
            "access_token": access_token,
            "refresh_token": refresh_token,
            "expires_in": expires_in,
            "refresh_expires_in": refresh_expires_in,
            "token_type": "Bearer",
        })
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn authenticated_stac_requests_use_and_refresh_tokens() {
        let server = Server::run();

        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/token"),
                request::headers(contains((
                    "content-type",
                    "application/x-www-form-urlencoded"
                ))),
                request::body(url_decoded(all_of![
                    contains(("grant_type", "password")),
                    contains(("username", "test-user")),
                    contains(("password", "test-password")),
                    contains(("client_id", "my-client-id")),
                ])),
            ])
            .times(1)
            .respond_with(responders::json_encoded(token_response(
                "access-token-1",
                "refresh-token-1",
                1,
                1,
            ))),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/token"),
                request::body(url_decoded(all_of![
                    contains(("grant_type", "refresh_token")),
                    contains(("refresh_token", "refresh-token-1")),
                    contains(("client_id", "my-client-id")),
                ])),
            ])
            .times(1)
            .respond_with(responders::json_encoded(token_response(
                "access-token-2",
                "refresh-token-2",
                1,
                1,
            ))),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/token"),
                request::body(url_decoded(all_of![
                    contains(("grant_type", "refresh_token")),
                    contains(("refresh_token", "refresh-token-2")),
                    contains(("client_id", "my-client-id")),
                ])),
            ])
            .times(1)
            .respond_with(responders::json_encoded(token_response(
                "access-token-3",
                "refresh-token-3",
                3_600,
                7_200,
            ))),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/initial-items"),
                request::headers(contains(("authorization", "Bearer access-token-1"))),
            ])
            .times(1)
            .respond_with(responders::json_encoded(stac_items_response())),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/next-items"),
                request::headers(contains(("authorization", "Bearer access-token-1"))),
            ])
            .times(1)
            .respond_with(responders::json_encoded(stac_items_response())),
        );

        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/refreshed-items"),
                request::headers(contains(("authorization", "Bearer access-token-3"))),
            ])
            .times(1)
            .respond_with(responders::json_encoded(stac_items_response())),
        );

        let client = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            crate::datasets::external::stac::StacRequestRegistry::new(),
        )
        .unwrap()
        .with_authentication(Some(
            crate::datasets::external::stac::StacProviderAuthentication {
                endpoint: server.url_str("/token"),
                client_id: "my-client-id".to_owned(),
                username: "test-user".to_owned(),
                password: "test-password".to_owned(),
            },
        ))
        .await
        .expect("initial password grant should succeed");

        let initial_query = StacQueryState::FirstPage {
            query_url: Url::parse(&server.url_str("/initial-items")).unwrap(),
            query_params: vec![],
        };
        query_stac_item_collection(&client, &initial_query, &NoopReadStatusListener)
            .await
            .expect("initial authenticated STAC request should succeed");

        let next_page_query = StacQueryState::NextPage {
            next_url: Url::parse(&server.url_str("/next-items")).unwrap(),
        };
        let cloned_client = client.clone();
        query_stac_item_collection(&cloned_client, &next_page_query, &NoopReadStatusListener)
            .await
            .expect("authenticated STAC pagination request should succeed");

        let authentication = client.authentication.as_ref().unwrap();
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                if authentication.access_token().await == "access-token-3" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("both access and refresh tokens should rotate before they expire");

        let refreshed_query = StacQueryState::FirstPage {
            query_url: Url::parse(&server.url_str("/refreshed-items")).unwrap(),
            query_params: vec![],
        };
        query_stac_item_collection(&cloned_client, &refreshed_query, &NoopReadStatusListener)
            .await
            .expect("refreshed authenticated STAC request should succeed");
    }

    /// Replicates the steps from `test_ndvi.http` without making real web requests:
    #[crate::ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn ndvi_stac_loading_info(app_ctx: PostgresContext<NoTls>) {
        let server = Server::run();
        // the time of the dataset; the collection does not know it, so it has none
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/sentinel-2-l2a"))
                .times(1..)
                .respond_with(responders::status_code(404)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/collections/sentinel-2-l2a/items",
            ))
            .times(1..=10)
            .respond_with(
                responders::status_code(200)
                    .append_header("Content-Type", "application/json")
                    .body(serde_json::to_string(&stac_items_response()).unwrap()),
            ),
        );

        let provider_id = DataProviderId::new();

        let admin_session = admin_login(&app_ctx).await;
        let admin_ctx = app_ctx.session_context(admin_session);
        admin_ctx
            .db()
            .add_layer_provider(
                make_stac_provider_def(
                    provider_id,
                    server.url_str("/").trim_end_matches('/').to_owned(),
                )
                .into(),
            )
            .await
            .unwrap();

        let provider = admin_ctx
            .db()
            .load_layer_provider(provider_id)
            .await
            .unwrap();

        let layer_id = geoengine_datatypes::dataset::LayerId("dataset/epsg32632_u16_10".to_owned());
        let data_id: DataId = ExternalDataId {
            provider_id,
            layer_id,
        }
        .into();

        let meta = provider
            .multi_band_gdal_meta_data(&data_id, ItemFilter::default())
            .await
            .expect("meta_data should succeed");

        let spatial_bounds = SpatialPartition2D::new(
            (499_980.0, 5_800_020.0).into(),
            (510_000.0, 5_790_000.0).into(),
        )
        .unwrap();
        let time_interval =
            TimeInterval::new_instant(DateTime::new_utc(2026, 1, 3, 0, 0, 0)).unwrap();

        let query = MultiBandGdalLoadingInfoQueryRectangle::new(
            spatial_bounds,
            time_interval,
            BandSelection::new_unchecked(vec![0, 1]),
        );

        let loading_info = meta
            .first_part(query)
            .await
            .expect("loading_info should succeed");

        let expected_time = TimeInterval::new(
            DateTime::new_utc(2026, 1, 3, 0, 0, 0),
            DateTime::new_utc(2026, 1, 4, 0, 0, 0),
        )
        .unwrap();

        let time_steps = loading_info.time_steps();
        assert!(
            time_steps.iter().any(|ts| ts == &expected_time),
            "loading_info should contain time step for 2026-01-03, got {time_steps:?}"
        );

        let tile_geo_transform =
            GeoTransform::new_unchecked((499_980.0, 5_800_020.0).into(), 10.0, -10.0);
        let tile = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(10980, 10980),
            tile_geo_transform,
        );

        if let Some(time_step) = time_steps.first() {
            let b08_params = loading_info.tile_files(*time_step, tile, 0);
            let b04_params = loading_info.tile_files(*time_step, tile, 1);

            assert!(
                !b08_params.is_empty(),
                "Should have B08 (NIR) band files for {time_step}"
            );
            assert!(
                !b04_params.is_empty(),
                "Should have B04 (Red) band files for {time_step}"
            );

            for param in &b08_params {
                assert!(
                    param.file_path.to_string_lossy().starts_with("s3://"),
                    "B08 file should use S3 URL: {:?}",
                    param.file_path
                );
            }
            for param in &b04_params {
                assert!(
                    param.file_path.to_string_lossy().starts_with("s3://"),
                    "B04 file should use S3 URL: {:?}",
                    param.file_path
                );
            }
        }
    }

    #[crate::ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn ndvi_stac_processing_graph(app_ctx: PostgresContext<NoTls>) {
        let server = Server::run();
        // the time of the dataset; the collection does not know it, so it has none
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/sentinel-2-l2a"))
                .times(1..)
                .respond_with(responders::status_code(404)),
        );
        server.expect(
            Expectation::matching(request::method_path(
                "GET",
                "/collections/sentinel-2-l2a/items",
            ))
            .times(0..=20)
            .respond_with(
                responders::status_code(200)
                    .append_header("Content-Type", "application/json")
                    .body(serde_json::to_string(&stac_items_response()).unwrap()),
            ),
        );

        let provider_id = DataProviderId::new();

        let admin_session = admin_login(&app_ctx).await;
        let admin_ctx = app_ctx.session_context(admin_session);

        let provider_def = crate::datasets::external::stac::StacDataProviderDefinition {
            name: "Sentinel 2 L2A from STAC".to_owned(),
            id: provider_id,
            description: "Test STAC provider for NDVI processing graph".to_owned(),
            priority: Some(50),
            api_url: server.url_str("/"),
            collection_name: "sentinel-2-l2a".to_owned(),
            s3_config: None,
            authentication: None,
            time_dimension: TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(
                TimeStep {
                    granularity: TimeGranularity::Days,
                    step: 1,
                },
            )),
            datasets: vec![
                crate::datasets::external::stac::StacProviderDataset {
                    name: "Sentinel-2 L2A EPSG:32632 U16 10m".to_owned(),
                    description: String::new(),
                    data_type: geoengine_datatypes::raster::RasterDataType::U16,
                    resolution: SpatialResolution::new_unchecked(10.0, 10.0),
                    projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_unchecked((399_960.0, 5_700_000.0).into(), 10.0, -10.0),
                        GridBoundingBox2D::new(
                            GridIdx2D::new([0, 0]),
                            GridIdx2D::new([10979, 10979]),
                        )
                        .unwrap(),
                    ),
                    bands: vec![
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Blue (band 2) - 10m".to_owned(),
                                band_name: Some("B02".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("B02".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Green (band 3) - 10m".to_owned(),
                                band_name: Some("B03".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("B03".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Water vapour (WVP) - 10m".to_owned(),
                                band_name: Some("WVP".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("WVP".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "NIR 1 (band 8) - 10m".to_owned(),
                                band_name: Some("B08".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("B08".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Red (band 4) - 10m".to_owned(),
                                band_name: Some("B04".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("B04".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                    ],
                },
                crate::datasets::external::stac::StacProviderDataset {
                    name: "Sentinel-2 L2A EPSG:32632 U8 20m".to_owned(),
                    description: String::new(),
                    data_type: geoengine_datatypes::raster::RasterDataType::U8,
                    resolution: SpatialResolution::new_unchecked(20.0, 20.0),
                    projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_unchecked((399_960.0, 5_700_000.0).into(), 20.0, -20.0),
                        GridBoundingBox2D::new(
                            GridIdx2D::new([0, 0]),
                            GridIdx2D::new([5489, 5489]),
                        )
                        .unwrap(),
                    ),
                    bands: vec![
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Aerosol optical thickness (AOT) - 20m".to_owned(),
                                band_name: Some("AOT".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("AOT".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                        crate::datasets::external::stac::StacProviderDatasetBand {
                            asset_band: crate::datasets::external::stac::StacAssetBand {
                                asset_title: "Scene classification map (SCL) - 20m".to_owned(),
                                band_name: Some("SCL".to_owned()),
                            },
                            band_descriptor: RasterBandDescriptor::new_unitless("SCL".to_owned()),
                            coarser_assets: Vec::new(),
                        },
                    ],
                },
            ],
            page_limit: 100,
            query_timeout_secs: 60,
            cache_ttl_secs: None,
            stac_grid: None,
            max_concurrent_cell_searches: None,
            datetime_frequency_aggregation: None,
            time_bounds: None,
            item_time: None,
            max_concurrent_asset_probes: None,
            cloud_cover_property: None,
        };

        admin_ctx
            .db()
            .add_layer_provider(provider_def.into())
            .await
            .unwrap();

        let ndvi_processing_graph_json = include_str!(
            "../../../../../test_data/api_calls/stac_provider/ndvi-processing-graph.json"
        );

        let processing_graph_json_with_provider = ndvi_processing_graph_json.replace(
            "_:b274275c-373d-4a3f-8b45-9b48e9614329",
            &format!("_:{provider_id}"),
        );

        let processing_graph: crate::processing_graphs::processing_graph::ProcessingGraph =
            serde_json::from_str(&processing_graph_json_with_provider)
                .expect("processing graph JSON should deserialize");

        let operator = processing_graph
            .operator
            .get_raster()
            .expect("processing graph operator should be raster");

        let execution_ctx = admin_ctx.execution_context().expect("execution context");

        let initialized = operator
            .clone()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_ctx,
            )
            .await
            .expect("operator should initialize");

        // Verify the operator initialized successfully - this tests that the processing graph
        // can be created and initialized with the STAC provider data
        let _result_descriptor = initialized.result_descriptor();
        // If we get here, the operator initialized successfully
    }

    /// Test that a discover-generated mapping JSON can be used directly as a
    /// `StacDataProvider`, validating the mapping format works for both the
    /// harvester and the runtime provider.
    #[crate::ge_context::test]
    async fn mapping_from_discover_works_as_stacdataprovider(app_ctx: PostgresContext<NoTls>) {
        // Load the discover-generated mapping JSON via the API layer (camelCase)
        let api_def: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_str(include_str!(
                "../../../../../test_data/stac_responses/expected-mapping-code-de.json"
            ))
            .expect("valid discover mapping fixture");

        let mut provider_def: crate::datasets::external::stac::StacDataProviderDefinition =
            api_def.into();

        // Use a placeholder URL (no actual HTTP calls needed for meta_data registration)
        provider_def.api_url = "https://stac.test/v1".to_owned();
        provider_def.id = DataProviderId::new();

        let admin_session = admin_login(&app_ctx).await;
        let admin_ctx = app_ctx.session_context(admin_session);

        admin_ctx
            .db()
            .add_layer_provider(provider_def.clone().into())
            .await
            .unwrap();

        let provider = admin_ctx
            .db()
            .load_layer_provider(provider_def.id)
            .await
            .unwrap();

        // Verify each dataset from the discover-generated mapping can be
        // resolved via meta_data (no HTTP calls needed at this stage)
        for dataset in &provider_def.datasets {
            let epsg_code = dataset.projection.code();
            let data_type_str = format!("{:?}", dataset.data_type).to_lowercase();
            let resolution = dataset.resolution.x().get() as u32;
            let stable_id = format!("epsg{epsg_code}_{data_type_str}_{resolution}");

            let layer_id = geoengine_datatypes::dataset::LayerId(format!("dataset/{stable_id}"));
            let data_id: DataId = ExternalDataId {
                provider_id: provider_def.id,
                layer_id,
            }
            .into();

            let meta_result = provider
                .multi_band_gdal_meta_data(&data_id, ItemFilter::default())
                .await;

            assert!(
                meta_result.is_ok(),
                "meta_data should succeed for dataset '{}' (stable_id: {})",
                dataset.name,
                stable_id
            );
        }
    }
}

#[cfg(test)]
mod grid_request_tests {
    use super::super::{
        StacAssetBand, StacDataProvider, StacDataProviderDefinition, StacGrid, StacItemTime,
        StacProviderDataset, StacProviderDatasetBand, cache::StacQueryCache,
    };
    use super::{FirstPart as _, StacMultiBandMetaData, stac_query_bbox};
    use futures::{StreamExt as _, TryStreamExt as _};
    use geoengine_datatypes::primitives::QueryRectangle;
    use geoengine_datatypes::{
        dataset::{DataId, DataProviderId, ExternalDataId, LayerId},
        primitives::{
            AxisAlignedRectangle, BandSelection, DateTime, RegularTimeDimension,
            SpatialPartition2D, SpatialResolution, TimeDimension, TimeGranularity, TimeInterval,
            TimeStep,
        },
        raster::{
            GeoTransform, GridBoundingBox2D, GridIdx2D, RasterDataType, TileIdx, TileInformation,
            TileSize,
        },
        spatial_reference::SpatialReference,
        util::Identifier,
    };
    use geoengine_operators::source::gdal_worker_process::NoopReadStatusListener;
    use geoengine_operators::{
        engine::{FootprintDetail, SpatialGridDescriptor},
        source::{
            ItemFilter, MultiBandGdalLoadingInfoPart, MultiBandGdalLoadingInfoQueryRectangle,
            MultiBandGdalMetaData as _, Percent, StepFootprint,
        },
    };
    use httptest::{
        Expectation, Server, all_of,
        matchers::{contains, key, not, request, url_decoded},
        responders,
    };
    use serde_json::{Value, json};
    use std::{
        path::PathBuf,
        sync::{Arc, Mutex},
        time::{Duration, Instant},
    };

    type LoadingMetadata = StacMultiBandMetaData;

    fn bounds(left: f64, right: f64) -> SpatialPartition2D {
        SpatialPartition2D::new((left, 1.).into(), (right, 0.).into()).unwrap()
    }

    /// The days `from` up to and excluding `to` of January 2026.
    fn window(from: u8, to: u8) -> TimeInterval {
        TimeInterval::new(
            DateTime::new_utc(2026, 1, from, 0, 0, 0),
            DateTime::new_utc(2026, 1, to, 0, 0, 0),
        )
        .unwrap()
    }

    fn interval(day: u8) -> TimeInterval {
        TimeInterval::new(
            DateTime::new_utc(2026, 1, day, 0, 0, 0),
            DateTime::new_utc(2026, 1, day + 1, 0, 0, 0),
        )
        .unwrap()
    }

    fn query(
        bounds: SpatialPartition2D,
        time: TimeInterval,
    ) -> MultiBandGdalLoadingInfoQueryRectangle {
        MultiBandGdalLoadingInfoQueryRectangle::new(bounds, time, BandSelection::first())
    }

    impl StacMultiBandMetaData {
        /// The files that the footprints of the first chunk of `time` come from, chunked and
        /// searched like in `footprints`.
        async fn first_coverage(
            &self,
            bounds: SpatialPartition2D,
            time: TimeInterval,
        ) -> geoengine_operators::util::Result<MultiBandGdalLoadingInfoPart> {
            let chunk = self
                .chunks(time)?
                .try_next()
                .await?
                .expect("a time has at least one chunk");
            self.footprint_files(
                bounds,
                self.chunk_cells(bounds, chunk)?,
                self.is_one_step(time)?,
            )
            .await
        }

        /// The footprints of the first chunk of `time` for a calendar.
        async fn first_availability(
            &self,
            bounds: SpatialPartition2D,
            time: TimeInterval,
        ) -> geoengine_operators::util::Result<Vec<StepFootprint>> {
            let part = self
                .footprints(
                    QueryRectangle::new(bounds, time, BandSelection::first()),
                    FootprintDetail::TimeSteps,
                )
                .await?
                .try_next()
                .await?;
            Ok(part.expect("footprints have at least one part"))
        }

        async fn all_time_steps(
            &self,
            time: TimeInterval,
        ) -> geoengine_operators::util::Result<Vec<TimeInterval>> {
            self.time_steps(time).await?.try_collect().await
        }
    }

    fn item(id: &str, left: f64) -> Value {
        json!({
            "type": "Feature", "stac_version": "1.1.0", "stac_extensions": [], "id": id,
            "geometry": {"type": "Polygon", "coordinates": [[[left, 0.], [left + 1., 0.],
                [left + 1., 1.], [left, 1.], [left, 0.]]]},
            "bbox": [left, 0., left + 1., 1.],
            "properties": {"datetime": "2026-01-03T12:00:00Z"}, "links": [],
            "assets": {"data": {"href": format!("https://assets.example/{id}.tif"),
                "title": "data", "data_type": "uint16", "proj:code": "EPSG:4326",
                "proj:shape": [10, 10], "proj:transform": [0.1, 0., left, 0., -0.1, 1.]}}
        })
    }

    fn collection(features: &[Value], next: Option<String>) -> Value {
        let links = next.map_or_else(Vec::new, |href| vec![json!({"rel": "next", "href": href})]);
        json!({"type": "FeatureCollection", "features": features, "links": links})
    }

    fn provider(server: &Server, cache_bytes: usize, grid: StacGrid) -> StacDataProvider {
        provider_with_registry(
            server,
            cache_bytes,
            grid,
            crate::datasets::external::stac::StacRequestRegistry::new(),
        )
    }

    /// The definition of a provider of one daily dataset on `server`.
    fn provider_definition(server: &Server, grid: StacGrid) -> StacDataProviderDefinition {
        let dataset = StacProviderDataset {
            name: "test".to_owned(),
            description: String::new(),
            data_type: RasterDataType::U16,
            resolution: SpatialResolution::new_unchecked(0.1, 0.1),
            projection: SpatialReference::epsg_4326(),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((0., 1.).into(), 0.1, -0.1),
                GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([9, 19])).unwrap(),
            ),
            bands: vec![StacProviderDatasetBand::new_unitless(StacAssetBand {
                asset_title: "data".to_owned(),
                band_name: None,
            })],
        };
        StacDataProviderDefinition {
            id: DataProviderId::new(),
            name: "test".to_owned(),
            description: String::new(),
            api_url: server.url_str("/"),
            collection_name: "test".to_owned(),
            s3_config: None,
            authentication: None,
            time_dimension: TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(
                TimeStep {
                    granularity: TimeGranularity::Days,
                    step: 1,
                },
            )),
            datasets: vec![dataset],
            priority: None,
            page_limit: 100,
            query_timeout_secs: 5,
            cache_ttl_secs: None,
            stac_grid: Some(grid),
            max_concurrent_cell_searches: None,
            item_time: None,
            max_concurrent_asset_probes: None,
            // most tests are about a server that aggregates
            datetime_frequency_aggregation: Some(true),
            // most tests are not about the time of the collection, which the metadata would ask for
            time_bounds: Some(TimeInterval::default()),
            cloud_cover_property: None,
        }
    }

    /// A provider without time bounds in its definition, which asks the collection for them.
    fn provider_asking_the_collection(server: &Server) -> StacDataProvider {
        let mut provider = provider(
            server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.time_bounds = None;
        provider
    }

    fn provider_with_registry(
        server: &Server,
        cache_bytes: usize,
        grid: StacGrid,
        request_registry: crate::datasets::external::stac::StacRequestRegistry,
    ) -> StacDataProvider {
        let mut provider = StacDataProvider::from_definition_with_request_registry(
            provider_definition(server, grid),
            request_registry,
            crate::util::tests::gdal_process_pool_without_workers(),
        )
        .unwrap();
        provider.query_cache = Arc::new(StacQueryCache::new(cache_bytes, Duration::from_mins(1)));
        provider
    }

    async fn metadata(provider: &StacDataProvider, index: usize) -> LoadingMetadata {
        provider
            .stac_meta_data(
                &DataId::External(ExternalDataId {
                    provider_id: provider.id,
                    layer_id: LayerId(format!("dataset/{index}")),
                }),
                ItemFilter::default(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn time_only_queries_use_provider_steps_without_stac_requests() {
        // No requests are expected.
        let server = Server::run();
        let mut provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let daily = TimeDimension::Regular(RegularTimeDimension::new(
            DateTime::new_utc(2026, 1, 1, 6, 0, 0).into(),
            TimeStep {
                granularity: TimeGranularity::Days,
                step: 2,
            },
        ));
        let at = |day, hour| DateTime::new_utc(2026, 1, day, hour, 0, 0);
        let daily_cases = [
            (
                TimeInterval::new(at(4, 8), at(7, 6)).unwrap(),
                vec![
                    TimeInterval::new(at(3, 6), at(5, 6)).unwrap(),
                    TimeInterval::new(at(5, 6), at(7, 6)).unwrap(),
                ],
            ),
            (
                TimeInterval::new(at(5, 6), at(5, 6)).unwrap(),
                vec![TimeInterval::new(at(5, 6), at(7, 6)).unwrap()],
            ),
            (
                TimeInterval::new(at(5, 8), at(5, 8)).unwrap(),
                vec![TimeInterval::new(at(5, 6), at(7, 6)).unwrap()],
            ),
        ];
        provider.time_dimension = daily;
        for (time, expected) in daily_cases {
            let steps = tokio::time::timeout(
                Duration::from_secs(2),
                metadata(&provider, 0).await.all_time_steps(time),
            )
            .await
            .expect("time-only queries must not perform STAC searches")
            .unwrap();
            assert_eq!(steps, expected);
        }

        // Time-only queries also bypass URL parsing and reprojection entirely.
        provider.api_url = "invalid STAC URL".to_owned();
        provider.datasets[0].projection = SpatialReference::new(
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg,
            0,
        );
        provider.time_dimension =
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Months,
                step: 1,
            }));
        let february = DateTime::new_utc(2024, 2, 1, 0, 0, 0);
        let march = DateTime::new_utc(2024, 3, 1, 0, 0, 0);
        let april = DateTime::new_utc(2024, 4, 1, 0, 0, 0);
        let steps = metadata(&provider, 0)
            .await
            .all_time_steps(
                TimeInterval::new(DateTime::new_utc(2024, 2, 15, 12, 0, 0), april).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            steps,
            &[
                TimeInterval::new(february, march).unwrap(),
                TimeInterval::new(march, april).unwrap(),
            ]
        );
    }

    #[tokio::test]
    async fn it_builds_time_steps_as_they_are_read() {
        // no request is expected
        let server = Server::run();
        let mut provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.time_dimension =
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Days,
                step: 1,
            }));
        // about 11 M days: built at once, they take seconds (about 3 s for 10,000 years in a debug
        // build); built as they are read, the first five take microseconds
        let years = TimeInterval::new(
            DateTime::new_utc(-15_000, 1, 1, 0, 0, 0),
            DateTime::new_utc(15_000, 1, 1, 0, 0, 0),
        )
        .unwrap();
        let metadata = metadata(&provider, 0).await;

        let started = Instant::now();
        let steps: Vec<_> = metadata
            .time_steps(years)
            .await
            .unwrap()
            .take(5)
            .try_collect()
            .await
            .unwrap();
        let elapsed = started.elapsed();

        assert_eq!(steps.len(), 5);
        assert_eq!(steps[0].start(), years.start());
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
    }

    #[tokio::test]
    async fn it_rejects_unsupported_time_dimensions_for_time_queries_without_stac_requests() {
        let server = Server::run();
        let mut provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        for dimension in [
            TimeDimension::Irregular,
            TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity: TimeGranularity::Days,
                step: 0,
            })),
        ] {
            provider.time_dimension = dimension;
            let result = metadata(&provider, 0)
                .await
                .all_time_steps(interval(3))
                .await;
            assert!(matches!(
                result,
                Err(geoengine_operators::error::Error::InvalidDataProviderConfig { .. })
            ));
        }
    }

    fn tile(left: f64) -> TileInformation {
        TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(10, 10),
            GeoTransform::new_unchecked((left, 1.).into(), 0.1, -0.1),
        )
    }

    fn assert_file(info: &MultiBandGdalLoadingInfoPart, left: f64, expected_id: &str) {
        assert_eq!(info.time_steps(), &[interval(3)]);
        let files = info.tile_files(interval(3), tile(left), 0);
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].file_path,
            PathBuf::from(format!("https://assets.example/{expected_id}.tif"))
        );
    }

    type SearchStarts = Arc<Mutex<Vec<Instant>>>;

    fn new_starts() -> SearchStarts {
        Arc::new(Mutex::new(Vec::new()))
    }

    fn expect_search(
        server: &Server,
        bbox: &str,
        features: Vec<Value>,
        delay: Duration,
        starts: SearchStarts,
    ) {
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/collections/test/items"),
                request::query(url_decoded(contains(("bbox", bbox.to_owned())))),
            ])
            .times(1)
            .respond_with(move || {
                starts.lock().unwrap().push(Instant::now());
                responders::delay_and_then(
                    delay,
                    responders::json_encoded(collection(&features, None)),
                )
            }),
        );
    }

    /// A server that does not know aggregations, so that window searches are not planned.
    fn expect_aggregation_unsupported(server: &Server) {
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/aggregate"))
                .times(0..)
                .respond_with(responders::status_code(404)),
        );
    }

    /// The aggregation of the days with items in the cell at 0°: each given day has two items.
    fn expect_aggregation(server: &Server, datetime: &str, days_with_items: &[&str]) {
        expect_aggregation_in(
            server,
            "0.00000,0.00000,1.00000,1.00000",
            datetime,
            days_with_items,
        );
    }

    /// The aggregation of the days with items in `bbox`: each given day has two items.
    fn expect_aggregation_in(
        server: &Server,
        bbox: &str,
        datetime: &str,
        days_with_items: &[&str],
    ) {
        // like CODE-DE: the buckets from the first to the last day with items, the others empty
        let day_of = |day: &str| chrono::DateTime::parse_from_rfc3339(day).unwrap();
        let mut buckets = Vec::new();
        if let (Some(first), Some(last)) = (days_with_items.first(), days_with_items.last()) {
            let mut day = day_of(first);
            while day <= day_of(last) {
                let key = day.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
                let frequency = if days_with_items.contains(&key.as_str()) {
                    2
                } else {
                    0
                };
                buckets.push(json!({"key": key, "data_type": "datetime", "frequency": frequency}));
                day += chrono::Duration::days(1);
            }
        }
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/collections/test/aggregate"),
                request::query(url_decoded(contains(("datetime", datetime.to_owned())))),
                request::query(url_decoded(contains(("bbox", bbox.to_owned())))),
                request::query(url_decoded(contains((
                    "datetime_frequency_interval",
                    "day".to_owned()
                )))),
            ])
            .times(1)
            .respond_with(responders::json_encoded(json!({"aggregations": [{
                "name": "datetime_frequency", "data_type": "frequency_distribution",
                "overflow": 0, "buckets": buckets,
            }]}))),
        );
    }

    /// Like `expect_search`, but only for one `datetime` query parameter.
    fn expect_search_at(
        server: &Server,
        bbox: &str,
        datetime: &str,
        features: Vec<Value>,
        delay: Duration,
        starts: SearchStarts,
    ) {
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/collections/test/items"),
                request::query(url_decoded(contains(("bbox", bbox.to_owned())))),
                request::query(url_decoded(contains(("datetime", datetime.to_owned())))),
            ])
            .times(1)
            .respond_with(move || {
                starts.lock().unwrap().push(Instant::now());
                responders::delay_and_then(
                    delay,
                    responders::json_encoded(collection(&features, None)),
                )
            }),
        );
    }

    async fn wait_for_starts(starts: &SearchStarts, count: usize) {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if starts.lock().unwrap().len() >= count {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("new STAC cells should start without a collection timer");
    }

    #[tokio::test]
    async fn it_shares_the_active_search_of_a_cell_even_when_the_cache_cannot_admit_it() {
        for cache_bytes in [0, 1, 1024 * 1024] {
            let server = Server::run();
            let starts = Arc::new(Mutex::new(Vec::new()));
            expect_search(
                &server,
                "0.00000,0.00000,1.00000,1.00000",
                vec![item("shared", 0.)],
                Duration::from_millis(150),
                starts.clone(),
            );
            let provider = provider(
                &server,
                cache_bytes,
                StacGrid {
                    target_number_of_cells: 64_800,
                },
            );
            let meta = metadata(&provider, 0).await;
            let first =
                tokio::spawn(
                    async move { meta.first_part(query(bounds(0.1, 0.4), interval(3))).await },
                );
            wait_for_starts(&starts, 1).await;
            let meta = metadata(&provider, 0).await;
            let (neighbor, other) = tokio::join!(
                meta.first_part(query(bounds(0.6, 0.9), interval(3))),
                meta.first_part(query(bounds(0.4, 0.6), interval(3))),
            );
            assert_file(&first.await.unwrap().unwrap(), 0., "shared");
            assert_file(&neighbor.unwrap(), 0., "shared");
            assert_file(&other.unwrap(), 0., "shared");
            if cache_bytes > 1 {
                assert_file(
                    &meta
                        .first_part(query(bounds(0., 1.), interval(3)))
                        .await
                        .unwrap(),
                    0.,
                    "shared",
                );
            }
        }
    }

    fn item_at(id: &str, left: f64, bottom: f64) -> Value {
        let mut result = item(id, left);
        result["geometry"]["coordinates"] = json!([[
            [left, bottom],
            [left + 1., bottom],
            [left + 1., bottom + 1.],
            [left, bottom + 1.],
            [left, bottom]
        ]]);
        result["bbox"] = json!([left, bottom, left + 1., bottom + 1.]);
        result["assets"]["data"]["proj:transform"][5] = json!(bottom + 1.);
        result
    }

    #[tokio::test]
    async fn it_gives_a_tile_spanning_four_cells_all_assets_without_duplicates() {
        use std::collections::HashSet;
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        let mut shared = item("across", 0.);
        shared["geometry"]["coordinates"] =
            json!([[[0., 0.], [2., 0.], [2., 2.], [0., 2.], [0., 0.]]]);
        shared["bbox"] = json!([0., 0., 2., 2.]);
        shared["assets"]["data"]["proj:shape"] = json!([20, 20]);
        shared["assets"]["data"]["proj:transform"][5] = json!(2.);
        for (bbox, id, left, bottom) in [
            ("0.00000,0.00000,1.00000,1.00000", "southwest", 0., 0.),
            ("1.00000,0.00000,2.00000,1.00000", "southeast", 1., 0.),
            ("0.00000,1.00000,1.00000,2.00000", "northwest", 0., 1.),
            ("1.00000,1.00000,2.00000,2.00000", "northeast", 1., 1.),
        ] {
            expect_search(
                &server,
                bbox,
                vec![item_at(id, left, bottom), shared.clone()],
                Duration::ZERO,
                starts.clone(),
            );
        }
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let area = SpatialPartition2D::new((0.5, 1.5).into(), (1.5, 0.5).into()).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            meta.first_part(query(area, interval(3))),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.time_steps(), &[interval(3)]);
        let tile = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(10, 10),
            GeoTransform::new_unchecked((0.5, 1.5).into(), 0.1, -0.1),
        );
        let files = result.tile_files(interval(3), tile, 0);
        assert_eq!(files.len(), 5);
        assert_eq!(
            files
                .iter()
                .map(|file| &file.file_path)
                .collect::<HashSet<_>>()
                .len(),
            5
        );
        let warm = meta.first_part(query(area, interval(3))).await.unwrap();
        assert_eq!(warm.tile_files(interval(3), tile, 0).len(), 5);
    }

    #[tokio::test]
    async fn it_chunk_search_fills_the_step_entries_of_its_cell() {
        let server = Server::run();
        expect_aggregation_unsupported(&server);
        let starts = new_starts();
        // `times(1)`: the steps afterwards must not search again
        expect_search(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);

        // the data query of the same step
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "found");

        // another step of the chunk, which has no items
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(4)))
            .await
            .unwrap();
        assert_eq!(info.time_steps(), &[interval(4)]);
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 0);

        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_without_a_cache_a_window_is_searched_only_step_by_step() {
        let server = Server::run();
        expect_aggregation_unsupported(&server);
        // one search per step, no window search before them, whose result could not be kept
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2)
                .respond_with(responders::json_encoded(collection(
                    &[item("found", 0.)],
                    None,
                ))),
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.time_steps().len(), 2);
    }

    #[tokio::test]
    async fn it_chunk_search_leaves_an_item_on_its_end_to_the_next_chunk() {
        let server = Server::run();
        expect_aggregation_unsupported(&server);
        let starts = new_starts();
        // 2026-01-07 is day 20460 since the epoch, so it starts a chunk of 30 days
        let mut boundary_item = item("boundary", 0.);
        boundary_item["properties"]["datetime"] = json!("2026-01-07T00:00:00Z");
        expect_search(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            vec![boundary_item],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(5, 7))
            .await
            .unwrap();

        assert_eq!(info.tile_files(interval(6), tile(0.), 0).len(), 0);
    }

    #[tokio::test]
    async fn it_searches_items_with_a_time_range_step_by_step() {
        let server = Server::run();
        let starts = new_starts();
        let bbox = "0.00000,0.00000,1.00000,1.00000";
        // a composite over two days, whose range decides its steps
        let mut composite = item("composite", 0.);
        composite["properties"] = json!({
            "datetime": null,
            "start_datetime": "2026-01-03T00:00:00Z",
            "end_datetime": "2026-01-04T23:59:59Z",
        });
        // only single steps are searched: a window search would not be expected and fail
        for day in [
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            "2026-01-04T00:00:00.000Z/2026-01-04T23:59:59.999999Z",
        ] {
            expect_search_at(
                &server,
                bbox,
                day,
                vec![composite.clone()],
                Duration::ZERO,
                starts.clone(),
            );
        }
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.item_time = StacItemTime::Range;
        // a source with items longer than a step must not aggregate
        provider.datetime_frequency_aggregation = false;
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 1);
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn it_counts_only_the_missing_searches_of_items_with_a_time_range() {
        let server = Server::run();
        let starts = new_starts();
        let bbox = "0.00000,0.00000,1.00000,1.00000";
        let mut composite = item("composite", 0.);
        composite["properties"] = json!({
            "datetime": null,
            "start_datetime": "2026-01-03T00:00:00Z",
            "end_datetime": "2026-01-04T23:59:59Z",
        });
        for day in [
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            "2026-01-04T00:00:00.000Z/2026-01-04T23:59:59.999999Z",
        ] {
            expect_search_at(
                &server,
                bbox,
                day,
                vec![composite.clone()],
                Duration::ZERO,
                starts.clone(),
            );
        }
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.item_time = StacItemTime::Range;
        // a source with items longer than a step must not aggregate
        provider.datetime_frequency_aggregation = false;
        provider.query_cache = Arc::new(
            StacQueryCache::new(1024 * 1024, Duration::from_mins(1)).with_max_footprint_searches(1),
        );
        let meta = metadata(&provider, 0).await;
        // the map loads both days, one search each, which fills the cache
        for day in [3, 4] {
            meta.first_part(query(bounds(0.1, 0.4), interval(day)))
                .await
                .unwrap();
        }

        // both steps are cached, so the window needs no search and stays within the limit
        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 1);
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn it_window_search_covers_only_the_missing_steps_of_a_chunk() {
        let server = Server::run();
        expect_aggregation_unsupported(&server);
        let starts = new_starts();
        let bbox = "0.00000,0.00000,1.00000,1.00000";
        // the last step of the chunk 2025-12-08 to 2026-01-07 is cached by a normal step query
        let mut jan6 = item("jan6", 0.);
        jan6["properties"]["datetime"] = json!("2026-01-06T12:00:00Z");
        expect_search_at(
            &server,
            bbox,
            "2026-01-06T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            vec![jan6],
            Duration::ZERO,
            starts.clone(),
        );
        // so the window search covers the chunk only up to that step
        expect_search_at(
            &server,
            bbox,
            "2025-12-08T00:00:00.000Z/2026-01-05T23:59:59.999999Z",
            vec![item("jan3", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(6)))
            .await
            .unwrap();
        assert_eq!(info.time_steps(), &[interval(6)]);
        assert_eq!(info.tile_files(interval(6), tile(0.), 0).len(), 1);

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(starts.lock().unwrap().len(), 2);

        // a warm window costs no request, and neither does a step it filled
        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(4)))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 0);
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn it_one_step_window_query_searches_only_that_step() {
        let server = Server::run();
        let starts = new_starts();
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), interval(3))
            .await
            .unwrap();
        assert_file(&info, 0., "found");
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_aggregation_skips_the_searches_of_steps_without_items() {
        let server = Server::run();
        let starts = new_starts();
        // one aggregation per chunk of 30 days: 2025-12-08, 2026-01-07 and 2026-02-06 up to 2026-03-08
        expect_aggregation(
            &server,
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-03T00:00:00.000Z"],
        );
        expect_aggregation(
            &server,
            "2026-01-07T00:00:00.000Z/2026-02-05T23:59:59.999999Z",
            &[],
        );
        expect_aggregation(
            &server,
            "2026-02-06T00:00:00.000Z/2026-03-07T23:59:59.999999Z",
            &[],
        );
        // only the one day with items is searched
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let window = TimeInterval::new(
            DateTime::new_utc(2026, 1, 1, 0, 0, 0),
            DateTime::new_utc(2026, 2, 15, 0, 0, 0),
        )
        .unwrap();

        // the window is answered chunk by chunk
        let parts = meta
            .footprints(
                QueryRectangle::new(bounds(0.1, 0.4), window, BandSelection::first()),
                FootprintDetail::Areas,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(parts.len(), 3);

        // the day with items has its files, and the empty ones are known without another request
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "found");
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(20)))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(20), tile(0.), 0).len(), 0);
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_a_window_search_answers_chunk_by_chunk() {
        let server = Server::run();
        let starts = new_starts();
        expect_aggregation_unsupported(&server);
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-07T00:00:00.000Z/2026-02-05T23:59:59.999999Z",
            vec![],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let window = TimeInterval::new(
            DateTime::new_utc(2026, 1, 1, 0, 0, 0),
            DateTime::new_utc(2026, 2, 15, 0, 0, 0),
        )
        .unwrap();

        let mut parts = meta
            .footprints(
                QueryRectangle::new(bounds(0.1, 0.4), window, BandSelection::first()),
                FootprintDetail::Areas,
            )
            .await
            .unwrap();

        // the first part has the steps up to the end of the chunk, the second one the next chunk
        let first = parts.try_next().await.unwrap().unwrap();
        assert_eq!(first.first().map(|step| step.time), Some(interval(1)));
        assert_eq!(
            first.last().map(|step| step.time.end()),
            Some(DateTime::new_utc(2026, 1, 7, 0, 0, 0).into())
        );
        let second = parts.try_next().await.unwrap().unwrap();
        assert_eq!(
            second.first().map(|step| step.time.start()),
            Some(DateTime::new_utc(2026, 1, 7, 0, 0, 0).into())
        );
        assert_eq!(
            second.last().map(|step| step.time.end()),
            Some(DateTime::new_utc(2026, 2, 6, 0, 0, 0).into())
        );

        // a window inside one chunk and a map tile are one part
        let parts = meta
            .loading_info(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(parts.len(), 1);
    }

    #[tokio::test]
    async fn it_availability_seeds_the_days_without_items_and_nothing_else() {
        let server = Server::run();
        let starts = new_starts();
        expect_aggregation(
            &server,
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-03T00:00:00.000Z"],
        );
        // only the day with items needs a search afterwards. A search for the other day would be
        // unexpected and fail, so the day without items must have been stored as empty
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_availability(bounds(0., 1.), window(3, 5))
            .await
            .unwrap();

        assert_eq!(
            info,
            [
                StepFootprint {
                    time: interval(3),
                    areas: vec![bounds(0., 1.)]
                },
                StepFootprint {
                    time: interval(4),
                    areas: vec![]
                }
            ]
        );
        assert_eq!(starts.lock().unwrap().len(), 0);

        // the day without items is known to be empty in the cell, which lies in the view
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(4)))
            .await
            .unwrap();
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 0);
        assert_eq!(starts.lock().unwrap().len(), 0);

        // the day with items is not, and gets its search
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "found");
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_availability_aggregates_a_chunk_of_a_view_once() {
        let server = Server::run();
        // a second aggregation of the chunk would be unexpected and fail; nothing is seeded, as
        // the view lies inside its cell, so only the kept aggregation answers the second window
        expect_aggregation_in(
            &server,
            "0.10000,0.00000,0.40000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-05T00:00:00.000Z"],
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let month = meta
            .first_availability(bounds(0.1, 0.4), window(3, 4))
            .await
            .unwrap();
        assert_eq!(month[0].areas, vec![]);

        let rest = meta
            .first_availability(bounds(0.1, 0.4), window(4, 6))
            .await
            .unwrap();
        assert_eq!(rest[0].areas, vec![]);
        assert_eq!(rest[1].areas, vec![bounds(0.1, 0.4)]);
    }

    #[tokio::test]
    async fn it_availability_of_items_with_a_time_range_aggregates_like_items_with_a_datetime() {
        // no search is expected: each item lies within one step, so the bucket of its start tells
        // its step, and a step without a bucket is empty
        let server = Server::run();
        expect_aggregation_in(
            &server,
            "0.10000,0.00000,0.40000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-05T00:00:00.000Z"],
        );
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.item_time = StacItemTime::Range;
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_availability(bounds(0.1, 0.4), window(5, 7))
            .await
            .unwrap();
        assert_eq!(info[0].areas, vec![bounds(0.1, 0.4)]);
        assert_eq!(info[1].areas, vec![]);
    }

    #[tokio::test]
    async fn it_availability_of_a_view_inside_a_cell_aggregates_the_view_and_seeds_nothing() {
        let server = Server::run();
        let starts = new_starts();
        // only the view is counted, not the cell around it
        expect_aggregation_in(
            &server,
            "0.10000,0.00000,0.40000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-03T00:00:00.000Z"],
        );
        // a day without items in the view may have items elsewhere in the cell: it is searched
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-04T00:00:00.000Z/2026-01-04T23:59:59.999999Z",
            vec![],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_availability(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info[0].areas, vec![bounds(0.1, 0.4)]);
        assert_eq!(info[1].areas, vec![]);
        assert_eq!(starts.lock().unwrap().len(), 0);

        meta.first_part(query(bounds(0.1, 0.4), interval(4)))
            .await
            .unwrap();
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_availability_over_too_many_cells_seeds_nothing() {
        let server = Server::run();
        let starts = new_starts();
        // any area: one day with items
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/aggregate"))
                .times(1)
                .respond_with(responders::json_encoded(json!({"aggregations": [{
                    "name": "datetime_frequency", "data_type": "frequency_distribution",
                    "overflow": 0,
                    "buckets": [{"key": "2026-01-03T00:00:00.000Z", "data_type": "datetime", "frequency": 2}],
                }]}))),
        );
        // the day without items was not stored, so it is searched
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-04T00:00:00.000Z/2026-01-04T23:59:59.999999Z",
            vec![],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let world = SpatialPartition2D::new((-180., 90.).into(), (180., -90.).into()).unwrap();

        let info = meta.first_availability(world, window(3, 5)).await.unwrap();
        assert_eq!(info[1].areas, vec![]);

        meta.first_part(query(bounds(0.1, 0.4), interval(4)))
            .await
            .unwrap();
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_availability_without_aggregation_answers_with_the_files() {
        let server = Server::run();
        let starts = new_starts();
        expect_aggregation_unsupported(&server);
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_availability(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();

        // without the aggregation, the area of the file found
        assert_eq!(info[0].areas.len(), 1);
        assert_ne!(info[0].areas, vec![bounds(0.1, 0.4)]);
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_a_provider_that_does_not_aggregate_never_asks_for_an_aggregation() {
        let server = Server::run();
        let starts = new_starts();
        // an aggregation request would be unexpected and fail
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.datetime_frequency_aggregation = false;
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_availability(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();

        // without the aggregation, the area of the file found
        assert_eq!(info[0].areas.len(), 1);
        assert_ne!(info[0].areas, vec![bounds(0.1, 0.4)]);
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_availability_of_a_cached_view_asks_nothing() {
        // an aggregation request would be unexpected and fail
        let server = Server::run();
        let starts = new_starts();
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-04T00:00:00.000Z/2026-01-04T23:59:59.999999Z",
            vec![],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        // the map loads the two days
        meta.first_part(query(bounds(0.1, 0.4), window(3, 5)))
            .await
            .unwrap();
        assert_eq!(starts.lock().unwrap().len(), 2);

        // the calendar of the same view is answered from what the map found
        let info = meta
            .first_availability(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        assert_eq!(info[0].areas, vec![bounds(0.1, 0.4)]);
        assert_eq!(info[1].areas, vec![]);
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn it_a_warm_window_does_not_ask_for_aggregation() {
        let server = Server::run();
        let starts = new_starts();
        expect_aggregation(
            &server,
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            &["2026-01-03T00:00:00.000Z"],
        );
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        for _ in 0..2 {
            meta.first_coverage(bounds(0.1, 0.4), window(3, 5))
                .await
                .unwrap();
        }

        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_concurrent_window_searches_of_a_cell_share_one_search() {
        let server = Server::run();
        expect_aggregation_unsupported(&server);
        let starts = new_starts();
        expect_search(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            vec![item("found", 0.)],
            Duration::from_millis(300),
            starts.clone(),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;

        let (first, second) = futures::join!(
            meta.first_coverage(bounds(0.1, 0.4), window(3, 5)),
            meta.first_coverage(bounds(0.1, 0.4), window(3, 5)),
        );
        assert_eq!(first.unwrap().tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(
            second.unwrap().tile_files(interval(3), tile(0.), 0).len(),
            1
        );
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_chunk_search_rejects_too_many_searches_without_requests() {
        // no requests are expected, not even the aggregation that plans the searches
        let server = Server::run();
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let world = SpatialPartition2D::new((-180., 90.).into(), (180., -90.).into()).unwrap();

        let result = meta.first_coverage(world, window(3, 5)).await;

        assert!(matches!(
            result,
            Err(geoengine_operators::error::Error::FootprintQueryTooLarge { .. })
        ));
    }

    #[tokio::test]
    async fn it_a_window_runs_only_the_counted_searches_when_the_cache_keeps_nothing() {
        let server = Server::run();
        let starts = new_starts();
        expect_aggregation_unsupported(&server);
        // the one search of the cell's chunk; a search of a single day would be unexpected and fail
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z",
            vec![item("found", 0.)],
            Duration::ZERO,
            starts.clone(),
        );
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        // a cache that takes no result, like a full one that refuses new entries
        provider.query_cache =
            Arc::new(StacQueryCache::new(1, Duration::from_mins(1)).with_max_footprint_searches(1));
        let meta = metadata(&provider, 0).await;

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();

        // the file of the first day, and the second day searched by the same request
        assert_eq!(info.time_steps(), &[interval(3), interval(4)]);
        assert_eq!(info.tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(info.tile_files(interval(4), tile(0.), 0).len(), 0);
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn it_the_time_of_the_datasets_comes_from_the_collection_once() {
        let server = Server::run();
        // a second request would be unexpected and fail
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test"))
                .times(1)
                .respond_with(responders::json_encoded(json!({
                    "id": "test",
                    "extent": {
                        "spatial": {"bbox": [[-180, -90, 180, 90]]},
                        "temporal": {"interval": [["2015-06-27T00:00:00Z", null]]},
                    },
                }))),
        );
        let provider = provider_asking_the_collection(&server);
        // 2015-06-27T00:00:00Z
        let start =
            geoengine_datatypes::primitives::TimeInstance::from_millis(1_435_363_200_000).unwrap();

        for index in [0, 0] {
            let descriptor = metadata(&provider, index)
                .await
                .result_descriptor()
                .await
                .unwrap();
            assert_eq!(
                descriptor.time.bounds,
                Some(
                    TimeInterval::new(start, geoengine_datatypes::primitives::TimeInstance::MAX)
                        .unwrap()
                )
            );
        }
    }

    #[tokio::test]
    async fn it_keeps_asking_for_the_time_of_the_collection_when_the_first_caller_gives_up() {
        let server = Server::run();
        // a second request, after the first one was cancelled, would be unexpected and fail
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test"))
                .times(1)
                .respond_with(responders::delay_and_then(
                    Duration::from_millis(300),
                    responders::json_encoded(json!({
                        "id": "test",
                        "extent": {
                            "spatial": {"bbox": [[-180, -90, 180, 90]]},
                            "temporal": {"interval": [["2015-06-27T00:00:00Z", null]]},
                        },
                    })),
                )),
        );
        let provider = provider_asking_the_collection(&server);

        assert!(
            tokio::time::timeout(Duration::from_millis(50), metadata(&provider, 0))
                .await
                .is_err()
        );
        let descriptor = metadata(&provider, 0)
            .await
            .result_descriptor()
            .await
            .unwrap();

        assert!(descriptor.time.bounds.is_some());
    }

    #[tokio::test]
    async fn it_the_time_of_the_datasets_in_the_provider_definition_overrides_the_collection() {
        // no requests are expected
        let server = Server::run();
        let bounds = TimeInterval::new(0, 1_000).unwrap();
        let mut definition = provider_definition(
            &server,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        definition.time_bounds = Some(bounds);
        let provider = StacDataProvider::from_definition(
            definition,
            crate::util::tests::gdal_process_pool_without_workers(),
        )
        .unwrap();

        let descriptor = metadata(&provider, 0)
            .await
            .result_descriptor()
            .await
            .unwrap();

        assert_eq!(descriptor.time.bounds, Some(bounds));
    }

    #[tokio::test]
    async fn it_one_step_runs_only_the_counted_searches_when_a_cached_step_expires() {
        let server = Server::run();
        let starts = new_starts();
        let day = "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z";
        // the cell east of 1° is cached by the map tiles; a second search of it would be unexpected and fail
        expect_search_at(
            &server,
            "1.00000,0.00000,2.00000,1.00000",
            day,
            vec![],
            Duration::ZERO,
            starts.clone(),
        );
        // the cell west of it is searched by the request and takes longer than the cached entry lives
        expect_search_at(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            day,
            vec![],
            Duration::from_millis(1_500),
            starts.clone(),
        );
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.query_cache = Arc::new(
            StacQueryCache::new(1024 * 1024, Duration::from_secs(1)).with_max_footprint_searches(1),
        );
        // the cells one after the other, so the cached cell is read after the slow search
        provider.max_concurrent_cell_searches = std::num::NonZeroUsize::MIN;
        let meta = metadata(&provider, 0).await;
        meta.first_part(query(bounds(1.1, 1.4), interval(3)))
            .await
            .unwrap();

        // one of the two cells is cached, so one search is counted, within the limit
        meta.first_coverage(bounds(0.5, 1.5), interval(3))
            .await
            .unwrap();

        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn it_a_window_without_a_cache_counts_the_searches_of_every_step() {
        // no requests are expected
        let server = Server::run();
        let mut provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        provider.query_cache =
            Arc::new(StacQueryCache::new(0, Duration::from_mins(1)).with_max_footprint_searches(1));
        let meta = metadata(&provider, 0).await;

        // one cell, but two steps: without a cache each step is a search of its own
        let result = meta.first_coverage(bounds(0.1, 0.4), window(3, 5)).await;

        assert!(matches!(
            result,
            Err(geoengine_operators::error::Error::FootprintQueryTooLarge {
                searches: 2,
                limit: 1
            })
        ));
    }

    #[tokio::test]
    async fn it_footprints_count_the_searches_they_still_need() {
        let server = Server::run();
        // only the data query below searches
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2..)
                .respond_with(responders::json_encoded(collection(&[], None))),
        );
        let mut provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 8,
            },
        );
        provider.query_cache = Arc::new(
            StacQueryCache::new(1024 * 1024, Duration::from_mins(1)).with_max_footprint_searches(1),
        );
        let meta = metadata(&provider, 0).await;
        let world = SpatialPartition2D::new((-180., 90.).into(), (180., -90.).into()).unwrap();

        // one step over more cells than the limit, and none of them is cached
        let one_step = meta.first_coverage(world, interval(3)).await;
        assert!(matches!(
            one_step,
            Err(geoengine_operators::error::Error::FootprintQueryTooLarge { .. })
        ));

        // the data of the step, as for its map tiles, has no limit and fills the cache
        meta.first_part(query(world, interval(3))).await.unwrap();

        // now the step needs no search, so its footprints are answered
        let one_step = meta.first_coverage(world, interval(3)).await;
        assert!(one_step.is_ok(), "{one_step:?}");

        let window = meta.first_coverage(world, window(3, 5)).await;
        assert!(matches!(
            window,
            Err(geoengine_operators::error::Error::FootprintQueryTooLarge { .. })
        ));

        // A chunk ends on January 7, so these two days are two parts of one step each. They are
        // still a window.
        let across_chunks = meta
            .first_coverage(
                world,
                TimeInterval::new(interval(6).start(), interval(7).end()).unwrap(),
            )
            .await;
        assert!(matches!(
            across_chunks,
            Err(geoengine_operators::error::Error::FootprintQueryTooLarge { .. })
        ));
    }

    #[tokio::test]
    async fn cells_of_one_query_are_searched_concurrently() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        for (bbox, id, left, bottom) in [
            ("0.00000,0.00000,1.00000,1.00000", "southwest", 0., 0.),
            ("1.00000,0.00000,2.00000,1.00000", "southeast", 1., 0.),
            ("0.00000,1.00000,1.00000,2.00000", "northwest", 0., 1.),
            ("1.00000,1.00000,2.00000,2.00000", "northeast", 1., 1.),
        ] {
            expect_search(
                &server,
                bbox,
                vec![item_at(id, left, bottom)],
                Duration::from_millis(300),
                starts.clone(),
            );
        }
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let area = SpatialPartition2D::new((0.5, 1.5).into(), (1.5, 0.5).into()).unwrap();
        // Four sequential 300 ms searches would take 1.2 s.
        let result = tokio::time::timeout(
            Duration::from_millis(800),
            meta.first_part(query(area, interval(3))),
        )
        .await
        .expect("cell searches of one query must run concurrently")
        .unwrap();
        assert_eq!(starts.lock().unwrap().len(), 4);
        let tile = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(10, 10),
            GeoTransform::new_unchecked((0.5, 1.5).into(), 0.1, -0.1),
        );
        assert_eq!(result.tile_files(interval(3), tile, 0).len(), 4);
    }

    #[tokio::test]
    async fn different_cells_start_independently() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        expect_search(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            vec![item("first", 0.)],
            Duration::from_millis(600),
            starts.clone(),
        );
        expect_search(
            &server,
            "2.00000,0.00000,3.00000,1.00000",
            vec![item("other", 2.)],
            Duration::ZERO,
            starts.clone(),
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        // Discover the server's quota before checking concurrent dispatch.
        server.expect(
            Expectation::matching(request::method_path("GET", "/quota-discovery"))
                .times(1)
                .respond_with(responders::status_code(200).body("null")),
        );
        provider
            .client
            .execute_json::<Value>(
                provider.client.get(server.url_str("/quota-discovery")),
                &crate::util::retry::RetryPolicy::new(),
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        let meta = metadata(&provider, 0).await;
        let first =
            tokio::spawn(
                async move { meta.first_part(query(bounds(0.1, 0.4), interval(3))).await },
            );
        wait_for_starts(&starts, 1).await;
        let meta = metadata(&provider, 0).await;
        let other = tokio::time::timeout(
            Duration::from_millis(400),
            meta.first_part(query(bounds(2.1, 2.4), interval(3))),
        )
        .await
        .unwrap()
        .unwrap();
        assert_file(&other, 2., "other");
        assert_file(&first.await.unwrap().unwrap(), 0., "first");
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn cancelled_caller_does_not_cancel_a_neighbors_cell_search() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        expect_search(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            vec![item("neighbor", 0.)],
            Duration::from_millis(150),
            starts.clone(),
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let first =
            tokio::spawn(
                async move { meta.first_part(query(bounds(0.1, 0.4), interval(3))).await },
            );
        wait_for_starts(&starts, 1).await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        let neighbor = metadata(&provider, 0)
            .await
            .first_part(query(bounds(0.6, 0.9), interval(3)))
            .await
            .unwrap();
        assert_file(&neighbor, 0., "neighbor");
    }

    #[tokio::test]
    async fn pagination_finishes_before_a_cell_is_cached() {
        let server = Server::run();
        let next = server.url_str("/next");
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(1)
                .respond_with(responders::json_encoded(collection(
                    &[item("a", 0.)],
                    Some(next),
                ))),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/next"))
                .times(1)
                .respond_with(responders::json_encoded(collection(
                    &[item("b", 0.5)],
                    None,
                ))),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let result = meta
            .first_part(query(bounds(0.1, 0.9), interval(3)))
            .await
            .unwrap();
        assert_eq!(result.tile_files(interval(3), tile(0.), 0).len(), 2);
        let cached = meta
            .first_part(query(bounds(0.6, 0.9), interval(3)))
            .await
            .unwrap();
        assert_eq!(cached.tile_files(interval(3), tile(0.), 0).len(), 2);
    }

    #[tokio::test]
    async fn provider_grid_counts_change_the_complete_search_cell() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        expect_search(
            &server,
            "0.00000,0.00000,90.00000,90.00000",
            vec![item("coarse", 0.)],
            Duration::ZERO,
            starts,
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 8,
            },
        );
        let result = metadata(&provider, 0)
            .await
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&result, 0., "coarse");
    }

    #[tokio::test]
    async fn projected_native_tile_selects_complete_wgs84_grid_cells() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        let mut asset = item("projected", 0.);
        asset["assets"]["data"]["proj:code"] = json!("EPSG:32632");
        asset["assets"]["data"]["proj:transform"] =
            json!([1000., 0., 500_000., 0., -1000., 5_800_000.]);
        let mut provider = provider(&server, 1024 * 1024, StacGrid::default());
        provider.datasets[0].projection = SpatialReference::new(
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg,
            32632,
        );
        provider.datasets[0].resolution = SpatialResolution::new_unchecked(1000., 1000.);
        provider.datasets[0].spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked((500_000., 5_800_000.).into(), 1000., -1000.),
            GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([9, 19])).unwrap(),
        );
        let projection = provider.datasets[0].projection;
        let projected_extent = projection
            .area_of_use_projected::<geoengine_datatypes::primitives::BoundingBox2D>()
            .unwrap();
        let grid = StacGrid::default().for_extent(projected_extent).unwrap();
        let area =
            SpatialPartition2D::new((500_100., 5_799_900.).into(), (500_900., 5_799_100.).into())
                .unwrap();
        let cell = grid.cells_for_bbox(area.as_bbox()).unwrap().next().unwrap();
        let clipped = grid.clip_cell_to_extent(cell.bbox).unwrap();
        let expected_bbox = stac_query_bbox(clipped, projection).unwrap().unwrap();
        expect_search(
            &server,
            &crate::util::format_stac_wgs84_bbox(expected_bbox),
            vec![asset],
            Duration::ZERO,
            starts.clone(),
        );
        let first_area = area;
        let adjacent_area =
            SpatialPartition2D::new((500_900., 5_799_900.).into(), (501_700., 5_799_100.).into())
                .unwrap();
        assert_eq!(
            grid.cells_for_bbox(first_area.as_bbox())
                .unwrap()
                .next()
                .unwrap()
                .index,
            cell.index
        );
        assert_eq!(
            grid.cells_for_bbox(adjacent_area.as_bbox())
                .unwrap()
                .next()
                .unwrap()
                .index,
            cell.index
        );
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            metadata(&provider, 0)
                .await
                .first_part(query(first_area, interval(3))),
        )
        .await
        .unwrap()
        .unwrap();
        let tile = TileInformation::new(
            TileIdx::new_y_x(0, 0),
            TileSize::new_unchecked(10, 10),
            GeoTransform::new_unchecked((500_000., 5_800_000.).into(), 1000., -1000.),
        );
        assert_eq!(result.tile_files(interval(3), tile, 0).len(), 1);
        metadata(&provider, 0)
            .await
            .first_part(query(adjacent_area, interval(3)))
            .await
            .unwrap();
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn layer_time_steps_share_keys_for_overlapping_non_aligned_queries() {
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        for day in [3, 4] {
            let mut asset = item(&format!("day{day}"), 0.);
            asset["properties"]["datetime"] = json!(format!("2026-01-{day:02}T12:00:00Z"));
            let response_starts = starts.clone();
            let datetime =
                format!("2026-01-{day:02}T00:00:00.000Z/2026-01-{day:02}T23:59:59.999999Z");
            server.expect(
                Expectation::matching(all_of![
                    request::method_path("GET", "/collections/test/items"),
                    request::query(url_decoded(contains((
                        "bbox",
                        "0.00000,0.00000,1.00000,1.00000"
                    )))),
                    request::query(url_decoded(contains(("datetime", datetime)))),
                ])
                .times(1)
                .respond_with(move || {
                    response_starts.lock().unwrap().push(Instant::now());
                    responders::delay_and_then(
                        Duration::from_millis(150),
                        responders::json_encoded(collection(&[asset.clone()], None)),
                    )
                }),
            );
        }
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let wide_time = TimeInterval::new(
            DateTime::new_utc(2026, 1, 3, 10, 0, 0),
            DateTime::new_utc(2026, 1, 5, 0, 0, 0),
        )
        .unwrap();
        let wide =
            tokio::spawn(async move { meta.first_part(query(bounds(0.1, 0.4), wide_time)).await });
        wait_for_starts(&starts, 1).await;
        let narrow_time = TimeInterval::new(
            DateTime::new_utc(2026, 1, 4, 3, 0, 0),
            DateTime::new_utc(2026, 1, 4, 5, 0, 0),
        )
        .unwrap();
        let narrow = metadata(&provider, 0)
            .await
            .first_part(query(bounds(0.6, 0.9), narrow_time))
            .await
            .unwrap();
        assert_eq!(narrow.time_steps(), &[interval(4)]);
        let wide = wide.await.unwrap().unwrap();
        assert_eq!(wide.time_steps(), &[interval(3), interval(4)]);
        assert_eq!(wide.tile_files(interval(3), tile(0.), 0).len(), 1);
        assert_eq!(wide.tile_files(interval(4), tile(0.), 0).len(), 1);
        assert_eq!(starts.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn terminal_cell_failure_is_shared_and_a_later_caller_retries() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        let response_starts = starts.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2)
                .respond_with(move || {
                    response_starts.lock().unwrap().push(Instant::now());
                    let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    responders::delay_and_then(
                        if first {
                            Duration::from_millis(150)
                        } else {
                            Duration::ZERO
                        },
                        responders::status_code(if first { 400 } else { 200 })
                            .append_header("Content-Type", "application/json")
                            .body(
                                serde_json::to_string(&collection(&[item("retry", 0.)], None))
                                    .unwrap(),
                            ),
                    )
                }),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let first =
            tokio::spawn(
                async move { meta.first_part(query(bounds(0.1, 0.4), interval(3))).await },
            );
        wait_for_starts(&starts, 1).await;
        let meta = metadata(&provider, 0).await;
        assert!(
            meta.first_part(query(bounds(0.6, 0.9), interval(3)))
                .await
                .is_err()
        );
        assert!(first.await.unwrap().is_err());
        let retry = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&retry, 0., "retry");
    }

    #[tokio::test]
    async fn it_shares_rate_limit_retries_between_cell_waiters() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = Server::run();
        let starts = Arc::new(Mutex::new(Vec::new()));
        let response_starts = starts.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2)
                .respond_with(move || {
                    response_starts.lock().unwrap().push(Instant::now());
                    let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    responders::status_code(if first { 429 } else { 200 })
                        .append_header("Content-Type", "application/json")
                        .body(
                            serde_json::to_string(&collection(&[item("retried", 0.)], None))
                                .unwrap(),
                        )
                }),
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        let first =
            tokio::spawn(
                async move { meta.first_part(query(bounds(0.1, 0.4), interval(3))).await },
            );
        wait_for_starts(&starts, 1).await;
        let neighbor = metadata(&provider, 0)
            .await
            .first_part(query(bounds(0.6, 0.9), interval(3)))
            .await
            .unwrap();
        assert_file(&neighbor, 0., "retried");
        assert_file(&first.await.unwrap().unwrap(), 0., "retried");
    }

    #[tokio::test]
    async fn it_tells_the_query_while_the_stac_api_rate_limits_its_search() {
        use geoengine_operators::source::gdal_worker_process::{
            ObservedThrottle, ReadId, ReadStatusListener,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct RecordingListener(Mutex<Vec<(Option<u16>, ReadId)>>);

        impl ReadStatusListener for RecordingListener {
            fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, _first: bool) {
                self.0
                    .lock()
                    .unwrap()
                    .push((Some(throttle.event.http_status), read));
            }

            fn throttled_read_ended(&self, read: ReadId) {
                self.0.lock().unwrap().push((None, read));
            }
        }

        let server = Server::run();
        let attempts = Arc::new(AtomicUsize::new(0));
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2)
                .respond_with(move || {
                    let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    responders::status_code(if first { 429 } else { 200 })
                        .append_header("Content-Type", "application/json")
                        .append_header("Retry-After", "1")
                        .body(
                            serde_json::to_string(&collection(&[item("retried", 0.)], None))
                                .unwrap(),
                        )
                }),
        );
        let provider = provider(
            &server,
            0,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let listener = Arc::new(RecordingListener::default());
        let mut rate_limited = query(bounds(0.1, 0.4), interval(3));
        rate_limited.read_status_listener = listener.clone();
        let info = metadata(&provider, 0)
            .await
            .first_part(rate_limited)
            .await
            .unwrap();
        assert_file(&info, 0., "retried");

        let heard = listener.0.lock().unwrap().clone();
        let [(Some(429), read), (None, ended)] = heard.as_slice() else {
            panic!("expected one rate limit that ends, heard {heard:?}");
        };
        assert_eq!(read, ended);
    }

    #[tokio::test]
    async fn it_returns_exhausted_rate_limit_retries_without_exponential_backoff() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/always-limited"))
                .times(crate::util::retry::DEFAULT_MAX_RETRIES as usize)
                .respond_with(responders::status_code(429).append_header("x-ratelimit-reset", "1")),
        );
        let client = super::StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            crate::datasets::external::stac::StacRequestRegistry::new(),
        )
        .unwrap();
        let state = super::StacQueryState::NextPage {
            next_url: server.url_str("/always-limited").parse().unwrap(),
        };
        let result = tokio::time::timeout(
            Duration::from_secs(12),
            super::query_stac_item_collection(&client, &state, &NoopReadStatusListener),
        )
        .await
        .expect("ten rate-limit attempts should finish with fixed cooldowns");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn it_coalesces_queued_paginated_cells_across_provider_quota_and_cancellation() {
        for cache_bytes in [0, 1024 * 1024] {
            let server = Server::run();
            let starts = Arc::new(Mutex::new(Vec::new()));
            server.expect(
                Expectation::matching(request::method_path("GET", "/collections/other/items"))
                    .times(1)
                    .respond_with(
                        responders::status_code(200)
                            .append_header("x-ratelimit-limit", "10, 10;w=1, 60;w=60")
                            .append_header("x-ratelimit-remaining", "0")
                            .append_header("x-ratelimit-reset", "1")
                            .body("null"),
                    ),
            );
            let first_starts = starts.clone();
            let next = server.url_str("/next");
            server.expect(
                Expectation::matching(request::method_path("GET", "/collections/test/items"))
                    .times(1)
                    .respond_with(move || {
                        first_starts.lock().unwrap().push(Instant::now());
                        responders::json_encoded(collection(
                            &[item("first", 0.)],
                            Some(next.clone()),
                        ))
                    }),
            );
            let next_starts = starts.clone();
            server.expect(
                Expectation::matching(request::method_path("GET", "/next"))
                    .times(1)
                    .respond_with(move || {
                        next_starts.lock().unwrap().push(Instant::now());
                        responders::delay_and_then(
                            Duration::from_millis(50),
                            responders::json_encoded(collection(&[item("second", 0.)], None)),
                        )
                    }),
            );
            let grid = StacGrid {
                target_number_of_cells: 64_800,
            };
            let request_registry = crate::datasets::external::stac::StacRequestRegistry::new();
            let mut other_provider =
                provider_with_registry(&server, cache_bytes, grid, request_registry.clone());
            other_provider.collection_name = "other".to_owned();
            let query_provider =
                provider_with_registry(&server, cache_bytes, grid, request_registry);
            let exhausted = Instant::now();
            other_provider
                .client
                .execute_json::<Value>(
                    other_provider
                        .client
                        .get(server.url_str("/collections/other/items")),
                    &crate::util::retry::RetryPolicy::new(),
                    &NoopReadStatusListener,
                )
                .await
                .unwrap();

            let initiating_meta = metadata(&query_provider, 0).await;
            let initiating = tokio::spawn(async move {
                initiating_meta
                    .first_part(query(bounds(0.1, 0.4), interval(3)))
                    .await
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let follower_meta = metadata(&query_provider, 0).await;
            let follower = tokio::spawn(async move {
                follower_meta
                    .first_part(query(bounds(0.6, 0.9), interval(3)))
                    .await
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            initiating.abort();
            assert!(
                starts.lock().unwrap().is_empty(),
                "another collection exhausted the shared quota"
            );
            let complete = tokio::time::timeout(Duration::from_secs(3), follower)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(complete.tile_files(interval(3), tile(0.), 0).len(), 2);
            let starts = starts.lock().unwrap();
            assert_eq!(starts.len(), 2, "one shared search fetches both pages once");
            assert!(starts[0].duration_since(exhausted) >= Duration::from_secs(1));
        }
    }

    #[tokio::test]
    async fn failed_next_page_does_not_publish_or_cache_partial_cell_results() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let server = Server::run();
        let next = server.url_str("/next");
        let attempts = Arc::new(AtomicUsize::new(0));
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections/test/items"))
                .times(2)
                .respond_with(move || {
                    let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                    responders::json_encoded(if first {
                        collection(&[item("partial", 0.)], Some(next.clone()))
                    } else {
                        collection(&[item("complete", 0.)], None)
                    })
                }),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/next"))
                .times(1)
                .respond_with(responders::status_code(400)),
        );
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );
        let meta = metadata(&provider, 0).await;
        assert!(
            meta.first_part(query(bounds(0.1, 0.4), interval(3)))
                .await
                .is_err()
        );
        let retry = meta
            .first_part(query(bounds(0.6, 0.9), interval(3)))
            .await
            .unwrap();
        assert_file(&retry, 0., "complete");
    }

    /// The definition of `provider_definition` with the cloud cover property of Earth Search and
    /// CODE-DE.
    fn provider_with_cloud_cover(server: &Server) -> StacDataProvider {
        StacDataProvider::from_definition(
            StacDataProviderDefinition {
                cloud_cover_property: Some("eo:cloud_cover".to_owned()),
                ..provider_definition(
                    server,
                    StacGrid {
                        target_number_of_cells: 64_800,
                    },
                )
            },
            crate::util::tests::gdal_process_pool_without_workers(),
        )
        .unwrap()
        .with_query_cache_capacity(1024 * 1024, Duration::from_mins(1))
    }

    fn cloud_cover_filter(max_cloud_cover: f64) -> ItemFilter {
        ItemFilter {
            max_cloud_cover: Some(Percent::new(max_cloud_cover).unwrap()),
        }
    }

    async fn filtered_metadata(
        provider: &StacDataProvider,
        item_filter: ItemFilter,
    ) -> geoengine_operators::util::Result<LoadingMetadata> {
        provider
            .stac_meta_data(
                &DataId::External(ExternalDataId {
                    provider_id: provider.id,
                    layer_id: LayerId("dataset/0".to_owned()),
                }),
                item_filter,
            )
            .await
    }

    fn item_with_cloud_cover(id: &str, cloud_cover: Option<f64>) -> Value {
        let mut result = item(id, 0.);
        if let Some(cloud_cover) = cloud_cover {
            result["properties"]["eo:cloud_cover"] = json!(cloud_cover);
        }
        result
    }

    /// A search of the cell at 0° on day 3 with the CQL2 filter `filter`, or without any filter.
    fn expect_filtered_search(server: &Server, filter: Option<&str>, features: &[Value]) {
        let response = responders::json_encoded(collection(features, None));
        let search = all_of![
            request::method_path("GET", "/collections/test/items"),
            request::query(url_decoded(contains((
                "bbox",
                "0.00000,0.00000,1.00000,1.00000"
            )))),
            request::query(url_decoded(contains((
                "datetime",
                "2026-01-03T00:00:00.000Z/2026-01-03T23:59:59.999999Z"
            )))),
        ];
        let expectation = match filter {
            Some(filter) => Expectation::matching(all_of![
                search,
                request::query(url_decoded(contains(("filter", filter.to_owned())))),
                request::query(url_decoded(contains(("filter-lang", "cql2-text")))),
                request::query(url_decoded(contains((
                    "fields",
                    format!(
                        "{},properties.eo:cloud_cover",
                        super::common::STAC_ITEM_FIELDS
                    )
                )))),
            ])
            .times(1)
            .respond_with(response),
            None => Expectation::matching(all_of![
                search,
                request::query(url_decoded(not(contains(key("filter"))))),
                request::query(url_decoded(not(contains(key("filter-lang"))))),
                request::query(url_decoded(contains((
                    "fields",
                    super::common::STAC_ITEM_FIELDS
                )))),
            ])
            .times(1)
            .respond_with(response),
        };
        server.expect(expectation);
    }

    /// An aggregation of `bbox` with the CQL2 filter `filter`, or without any filter, that finds
    /// no item at all.
    fn expect_filtered_aggregation_without_items(
        server: &Server,
        bbox: &str,
        filter: Option<&str>,
    ) {
        let response = responders::json_encoded(json!({"aggregations": [{
            "name": "datetime_frequency", "data_type": "frequency_distribution",
            "overflow": 0, "buckets": [],
        }]}));
        let aggregation = all_of![
            request::method_path("GET", "/collections/test/aggregate"),
            request::query(url_decoded(contains(("bbox", bbox.to_owned())))),
        ];
        let expectation = match filter {
            Some(filter) => Expectation::matching(all_of![
                aggregation,
                request::query(url_decoded(contains(("filter", filter.to_owned())))),
                request::query(url_decoded(contains(("filter-lang", "cql2-text")))),
            ])
            .times(1)
            .respond_with(response),
            None => Expectation::matching(all_of![
                aggregation,
                request::query(url_decoded(not(contains(key("filter"))))),
            ])
            .times(1)
            .respond_with(response),
        };
        server.expect(expectation);
    }

    #[tokio::test]
    async fn it_searches_with_the_cloud_cover_filter_and_drops_items_the_server_lets_pass() {
        let server = Server::run();
        // a server that ignores the filter: only the item at or below the maximum is read
        expect_filtered_search(
            &server,
            Some("eo:cloud_cover<=20.5"),
            &[
                item_with_cloud_cover("cloudy", Some(50.)),
                item_with_cloud_cover("unknown", None),
                item_with_cloud_cover("clear", Some(20.5)),
            ],
        );
        let provider = provider_with_cloud_cover(&server);
        let meta = filtered_metadata(&provider, cloud_cover_filter(20.5))
            .await
            .unwrap();

        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();

        assert_file(&info, 0., "clear");
    }

    #[tokio::test]
    async fn it_sends_no_cloud_cover_filter_for_100_percent() {
        let server = Server::run();
        expect_filtered_search(&server, None, &[item_with_cloud_cover("unknown", None)]);
        let provider = provider_with_cloud_cover(&server);
        let meta = filtered_metadata(&provider, cloud_cover_filter(100.))
            .await
            .unwrap();

        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "unknown");

        // no filter shares the search of 100 %, so it needs no request
        let meta = filtered_metadata(&provider, ItemFilter::default())
            .await
            .unwrap();
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "unknown");
    }

    #[tokio::test]
    async fn it_never_shares_cached_searches_between_cloud_cover_filters() {
        let server = Server::run();
        expect_filtered_search(
            &server,
            Some("eo:cloud_cover<=20"),
            &[item_with_cloud_cover("clear", Some(10.))],
        );
        expect_filtered_search(
            &server,
            Some("eo:cloud_cover<=30"),
            &[item_with_cloud_cover("hazy", Some(25.))],
        );
        expect_filtered_search(&server, None, &[item_with_cloud_cover("cloudy", Some(90.))]);
        let provider = provider_with_cloud_cover(&server);

        // each filter searches once, also when it is asked again
        for _ in 0..2 {
            for (item_filter, expected) in [
                (cloud_cover_filter(20.), "clear"),
                (cloud_cover_filter(30.), "hazy"),
                (ItemFilter::default(), "cloudy"),
            ] {
                let meta = filtered_metadata(&provider, item_filter).await.unwrap();
                let info = meta
                    .first_part(query(bounds(0.1, 0.4), interval(3)))
                    .await
                    .unwrap();
                assert_file(&info, 0., expected);
            }
        }
    }

    #[tokio::test]
    async fn it_aggregates_with_the_cloud_cover_filter_and_seeds_empty_days_per_filter() {
        let server = Server::run();
        // with the filter, the aggregation finds no item, so day 3 is stored as empty for it
        expect_filtered_aggregation_without_items(
            &server,
            "0.00000,0.00000,1.00000,1.00000",
            Some("eo:cloud_cover<=20"),
        );
        // without the filter, the empty day of the filter must not answer the map tile
        expect_filtered_search(&server, None, &[item_with_cloud_cover("cloudy", Some(90.))]);
        let provider = provider_with_cloud_cover(&server);

        let filtered = filtered_metadata(&provider, cloud_cover_filter(20.))
            .await
            .unwrap();
        let info = filtered
            .first_availability(bounds(0., 1.), window(3, 4))
            .await
            .unwrap();
        assert_eq!(
            info,
            [StepFootprint {
                time: interval(3),
                areas: vec![],
            }]
        );
        // the day is empty for the filter without a search
        let part = filtered
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_eq!(part.tile_files(interval(3), tile(0.), 0).len(), 0);

        let unfiltered = filtered_metadata(&provider, ItemFilter::default())
            .await
            .unwrap();
        let info = unfiltered
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "cloudy");
    }

    #[tokio::test]
    async fn it_aggregates_without_a_filter_for_100_percent() {
        let server = Server::run();
        expect_filtered_aggregation_without_items(&server, "0.00000,0.00000,1.00000,1.00000", None);
        let provider = provider_with_cloud_cover(&server);
        let meta = filtered_metadata(&provider, cloud_cover_filter(100.))
            .await
            .unwrap();

        let info = meta
            .first_availability(bounds(0., 1.), window(3, 4))
            .await
            .unwrap();
        assert_eq!(info[0].areas, vec![]);
    }

    #[tokio::test]
    async fn it_rejects_a_cloud_cover_filter_without_a_cloud_cover_property() {
        let server = Server::run();
        let provider = provider(
            &server,
            1024 * 1024,
            StacGrid {
                target_number_of_cells: 64_800,
            },
        );

        let error = filtered_metadata(&provider, cloud_cover_filter(20.))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                geoengine_operators::error::Error::ItemFilterNotSupported { .. }
            ),
            "{error:?}"
        );

        // 100 % filters nothing, so it needs no property
        filtered_metadata(&provider, cloud_cover_filter(100.))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn it_never_shares_aggregations_between_cloud_cover_filters() {
        let server = Server::run();
        // the view lies inside its cell, so no empty days are stored and only the kept
        // aggregation could answer a second request: `times(1)` each, and none for another filter
        let view = "0.10000,0.00000,0.40000,1.00000";
        expect_filtered_aggregation_without_items(&server, view, Some("eo:cloud_cover<=20"));
        expect_filtered_aggregation_without_items(&server, view, Some("eo:cloud_cover<=30"));
        expect_filtered_aggregation_without_items(&server, view, None);
        let provider = provider_with_cloud_cover(&server);

        for _ in 0..2 {
            for item_filter in [
                cloud_cover_filter(20.),
                cloud_cover_filter(30.),
                ItemFilter::default(),
            ] {
                let meta = filtered_metadata(&provider, item_filter).await.unwrap();
                let info = meta
                    .first_availability(bounds(0.1, 0.4), window(3, 4))
                    .await
                    .unwrap();
                assert_eq!(info[0].areas, vec![]);
            }
        }
    }

    #[tokio::test]
    async fn it_filters_window_searches_and_their_later_pages() {
        let server = Server::run();
        // the next page is asked as the server links it, without the parameters of the first
        // page, so only the check of the provider drops the cloudy item on it
        let next_page = server.url_str("/next-page");
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/collections/test/items"),
                request::query(url_decoded(contains((
                    "bbox",
                    "0.00000,0.00000,1.00000,1.00000"
                )))),
                request::query(url_decoded(contains((
                    "datetime",
                    "2025-12-08T00:00:00.000Z/2026-01-06T23:59:59.999999Z"
                )))),
                request::query(url_decoded(contains(("filter", "eo:cloud_cover<=20")))),
                request::query(url_decoded(contains(("filter-lang", "cql2-text")))),
            ])
            .times(1)
            .respond_with(responders::json_encoded(collection(
                &[item_with_cloud_cover("clear", Some(10.))],
                Some(next_page),
            ))),
        );
        server.expect(
            Expectation::matching(request::method_path("GET", "/next-page"))
                .times(1)
                .respond_with(responders::json_encoded(collection(
                    &[
                        item_with_cloud_cover("cloudy", Some(80.)),
                        item_with_cloud_cover("unknown", None),
                    ],
                    None,
                ))),
        );
        let mut provider = provider_with_cloud_cover(&server);
        // no aggregation, so that the window is searched
        provider.datetime_frequency_aggregation = false;
        let meta = filtered_metadata(&provider, cloud_cover_filter(20.))
            .await
            .unwrap();

        let info = meta
            .first_coverage(bounds(0.1, 0.4), window(3, 5))
            .await
            .unwrap();
        let files = info.tile_files(interval(3), tile(0.), 0);
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].file_path,
            PathBuf::from("https://assets.example/clear.tif")
        );

        // the map tile of the day uses what the window search found
        let info = meta
            .first_part(query(bounds(0.1, 0.4), interval(3)))
            .await
            .unwrap();
        assert_file(&info, 0., "clear");
    }

    #[crate::ge_context::test]
    async fn it_forwards_the_item_filter_of_a_graph_to_the_stac_provider(
        app_ctx: crate::contexts::PostgresContext<tokio_postgres::NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::layers::storage::LayerProviderDb;
        use geoengine_operators::engine::{
            ExecutionContext as _, ProcessingGraphOperatorPath, RasterOperator as _,
            RasterQueryProcessor as _,
        };
        use geoengine_operators::source::{MultiBandGdalSource, MultiBandGdalSourceParameters};

        let server = Server::run();
        // every search must carry the filter: one without it matches nothing and fails, also if
        // the execution context or the provider registry forwarded no filter
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/collections/test/items"),
                request::query(url_decoded(contains(("filter", "eo:cloud_cover<=20")))),
                request::query(url_decoded(contains(("filter-lang", "cql2-text")))),
            ])
            .times(1..)
            .respond_with(responders::json_encoded(collection(
                &[item_with_cloud_cover("clear", Some(10.))],
                None,
            ))),
        );
        let definition = StacDataProviderDefinition {
            cloud_cover_property: Some("eo:cloud_cover".to_owned()),
            // searches, not an aggregation, so that every request is an item search
            datetime_frequency_aggregation: None,
            ..provider_definition(
                &server,
                StacGrid {
                    target_number_of_cells: 64_800,
                },
            )
        };
        let provider_id = definition.id;

        let session = crate::util::tests::admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        ctx.db()
            .add_layer_provider(definition.clone().into())
            .await
            .unwrap();

        let source = MultiBandGdalSource {
            params: MultiBandGdalSourceParameters::new(geoengine_datatypes::dataset::NamedData {
                namespace: None,
                provider: Some(provider_id.to_string()),
                name: "dataset/0".to_owned(),
            })
            .with_item_filter(Some(cloud_cover_filter(20.))),
        };
        let execution_context = ctx.execution_context().unwrap();
        let initialized = source
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();
        let processor = initialized.query_processor().unwrap();
        let query_ctx = ctx
            .query_context(
                crate::processing_graphs::processing_graph::ProcessingGraphId::new(),
                crate::quota::ComputationId::new(),
            )
            .unwrap();
        let grid_bounds = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(execution_context.tiling_specification())
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(bounds(0.1, 0.4))
            .grid_bounds();

        let footprints = geoengine_operators::call_on_generic_raster_processor!(
            processor, p => p
                .footprint_query(
                    geoengine_datatypes::primitives::RasterQueryRectangle::new(
                        grid_bounds,
                        interval(3),
                        BandSelection::first(),
                    ),
                    FootprintDetail::Areas,
                    &query_ctx,
                )
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        );
        assert_eq!(footprints.len(), 1);
    }

    #[crate::ge_context::test]
    async fn it_stores_the_cloud_cover_property_of_a_provider(
        app_ctx: crate::contexts::PostgresContext<tokio_postgres::NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::layers::external::TypedDataProviderDefinition;
        use crate::layers::storage::LayerProviderDb;

        let server = Server::run();
        let definition = StacDataProviderDefinition {
            cloud_cover_property: Some("eo:cloud_cover".to_owned()),
            ..provider_definition(
                &server,
                StacGrid {
                    target_number_of_cells: 64_800,
                },
            )
        };

        let session = crate::util::tests::admin_login(&app_ctx).await;
        let db = app_ctx.session_context(session).db();
        db.add_layer_provider(definition.clone().into())
            .await
            .unwrap();

        let TypedDataProviderDefinition::StacDataProviderDefinition(loaded) = db
            .get_layer_provider_definition(definition.id)
            .await
            .unwrap()
        else {
            panic!("the provider should be a STAC provider");
        };
        assert_eq!(
            loaded.cloud_cover_property.as_deref(),
            Some("eo:cloud_cover")
        );
        assert_eq!(loaded, definition);
    }
}
