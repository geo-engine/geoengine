use crate::engine::{BoxRasterQueryProcessor, QueryProcessor, QueryProcessorExt};
use crate::source::{
    FileNotFoundHandling, GdalDatasetGeoTransform, GdalDatasetParameters,
    GdalLoadingInfoTemporalSlice, GdalSourceTimePlaceholder, TimeReference,
};
use crate::util::{Result, TemporaryGdalThreadLocalConfigOptions, spawn_query, spawn_query_task};
use crate::{
    engine::{QueryContext, RasterQueryProcessor},
    error::Error,
};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::BoxFuture;
use gdal::errors::GdalError;
use gdal::raster::{Buffer, GdalType, RasterBand, RasterCreationOptions};
use gdal::{Dataset, DriverManager, Metadata};
use geoengine_datatypes::primitives::{
    BandSelection, DateTimeParseFormat, RasterQueryRectangle, TimeInterval,
};
use geoengine_datatypes::primitives::{CacheHint, CacheTtlSeconds};
use geoengine_datatypes::raster::{
    ChangeGridBounds, GeoTransform, GridBlit, GridBoundingBox2D, GridBounds, GridIntersection,
    GridOrEmpty, GridSize, MapElements, MaskedGrid2D, NoDataValueGrid, Pixel, RasterTile2D,
    TileIdx, TilingSpecification, TilingStrategy,
};
use geoengine_datatypes::spatial_reference::SpatialReference;
use geoengine_error::classified_error;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use std::convert::TryInto;
use std::fmt::Display;
use std::path::Path;
use std::path::PathBuf;
use tracing::{debug, warn};

use super::{abortable_query_execution, spawn_blocking};

/// Errors of GDAL while a raster stream is written into a `GeoTIFF`.
#[classified_error(module = geotiff_error, strict)]
pub enum GeoTiffCreationError {
    #[error(internal, "Cannot create the GeoTIFF '{}'", path.display())]
    CreateGeoTiff { path: PathBuf, source: GdalError },

    #[error(
        internal,
        "Cannot write the description and time of the GeoTIFF band {band}"
    )]
    WriteBandMetadata { band: usize, source: GdalError },

    #[error(
        internal,
        "Cannot write the tile {tile_position:?} into the GeoTIFF band {band}"
    )]
    WriteTile {
        band: usize,
        tile_position: TileIdx,
        source: GdalError,
    },

    #[error(internal, "Cannot finish the GeoTIFF '{}'", path.display())]
    FinishGeoTiff { path: PathBuf, source: GdalError },

    #[error(internal, "Cannot read the bytes of the in-memory GeoTIFF '{}'", path.display())]
    ReadGeoTiffBytes { path: PathBuf, source: GdalError },
}

/// consume a raster stream and write it to a geotiff file, one band for each time step and selected band.
///
/// The `GeoTIFF` bands are grouped by time step: all selected bands of the first time step,
/// then all selected bands of the next time step, and so on. Within a time step, the bands are
/// ordered like `band_order`, or ascending like the stream if it is `None`. `band_order` must
/// contain each band of the query's band selection exactly once. For multiple selected bands,
/// each `GeoTIFF` band is described with the name of its raster band.
///
/// Without a no-data value, all bands share one internal mask, because `GeoTIFF` only supports
/// internal masks per dataset.
///
/// Note: the entire process is done in memory, and will take 2x the size of the raster
///       time series
#[expect(
    clippy::too_many_arguments,
    reason = "TODO: refactor to reduce arguments"
)]
pub async fn raster_stream_to_multiband_geotiff_bytes<T, C: QueryContext + 'static>(
    processor: BoxRasterQueryProcessor<T>,
    query_rect: RasterQueryRectangle,
    band_order: Option<Vec<u32>>,
    mut query_ctx: C,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    gdal_tiff_options: GdalGeoTiffOptions,
    tile_limit: Option<usize>,
    conn_closed: BoxFuture<'_, ()>,
    tiling_specification: TilingSpecification,
) -> Result<(Vec<u8>, CacheHint)>
where
    T: Pixel + GdalType,
{
    let result_descriptor = processor.raster_result_descriptor(); // TODO: we can now push the "real" data bounds to the GTiff?
    let tiling_grid_def = result_descriptor.tiling_grid_definition(tiling_specification);
    let tiling_strategy = tiling_grid_def.generate_data_tiling_strategy();

    let band_order = band_order.unwrap_or_else(|| query_rect.attributes().as_vec());
    let geotiff_band_positions = geotiff_band_positions(query_rect.attributes(), &band_order)?;
    let band_names = band_order
        .iter()
        .map(|&band| {
            result_descriptor
                .bands
                .bands()
                .get(band as usize)
                .map_or_else(|| band.to_string(), |band| band.name.clone())
        })
        .collect::<Vec<_>>();

    let query_abort_trigger = query_ctx.abort_trigger()?;
    let runtime = query_ctx.processing_runtime();

    // query, GeoTIFF writing and copying the bytes run as one task off the caller's runtime
    let work = async move {
        let tiles =
            consume_stream_into_vec(processor, query_rect.clone(), query_ctx, tile_limit).await?;
        write_multiband_geotiff_bytes(
            tiles,
            &query_rect,
            band_names,
            geotiff_band_positions,
            tiling_strategy,
            gdal_tiff_options,
            gdal_tiff_metadata,
        )
        .await
    };

    abortable_query_execution(
        spawn_query_task(runtime, work),
        conn_closed,
        query_abort_trigger,
    )
    .await
}

/// For each band of `band_selection`, in ascending order, its position in `band_order`
fn geotiff_band_positions(
    band_selection: &BandSelection,
    band_order: &[u32],
) -> Result<Vec<usize>> {
    let positions = band_selection
        .as_slice()
        .iter()
        .map(|band| band_order.iter().position(|b| b == band))
        .collect::<Option<Vec<_>>>();

    match positions {
        Some(positions) if band_order.len() == positions.len() => Ok(positions),
        _ => Err(Error::GeoTiffBandOrderMustMatchBandSelection {
            band_order: band_order.to_vec(),
            band_selection: band_selection.as_vec(),
        }),
    }
}

/// Writes the tiles into a `GeoTIFF`.
///
/// `band_names` are the names of the `GeoTIFF` bands of one time step, and
/// `geotiff_band_positions` maps the `i`-th selected band, in stream order, to its `GeoTIFF` band.
async fn write_multiband_geotiff_bytes<T>(
    tiles: Vec<RasterTile2D<T>>,
    query_rect: &RasterQueryRectangle,
    band_names: Vec<String>,
    geotiff_band_positions: Vec<usize>,
    tiling_strategy: TilingStrategy,
    gdal_tiff_options: GdalGeoTiffOptions,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
) -> Result<(Vec<u8>, CacheHint)>
where
    T: Pixel + GdalType,
{
    let (initial_tile_time, file_path, dataset, writer) = create_multiband_dataset_and_writer(
        &tiles,
        query_rect,
        tiling_strategy,
        gdal_tiff_options,
        gdal_tiff_metadata,
    )?;

    let selected_bands = query_rect.attributes().as_vec();

    let cache_hint = spawn_blocking(move || {
        let num_bands = band_names.len().max(1);
        let mut time_step_idx = 0;
        let mut tile_idx_in_time_step = 0;
        let mut time = initial_tile_time;

        let mut cache_hint = CacheHint::max_duration();

        for band_position in 0..num_bands {
            let band = band_position + 1;
            describe_band(&dataset, band, &band_names, band_position)
                .context(geotiff_error::WriteBandMetadata { band })?;
        }

        for tile in tiles {
            if tile.time != time {
                // new time step => next bands
                time = tile.time;
                time_step_idx += 1;
                tile_idx_in_time_step = 0;

                for band_position in 0..num_bands {
                    let band = time_step_idx * num_bands + band_position + 1;
                    describe_band(&dataset, band, &band_names, band_position)
                        .and_then(|()| set_band_time(&dataset, band, time))
                        .context(geotiff_error::WriteBandMetadata { band })?;
                }
            }

            // The stream delivers the selected bands of each tile position in ascending order,
            // so the position of the tile in its tile position is the index of its band in the selection.
            let selection_idx = tile_idx_in_time_step % num_bands;
            debug_assert_eq!(
                Some(&tile.band),
                selected_bands.get(selection_idx),
                "raster stream should deliver the bands of a tile position in ascending order"
            );
            let band_position = geotiff_band_positions[selection_idx];
            tile_idx_in_time_step += 1;

            cache_hint.merge_with(&tile.cache_hint);

            writer.write_tile_into_band(
                tile,
                &dataset,
                time_step_idx * num_bands + band_position + 1,
            )?;
        }

        Result::<CacheHint, Error>::Ok(cache_hint)
    })
    .await??;

    Ok((
        spawn_blocking(move || take_mem_file_bytes(file_path)).await??,
        cache_hint,
    ))
}

/// The bytes of the in-memory file `path`, which is removed.
fn take_mem_file_bytes(path: PathBuf) -> Result<Vec<u8>, GeoTiffCreationError> {
    gdal::vsi::get_vsi_mem_file_bytes_owned(&path).context(geotiff_error::ReadGeoTiffBytes { path })
}

/// Sets the description of the `GeoTIFF` band `band_idx` (1-based) to the name of the raster band at `band_position`
fn describe_band(
    dataset: &Dataset,
    band_idx: usize,
    band_names: &[String],
    band_position: usize,
) -> Result<(), GdalError> {
    // a single raster band keeps the `GeoTIFF` band without description, as before multiple raster bands were supported
    if band_names.len() < 2 {
        return Ok(());
    }

    if let Some(band_name) = band_names.get(band_position) {
        dataset.rasterband(band_idx)?.set_description(band_name)?;
    }
    Ok(())
}

/// Sets the time metadata of the `GeoTIFF` band `band_idx` (1-based) to `time`
fn set_band_time(dataset: &Dataset, band_idx: usize, time: TimeInterval) -> Result<(), GdalError> {
    let mut band = dataset.rasterband(band_idx)?;
    band.set_metadata_item(
        "start",
        &time.start().as_datetime_string_with_millis(),
        "time",
    )?;
    band.set_metadata_item("end", &time.end().as_datetime_string_with_millis(), "time")
}

fn create_multiband_dataset_and_writer<T>(
    tiles: &[RasterTile2D<T>],
    query_rect: &RasterQueryRectangle,
    tiling_strategy: TilingStrategy,
    gdal_tiff_options: GdalGeoTiffOptions,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
) -> Result<(TimeInterval, PathBuf, Dataset, GdalDatasetWriter<T>), Error>
where
    T: Pixel + GdalType,
{
    let (initial_tile_info, initial_tile_time) = {
        let tile = &tiles
            .first()
            .expect("tiles should not be empty because query rectangle in not empty");
        (tile.tile_information(), tile.time)
    };

    let strat = TilingStrategy {
        tile_size: initial_tile_info.tile_size,
        geo_transform: initial_tile_info.global_geo_transform,
    };
    let num_bands = query_rect.attributes().count() as usize;
    let num_tiles_per_timestep = strat
        .global_pixel_grid_bounds_to_tile_grid_bounds(query_rect.spatial_bounds())
        .num_tiles()
        * num_bands;
    let num_timesteps = tiles.len() / num_tiles_per_timestep;

    let coordinate_of_ul_query_pixel = strat
        .geo_transform
        .grid_idx_to_pixel_upper_left_coordinate_2d(query_rect.spatial_bounds().min_index());
    let output_geo_transform = GeoTransform::new_typed(
        coordinate_of_ul_query_pixel,
        tiling_strategy.geo_transform.x_pixel_size(),
        tiling_strategy.geo_transform.y_pixel_size(),
    );
    let out_pixel_bounds = query_rect.spatial_bounds();

    let uncompressed_byte_size =
        query_rect.spatial_bounds().number_of_elements() * std::mem::size_of::<T>();

    let use_big_tiff =
        gdal_tiff_options.force_big_tiff || uncompressed_byte_size >= BIG_TIFF_BYTE_THRESHOLD;

    let gdal_compression_num_threads = gdal_tiff_options.compression_num_threads.to_string();

    let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));

    let gdal_config_options = if gdal_tiff_metadata.no_data_value.is_none() {
        // If we want to write a mask into the geotiff we need to do that internaly because of vismem.
        Some(vec![(
            "GDAL_TIFF_INTERNAL_MASK".to_string(),
            "YES".to_string(),
        )])
    } else {
        None
    };

    let option_vars = gdal_config_options
        .as_deref()
        .map(TemporaryGdalThreadLocalConfigOptions::new);

    let spatial_ref = gdal_tiff_metadata.spatial_reference.try_into()?;
    let create = || -> Result<Dataset, GdalError> {
        let options = create_gdal_tiff_options(
            &gdal_compression_num_threads,
            gdal_tiff_options.as_cog,
            use_big_tiff,
        )?;
        let driver = DriverManager::get_driver_by_name("GTiff")?;
        let mut dataset = driver.create_with_band_type_with_options::<T, _>(
            &file_path,
            query_rect.spatial_bounds().axis_size_x(),
            query_rect.spatial_bounds().axis_size_y(),
            num_timesteps * num_bands,
            &options,
        )?;
        dataset.set_spatial_ref(&spatial_ref)?;
        dataset.set_geo_transform(&output_geo_transform.into())?;

        for band_idx in 0..dataset.raster_count() {
            let mut band = dataset.rasterband(band_idx + 1)?;
            if let Some(no_data) = gdal_tiff_metadata.no_data_value {
                band.set_no_data_value(Some(no_data))?;
            } else {
                // only allowed option for internal masks
                band.create_mask_band(true)?;
                break;
            }
        }
        Ok(dataset)
    };
    let dataset = create().context(geotiff_error::CreateGeoTiff { path: &file_path })?;

    let writer = GdalDatasetWriter::<T> {
        gdal_tiff_options,
        gdal_tiff_metadata,
        output_pixel_grid_bounds: out_pixel_bounds,
        output_geo_transform,
        use_big_tiff,
        _type: Default::default(),
    };

    drop(option_vars);

    Ok((initial_tile_time, file_path, dataset, writer))
}

async fn consume_stream_into_vec<T, C: QueryContext + 'static>(
    processor: BoxRasterQueryProcessor<T>,
    query_rect: geoengine_datatypes::primitives::RasterQueryRectangle,
    query_ctx: C,
    tile_limit: Option<usize>,
) -> Result<Vec<RasterTile2D<T>>>
where
    T: Pixel + GdalType,
{
    let mut tile_stream = processor
        .query_into_owned_boxed_stream(query_rect, Box::new(query_ctx))
        .await?
        .enumerate();
    let mut tiles = Vec::new();
    while let Some((tile_index, tile)) = tile_stream.next().await {
        if tile_limit.map_or_else(|| false, |limit| tile_index >= limit) {
            return Err(Error::TileLimitExceeded {
                limit: tile_limit.expect("limit exist because it is exceeded"),
            });
        }

        tiles.push(tile?);
    }
    Ok(tiles)
}

#[expect(
    clippy::too_many_arguments,
    clippy::missing_panics_doc,
    reason = "TODO: refactor to reduce arguments; a query of one time step has one result"
)]
pub async fn single_timestep_raster_stream_to_geotiff_bytes<
    G: ToGeoTiffProgressConsumer + Send,
    T,
    C: QueryContext + 'static,
>(
    processor: BoxRasterQueryProcessor<T>,
    query_rect: RasterQueryRectangle,
    query_ctx: C,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    gdal_tiff_options: GdalGeoTiffOptions,
    tile_limit: Option<usize>,
    conn_closed: BoxFuture<'_, ()>,
    progress_consumer: G,
) -> Result<Vec<u8>>
where
    T: Pixel + GdalType,
{
    let mut timesteps = raster_stream_to_geotiff_bytes(
        processor,
        query_rect,
        query_ctx,
        gdal_tiff_metadata,
        gdal_tiff_options,
        tile_limit,
        conn_closed,
        progress_consumer,
    )
    .await?;

    if timesteps.len() == 1 {
        Ok(timesteps
            .pop()
            .expect("there should be exactly one timestep"))
    } else {
        Err(Error::InvalidNumberOfTimeSteps {
            expected: 1,
            found: timesteps.len(),
        })
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "TODO: refactor to reduce arguments"
)]
pub async fn raster_stream_to_geotiff_bytes<
    G: ToGeoTiffProgressConsumer + Send,
    T,
    C: QueryContext + 'static,
>(
    processor: BoxRasterQueryProcessor<T>,
    query_rect: RasterQueryRectangle,
    query_ctx: C,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    gdal_tiff_options: GdalGeoTiffOptions,
    tile_limit: Option<usize>,
    conn_closed: BoxFuture<'_, ()>,
    progress_consumer: G,
) -> Result<Vec<Vec<u8>>>
where
    T: Pixel + GdalType,
{
    let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));

    let result = raster_stream_to_geotiff(
        &file_path,
        processor,
        query_rect,
        query_ctx,
        gdal_tiff_metadata,
        gdal_tiff_options,
        tile_limit,
        conn_closed,
        progress_consumer,
    )
    .await?
    .into_iter()
    .map(|x| match x.params {
        Some(p) => take_mem_file_bytes(p.file_path),
        None => Ok(vec![]),
    })
    .collect::<Result<Vec<_>, _>>()?;

    Ok(result)
}

#[expect(
    clippy::too_many_arguments,
    clippy::missing_panics_doc,
    clippy::too_many_lines,
    reason = "TODO: split function; the dataset exists after writing the tiles"
)]
pub async fn raster_stream_to_geotiff<
    G: ToGeoTiffProgressConsumer + Send,
    P,
    C: QueryContext + 'static,
>(
    file_path: &Path,
    processor: BoxRasterQueryProcessor<P>,
    query_rect: RasterQueryRectangle,
    mut query_ctx: C,
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    gdal_tiff_options: GdalGeoTiffOptions,
    tile_limit: Option<usize>,
    conn_closed: BoxFuture<'_, ()>,
    progress_consumer: G,
) -> Result<Vec<GdalLoadingInfoTemporalSlice>>
where
    P: Pixel + GdalType,
{
    // TODO: support multi band geotiffs
    ensure!(
        query_rect.attributes().is_single() || processor.result_descriptor().bands.is_single(),
        crate::error::OperationDoesNotSupportMultiBandQueriesYet {
            operation: "raster_stream_to_geotiff"
        }
    );

    let query_abort_trigger = query_ctx.abort_trigger()?;

    let tiling_strategy = processor
        .result_descriptor()
        .spatial_grid_descriptor()
        .tiling_grid_definition(query_ctx.tiling_specification())
        .generate_data_tiling_strategy();

    // TODO: create file path if it doesn't exist

    let file_path = file_path.to_owned();

    let gdal_config_options = if gdal_tiff_metadata.no_data_value.is_none() {
        // If we want to write a mask into the geotiff we need to do that internaly because of vismem.
        Some(vec![(
            "GDAL_TIFF_INTERNAL_MASK".to_string(),
            "YES".to_string(),
        )])
    } else {
        None
    };

    let result = abortable_query_execution(
        async move {
            let mut dataset_holder: GdalDatasetHolder<P> =
                GdalDatasetHolder::new_with_tiling_strat(
                    tiling_strategy,
                    &file_path,
                    &query_rect,
                    gdal_tiff_metadata,
                    gdal_tiff_options,
                    gdal_config_options,
                );

            let mut tile_stream =
                spawn_query(processor, query_rect.clone(), Box::new(query_ctx)).enumerate();

            let tiles_intersecting_qrect = tiling_strategy
                .num_tiles_intersecting_grid_bounds(query_rect.spatial_bounds());

            let mut tile_count = 0;

            while let Some((tile_index, tile)) = tile_stream.next().await {
                if tile_limit.map_or_else(|| false, |limit| tile_index >= limit) {
                    return Err(Error::TileLimitExceeded {
                        limit: tile_limit.expect("limit exist because it is exceeded"),
                    });
                }

                tile_count = tile_index;

                let tile: geoengine_datatypes::raster::BaseTile<
                    geoengine_datatypes::raster::GridOrEmpty<
                        geoengine_datatypes::raster::GridShape<[usize; 2]>,
                        P,
                    >,
                > = tile?;

                let current_interval = tile.time;

                dataset_holder =
                    crate::util::spawn_blocking(move || -> Result<GdalDatasetHolder<P>> {
                        dataset_holder
                            .update_intermediate_dataset_from_time_interval(current_interval)?;
                        Ok(dataset_holder)
                    })
                    .await??;

                dataset_holder = crate::util::spawn_blocking(move || -> Result<GdalDatasetHolder<P>> {
                    let dataset = &dataset_holder
                        .intermediate_dataset
                        .as_ref()
                        .expect("dataset should exist after successfully creating/updating it based on the tile's time interval")
                        .dataset;
                    dataset_holder.dataset_writer.write_tile_into_band(
                        tile,
                        dataset,
                        dataset_holder.create_meta.raster_band_index,
                    )?;
                    Ok(dataset_holder)
                })
                .await??;

                progress_consumer
                    .consume_progress(ToGeoTiffProgress::Processing {
                        tiles_per_timestep: tiles_intersecting_qrect,
                        processed_tiles: tile_index,
                        current_time_step: current_interval,
                    })
                    .await;
            }

            let intermediate_dataset = dataset_holder
                .intermediate_dataset
                .take()
                .expect("dataset should exist after writing all tiles");

            let result = dataset_holder.result.clone();

            let written = crate::util::spawn_blocking(move || {
                dataset_holder
                    .dataset_writer
                    .finish_dataset(intermediate_dataset)
            });

            written.await??;

            progress_consumer
                .consume_progress(ToGeoTiffProgress::Done {
                    tiles_per_timestep: tiles_intersecting_qrect,
                    processed_tiles: tile_count,
                })
                .await;

            Ok(result)
        },
        conn_closed,
        query_abort_trigger,
    )
    .await?;

    Ok(result)
}

#[derive(Copy, Clone, Debug)]
pub enum ToGeoTiffProgress {
    Processing {
        tiles_per_timestep: usize,
        current_time_step: TimeInterval,
        processed_tiles: usize,
    },
    Done {
        tiles_per_timestep: usize,
        processed_tiles: usize,
    },
}

impl ToGeoTiffProgress {
    pub fn percent_done(&self) -> f64 {
        match *self {
            Self::Done { .. } => 1.0,
            Self::Processing { .. } => 0.0,
        }
    }

    pub fn percent_done_current_timestep(&self) -> f64 {
        match *self {
            Self::Done { .. } => 1.0,
            Self::Processing {
                tiles_per_timestep,
                current_time_step: _,
                processed_tiles,
            } => (processed_tiles % tiles_per_timestep) as f64 / tiles_per_timestep as f64,
        }
    }
}

impl Display for ToGeoTiffProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            Self::Done {
                processed_tiles,
                tiles_per_timestep,
            } => write!(
                f,
                "Done: Total tiles processed: {processed_tiles}; Tiles per time step: {tiles_per_timestep}",
            ),
            Self::Processing {
                tiles_per_timestep,
                current_time_step,
                processed_tiles,
            } => write!(
                f,
                "Processing: Total tiles processed: {}; Tiles per time step: {}; Current {} @ {:.3}%",
                processed_tiles,
                tiles_per_timestep,
                current_time_step,
                (self.percent_done_current_timestep() * 100.)
            ),
        }
    }
}

#[async_trait]
pub trait ToGeoTiffProgressConsumer {
    async fn consume_progress(&self, status: ToGeoTiffProgress);
}

#[async_trait]
impl ToGeoTiffProgressConsumer for () {
    async fn consume_progress(&self, _status: ToGeoTiffProgress) {
        // No-op
    }
}

const COG_BLOCK_SIZE: &str = "512";
const COMPRESSION_FORMAT: &str = "LZW";
const COMPRESSION_LEVEL: &str = "9"; // maximum compression
const BIG_TIFF_BYTE_THRESHOLD: usize = 2_000_000_000; // ~ 2GB + 2GB for overviews + buffer for headers

#[derive(Debug)]
pub struct PathWithPlaceholder {
    full_path: PathBuf,
    placeholder: String,
    time_placeholder: GdalSourceTimePlaceholder,
}

impl PathWithPlaceholder {
    fn translate_path_for_interval(&self, interval: TimeInterval) -> Result<PathBuf> {
        let time = match self.time_placeholder.reference {
            TimeReference::Start => interval.start(),
            TimeReference::End => interval.end(),
        };
        let time_string = time
            .as_date_time()
            .ok_or(Error::TimeInstanceNotDisplayable)?
            .format(&self.time_placeholder.format);

        Ok(PathBuf::from(
            // TODO: use more efficient algorithm for replacing multiple placeholders, e.g. aho-corasick
            self.full_path
                .to_string_lossy()
                .to_string()
                .replace(&self.placeholder, &time_string),
        ))
    }
}

#[derive(Debug)]
struct IntermediateDataset {
    dataset: Dataset,
    time_interval: TimeInterval,
    intermediate_path: PathBuf,
    destination_path: PathBuf,
}

#[derive(Debug)]
struct IntermediateDatasetMetadata {
    raster_band_index: usize,
    width: u32,
    height: u32,
    use_big_tiff: bool,
    path_with_placeholder: PathWithPlaceholder,
    gdal_config_options: Option<Vec<(String, String)>>,
    intermediate_dataset_parameters: GdalDatasetParameters,
}

struct GdalDatasetHolder<P: Pixel + GdalType> {
    intermediate_dataset: Option<IntermediateDataset>,
    create_meta: IntermediateDatasetMetadata,
    dataset_writer: GdalDatasetWriter<P>,
    result: Vec<GdalLoadingInfoTemporalSlice>,
}

impl<P: Pixel + GdalType> Drop for GdalDatasetHolder<P> {
    fn drop(&mut self) {
        // The intermediate dataset is only taken out of the holder when it is renamed to its
        // destination. A cancelled or failed query drops it here, so remove the partially
        // written file from GDAL's in-memory filesystem instead of leaking it.
        if let Some(intermediate_dataset) = self.intermediate_dataset.take() {
            let intermediate_path = intermediate_dataset.intermediate_path.clone();
            // close the dataset before removing the file it is backed by
            drop(intermediate_dataset);
            if let Err(error) = gdal::vsi::unlink_mem_file(&intermediate_path) {
                warn!("Failed to remove intermediate dataset: {error}");
            }
        }
    }
}

impl<P: Pixel + GdalType> GdalDatasetHolder<P> {
    fn new(
        file_path: &Path,
        query_rect: &RasterQueryRectangle,
        gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
        gdal_tiff_options: GdalGeoTiffOptions,
        gdal_config_options: Option<Vec<(String, String)>>,
        tiling_strategy: TilingStrategy,
    ) -> Self {
        const INTERMEDIATE_FILE_SUFFIX: &str = "GEO-ENGINE-TMP";

        //TODO: Consider making placeholder and time_placeholder format configurable
        let placeholder = "%_START_TIME_%";
        let placeholder_path = file_path.join(format!("raster_{placeholder}.tiff"));
        let path_with_placeholder = PathWithPlaceholder {
            full_path: placeholder_path,
            placeholder: placeholder.to_string(),
            time_placeholder: GdalSourceTimePlaceholder {
                format: DateTimeParseFormat::custom("%Y-%m-%dT%H-%M-%S-%3f".to_string()),
                reference: TimeReference::Start,
            },
        };

        let file_path = file_path.join("raster.tiff");
        let intermediate_file_path = file_path.with_extension(INTERMEDIATE_FILE_SUFFIX);

        let width = query_rect.spatial_bounds().axis_size_x();
        let height = query_rect.spatial_bounds().axis_size_y();

        let output_pixel_grid_bounds = query_rect.spatial_bounds();

        let out_geo_transform_origin = tiling_strategy
            .geo_transform
            .grid_idx_to_pixel_upper_left_coordinate_2d(query_rect.spatial_bounds().min_index());

        let output_geo_transform = GeoTransform::new_typed(
            out_geo_transform_origin,
            tiling_strategy.geo_transform.x_pixel_size(),
            tiling_strategy.geo_transform.y_pixel_size(),
        );

        let output_gdal_geo_transform = GdalDatasetGeoTransform {
            origin_coordinate: out_geo_transform_origin,
            x_pixel_size: tiling_strategy.geo_transform.x_pixel_size().into(),
            y_pixel_size: tiling_strategy.geo_transform.y_pixel_size().into(),
        };

        let intermediate_dataset_parameters = GdalDatasetParameters {
            file_path: intermediate_file_path,
            rasterband_channel: 1,
            geo_transform: output_gdal_geo_transform,
            width,
            height,
            file_not_found_handling: FileNotFoundHandling::Error,
            no_data_value: None, // `None` will let the GdalSource detect the correct no-data value.
            properties_mapping: None, // TODO: add properties
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
            retry: None,
        };

        let uncompressed_byte_size = intermediate_dataset_parameters.width
            * intermediate_dataset_parameters.height
            * std::mem::size_of::<P>();
        let use_big_tiff =
            gdal_tiff_options.force_big_tiff || uncompressed_byte_size >= BIG_TIFF_BYTE_THRESHOLD;

        debug!(
            "use_big_tiff: {}, forced: {}",
            use_big_tiff, gdal_tiff_options.force_big_tiff
        );

        let rasterband_index = 1;

        Self {
            intermediate_dataset: None,
            create_meta: IntermediateDatasetMetadata {
                raster_band_index: rasterband_index,
                width: width as u32,
                height: height as u32,
                use_big_tiff,
                path_with_placeholder,
                gdal_config_options,
                intermediate_dataset_parameters,
            },
            dataset_writer: GdalDatasetWriter {
                gdal_tiff_options,
                gdal_tiff_metadata,
                output_pixel_grid_bounds,
                output_geo_transform,
                use_big_tiff,
                _type: Default::default(),
            },
            result: vec![],
        }
    }

    fn create_data_set(
        intermediate_dataset_metadata: &IntermediateDatasetMetadata,
        gdal_tiff_metadata: &GdalGeoTiffDatasetMetadata,
        gdal_tiff_options: GdalGeoTiffOptions,
        output_geo_transform: GeoTransform,
    ) -> Result<Dataset> {
        let compression_num_threads = gdal_tiff_options.compression_num_threads.to_string();

        // reverts the thread local configs on drop
        let thread_local_configs = intermediate_dataset_metadata
            .gdal_config_options
            .as_deref()
            .map(TemporaryGdalThreadLocalConfigOptions::new);

        let path = &intermediate_dataset_metadata
            .intermediate_dataset_parameters
            .file_path;
        let spatial_ref = gdal_tiff_metadata.spatial_reference.try_into()?;
        let create = || -> Result<Dataset, GdalError> {
            let driver = DriverManager::get_driver_by_name("GTiff")?;
            let options = create_gdal_tiff_options(
                &compression_num_threads,
                gdal_tiff_options.as_cog,
                intermediate_dataset_metadata.use_big_tiff,
            )?;

            let mut dataset = driver.create_with_band_type_with_options::<P, _>(
                path,
                intermediate_dataset_metadata.width as usize,
                intermediate_dataset_metadata.height as usize,
                1,
                &options,
            )?;

            dataset.set_spatial_ref(&spatial_ref)?;
            dataset.set_geo_transform(&output_geo_transform.into())?;
            let mut band = dataset.rasterband(intermediate_dataset_metadata.raster_band_index)?;

            // Check if the gdal_tiff_metadata no-data value is set.
            // If it is set, set the no-data value for the output geotiff.
            // Otherwise add a mask band to the output geotiff.
            if let Some(no_data) = gdal_tiff_metadata.no_data_value {
                band.set_no_data_value(Some(no_data))?;
            } else {
                band.create_mask_band(true)?;
            }
            Ok(dataset)
        };
        let dataset = create().context(geotiff_error::CreateGeoTiff { path })?;

        drop(thread_local_configs); // ensure that we drop here

        Ok(dataset)
    }

    fn init_new_intermediate_dataset(
        &mut self,
        time_interval: TimeInterval,
        intermediate_path: PathBuf,
        destination_path: PathBuf,
    ) -> Result<()> {
        let dataset = Self::create_data_set(
            &self.create_meta,
            &self.dataset_writer.gdal_tiff_metadata,
            self.dataset_writer.gdal_tiff_options,
            self.dataset_writer.output_geo_transform,
        )?;
        self.intermediate_dataset = Some(IntermediateDataset {
            dataset,
            time_interval,
            intermediate_path,
            destination_path,
        });

        Ok(())
    }

    fn new_with_tiling_strat(
        tiling_strategy: TilingStrategy,
        file_path: &Path,
        query_rect: &RasterQueryRectangle,
        gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
        gdal_tiff_options: GdalGeoTiffOptions,
        gdal_config_options: Option<Vec<(String, String)>>,
    ) -> Self {
        Self::new(
            file_path,
            query_rect,
            gdal_tiff_metadata,
            gdal_tiff_options,
            gdal_config_options,
            tiling_strategy,
        )
    }

    fn update_intermediate_dataset_from_time_interval(
        &mut self,
        time_interval: TimeInterval,
    ) -> Result<()> {
        if self
            .intermediate_dataset
            .as_ref()
            .is_none_or(|x| x.time_interval != time_interval)
        {
            if let Some(intermediate_dataset) = self.intermediate_dataset.take() {
                self.dataset_writer.finish_dataset(intermediate_dataset)?;
            }
            let dataset_path = self
                .create_meta
                .path_with_placeholder
                .translate_path_for_interval(time_interval)?;

            let mut dataset_parameters = self.create_meta.intermediate_dataset_parameters.clone();
            dataset_parameters.file_path.clone_from(&dataset_path);
            self.result.push(GdalLoadingInfoTemporalSlice {
                time: time_interval,
                params: Some(dataset_parameters),
                cache_ttl: Some(CacheTtlSeconds::max()), // not relevant for writing tiffs, but required for persistent datasets. Since persistent datasets are constant, we can set this to max (for now)
            });
            self.init_new_intermediate_dataset(
                time_interval,
                self.create_meta
                    .intermediate_dataset_parameters
                    .file_path
                    .clone(),
                dataset_path,
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct GdalGeoTiffDatasetMetadata {
    pub no_data_value: Option<f64>,
    pub spatial_reference: SpatialReference,
}

#[derive(Debug)]
struct GdalDatasetWriter<P: Pixel + GdalType> {
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    gdal_tiff_options: GdalGeoTiffOptions,
    output_pixel_grid_bounds: GridBoundingBox2D,
    output_geo_transform: GeoTransform,
    use_big_tiff: bool,
    _type: std::marker::PhantomData<P>,
}

impl<P: Pixel + GdalType> GdalDatasetWriter<P> {
    /// Writes `tile` into the band `band` (1-based) of `dataset`.
    fn write_tile_into_band(
        &self,
        tile: RasterTile2D<P>,
        dataset: &Dataset,
        band: usize,
    ) -> Result<(), GeoTiffCreationError> {
        let tile_position = tile.tile_position;
        dataset
            .rasterband(band)
            .and_then(|raster_band| self.write_tile(tile, raster_band))
            .context(geotiff_error::WriteTile {
                band,
                tile_position,
            })
    }

    fn write_tile(&self, tile: RasterTile2D<P>, raster_band: RasterBand) -> Result<(), GdalError> {
        let tile_info = tile.tile_information();

        let tile_grid_bounds = tile_info.global_pixel_bounds();

        let out_data_bounds = self
            .output_pixel_grid_bounds
            .intersection(&tile_grid_bounds);

        if out_data_bounds.is_none() {
            return Ok(());
        }

        let out_data_bounds = out_data_bounds.expect("was checked before");

        let mut write_buffer_grid = GridOrEmpty::<_, P>::new_empty_shape(out_data_bounds);

        write_buffer_grid.grid_blit_from(&tile.into_inner_positioned_grid());

        let window_start = out_data_bounds.min_index() - self.output_pixel_grid_bounds.min_index();
        let window = (window_start.x(), window_start.y());

        let window_size = (
            write_buffer_grid.shape_ref().axis_size_x(),
            write_buffer_grid.shape_ref().axis_size_y(),
        );

        let grid_array = write_buffer_grid
            .into_materialized_masked_grid()
            .unbounded();

        // Check if the gdal_tiff_metadata no-data value is set.
        // If it is set write a geotiff with no-data values.
        // Otherwise write a geotiff with a mask band.
        if let Some(out_no_data_value) = self.gdal_tiff_metadata.no_data_value {
            Self::write_no_data_value_grid(
                &grid_array,
                out_no_data_value,
                window,
                window_size,
                raster_band,
            )?;
        } else {
            Self::write_masked_data_grid(grid_array, window, window_size, raster_band)?;
        }
        Ok(())
    }

    fn write_no_data_value_grid(
        grid_array: &MaskedGrid2D<P>,
        no_data_value: f64,
        window: (isize, isize),
        window_size: (usize, usize),
        mut raster_band: RasterBand,
    ) -> Result<(), GdalError> {
        let out_no_data_value_p: P = P::from_(no_data_value);
        let no_data_value_grid = NoDataValueGrid::from_masked_grid(grid_array, out_no_data_value_p);

        let mut buffer = Buffer::new(window_size, no_data_value_grid.inner_grid.data); // TODO: also write mask!

        raster_band.write(window, window_size, &mut buffer)
    }

    fn write_masked_data_grid(
        masked_grid: MaskedGrid2D<P>,
        window: (isize, isize),
        window_size: (usize, usize),
        mut raster_band: RasterBand,
    ) -> Result<(), GdalError> {
        // Write the MaskedGrid data and mask if no no-data value is set.
        let mut data_buffer = Buffer::new(window_size, masked_grid.inner_grid.data);

        raster_band.write(window, window_size, &mut data_buffer)?;

        // No-data masks are described by the rasterio docs as:
        // "One is the the valid data mask from GDAL, an unsigned byte array with the same number of rows and columns as the dataset in which non-zero elements (typically 255) indicate that the corresponding data elements are valid. Other elements are invalid, or nodata elements."

        let mask_grid_gdal_values = masked_grid
            .validity_mask
            .map_elements(|is_valid| if is_valid { 255_u8 } else { 0 }); // TODO: investigate if we can transmute the vec of bool to u8.
        let mut mask_buffer = Buffer::new(window_size, mask_grid_gdal_values.data);

        let mut mask_band = raster_band.open_mask_band()?;
        mask_band.write(window, window_size, &mut mask_buffer)
    }

    fn finish_dataset(
        &self,
        intermediate_dataset: IntermediateDataset,
    ) -> Result<(), GeoTiffCreationError> {
        let input_dataset = intermediate_dataset.dataset;
        let input_file_path = intermediate_dataset.intermediate_path;
        let output_file_path = intermediate_dataset.destination_path;
        let finish = if self.gdal_tiff_options.as_cog {
            geotiff_to_cog(
                input_dataset,
                &input_file_path,
                &output_file_path,
                self.gdal_tiff_options.compression_num_threads,
                self.use_big_tiff,
            )
        } else {
            let driver = input_dataset.driver();

            // close file before renaming
            drop(input_dataset);

            driver.rename(&output_file_path, &input_file_path)
        };
        finish.context(geotiff_error::FinishGeoTiff {
            path: output_file_path,
        })
    }
}

fn create_gdal_tiff_options(
    compression_num_threads: &str,
    as_cog: bool,
    as_big_tiff: bool,
) -> Result<RasterCreationOptions, GdalError> {
    let mut options = RasterCreationOptions::new();
    options.add_name_value("COMPRESS", COMPRESSION_FORMAT)?;
    options.add_name_value("ZLEVEL", COMPRESSION_LEVEL)?;
    options.add_name_value("NUM_THREADS", compression_num_threads)?;
    options.add_name_value("INTERLEAVE", "BAND")?;

    if as_cog {
        // COGs require a block size of 512x512, so we enforce it now so that we do the work only once.
        options.add_name_value("BLOCKXSIZE", COG_BLOCK_SIZE)?;
        options.add_name_value("BLOCKYSIZE", COG_BLOCK_SIZE)?;
    } else {
        options.add_name_value("TILED", "YES")?;
    }

    if as_big_tiff {
        options.add_name_value("BIGTIFF", "YES")?;
    }

    Ok(options)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GdalGeoTiffOptions {
    pub compression_num_threads: GdalCompressionNumThreads,
    pub as_cog: bool,
    pub force_big_tiff: bool,
}

/// Number of threads for GDAL to use when compressing files.
#[derive(Debug, Clone, Copy)]
pub enum GdalCompressionNumThreads {
    AllCpus,
    NumThreads(u16),
}

impl<'de> Deserialize<'de> for GdalCompressionNumThreads {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let number_of_threads = u16::deserialize(deserializer)?;

        if number_of_threads == 0 {
            Ok(GdalCompressionNumThreads::AllCpus)
        } else {
            Ok(GdalCompressionNumThreads::NumThreads(number_of_threads))
        }
    }
}

impl Serialize for GdalCompressionNumThreads {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::AllCpus => serializer.serialize_u16(0),
            Self::NumThreads(number_of_threads) => serializer.serialize_u16(*number_of_threads),
        }
    }
}

impl std::fmt::Display for GdalCompressionNumThreads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AllCpus => write!(f, "ALL_CPUS"),
            Self::NumThreads(n) => write!(f, "{n}"),
        }
    }
}

/// Override file with COG driver
///
/// Since COGs are written "overviews first, data second", we cannot generate a `GeoTiff` (where we first have to
/// write the data in order to generate overviews) that fulfills this property. So, we have to do it as a
/// separate step.
///
fn geotiff_to_cog(
    input_dataset: Dataset,
    input_file_path: &Path,
    output_file_path: &Path,
    compression_num_threads: GdalCompressionNumThreads,
    as_big_tiff: bool,
) -> Result<(), GdalError> {
    let input_driver = input_dataset.driver();
    let output_driver = DriverManager::get_driver_by_name("COG")?;
    let num_threads = &compression_num_threads.to_string();

    let mut options = RasterCreationOptions::new();
    options.add_name_value("COMPRESS", COMPRESSION_FORMAT)?;
    options.add_name_value("NUM_THREADS", num_threads)?;
    options.add_name_value("BLOCKSIZE", COG_BLOCK_SIZE)?;

    if as_big_tiff {
        options.add_name_value("BIGTIFF", "YES")?;
    }

    input_dataset.create_copy(&output_driver, output_file_path, &options)?;

    drop(input_dataset);

    input_driver.delete(input_file_path)
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::raster::TileSize;
    use std::ops::Add;

    use crate::engine::{MockExecutionContext, RasterResultDescriptor, TimeDescriptor};
    use crate::mock::MockRasterSourceProcessor;
    use crate::util::gdal::gdal_open_dataset;
    use crate::{source::GdalSourceProcessor, util::gdal::create_ndvi_meta_data};
    use geoengine_datatypes::primitives::{
        BandSelection, CacheHint, DateTime, Duration, SpatialPartition2D, TimeInterval,
    };
    use geoengine_datatypes::raster::{Grid, GridBoundingBox2D, RasterDataType, TileIdx};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::test::TestDefault;
    use geoengine_datatypes::util::{ImageFormat, assert_image_equals_with_format};

    use super::*;

    #[tokio::test]
    async fn geotiff_with_no_data_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(2),
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        // geoengine_datatypes::util::test::save_test_bytes(
        //    &bytes,
        //    "../test_data/raster/geotiff_from_stream_compressed.tiff",
        // );

        assert_eq!(
            include_bytes!("../../../test_data/raster/geotiff_from_stream_compressed.tiff")
                as &[u8],
            bytes.as_slice()
        );
    }

    #[tokio::test]
    async fn geotiff_with_mask_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: None,
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(2),
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        assert_image_equals_with_format(
            test_data!("raster/geotiff_with_mask_from_stream_compressed.tiff"),
            &bytes,
            ImageFormat::Tiff,
        );
    }

    #[tokio::test]
    async fn geotiff_big_tiff_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(2),
                force_big_tiff: true,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        // geoengine_datatypes::util::test::save_test_bytes(
        //    &bytes,
        //    "../test_data/raster/geotiff_big_tiff_from_stream_compressed.tiff",
        // );

        assert_image_equals_with_format(
            test_data!("raster/geotiff_big_tiff_from_stream_compressed.tiff"),
            &bytes,
            ImageFormat::Tiff,
        );
    }

    #[tokio::test]
    async fn cloud_optimized_geotiff_big_tiff_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: true,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: true,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        // geoengine_datatypes::util::test::save_test_bytes(
        //     &bytes,
        //     "../test_data/raster/cloud_optimized_geotiff_big_tiff_from_stream_compressed.tiff",
        // );

        assert_image_equals_with_format(
            test_data!("raster/cloud_optimized_geotiff_big_tiff_from_stream_compressed.tiff"),
            &bytes,
            ImageFormat::Tiff,
        );

        // TODO: check programmatically that intermediate file is gone
    }

    #[tokio::test]
    async fn cloud_optimized_geotiff_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: true,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        // geoengine_datatypes::util::test::save_test_bytes(
        //     &bytes,
        //     "../test_data/raster/cloud_optimized_geotiff_from_stream_compressed.tiff",
        // );

        assert_image_equals_with_format(
            test_data!("raster/cloud_optimized_geotiff_from_stream_compressed.tiff"),
            &bytes,
            ImageFormat::Tiff,
        );

        // TODO: check programmatically that intermediate file is gone
    }

    #[tokio::test]
    async fn cloud_optimized_geotiff_multiple_timesteps_from_stream() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let mut bytes = raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 7_776_000_000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: true,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        assert_eq!(bytes.len(), 3);

        // for i in 0..3 {
        //     let file_name = format!(
        //         "../test_data/raster/cloud_optimized_geotiff_timestep_{}_from_stream_compressed.tiff",
        //         i
        //     );
        //     geoengine_datatypes::util::test::save_test_bytes(
        //         &bytes.pop().expect("bytes should have length 3"),
        //         file_name.as_str(),
        //     );
        // }

        assert_image_equals_with_format(
            test_data!("raster/cloud_optimized_geotiff_timestep_0_from_stream_compressed.tiff"),
            bytes.pop().expect("bytes should have length 3").as_slice(),
            ImageFormat::Tiff,
        );

        assert_image_equals_with_format(
            test_data!("raster/cloud_optimized_geotiff_timestep_1_from_stream_compressed.tiff"),
            bytes.pop().expect("bytes should have length 3").as_slice(),
            ImageFormat::Tiff,
        );

        assert_image_equals_with_format(
            test_data!("raster/cloud_optimized_geotiff_timestep_2_from_stream_compressed.tiff"),
            bytes.pop().expect("bytes should have length 3").as_slice(),
            ImageFormat::Tiff,
        );

        // TODO: check programmatically that intermediate file is gone
    }

    #[tokio::test]
    async fn cloud_optimized_geotiff_multiple_timesteps_from_stream_wrong_request() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 7_776_000_000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: true,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await;

        assert!(bytes.is_err());
    }

    #[tokio::test]
    async fn geotiff_from_stream_limit() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(1),
                force_big_tiff: false,
            },
            Some(1),
            Box::pin(futures::future::pending()),
            (),
        )
        .await;

        assert!(bytes.is_err());
    }

    #[tokio::test]
    async fn geotiff_from_stream_aborts_when_connection_closes() {
        /// signals the abort future as soon as the first tile has been written, so that the
        /// query is cancelled while the intermediate dataset exists
        struct AbortOnFirstTile(tokio::sync::watch::Sender<()>);

        #[async_trait]
        impl ToGeoTiffProgressConsumer for AbortOnFirstTile {
            async fn consume_progress(&self, _status: ToGeoTiffProgress) {
                let _ = self.0.send(());
            }
        }

        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));

        let (first_tile_written, first_tile_written_rx) = tokio::sync::watch::channel(());
        let conn_closed = Box::pin(async move {
            let mut first_tile_written_rx = first_tile_written_rx;
            let _ = first_tile_written_rx.changed().await;
        });

        let result = raster_stream_to_geotiff(
            &file_path,
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(2),
                force_big_tiff: false,
            },
            None,
            conn_closed,
            AbortOnFirstTile(first_tile_written),
        )
        .await;

        assert!(matches!(result, Err(Error::QueryCanceled)));
    }

    #[tokio::test]
    async fn intermediate_dataset_is_removed_when_dropped() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();
        let metadata = create_ndvi_meta_data();

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
            TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
            BandSelection::first(),
        );
        let tiling_strategy = metadata
            .result_descriptor
            .spatial_grid_descriptor()
            .tiling_grid_definition(ctx.tiling_specification())
            .generate_data_tiling_strategy();

        let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));
        let mut dataset_holder: GdalDatasetHolder<u8> = GdalDatasetHolder::new_with_tiling_strat(
            tiling_strategy,
            &file_path,
            &query_rect,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(2),
                force_big_tiff: false,
            },
            None,
        );

        dataset_holder
            .update_intermediate_dataset_from_time_interval(query_rect.time_interval())
            .unwrap();

        // the intermediate dataset is created in the query's file path directory
        let file_count = || {
            gdal::vsi::read_dir(&file_path, true)
                .unwrap_or_default()
                .len()
        };
        assert!(
            file_count() > 0,
            "the intermediate dataset should exist before the holder is dropped"
        );

        drop(dataset_holder);

        assert!(
            file_count() == 0,
            "the intermediate dataset should be gone after the holder is dropped"
        );
    }

    #[tokio::test]
    async fn geotiff_from_stream_in_range_of_window() {
        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let query_bbox =
            SpatialPartition2D::new((-180., -66.227_224_576_271_84).into(), (180., -90.).into())
                .unwrap();

        let query_grid_bounds = metadata
            .result_descriptor
            .tiling_grid_definition(ctx.tiling_specification())
            .tiling_geo_transform()
            .spatial_to_grid_bounds(&query_bbox);

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let bytes = single_timestep_raster_stream_to_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                query_grid_bounds,
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await;

        assert!(bytes.is_ok());
    }

    fn generate_time_intervals(
        start_time: DateTime,
        time_step: Duration,
        num_time_step: usize,
    ) -> Result<Vec<TimeInterval>> {
        let mut result = Vec::new();
        let mut counter = num_time_step;
        let mut tmp_start_time = start_time;
        while counter > 0 {
            let end_time = tmp_start_time.add(time_step);
            let start_interval = TimeInterval::new(tmp_start_time, end_time)?;
            result.push(start_interval);
            counter -= 1;
            tmp_start_time = end_time;
        }
        Ok(result)
    }

    async fn test_output_for_time_interval(
        num_time_steps: usize,
        base_start_time: DateTime,
        time_step: Duration,
        file_suffixes: Vec<&str>,
    ) {
        let time_intervals =
            generate_time_intervals(base_start_time, time_step, num_time_steps).unwrap();
        let data = vec![
            RasterTile2D {
                time: *time_intervals.first().unwrap(),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![1, 2, 3, 4]).unwrap().into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
            RasterTile2D {
                time: *time_intervals.get(1).unwrap(),
                tile_position: TileIdx::new_y_x(-1, 0),
                band: 0,
                global_geo_transform: TestDefault::test_default(),
                grid_array: Grid::new([2, 2].into(), vec![7, 8, 9, 10]).unwrap().into(),
                properties: Default::default(),
                cache_hint: CacheHint::no_cache(),
            },
        ];

        let time_bounds =
            TimeInterval::new(data[0].time.start(), data.last().unwrap().time.end()).unwrap();

        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(600, 600),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let result_descriptor = RasterResultDescriptor::with_datatype_and_num_bands(
            RasterDataType::U8,
            1,
            GridBoundingBox2D::new([-4, -4], [4, 4]).unwrap(),
            GeoTransform::test_default(),
            TimeDescriptor::new_irregular(Some(time_bounds)),
        );

        let query_time = TimeInterval::new(data[0].time.start(), data[1].time.end()).unwrap();

        let processor = MockRasterSourceProcessor {
            result_descriptor,
            data,
            tiling_specification: ctx.tiling_specification(),
        }
        .boxed();

        let query_rectangle: geoengine_datatypes::primitives::QueryRectangle<
            geoengine_datatypes::raster::GridBoundingBox<[isize; 2]>,
            BandSelection,
        > = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, -1], [0, 1]).unwrap(),
            query_time,
            BandSelection::first(),
        );

        let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));
        let expected_paths = file_suffixes
            .iter()
            .map(|x| file_path.join(x))
            .collect::<Vec<_>>();
        let result = raster_stream_to_geotiff(
            &file_path,
            processor,
            query_rectangle,
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: Some(0.),
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: true,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        for x in result.iter().zip(expected_paths) {
            assert_eq!(x.0.params.as_ref().unwrap().file_path, x.1);
        }

        for x in result.iter().zip(time_intervals) {
            assert_eq!(x.0.time, x.1);
        }
    }

    #[tokio::test]
    async fn output_time_intervals_for_varying_time_step_granularity() {
        let num_time_steps = 2;

        let base_start_time = DateTime::new_utc(2020, 7, 30, 11, 50, 1);

        let time_steps = [
            Duration::days(365),
            Duration::days(31),
            Duration::days(1),
            Duration::hours(1),
            Duration::minutes(1),
            Duration::seconds(1),
            Duration::milliseconds(1),
        ];

        let all_expected_file_suffixes = vec![
            vec![
                "raster_2020-07-30T11-50-01-000.tiff", //1596109801000
                "raster_2021-07-30T11-50-01-000.tiff", //1627645801000
            ], //year
            vec![
                "raster_2020-07-30T11-50-01-000.tiff", //1596109801000
                "raster_2020-08-30T11-50-01-000.tiff", //1598788201000
            ], //month
            vec![
                "raster_2020-07-30T11-50-01-000.tiff",
                "raster_2020-07-31T11-50-01-000.tiff",
            ], //day
            vec![
                "raster_2020-07-30T11-50-01-000.tiff",
                "raster_2020-07-30T12-50-01-000.tiff",
            ], //hour
            vec![
                "raster_2020-07-30T11-50-01-000.tiff",
                "raster_2020-07-30T11-51-01-000.tiff",
            ], //minute
            vec![
                "raster_2020-07-30T11-50-01-000.tiff",
                "raster_2020-07-30T11-50-02-000.tiff",
            ], //second
            vec![
                "raster_2020-07-30T11-50-01-000.tiff",
                "raster_2020-07-30T11-50-01-001.tiff",
            ], //millisecond
        ];

        for (time_step, file_suffixes) in time_steps.iter().zip(all_expected_file_suffixes) {
            test_output_for_time_interval(
                num_time_steps,
                base_start_time,
                *time_step,
                file_suffixes,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn multi_band_geotriff() {
        let exe_ctx = MockExecutionContext::test_default();
        let ctx = exe_ctx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let tiling_specification = TilingSpecification::new(TileSize::new_unchecked(512, 512));

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let (mut bytes, _) = raster_stream_to_multiband_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap(),
                // 1.1.2014 - 1.4.2014
                TimeInterval::new(1_388_534_400_000, 1_396_306_800_000).unwrap(),
                BandSelection::first(),
            ),
            None,
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: None,
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::AllCpus,
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            tiling_specification,
        )
        .await
        .unwrap();

        let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));
        let _mem_file =
            gdal::vsi::create_mem_file_from_ref(&file_path, bytes.as_mut_slice()).unwrap();
        let ds = gdal_open_dataset(&file_path).unwrap();

        // three bands for Jan, Feb, Mar
        assert_eq!(ds.raster_count(), 3);

        // TODO: check that the time is encoded in the geotiff band metadata

        drop(ds);
    }

    #[tokio::test]
    async fn it_writes_one_geotiff_band_per_time_step_and_raster_band() {
        use crate::engine::{RasterBandDescriptor, RasterBandDescriptors};
        use geoengine_datatypes::primitives::Measurement;

        let time_steps = [
            TimeInterval::new(0, 10).unwrap(),
            TimeInterval::new(10, 20).unwrap(),
        ];
        let tile = |time: TimeInterval, band: u32, values: Vec<u8>| RasterTile2D {
            time,
            tile_position: TileIdx::new_y_x(-1, 0),
            band,
            global_geo_transform: TestDefault::test_default(),
            grid_array: Grid::new([2, 2].into(), values).unwrap().into(),
            properties: Default::default(),
            cache_hint: CacheHint::no_cache(),
        };
        let data = vec![
            tile(time_steps[0], 0, vec![1, 2, 3, 4]),
            tile(time_steps[0], 1, vec![11, 12, 13, 14]),
            tile(time_steps[1], 0, vec![21, 22, 23, 24]),
            tile(time_steps[1], 1, vec![31, 32, 33, 34]),
        ];

        let ecx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(2, 2),
        ));
        let ctx = ecx.mock_query_context_test_default();

        let mut result_descriptor = RasterResultDescriptor::with_datatype_and_num_bands(
            RasterDataType::U8,
            2,
            GridBoundingBox2D::new([-2, 0], [-1, 1]).unwrap(),
            GeoTransform::test_default(),
            TimeDescriptor::new_irregular(Some(TimeInterval::new(0, 20).unwrap())),
        );
        result_descriptor.bands = RasterBandDescriptors::new(vec![
            RasterBandDescriptor::new("a".to_string(), Measurement::Unitless),
            RasterBandDescriptor::new("b".to_string(), Measurement::Unitless),
        ])
        .unwrap();

        let processor = MockRasterSourceProcessor {
            result_descriptor,
            data,
            tiling_specification: ctx.tiling_specification(),
        }
        .boxed();

        // the stream delivers the bands in ascending order, the `GeoTIFF` gets them in reverse order
        let (mut bytes, _) = raster_stream_to_multiband_geotiff_bytes(
            processor,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-2, 0], [-1, 1]).unwrap(),
                TimeInterval::new(0, 20).unwrap(),
                BandSelection::first_n(2),
            ),
            Some(vec![1, 0]),
            ctx,
            GdalGeoTiffDatasetMetadata {
                no_data_value: None,
                spatial_reference: SpatialReference::epsg_4326(),
            },
            GdalGeoTiffOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(1),
                force_big_tiff: false,
            },
            None,
            Box::pin(futures::future::pending()),
            TilingSpecification::new(TileSize::new_unchecked(2, 2)),
        )
        .await
        .unwrap();

        let file_path = PathBuf::from(format!("/vsimem/{}/", uuid::Uuid::new_v4()));
        let _mem_file =
            gdal::vsi::create_mem_file_from_ref(&file_path, bytes.as_mut_slice()).unwrap();
        let ds = gdal_open_dataset(&file_path).unwrap();

        assert_eq!(ds.raster_count(), 4);

        let bands = (1..=ds.raster_count())
            .map(|band_idx| {
                let band = ds.rasterband(band_idx).unwrap();
                (
                    band.description().unwrap(),
                    band.read_as::<u8>((0, 0), (2, 2), (2, 2), None)
                        .unwrap()
                        .data()
                        .to_vec(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(
            bands,
            vec![
                ("b".to_string(), vec![11, 12, 13, 14]),
                ("a".to_string(), vec![1, 2, 3, 4]),
                ("b".to_string(), vec![31, 32, 33, 34]),
                ("a".to_string(), vec![21, 22, 23, 24]),
            ]
        );

        drop(ds);
    }

    #[test]
    fn it_maps_selected_bands_to_geotiff_band_positions() {
        let selection = BandSelection::new(vec![0, 2, 5]).unwrap();

        assert_eq!(
            geotiff_band_positions(&selection, &[0, 2, 5]).unwrap(),
            vec![0, 1, 2]
        );
        assert_eq!(
            geotiff_band_positions(&selection, &[5, 0, 2]).unwrap(),
            vec![1, 2, 0]
        );

        for invalid_order in [&[0, 2][..], &[0, 2, 3], &[0, 2, 5, 5], &[0, 2, 5, 1]] {
            assert!(
                matches!(
                    geotiff_band_positions(&selection, invalid_order),
                    Err(Error::GeoTiffBandOrderMustMatchBandSelection { .. })
                ),
                "{invalid_order:?} should be rejected"
            );
        }
    }
}
