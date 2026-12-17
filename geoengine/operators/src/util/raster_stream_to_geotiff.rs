use crate::engine::{BoxRasterQueryProcessor, QueryProcessorExt};
use crate::util::{Result, TemporaryGdalThreadLocalConfigOptions, spawn_query_task};
use crate::{
    engine::{QueryContext, RasterQueryProcessor},
    error::Error,
};
use async_trait::async_trait;
use futures::StreamExt;
use futures::future::BoxFuture;
use gdal::raster::{Buffer, GdalType, RasterBand, RasterCreationOptions};
use gdal::{Dataset, DriverManager, Metadata};
use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle, TimeInterval};
use geoengine_datatypes::raster::{
    ChangeGridBounds, GeoTransform, GridBlit, GridBoundingBox2D, GridBounds, GridIntersection,
    GridOrEmpty, GridSize, MapElements, MaskedGrid2D, NoDataValueGrid, Pixel, RasterTile2D,
    TilingSpecification, TilingStrategy,
};
use geoengine_datatypes::spatial_reference::SpatialReference;
use serde::{Deserialize, Serialize};
use std::convert::TryInto;
use std::fmt::Display;
use std::path::PathBuf;

use super::{abortable_query_execution, spawn_blocking};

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
#[allow(clippy::too_many_arguments)]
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
            describe_band(&dataset, band_position + 1, &band_names, band_position)?;
        }

        for tile in tiles {
            if tile.time != time {
                // new time step => next bands
                time = tile.time;
                time_step_idx += 1;
                tile_idx_in_time_step = 0;

                for band_position in 0..num_bands {
                    let band_idx = time_step_idx * num_bands + band_position + 1;
                    describe_band(&dataset, band_idx, &band_names, band_position)?;

                    let mut band = dataset.rasterband(band_idx)?;
                    band.set_metadata_item(
                        "start",
                        &time.start().as_datetime_string_with_millis(),
                        "time",
                    )?;
                    band.set_metadata_item(
                        "end",
                        &time.end().as_datetime_string_with_millis(),
                        "time",
                    )?;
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
                dataset.rasterband(time_step_idx * num_bands + band_position + 1)?,
            )?;
        }

        Result::<CacheHint, Error>::Ok(cache_hint)
    })
    .await??;

    Ok((
        spawn_blocking(move || gdal::vsi::get_vsi_mem_file_bytes_owned(file_path)).await??,
        cache_hint,
    ))
}

/// Sets the description of the `GeoTIFF` band `band_idx` (1-based) to the name of the raster band at `band_position`
fn describe_band(
    dataset: &Dataset,
    band_idx: usize,
    band_names: &[String],
    band_position: usize,
) -> Result<()> {
    // a single raster band keeps the `GeoTIFF` band without description, as before multiple raster bands were supported
    if band_names.len() < 2 {
        return Ok(());
    }

    if let Some(band_name) = band_names.get(band_position) {
        dataset.rasterband(band_idx)?.set_description(band_name)?;
    }
    Ok(())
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

    let options = create_gdal_tiff_options(
        &gdal_compression_num_threads,
        gdal_tiff_options.as_cog,
        use_big_tiff,
    )?;

    let driver = DriverManager::get_driver_by_name("GTiff")?;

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

    let mut dataset = driver.create_with_band_type_with_options::<T, _>(
        &file_path,
        query_rect.spatial_bounds().axis_size_x(),
        query_rect.spatial_bounds().axis_size_y(),
        num_timesteps * num_bands,
        &options,
    )?;
    dataset.set_spatial_ref(&gdal_tiff_metadata.spatial_reference.try_into()?)?;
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

    let writer = GdalDatasetWriter::<T> {
        gdal_tiff_metadata,
        output_pixel_grid_bounds: out_pixel_bounds,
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

#[derive(Debug, Clone, Copy)]
pub struct GdalGeoTiffDatasetMetadata {
    pub no_data_value: Option<f64>,
    pub spatial_reference: SpatialReference,
}

#[derive(Debug)]
struct GdalDatasetWriter<P: Pixel + GdalType> {
    gdal_tiff_metadata: GdalGeoTiffDatasetMetadata,
    output_pixel_grid_bounds: GridBoundingBox2D,
    _type: std::marker::PhantomData<P>,
}

impl<P: Pixel + GdalType> GdalDatasetWriter<P> {
    fn write_tile_into_band(&self, tile: RasterTile2D<P>, raster_band: RasterBand) -> Result<()> {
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
    ) -> Result<()> {
        let out_no_data_value_p: P = P::from_(no_data_value);
        let no_data_value_grid = NoDataValueGrid::from_masked_grid(grid_array, out_no_data_value_p);

        let mut buffer = Buffer::new(window_size, no_data_value_grid.inner_grid.data); // TODO: also write mask!

        raster_band.write(window, window_size, &mut buffer)?;
        Ok(())
    }

    fn write_masked_data_grid(
        masked_grid: MaskedGrid2D<P>,
        window: (isize, isize),
        window_size: (usize, usize),
        mut raster_band: RasterBand,
    ) -> Result<()> {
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
        mask_band.write(window, window_size, &mut mask_buffer)?;

        Ok(())
    }
}

fn create_gdal_tiff_options(
    compression_num_threads: &str,
    as_cog: bool,
    as_big_tiff: bool,
) -> Result<RasterCreationOptions> {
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

#[cfg(test)]
mod tests {
    use crate::engine::{MockExecutionContext, RasterResultDescriptor, TimeDescriptor};
    use crate::mock::MockRasterSourceProcessor;
    use crate::util::gdal::gdal_open_dataset;
    use crate::{source::GdalSourceProcessor, util::gdal::create_ndvi_meta_data};
    use geoengine_datatypes::primitives::{BandSelection, CacheHint, TimeInterval};
    use geoengine_datatypes::raster::{Grid, GridBoundingBox2D, RasterDataType, TileIdx, TileSize};
    use geoengine_datatypes::util::test::TestDefault;

    use super::*;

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
    async fn geotiff_from_stream_limit() {
        let tiling_specification = TilingSpecification::new(TileSize::new_unchecked(600, 600));
        let ecx = MockExecutionContext::new_with_tiling_spec(tiling_specification);
        let ctx = ecx.mock_query_context_test_default();

        let metadata = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            metadata.result_descriptor.clone(),
            ctx.tiling_specification(),
            Box::new(metadata),
        );

        let result = raster_stream_to_multiband_geotiff_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-800, -100], [-201, 499]).unwrap(),
                TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
                BandSelection::first(),
            ),
            None,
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
            tiling_specification,
        )
        .await;

        assert!(matches!(result, Err(Error::TileLimitExceeded { limit: 1 })));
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
