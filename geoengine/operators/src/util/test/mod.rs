use super::Result;
use crate::util::gdal::gdal_error::ReadTileFromFile;
use crate::{
    engine::{ExecutionContext, ProcessingGraphOperatorPath, QueryContext, TypedRasterOperator},
    machine_learning::inference::{InferenceConfig, InferenceEnvironment},
    processing::{ExpressionCacheConfig, ExpressionEnvironment},
    util::gdal::gdal_open_dataset,
};
use futures::StreamExt;
use gdal::errors::GdalError;
use gdal::raster::{Buffer, GdalType};
use geoengine_datatypes::{
    primitives::{CacheHint, RasterQueryRectangle, TimeInterval},
    raster::{
        GeoTransform, Grid, GridOrEmpty, GridShape2D, MapElements, MaskedGrid, Pixel, RasterTile2D,
        TilingSpatialGridDefinition,
    },
    util::test::assert_eq_two_list_of_tiles_u8,
};
use geoengine_expression::ExpressionDependencies;
use snafu::ResultExt;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::LazyLock;
use std::time::Duration;

mod ascii_raster;

pub use ascii_raster::AsciiRasterTilesExt;

/// Only for tests: an inference environment whose worker nobody runs, so that running a model fails.
/// Tests that run models start a worker with `geoengine_inference_worker::test_worker` and use it instead.
///
/// # Panics
/// Never: the endpoint is a valid URL.
pub fn test_inference_environment() -> InferenceEnvironment {
    InferenceEnvironment::new(test_inference_config("http://127.0.0.1:9", None))
        .expect("the test inference environment should be valid")
}

/// Only for tests: the settings for a worker at `endpoint` that expects `api_key`.
pub fn test_inference_config(endpoint: &str, api_key: Option<&str>) -> InferenceConfig {
    InferenceConfig {
        endpoint: endpoint.to_string(),
        authorization: api_key.map(|key| ("Authorization".to_string(), format!("Bearer {key}"))),
        requests_per_query: const { std::num::NonZeroUsize::new(4).expect("4 is not zero") },
        request_timeout: std::time::Duration::from_secs(60),
        load_timeout: std::time::Duration::from_secs(60),
        busy_retry_delay: std::time::Duration::from_millis(50),
        max_known_models: 100,
    }
}

/// Tests create many contexts, but they can share the compiled expressions.
/// Only for tests: the server creates one [`ExpressionEnvironment`] per application and passes it on.
static TEST_EXPRESSION_ENVIRONMENT: LazyLock<ExpressionEnvironment> =
    LazyLock::new(|| ExpressionEnvironment::new(test_expression_cache_config()));

/// The workspace is in the temp directory, so that tests do not write into the repository.
pub fn test_expression_cache_config() -> ExpressionCacheConfig {
    ExpressionCacheConfig {
        idle_ttl: Duration::from_mins(15),
        sweep_interval: Duration::from_secs(30),
        max_cache_size_in_bytes: 1024 * 1024 * 1024,
        max_concurrent_compilations: const { NonZeroUsize::new(8).expect("8 is not zero") },
        workspace_path: ExpressionDependencies::test_workspaces_dir().to_path_buf(),
        dependencies_path: ExpressionDependencies::default_dependencies_dir().to_path_buf(),
    }
}

/// Returns the expression environment shared by all tests of this process.
pub fn test_expression_environment() -> ExpressionEnvironment {
    TEST_EXPRESSION_ENVIRONMENT.clone()
}

pub async fn raster_operator_to_list_of_tiles_u8<E: ExecutionContext, Q: QueryContext>(
    exe_ctx: &E,
    query_ctx: &Q,
    operator: TypedRasterOperator,
    query_rectangle: RasterQueryRectangle,
) -> Result<Vec<RasterTile2D<u8>>> {
    let initialized_operator = operator
        .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
        .await?;
    let query_processor = initialized_operator.query_processor()?.get_u8().ok_or(
        crate::error::Error::MustNotHappen {
            message: "Operator does not produce u8 while this function requires it".to_owned(),
        },
    )?;

    let res = query_processor
        .raster_query(query_rectangle, query_ctx)
        .await?
        .collect::<Vec<_>>()
        .await;

    let res = res.into_iter().collect::<Result<Vec<_>, _>>()?;

    Ok(res)
}

/// Compares the output of a raster operators and a list of tiles and panics with a message if they are not equal
///
/// # Panics
///
/// If there are tiles that are not equal
pub async fn assert_eq_raster_operator_res_and_list_of_tiles_u8<
    E: ExecutionContext,
    Q: QueryContext,
>(
    exe_ctx: &E,
    query_ctx: &Q,
    operator: TypedRasterOperator,
    query_rectangle: RasterQueryRectangle,
    compare_cache_hint: bool,
    list_of_tiles: &[RasterTile2D<u8>],
) {
    let res_a = raster_operator_to_list_of_tiles_u8(exe_ctx, query_ctx, operator, query_rectangle)
        .await
        .expect("raster operator to list failed!");

    assert_eq_two_list_of_tiles_u8(&res_a, list_of_tiles, compare_cache_hint);
}

/// Compares the output of two raster operators and panics with a message if they are not equal
///
/// # Panics
///
/// If there are tiles that are not equal
pub async fn assert_eq_two_raster_operator_res_u8<E: ExecutionContext, Q: QueryContext>(
    exe_ctx: &E,
    query_ctx: &Q,
    operator_a: TypedRasterOperator,
    operator_b: TypedRasterOperator,
    query_rectangle: RasterQueryRectangle,
    compare_cache_hint: bool,
) {
    let res_a = raster_operator_to_list_of_tiles_u8(
        exe_ctx,
        query_ctx,
        operator_a,
        query_rectangle.clone(),
    )
    .await
    .expect("raster operator to list failed for operator_a!");

    assert_eq_raster_operator_res_and_list_of_tiles_u8(
        exe_ctx,
        query_ctx,
        operator_b,
        query_rectangle,
        compare_cache_hint,
        &res_a,
    )
    .await;
}

/// Reads a single raster tile from a single file and returns it as a `RasterTile2D<u8>`.
/// This assumes that the file actually contains exactly one geoengine tile according to the spatial grid definition.
pub fn raster_tile_from_file<T: Pixel + GdalType>(
    file_path: &Path,
    tiling_spatial_grid: TilingSpatialGridDefinition,
    time: TimeInterval,
    band: u32,
) -> Result<RasterTile2D<T>> {
    let ds = gdal_open_dataset(file_path)?;
    let TileBuffers {
        geo_transform,
        data,
        mask,
    } = TileBuffers::<T>::read(&ds).context(ReadTileFromFile { path: file_path })?;

    let gf: GeoTransform = geo_transform.try_into()?;

    let tiling_strategy = tiling_spatial_grid.generate_data_tiling_strategy();

    let tiling_geo_transform = tiling_spatial_grid.tiling_geo_transform();
    let tile_origin_pixel_idx =
        tiling_geo_transform.coordinate_to_grid_idx_2d(gf.origin_coordinate);
    let tile_position = tiling_strategy.pixel_idx_to_tile_idx(tile_origin_pixel_idx);

    let out_shape: GridShape2D = GridShape2D::new([ds.raster_size().0, ds.raster_size().1]);

    let (_, buffer_data) = data.into_shape_and_vec();
    let data_grid = Grid::new(out_shape, buffer_data)?;

    let (_, mask_buffer_data) = mask.into_shape_and_vec();
    let mask_grid = Grid::new(out_shape, mask_buffer_data)?.map_elements(|p: u8| p > 0);

    let masked_grid = MaskedGrid::new(data_grid, mask_grid)?;

    Ok(RasterTile2D::<T>::new(
        time,
        tile_position,
        band,
        tiling_geo_transform,
        GridOrEmpty::from(masked_grid),
        CacheHint::no_cache(),
    ))
}

/// The geo transform, the pixels of the first band and its mask of a whole dataset.
struct TileBuffers<T: GdalType> {
    geo_transform: gdal::GeoTransform,
    data: Buffer<T>,
    mask: Buffer<u8>,
}

impl<T: Pixel + GdalType> TileBuffers<T> {
    fn read(ds: &gdal::Dataset) -> Result<Self, GdalError> {
        let rasterband = ds.rasterband(1)?;
        let size = ds.raster_size();
        Ok(Self {
            geo_transform: ds.geo_transform()?,
            data: rasterband.read_as::<T>((0, 0), size, size, None)?,
            mask: rasterband
                .open_mask_band()?
                .read_as::<u8>((0, 0), size, size, None)?,
        })
    }
}
