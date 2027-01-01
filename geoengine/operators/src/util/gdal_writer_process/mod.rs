//! Writes raster streams to dataset files in a separate `gdalwriter-process`, so that the server does not write them with GDAL.
//!
//! The server sends a [`WriterBegin`], then for every time step a [`WriterRequest::NextTimeStep`] followed by its
//! tiles, and finally [`WriterRequest::Finish`]. The writer answers once with a [`WriterResponse`].
//! Each file holds one band of one time step as a tiled `GTiff` (or COG) with an internal mask and overviews.
//! One file per band, because a `GTiff` holds only one internal mask for all of its bands.

pub mod writer;

use crate::engine::{BoxRasterQueryProcessor, QueryContext};
use crate::error::{self, Error};
use crate::source::gdal_worker_process::GdalDatasetGeoTransform;
use crate::source::gdal_worker_process::process_common::IpcProcessError;
use crate::source::gdal_worker_process::process_impl::{
    WorkerConfig, sibling_binary_path, spawn_ipc_process,
};
use crate::util::raster_stream_to_geotiff::{
    GdalCompressionNumThreads, ToGeoTiffProgress, ToGeoTiffProgressConsumer,
};
use crate::util::{Result, abortable_query_execution, spawn_blocking, spawn_query};
use bytemuck::NoUninit;
use futures::StreamExt;
use futures::future::BoxFuture;
use geoengine_datatypes::primitives::{
    DateTimeParseFormat, Measurement, RasterQueryRectangle, TimeInterval,
};
use geoengine_datatypes::raster::{
    GridBoundingBox2D, GridBounds, GridIdx2D, GridOrEmpty, GridShape2D, GridShapeAccess, GridSize,
    Pixel, RasterDataType, RasterTile2D,
};
use geoengine_datatypes::spatial_reference::SpatialReference;
use geoengine_datatypes::util::gdal::ResamplingMethod;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

/// Session parameters of one writer process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriterBegin {
    pub data_type: RasterDataType,
    pub width: usize,
    pub height: usize,
    pub geo_transform: GdalDatasetGeoTransform,
    pub spatial_reference: SpatialReference,
    /// block size `[x, y]`, the tile size rounded up to a multiple of 16
    pub block_size: [usize; 2],
    /// one entry per band, in band selection order
    pub band_resampling: Vec<ResamplingMethod>,
    pub options: GdalWriterOptions,
}

/// Resampling for the overviews of a band with `measurement`.
fn overview_resampling(measurement: &Measurement) -> ResamplingMethod {
    match measurement {
        Measurement::Continuous(_) => ResamplingMethod::Average,
        // averaging classes or unknown values invents values that do not exist
        Measurement::Classification(_) | Measurement::Unitless => ResamplingMethod::Nearest,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WriterRequest {
    Begin(WriterBegin),
    /// Finish the current files (overviews, COG) and start new ones, one per band.
    NextTimeStep {
        paths: Vec<PathBuf>,
    },
    /// Pixels of one band (0-based, in band selection order) at a pixel offset into its file.
    Tile {
        band: usize,
        x_offset: usize,
        y_offset: usize,
        width: usize,
        height: usize,
        #[serde(with = "serde_bytes")]
        data: Vec<u8>,
        /// validity mask, 255 = valid and 0 = invalid, `None` if all pixels are valid
        #[serde(with = "serde_bytes")]
        mask: Option<Vec<u8>>,
    },
    /// Finish the current files and end the session.
    Finish,
}

pub type WriterResponse = Result<(), IpcProcessError>;

/// Options for [`raster_stream_to_files`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct GdalWriterOptions {
    pub as_cog: bool,
    pub compression_num_threads: GdalCompressionNumThreads,
}

/// The files written by [`raster_stream_to_files`]. All files share the same grid and use internal masks.
#[derive(Debug, Clone)]
pub struct WrittenRaster {
    /// per time step, in stream order, the names of its single-band files in the output directory, one per selected band
    pub files: Vec<(TimeInterval, Vec<String>)>,
    /// the pixel shape of the files, the query bounds grown to whole tiles
    pub shape: GridShape2D,
    pub geo_transform: GdalDatasetGeoTransform,
}

static GDALWRITER_PROCESS_PATH: OnceLock<PathBuf> = OnceLock::new();

fn gdalwriter_path() -> &'static Path {
    GDALWRITER_PROCESS_PATH
        .get_or_init(|| sibling_binary_path("gdalwriter-process", "GDALWRITER_PROCESS_PATH"))
}

fn file_name(time: TimeInterval, band: u32) -> Result<String> {
    let time_string = time
        .start()
        .as_date_time()
        .ok_or(Error::TimeInstanceNotDisplayable)?
        .format(&DateTimeParseFormat::custom(
            "%Y-%m-%dT%H-%M-%S-%3f".to_string(),
        ));
    Ok(format!("raster_{time_string}_b{band}.tif"))
}

/// GDAL addresses the pixels of an axis with an `i32`.
fn ensure_writable_size(bounds: &GridBoundingBox2D) -> Result<()> {
    let (min, max) = (bounds.min_index(), bounds.max_index());
    // bounds of any size reach this, so their size must not overflow
    let width = max.x().abs_diff(min.x()).saturating_add(1);
    let height = max.y().abs_diff(min.y()).saturating_add(1);
    ensure!(
        i32::try_from(width).is_ok() && i32::try_from(height).is_ok(),
        error::RasterTooLargeToWrite { width, height }
    );
    Ok(())
}

/// Converts a tile into a writer request, or `None` for an empty tile (left sparse and invalid in the file).
fn tile_request<P: Pixel + NoUninit>(
    tile: RasterTile2D<P>,
    band: usize,
    file_bounds: GridBoundingBox2D,
) -> Option<WriterRequest> {
    let offset: GridIdx2D =
        tile.tile_information().global_pixel_bounds().min_index() - file_bounds.min_index();
    let (width, height) = (
        tile.grid_shape().axis_size_x(),
        tile.grid_shape().axis_size_y(),
    );

    let GridOrEmpty::Grid(grid) = tile.grid_array else {
        return None;
    };

    let mask = grid.validity_mask.data.iter().any(|valid| !valid).then(|| {
        grid.validity_mask
            .data
            .iter()
            .map(|valid| if *valid { 255 } else { 0 })
            .collect()
    });

    Some(WriterRequest::Tile {
        band,
        x_offset: offset.x() as usize,
        y_offset: offset.y() as usize,
        width,
        height,
        data: bytemuck::cast_slice(&grid.inner_grid.data).to_vec(),
        mask,
    })
}

/// Writes the raster stream of `query_rect` into one file per time step and band in `out_dir`,
/// using a `gdalwriter-process` spawned with `worker_config`. Reports each written tile to
/// `progress_consumer`.
///
/// The files cover the query bounds grown to whole tiles. Invalid pixels are masked, empty tiles are not written.
///
/// # Errors
/// Fails if the query, the IPC or the writer fails. Files of a failed write may remain in `out_dir`.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "TODO: refactor to reduce arguments; split function"
)]
pub async fn raster_stream_to_files<P, C, G>(
    out_dir: &Path,
    processor: BoxRasterQueryProcessor<P>,
    query_rect: RasterQueryRectangle,
    mut query_ctx: C,
    spatial_reference: SpatialReference,
    options: GdalWriterOptions,
    worker_config: &WorkerConfig,
    conn_closed: BoxFuture<'_, ()>,
    progress_consumer: G,
) -> Result<WrittenRaster>
where
    P: Pixel + NoUninit,
    C: QueryContext + 'static,
    G: ToGeoTiffProgressConsumer + Send,
{
    let query_abort_trigger = query_ctx.abort_trigger()?;

    let result_descriptor = processor.raster_result_descriptor();
    let tiling_strategy = result_descriptor
        .tiling_grid_definition(query_ctx.tiling_specification())
        .generate_data_tiling_strategy();
    let tile_size = tiling_strategy.tile_size;

    // the query bounds grown to whole tiles
    let tile_bounds =
        tiling_strategy.global_pixel_grid_bounds_to_tile_grid_bounds(query_rect.spatial_bounds());
    let file_bounds = GridBoundingBox2D::new_unchecked(
        tiling_strategy.tile_idx_to_global_pixel_idx(tile_bounds.min_index()),
        tiling_strategy.tile_idx_to_global_pixel_idx(tile_bounds.max_index())
            + [
                tile_size.axis_size_y() as isize - 1,
                tile_size.axis_size_x() as isize - 1,
            ],
    );
    ensure_writable_size(&file_bounds)?;
    let geo_transform: GdalDatasetGeoTransform = tiling_strategy
        .geo_transform
        .shift_by_pixel_offset(file_bounds.min_index())
        .into();

    let bands = query_rect.attributes().as_vec();
    let band_resampling = bands
        .iter()
        .map(|band| overview_resampling(&result_descriptor.bands[*band as usize].measurement))
        .collect::<Vec<_>>();

    let begin = WriterBegin {
        data_type: result_descriptor.data_type,
        width: file_bounds.axis_size_x(),
        height: file_bounds.axis_size_y(),
        geo_transform,
        spatial_reference,
        // GTiff blocks must be multiples of 16; other tile sizes still work, just not block-aligned
        block_size: [
            tile_size.axis_size_x().next_multiple_of(16),
            tile_size.axis_size_y().next_multiple_of(16),
        ],
        band_resampling,
        options,
    };

    let mut worker_config = worker_config.clone();
    // the writer must not write into the log file of the source worker with the same id;
    // shortcut: concurrent writers share one file, whose lines may then interleave
    worker_config.logging.filename_prefix =
        format!("{}-writer", worker_config.logging.filename_prefix);
    // the guard kills the writer when this future is dropped, which also ends the bridge thread
    let (mut writer_guard, sender, receiver) = spawn_blocking(move || {
        spawn_ipc_process::<WriterRequest, WriterResponse>(gdalwriter_path(), &worker_config)
    })
    .await
    .context(error::TokioJoin)?
    .context(error::GdalWriterProcess)?;

    let (tx, mut rx) = tokio::sync::mpsc::channel::<WriterRequest>(2 * bands.len());

    // one blocking thread forwards the requests, so the async runtime never blocks on IPC
    let bridge = spawn_blocking(move || -> WriterResponse {
        while let Some(request) = rx.blocking_recv() {
            if sender.send(request).is_err() {
                break; // the writer stopped; its reply says why
            }
        }
        // a writer still waiting for requests then fails and replies instead of waiting forever
        drop(sender);
        receiver.recv()?
    });

    // per band, as `ToGeoTiffProgress` counts the tiles of the stream
    let tiles_per_timestep = tile_bounds.num_tiles() * bands.len();

    let out_dir = out_dir.to_owned();
    let files =
        abortable_query_execution(
            async move {
                let mut files: Vec<(TimeInterval, Vec<String>)> = Vec::new();
                let mut processed_tiles = 0;
                let mut tile_stream = spawn_query(processor, query_rect, Box::new(query_ctx));

                // a send error means the writer stopped; the bridge result below says why
                let _ = tx.send(WriterRequest::Begin(begin)).await;

                while let Some(tile) = tile_stream.next().await {
                    let tile = tile?;
                    let current_time_step = tile.time;

                    if files.last().is_none_or(|(time, _)| *time != tile.time) {
                        let names = bands
                            .iter()
                            .map(|band| file_name(tile.time, *band))
                            .collect::<Result<Vec<_>>>()?;
                        let paths = names.iter().map(|name| out_dir.join(name)).collect();
                        files.push((tile.time, names));
                        if tx
                            .send(WriterRequest::NextTimeStep { paths })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    let band = bands.iter().position(|b| *b == tile.band).ok_or(
                        Error::GdalWriterProcess {
                            source: IpcProcessError::IpcOther {
                                msg: format!("tile of unselected band {}", tile.band),
                            },
                        },
                    )?;

                    if let Some(request) = tile_request(tile, band, file_bounds)
                        && tx.send(request).await.is_err()
                    {
                        break;
                    }

                    processed_tiles += 1;
                    progress_consumer
                        .consume_progress(ToGeoTiffProgress::Processing {
                            tiles_per_timestep,
                            current_time_step,
                            processed_tiles,
                        })
                        .await;
                }

                let _ = tx.send(WriterRequest::Finish).await;
                drop(tx);

                bridge
                    .await
                    .context(error::TokioJoin)?
                    .context(error::GdalWriterProcess)?;

                progress_consumer
                    .consume_progress(ToGeoTiffProgress::Done {
                        tiles_per_timestep,
                        processed_tiles,
                    })
                    .await;

                Ok(files)
            },
            conn_closed,
            query_abort_trigger,
        )
        .await?;

    // the writer exits after its reply; give it time to do so cleanly before the guard kills it
    spawn_blocking(move || writer_guard.wait_for_exit(Duration::from_secs(5)))
        .await
        .context(error::TokioJoin)?;

    Ok(WrittenRaster {
        files,
        shape: file_bounds.grid_shape(),
        geo_transform,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        MockExecutionContext, ProcessingGraphOperatorPath, RasterBandDescriptor,
        RasterBandDescriptors, RasterOperator, RasterResultDescriptor, SpatialGridDescriptor,
        TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use gdal::{Dataset, Metadata};
    use geoengine_datatypes::primitives::{BandSelection, CacheHint, Coordinate2D};
    use geoengine_datatypes::raster::{
        BoundedGrid, GeoTransform, Grid2D, GridShape2D, MaskedGrid2D, TileIdx, TileInformation,
        TileSize, TilingSpecification,
    };
    use geoengine_error::ErrorReport;

    const SIZE: usize = 16; // the smallest block size GTiff accepts

    fn tile(time: TimeInterval, band: u32, grid: GridOrEmpty<GridShape2D, u8>) -> RasterTile2D<u8> {
        RasterTile2D::new_with_tile_info(
            time,
            TileInformation {
                global_geo_transform: GeoTransform::new_unchecked(
                    Coordinate2D::new(0., 0.),
                    1.,
                    -1.,
                ),
                tile_position: TileIdx::new_y_x(0, 0),
                tile_size: TileSize::new_unchecked(SIZE, SIZE),
            },
            band,
            grid,
            CacheHint::no_cache(),
        )
    }

    /// Writes 2 time steps of a 2-band u8 raster: one pixel of t0/b0 is masked, t1/b1 is empty.
    async fn write(
        out_dir: &Path,
        as_cog: bool,
        worker_config: &WorkerConfig,
        progress: impl ToGeoTiffProgressConsumer + Send,
    ) -> Result<WrittenRaster> {
        let shape = GridShape2D::new_2d(SIZE, SIZE);
        let t0 = TimeInterval::new(0, 10).unwrap();
        let t1 = TimeInterval::new(10, 20).unwrap();

        let mut mask = vec![true; SIZE * SIZE];
        mask[0] = false;
        let masked: MaskedGrid2D<u8> = MaskedGrid2D::new(
            Grid2D::new(shape, vec![7; SIZE * SIZE]).unwrap(),
            Grid2D::new(shape, mask).unwrap(),
        )
        .unwrap();
        let full = |v: u8| -> GridOrEmpty<GridShape2D, u8> {
            MaskedGrid2D::from(Grid2D::new(shape, vec![v; SIZE * SIZE]).unwrap()).into()
        };

        let data = vec![
            tile(t0, 0, masked.into()),
            tile(t0, 1, full(1)),
            tile(t1, 0, full(2)),
            tile(t1, 1, GridOrEmpty::new_empty_shape(shape)),
        ];

        let result_descriptor = RasterResultDescriptor {
            data_type: RasterDataType::U8,
            spatial_reference: SpatialReference::epsg_4326().into(),
            time: TimeDescriptor::new_irregular(Some(TimeInterval::new(0, 20).unwrap())),
            spatial_grid: SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.),
                shape.bounding_box(),
            ),
            bands: RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new_unitless("a".into()),
                RasterBandDescriptor::new_unitless("b".into()),
            ])
            .unwrap(),
        };

        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(SIZE, SIZE),
        ));
        let processor = MockRasterSource {
            params: MockRasterSourceParams {
                data,
                result_descriptor,
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .get_u8()
        .unwrap();

        raster_stream_to_files(
            out_dir,
            processor,
            RasterQueryRectangle::new(
                shape.bounding_box(),
                TimeInterval::new(0, 20).unwrap(),
                BandSelection::first_n(2),
            ),
            exe_ctx.mock_query_context_test_default(),
            SpatialReference::epsg_4326(),
            GdalWriterOptions {
                as_cog,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(1),
            },
            worker_config,
            Box::pin(futures::future::pending()),
            progress,
        )
        .await
    }

    /// Reads a band file as `(values, mask)`.
    fn read(path: &Path) -> (Vec<u8>, Vec<u8>) {
        let dataset = Dataset::open(path).unwrap();
        let band = dataset.rasterband(1).unwrap();
        let read = |b: &gdal::raster::RasterBand| {
            b.read_as::<u8>((0, 0), (SIZE, SIZE), (SIZE, SIZE), None)
                .unwrap()
                .data()
                .to_vec()
        };
        (read(&band), read(&band.open_mask_band().unwrap()))
    }

    #[tokio::test]
    async fn it_writes_masked_gtiffs_per_time_step_and_band() {
        let dir = tempfile::tempdir().unwrap();
        let written = write(dir.path(), false, &WorkerConfig::default(), ())
            .await
            .unwrap();

        assert_eq!(written.files.len(), 2);
        assert!(written.files.iter().all(|(_, paths)| paths.len() == 2));

        let t0 = Dataset::open(dir.path().join(&written.files[0].1[0])).unwrap();
        assert_eq!(t0.raster_count(), 1);
        assert_eq!(
            t0.metadata_item("COMPRESSION", "IMAGE_STRUCTURE")
                .as_deref(),
            Some("ZSTD")
        );

        let (values, mask) = read(&dir.path().join(&written.files[0].1[0]));
        assert_eq!(mask[0], 0, "the masked pixel is invalid");
        assert!(mask[1..].iter().all(|v| *v == 255));
        assert!(values[1..].iter().all(|v| *v == 7));

        let (values, mask) = read(&dir.path().join(&written.files[0].1[1]));
        assert!(values.iter().all(|v| *v == 1) && mask.iter().all(|v| *v == 255));

        let (values, _) = read(&dir.path().join(&written.files[1].1[0]));
        assert!(values.iter().all(|v| *v == 2));

        let (_, mask) = read(&dir.path().join(&written.files[1].1[1]));
        assert!(mask.iter().all(|v| *v == 0), "the empty tile is invalid");

        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            4,
            "masks are internal, no .msk files"
        );
    }

    #[tokio::test]
    async fn it_grows_unaligned_query_bounds_to_whole_tiles() {
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.);
        let shape = GridShape2D::new_2d(SIZE, SIZE);
        let time = TimeInterval::new(0, 10).unwrap();
        let tile_at = |y: isize, value: u8| {
            RasterTile2D::new_with_tile_info(
                time,
                TileInformation {
                    global_geo_transform: geo_transform,
                    tile_position: TileIdx::new_y_x(y, 0),
                    tile_size: TileSize::new_unchecked(SIZE, SIZE),
                },
                0,
                MaskedGrid2D::from(Grid2D::new(shape, vec![value; SIZE * SIZE]).unwrap()).into(),
                CacheHint::no_cache(),
            )
        };

        let exe_ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification::new(
            TileSize::new_unchecked(SIZE, SIZE),
        ));
        let processor = MockRasterSource {
            params: MockRasterSourceParams {
                data: vec![tile_at(-1, 3), tile_at(0, 4)],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(time)),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        geo_transform,
                        GridBoundingBox2D::new([-16, 0], [15, 15]).unwrap(),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .get_u8()
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let written = raster_stream_to_files(
            dir.path(),
            processor,
            RasterQueryRectangle::new(
                GridBoundingBox2D::new([-3, 5], [12, 12]).unwrap(),
                time,
                BandSelection::first(),
            ),
            exe_ctx.mock_query_context_test_default(),
            SpatialReference::epsg_4326(),
            GdalWriterOptions {
                as_cog: false,
                compression_num_threads: GdalCompressionNumThreads::NumThreads(1),
            },
            &WorkerConfig::default(),
            Box::pin(futures::future::pending()),
            (),
        )
        .await
        .unwrap();

        assert_eq!(written.shape, GridShape2D::new_2d(2 * SIZE, SIZE));
        assert_eq!(
            written.geo_transform.origin_coordinate,
            Coordinate2D::new(0., SIZE as f64)
        );
        let dataset = Dataset::open(dir.path().join(&written.files[0].1[0])).unwrap();
        let values = dataset
            .rasterband(1)
            .unwrap()
            .read_as::<u8>((0, 0), (SIZE, 2 * SIZE), (SIZE, 2 * SIZE), None)
            .unwrap()
            .data()
            .to_vec();
        let (north, south) = values.split_at(SIZE * SIZE);
        assert!(north.iter().all(|v| *v == 3), "tile y = -1 is on top");
        assert!(south.iter().all(|v| *v == 4));
    }

    #[test]
    fn it_rejects_rasters_too_large_for_gdal() {
        const MAX: isize = i32::MAX as isize;
        let check = |max_y, max_x| {
            ensure_writable_size(&GridBoundingBox2D::new([0, 0], [max_y, max_x]).unwrap())
        };

        assert!(check(MAX - 1, MAX - 1).is_ok());
        assert!(matches!(
            check(9, MAX),
            Err(Error::RasterTooLargeToWrite { width, height: 10 }) if width == MAX as usize + 1
        ));
        assert!(matches!(
            check(MAX, 9),
            Err(Error::RasterTooLargeToWrite { width: 10, height }) if height == MAX as usize + 1
        ));
        assert!(
            ensure_writable_size(&GridBoundingBox2D::new_unchecked(
                [isize::MIN, 0],
                [isize::MAX, 0]
            ))
            .is_err()
        );
    }

    #[tokio::test]
    async fn it_writes_cogs() {
        let dir = tempfile::tempdir().unwrap();
        let written = write(dir.path(), true, &WorkerConfig::default(), ())
            .await
            .unwrap();

        let t0 = Dataset::open(dir.path().join(&written.files[0].1[0])).unwrap();
        assert_eq!(
            t0.metadata_item("LAYOUT", "IMAGE_STRUCTURE").as_deref(),
            Some("COG")
        );
        let (_, mask) = read(&dir.path().join(&written.files[0].1[0]));
        assert_eq!(mask[0], 0, "the COG keeps the mask");

        let file_count = std::fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(file_count, 4, "the temporary GTiffs are deleted");
    }

    #[tokio::test]
    async fn it_fails_without_hanging_if_the_writer_cannot_create_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            write(&missing, false, &WorkerConfig::default(), ()),
        )
        .await
        .expect("the failing writer must not hang");

        // GDAL names the file it cannot create, which a missing writer binary would not
        let error = result.unwrap_err();
        assert!(
            matches!(error, Error::GdalWriterProcess { .. })
                && ErrorReport::new(&error)
                    .to_string()
                    .contains(missing.to_str().unwrap()),
            "{error:?}"
        );
    }

    /// A config for a writer that [`writer_pid`] finds by the returned marker.
    fn marked_worker_config() -> (WorkerConfig, String) {
        let marker = format!("WRITER_TEST_MARKER={}", uuid::Uuid::new_v4());
        let (key, value) = marker.split_once('=').unwrap();
        let mut worker_config = WorkerConfig::default();
        worker_config
            .environment
            .push((key.to_string(), value.to_string()));
        (worker_config, marker)
    }

    /// The process id of the running writer with `marker` in its environment.
    fn writer_pid(marker: &str) -> Option<String> {
        std::fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .find(|entry| {
                std::fs::read(entry.path().join("environ")).is_ok_and(|environ| {
                    environ
                        .split(|&byte| byte == 0)
                        .any(|var| var == marker.as_bytes())
                })
            })
            .map(|entry| entry.file_name().into_string().unwrap())
    }

    #[tokio::test]
    async fn it_fails_without_hanging_if_the_writer_is_killed() {
        /// kills the writer with this marker at the first tile
        struct KillWriter(String);

        #[async_trait::async_trait]
        impl ToGeoTiffProgressConsumer for KillWriter {
            async fn consume_progress(&self, status: ToGeoTiffProgress) {
                if let ToGeoTiffProgress::Processing {
                    processed_tiles: 1, ..
                } = status
                {
                    let pid = writer_pid(&self.0).expect("the writer runs during the write");
                    let kill = std::process::Command::new("kill")
                        .args(["-9", &pid])
                        .status();
                    assert!(kill.unwrap().success());
                }
            }
        }

        let (worker_config, marker) = marked_worker_config();
        let dir = tempfile::tempdir().unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            write(dir.path(), false, &worker_config, KillWriter(marker)),
        )
        .await
        .expect("the write must not wait for the killed writer");

        assert!(
            matches!(result, Err(Error::GdalWriterProcess { .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn it_kills_the_writer_when_the_write_is_dropped() {
        /// signals the first tile, then stalls the write while its writer runs
        struct StallAfterFirstTile(std::sync::Arc<tokio::sync::Notify>);

        #[async_trait::async_trait]
        impl ToGeoTiffProgressConsumer for StallAfterFirstTile {
            async fn consume_progress(&self, _status: ToGeoTiffProgress) {
                self.0.notify_one();
                futures::future::pending::<()>().await;
            }
        }

        let (worker_config, marker) = marked_worker_config();
        let dir = tempfile::tempdir().unwrap();
        let first_tile = std::sync::Arc::new(tokio::sync::Notify::new());
        let mut write = Box::pin(write(
            dir.path(),
            false,
            &worker_config,
            StallAfterFirstTile(first_tile.clone()),
        ));
        tokio::select! {
            result = &mut write => panic!("the write must stall, but returned {result:?}"),
            () = first_tile.notified() => {}
        }
        assert!(writer_pid(&marker).is_some());

        drop(write);

        assert!(writer_pid(&marker).is_none());
    }
}
