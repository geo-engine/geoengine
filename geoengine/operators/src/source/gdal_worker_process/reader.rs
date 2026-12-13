use gdal::raster::GdalType;
use geoengine_datatypes::primitives::CacheHint;
use geoengine_datatypes::raster::{GridBoundingBox2D, GridOrEmpty, MaskedGrid, Pixel};
use num::FromPrimitive;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tracing::Instrument;

use crate::source::gdal_worker_process::{
    FileNotFoundHandling, GdalDatasetParameters, GdalPoolDispatcher, GdalProcessPoolError,
    GridAndProperties,
    process_common::{
        GdalHeaderKind, GdalReadAdvise, GdalReadKind, GdalRequest, IpcChannelMessage,
        IpcChannelMessagePayload, IpcChannelResult, IpcProcessError, IpcProcessGdalErrorKind,
        MdArrayInfo, MdAxisMapping, RasterInfo,
    },
};

/// Result of reading a tile through the GDAL worker process.
pub enum GdalProcessReadResult<T: Pixel> {
    /// The tile data was read successfully.
    Grid(Box<GridAndProperties<T, GridBoundingBox2D>>),
    /// The file was not found and the dataset is configured to treat that as no-data.
    FileNotFoundAsNoData,
}

/// Reverses the rows of a grid (and its validity mask) if `flip_y` is set: MD and upside-down
/// datasets return data in stored row order, the caller flips it back to the tile (north-up)
/// order.
pub(crate) fn flip_grid_y_if_needed<T: Pixel>(
    grid: GridOrEmpty<GridBoundingBox2D, T>,
    flip_y: bool,
) -> GridOrEmpty<GridBoundingBox2D, T> {
    if !flip_y {
        return grid;
    }

    match grid {
        GridOrEmpty::Grid(MaskedGrid {
            inner_grid,
            validity_mask,
        }) => GridOrEmpty::new_grid(
            MaskedGrid::new(
                inner_grid.reversed_y_axis_grid(),
                validity_mask.reversed_y_axis_grid(),
            )
            .expect("The bounds of the input grid should be the same after reversing the y axis, so this should never fail"),
        ),
        GridOrEmpty::Empty(e) => GridOrEmpty::new_empty(e),
    }
}

/// Reader that dispatches GDAL tile requests to the [`GdalProcessPool`].
#[derive(Clone)]
pub struct GdalPoolReader(GdalPoolDispatcher);

impl From<GdalPoolDispatcher> for GdalPoolReader {
    fn from(value: GdalPoolDispatcher) -> Self {
        GdalPoolReader(value)
    }
}

impl GdalPoolReader {
    #[inline]
    fn dispatcher(&self) -> &GdalPoolDispatcher {
        &self.0
    }

    /// Reads a tile via the worker process and applies the required post-processing
    /// (Y-axis flip) that is common to all GDAL-based raster sources.
    ///
    /// This method intentionally does **not** blit the result into the final tile bounds;
    /// callers decide whether and how to composite the result.
    ///
    /// # Errors
    /// Returns a `GdalProcessPoolError` if the worker returns an error, or if the response
    /// cannot be converted to a raster tile.
    ///
    /// # Panics
    /// Panics if the Y-axis flipped grid cannot be wrapped in a `MaskedGrid`.
    pub async fn read_tile_data<T: Pixel + GdalType + FromPrimitive>(
        &self,
        dataset_params: GdalDatasetParameters,
        read_advise: GdalReadAdvise,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
        self.read_raster(dataset_params, read_advise, None).await
    }

    /// Reads `read_advise` from the level `factor` times coarser than the full resolution, at
    /// native size and without resampling: `gdal_read_widow` is in the level's pixel space and
    /// has the size of `read_window_bounds`. A missing level is an error.
    pub async fn read_level_data<T: Pixel + GdalType + FromPrimitive>(
        &self,
        dataset_params: GdalDatasetParameters,
        factor: NonZeroUsize,
        read_advise: GdalReadAdvise,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
        self.read_raster(dataset_params, read_advise, Some(factor))
            .await
    }

    async fn read_raster<T: Pixel + GdalType + FromPrimitive>(
        &self,
        dataset_params: GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        level_factor: Option<NonZeroUsize>,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
        let file_not_found_as_no_data =
            dataset_params.file_not_found_handling == FileNotFoundHandling::NoData;

        // Compute a read_id from request content hash + timestamp.
        // Deduped concurrent reads share the same read_id (leader's timestamp).
        // Re-reads of the same tile later get a different read_id (different timestamp).
        let read_id = dataset_params.create_read_id(&read_advise);

        let span = tracing::info_span!(
            "gdal_pool_read",
            read_id = %read_id,
            dataset = %dataset_params.file_path.display(),
            band = dataset_params.rasterband_channel,
        );

        let res = self
            .dispatcher()
            .read_data(IpcChannelMessage::new_request_tile_message(
                IpcChannelMessagePayload {
                    dataset_params,
                    read_id: Some(read_id),
                    request: GdalRequest::Read {
                        read_advise,
                        data_type: T::TYPE,
                        kind: GdalReadKind::Raster { level_factor },
                    },
                },
            ))
            .instrument(span)
            .await;

        let Some(t) = read_result_or_no_data(res, file_not_found_as_no_data)? else {
            return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
        };

        // First, convert response to GridAndProperties
        let GridAndProperties { grid, properties } = t.into();
        let grid = flip_grid_y_if_needed(grid, read_advise.flip_y);
        Ok(GdalProcessReadResult::Grid(Box::new(GridAndProperties {
            grid,
            properties,
        })))
    }

    /// Reads the shape and declared CRS of the MD array `array_name` (in `group`) in a worker,
    /// so the server never opens the file itself. A missing file is an error here, whatever
    /// `file_not_found_handling` says: there is no header to report.
    ///
    /// # Errors
    /// Returns a `GdalProcessPoolError` if the file, group or array cannot be opened.
    pub async fn read_md_array_info(
        &self,
        dataset_params: GdalDatasetParameters,
        group: Option<&str>,
        array_name: &str,
    ) -> Result<MdArrayInfo, GdalProcessPoolError> {
        let kind = GdalHeaderKind::MdArray {
            group: group.map(str::to_string),
            array_name: array_name.to_string(),
        };
        match self.read_header(dataset_params, kind).await? {
            IpcChannelResult::MdArrayInfo(info) => Ok(info),
            _ => Err(unexpected_header()),
        }
    }

    /// Reads the data type of the `rasterband_channel` band and the CRS of a classic raster in
    /// a worker, so the server never opens the file itself. A missing file is an error here,
    /// whatever `file_not_found_handling` says.
    ///
    /// # Errors
    /// Returns a `GdalProcessPoolError` if the file or band cannot be opened or the data type is
    /// not supported.
    pub async fn read_raster_info(
        &self,
        dataset_params: GdalDatasetParameters,
    ) -> Result<RasterInfo, GdalProcessPoolError> {
        self.raster_header(dataset_params).await
    }

    /// Like [`Self::read_raster_info`], but `None` if the file is missing and its parameters say
    /// to treat that as no data.
    pub async fn read_raster_info_or_no_data(
        &self,
        dataset_params: GdalDatasetParameters,
    ) -> Result<Option<RasterInfo>, GdalProcessPoolError> {
        let file_not_found_as_no_data =
            dataset_params.file_not_found_handling == FileNotFoundHandling::NoData;
        read_result_or_no_data(
            self.raster_header(dataset_params).await,
            file_not_found_as_no_data,
        )
    }

    /// The header of `file` if it is cached and still valid.
    pub fn cached_header(&self, file: &str) -> Option<RasterInfo> {
        self.dispatcher().cached_header(file)
    }

    /// Caches the header of `file` until `cache_hint` expires. Returns whether no valid header
    /// of `file` was cached before.
    pub fn cache_header(&self, file: Arc<str>, info: RasterInfo, cache_hint: CacheHint) -> bool {
        self.dispatcher().cache_header(file, info, cache_hint)
    }

    async fn raster_header(
        &self,
        dataset_params: GdalDatasetParameters,
    ) -> Result<RasterInfo, GdalProcessPoolError> {
        match self
            .read_header(dataset_params, GdalHeaderKind::Raster)
            .await?
        {
            IpcChannelResult::RasterInfo(info) => Ok(info),
            _ => Err(unexpected_header()),
        }
    }

    async fn read_header(
        &self,
        dataset_params: GdalDatasetParameters,
        kind: GdalHeaderKind,
    ) -> Result<IpcChannelResult, GdalProcessPoolError> {
        let span = tracing::info_span!(
            "gdal_pool_read_header",
            dataset = %dataset_params.file_path.display(),
            kind = ?kind,
        );
        let request = IpcChannelMessage::new_request_tile_message(IpcChannelMessagePayload {
            dataset_params,
            read_id: None,
            request: GdalRequest::Header(kind),
        });

        self.dispatcher()
            .read_header(request)
            .instrument(span)
            .await
    }

    /// Reads one z-slice from a multidim array via the worker process in a single request, applying the same post-processing (Y-axis flip per z-slice)
    /// and file-not-found handling as [`Self::read_tile_data`]. It reads every `step`-th row and
    /// column of the window, see `GdalReadKind::MdArray`.
    ///
    /// This method intentionally does **not** blit the results into the final tile
    /// bounds; callers composite the slices.
    ///
    /// # Errors
    /// Returns a `GdalProcessPoolError` if the worker returns an error, or if a
    /// response cannot be converted to a raster grid.
    ///
    /// # Panics
    /// Panics if a Y-axis flipped grid cannot be wrapped in a `MaskedGrid`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_md_slice_data<T: Pixel + GdalType + FromPrimitive>(
        &self,
        dataset_params: GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        group: Option<&str>,
        array_name: &str,
        z_index: usize,
        axis_mapping: &[MdAxisMapping],
        step: NonZeroUsize,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
        let file_not_found_as_no_data =
            dataset_params.file_not_found_handling == FileNotFoundHandling::NoData;

        // extend the read_id with the MD-specific request parts
        let read_id = format!(
            "{}-{}-{array_name}-{z_index}",
            dataset_params.create_read_id(&read_advise),
            group.unwrap_or_default(),
        );

        let span = tracing::info_span!(
            "gdal_pool_read_md",
            read_id = %read_id,
            dataset = %dataset_params.file_path.display(),
            group = ?group,
            array = array_name,
            z_index,
        );

        let request = IpcChannelMessage::new_request_tile_message(IpcChannelMessagePayload {
            dataset_params,
            read_id: Some(read_id),
            request: GdalRequest::Read {
                read_advise,
                data_type: T::TYPE,
                kind: GdalReadKind::MdArray {
                    group: group.map(str::to_string),
                    array_name: array_name.to_string(),
                    z_index,
                    axis_mapping: axis_mapping.to_vec(),
                    step,
                },
            },
        });

        let res = self
            .dispatcher()
            .read_data::<T>(request)
            .instrument(span)
            .await;

        let Some(payload) = read_result_or_no_data(res, file_not_found_as_no_data)? else {
            return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
        };

        // the worker gathers the slice into the rows and columns of a raster read
        let GridAndProperties { grid, properties } = payload.into();
        let grid = flip_grid_y_if_needed(grid, read_advise.flip_y);
        Ok(GdalProcessReadResult::Grid(Box::new(GridAndProperties {
            grid,
            properties,
        })))
    }
}

/// Unwraps a worker read result, turning a `FileNotFound` error into `None` when the
/// dataset is configured to treat a missing file as no-data.
fn read_result_or_no_data<T>(
    res: Result<T, GdalProcessPoolError>,
    file_not_found_as_no_data: bool,
) -> Result<Option<T>, GdalProcessPoolError> {
    match res {
        Ok(value) => Ok(Some(value)),
        Err(GdalProcessPoolError::IpcProcessError {
            source:
                IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::FileNotFound,
                    details: _details,
                },
        }) if file_not_found_as_no_data => Ok(None),
        Err(other_err) => Err(other_err),
    }
}

fn unexpected_header() -> GdalProcessPoolError {
    GdalProcessPoolError::IpcProcessError {
        source: IpcProcessError::IpcOther {
            msg: "the worker answered a header read with a different result kind".to_string(),
        },
    }
}
