//! Reads of whole file blocks through the raster cache.
//!
//! Every read of a level the dataset declares is served from the decoded blocks of that level:
//! the full resolution, or the overview `factor` times coarser. Pixel `i` of that overview covers
//! the full-resolution pixels `[i * factor, (i + 1) * factor)`, so every output pixel is one
//! pixel of the level and nothing is resampled.
//!
//! The unit of reading and caching is a fixed, level-aligned group of whole blocks, at least
//! `MIN_UNIT_SIZE` on each side: small blocks are grouped, so a tile costs one request and not
//! one per block. Levels whose blocks are too small or too large to group, e.g. the strips of
//! untiled files, use square virtual units instead.
//!
//! Larger units are cached in pieces of `PIECE_SIZE`, because a hit decodes a whole entry: a tile
//! then decodes less than a whole unit per unit it touches.
//!
//! Tiles that miss the same unit share one read of it: the cache runs it once, stores its pieces
//! once and hands all of them the same decoded unit, which they copy only their pixels from. The
//! pool joins concurrent requests for the file headers that give the levels and block sizes, and
//! reuses them.
//!
//! A z-slice of an MD array is read the same way, as a single level whose size comes from
//! the file's parameters: its units are the whole slice if it is small enough, else virtual
//! units, since the array's chunks are not known. No header is read for it.
//!
//! Blocks and headers live as long as the dataset's cache hint says, and at least for the cache's
//! minimum block TTL. A dataset with a TTL of 0 still has its tiles computed anew, but they share
//! the blocks and headers of its files.

use super::level_read_advise;
use crate::cache::new_raster_cache::{
    BlockKey, BlockReadMode, NewRasterCacheEnum, SupportedRasterDataType,
};
use crate::engine::QueryContext;
use crate::source::gdal_worker_process::process_common::{
    GdalReadAdvise, GdalReadWindow, IpcProcessError, MdAxisMapping,
};
use crate::source::gdal_worker_process::reader::{GdalPoolReader, flip_grid_y_if_needed};
use crate::source::gdal_worker_process::{
    GdalDatasetParameters, GdalPoolDispatcher, GdalProcessPoolError, GdalProcessReadResult,
    GridAndProperties, RasterInfo,
};
use futures::StreamExt;
use futures::future::{join_all, try_join_all};
use futures::stream::FuturesUnordered;
use gdal::raster::GdalType;
use geoengine_datatypes::primitives::{CacheHint, CacheTtlSeconds, TimeInterval};
use geoengine_datatypes::raster::{
    BoundedGrid, ChangeGridBounds, EmptyGrid, GeoTransform, Grid, GridBlit, GridBoundingBox2D,
    GridBounds, GridIdx2D, GridOrEmpty, GridShape2D, GridShapeAccess, GridSize, MaskedGrid, Pixel,
    RasterProperties, RasterTile2D, TileIdx,
};
use num::FromPrimitive;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Blocks with fewer pixels, e.g. the one-row strips of untiled files, are not grouped into units.
const MIN_BLOCK_PIXELS: usize = 64 * 64;
/// Blocks with more pixels, e.g. an untiled file in one strip, are too large to read whole for a
/// small window.
const MAX_BLOCK_PIXELS: usize = 2048 * 2048;
/// The least side of a unit, the size of a default tile: a tile then touches one to four units.
const MIN_UNIT_SIZE: usize = 512;
/// The side of the cached pieces of a unit that divides into them.
const PIECE_SIZE: usize = 512;
/// The side of the virtual units of levels with blocks outside the range above.
const VIRTUAL_UNIT_SIZE: usize = 512;

/// Reads blocks through the cache of a query context.
#[derive(Clone)]
pub struct BlockIo {
    cache: Arc<NewRasterCacheEnum>,
    reader: GdalPoolReader,
    min_ttl: CacheTtlSeconds,
    /// read only remote files through blocks, see [`BlockReadMode::Auto`]
    remote_only: bool,
}

/// The part of a level of a file or of an MD slice that a read covers at native size, and the
/// units and pieces it is read and cached in.
#[derive(Clone, Copy)]
struct UnitWindow {
    /// in the level's pixel space
    window: GridBoundingBox2D,
    /// the level's size, y then x
    level_size: [usize; 2],
    /// the size of a unit, y then x
    block_size: [usize; 2],
    /// the size of a cached piece of a unit, y then x
    piece_size: [usize; 2],
}

/// A decoded block, bounded in the pixel space of its level.
type Block<T> = GridAndProperties<T, GridBoundingBox2D>;

/// The read of a unit: `None` if the file is missing and counts as no data.
pub type UnitResult<T> = Result<Option<Arc<Block<T>>>, GdalProcessPoolError>;

/// The read of a unit of any pixel type, so that the reads of all of them share one
/// [`crate::cache::single_read::SingleRead`].
#[derive(Clone)]
pub enum UnitRead {
    I8(UnitResult<i8>),
    I16(UnitResult<i16>),
    I32(UnitResult<i32>),
    I64(UnitResult<i64>),
    U8(UnitResult<u8>),
    U16(UnitResult<u16>),
    U32(UnitResult<u32>),
    U64(UnitResult<u64>),
    F32(UnitResult<f32>),
    F64(UnitResult<f64>),
}

/// One z-slice of an MD array, the 2D raster an MD read reads from.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MdSlice {
    /// the MD group of the array, `None` for the root group
    pub group: Option<String>,
    pub array_name: String,
    /// file-local
    pub z_index: usize,
    /// role of each array dimension, in source order
    pub axis_mapping: Vec<MdAxisMapping>,
}

/// What a unit is read from: a level of a raster band or a z-slice of an MD array.
#[derive(Clone)]
enum UnitSource {
    /// a level this many times coarser than the full resolution
    Level(NonZeroUsize),
    Md(Arc<MdSlice>),
}

impl UnitSource {
    /// How many times coarser than the full resolution the units are; an MD slice has no levels.
    fn factor(&self) -> NonZeroUsize {
        match self {
            Self::Level(factor) => *factor,
            Self::Md(_) => NonZeroUsize::MIN,
        }
    }
}

impl BlockIo {
    /// `min_ttl` is the least time blocks and headers live.
    pub fn new(
        cache: Arc<NewRasterCacheEnum>,
        gdal_worker: GdalPoolDispatcher,
        min_ttl: CacheTtlSeconds,
    ) -> Self {
        Self {
            cache,
            reader: GdalPoolReader::from(gdal_worker),
            min_ttl,
            remote_only: false,
        }
    }

    /// Block reads need the raster cache with a [`BlockReadMode`] other than `Off`; else sources
    /// read windows.
    pub fn from_query_context(ctx: &dyn QueryContext) -> Option<Self> {
        let cache = ctx.new_raster_cache()?;
        let mode = cache.block_read_mode();
        if mode == BlockReadMode::Off {
            return None;
        }
        let min_ttl = cache.min_block_ttl();
        Some(Self {
            remote_only: mode == BlockReadMode::Auto,
            ..Self::new(cache, ctx.get_gdal_worker(), min_ttl)
        })
    }

    /// Whether the file of `params` is read through blocks: with [`BlockReadMode::Auto`] only
    /// remote files.
    pub fn reads(&self, params: &GdalDatasetParameters) -> bool {
        !self.remote_only || params.is_remote()
    }

    /// Whether blocks read for `cache_hint` stay in the cache. If they do not, each tile reads
    /// the header and its whole unit again, which costs more than reading its window.
    pub fn caches(&self, cache_hint: CacheHint) -> bool {
        block_cache_hint(cache_hint, self.min_ttl).may_cache()
    }

    /// The file's header: its levels with their sizes and block sizes, which a block read needs
    /// to find the level and map the read onto whole blocks. `None` if the file does not exist
    /// and its dataset counts a missing file as no data.
    ///
    /// It comes from the pool's header cache if any worker read it before. Otherwise one worker
    /// reads it (concurrent reads of the same file join that read), and it is cached for as long
    /// as the file's blocks: the dataset's cache lifetime, but at least `min_ttl`.
    async fn header(
        &self,
        params: &GdalDatasetParameters,
        file: &Arc<str>,
        cache_hint: CacheHint,
    ) -> Result<Option<Header>, GdalProcessPoolError> {
        if let Some(info) = self.reader.cached_header(file) {
            return Ok(Some(Header {
                info,
                newly_cached: false,
            }));
        }
        // A missing file is not cached: every read asks a worker again, as the window read does,
        // so a file that appears later is read at once.
        let Some(info) = self
            .reader
            .read_raster_info_or_no_data(params.clone())
            .await?
        else {
            return Ok(None);
        };
        let newly_cached = self.reader.cache_header(
            file.clone(),
            info.clone(),
            block_cache_hint(cache_hint, self.min_ttl),
        );
        let ttl = cache_hint.total_ttl_seconds();
        if newly_cached && ttl < self.min_ttl {
            tracing::debug!(
                "{} has a cache TTL of {} s, its blocks stay cached for at least {} s",
                params.file_path.display(),
                ttl.seconds(),
                self.min_ttl.seconds(),
            );
        }
        Ok(Some(Header { info, newly_cached }))
    }

    /// Reads `read_advise` of the file at the level `factor` times coarser than the full
    /// resolution, from whole cached blocks.
    ///
    /// It reads the coarsest level of the file that is not coarser than `factor`: the level
    /// itself if the file has it, else a finer overview, at last the full resolution. Each output
    /// pixel takes the pixel of that level under its center, placed by the level's real size
    /// (see [`source_pixels`]). For the full resolution, and for a level whose size fits its
    /// factor, those are the level's pixels as they are, and nothing is resampled.
    ///
    /// A file `file_factor` times coarser than the dataset, e.g. the 60 m file of a 10 m band, has
    /// its levels at `file_factor` times the factors of its own levels, and its full resolution
    /// at `file_factor`: the same rule picks among these, at least its full resolution.
    /// `read_advise` is then in the file's pixels refined to the dataset's resolution.
    ///
    /// # Errors
    /// Returns an error if a header or block read fails, or if the read is not inside the file.
    ///
    /// # Panics
    /// Never: the level window has the size of the read by construction.
    pub async fn read<T>(
        &self,
        params: &GdalDatasetParameters,
        read_advise: GdalReadAdvise,
        factor: NonZeroUsize,
        file_factor: NonZeroUsize,
        cache_hint: CacheHint,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let file = file_id(params);
        let Some(Header { info, newly_cached }) = self.header(params, &file, cache_hint).await?
        else {
            return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
        };
        // A file without the level reads its coarsest finer one, at last the full resolution,
        // and resamples it, as GDAL does. Only a header without any level has none. The levels
        // of a coarser file are counted in its own pixels.
        let own_factor = NonZeroUsize::new(factor.get() / file_factor).unwrap_or(NonZeroUsize::MIN);
        let Some(file_level) = info
            .level_of_factor(own_factor)
            .map(|index| FileLevel {
                index,
                factor: own_factor,
            })
            .or_else(|| finer_level(&info, own_factor))
        else {
            return Err(IpcProcessError::MissingOverviewLevel {
                file: params.file_path.display().to_string(),
                factor,
            }
            .into());
        };
        let not_inside = || -> GdalProcessPoolError {
            IpcProcessError::IpcOther {
                msg: format!(
                    "read {:?} of {} is not inside its level {factor}",
                    read_advise.gdal_read_widow,
                    params.file_path.display()
                ),
            }
            .into()
        };
        if file_level.factor.checked_mul(file_factor) != Some(factor) && newly_cached {
            tracing::info!(
                "{} has no overview level {factor}, its level {} is read and resampled",
                params.file_path.display(),
                file_level.factor,
            );
        }
        let Some(LevelRead { advise, picked }) =
            level_read(&info, file_level, factor, file_factor, read_advise)
        else {
            return Err(not_inside());
        };
        let Some(level_window) = level_window(&info, file_level.index, file_level.factor, advise)
        else {
            return Err(not_inside());
        };

        if let Some(picked) = picked {
            return self
                .read_picked::<T>(
                    params,
                    &file,
                    &level_window,
                    &picked,
                    read_advise,
                    cache_hint,
                    &UnitSource::Level(file_level.factor),
                )
                .await;
        }

        self.read_window(
            params,
            &file,
            level_window,
            read_advise,
            cache_hint,
            &UnitSource::Level(file_level.factor),
        )
        .await
    }

    /// Reads `read_advise` of the z-slice `slice` of an MD file from whole units of the slice.
    /// `None` if the read is not one the blocks can serve: it resamples or reaches beyond the
    /// file, so the caller reads it directly.
    ///
    /// # Errors
    /// Returns an error if a unit read fails.
    ///
    /// # Panics
    /// Never: an MD slice serializes to JSON.
    pub async fn read_md<T>(
        &self,
        params: &GdalDatasetParameters,
        slice: &MdSlice,
        read_advise: GdalReadAdvise,
        cache_hint: CacheHint,
    ) -> Result<Option<GdalProcessReadResult<T>>, GdalProcessPoolError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let Some(level_window) = md_unit_window(params, read_advise) else {
            return Ok(None);
        };
        let file = md_file_id(params, slice);
        self.read_window(
            params,
            &file,
            level_window,
            read_advise,
            cache_hint,
            &UnitSource::Md(Arc::new(slice.clone())),
        )
        .await
        .map(Some)
    }

    /// Reads the `picked` pixels of the z-slice `slice` of an MD file from whole units of the
    /// slice, the pixels of a coarser read (see [`pick_from_window`] for one without blocks).
    /// `window` is the read at the full resolution that holds them, in the pixels of the slice;
    /// `read_advise` places the picked pixels. `None` if the blocks cannot serve `window`, see
    /// [`BlockIo::read_md`].
    ///
    /// # Errors
    /// Returns an error if a unit read fails.
    ///
    /// # Panics
    /// Never: an MD slice serializes to JSON.
    pub(crate) async fn read_md_picked<T>(
        &self,
        params: &GdalDatasetParameters,
        slice: &MdSlice,
        window: GdalReadAdvise,
        picked: &Picked,
        read_advise: GdalReadAdvise,
        cache_hint: CacheHint,
    ) -> Result<Option<GdalProcessReadResult<T>>, GdalProcessPoolError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let Some(level_window) = md_unit_window(params, window) else {
            return Ok(None);
        };
        self.read_picked(
            params,
            &md_file_id(params, slice),
            &level_window,
            picked,
            read_advise,
            cache_hint,
            &UnitSource::Md(Arc::new(slice.clone())),
        )
        .await
        .map(Some)
    }

    /// Composes `level_window` from its pieces, reading the units of the pieces not cached.
    async fn read_window<T>(
        &self,
        params: &GdalDatasetParameters,
        file: &Arc<str>,
        level_window: UnitWindow,
        read_advise: GdalReadAdvise,
        cache_hint: CacheHint,
        source: &UnitSource,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let blocks =
            try_join_all(level_window.pieces_in(level_window.window).map(|piece| {
                self.piece::<T>(params, file, &level_window, piece, cache_hint, source)
            }))
            .await?;
        let Some(pieces) = blocks.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
        };
        // pieces of a unit that was just read are that unit, which is composed only once
        let mut blocks: Vec<Arc<Block<T>>> = Vec::with_capacity(pieces.len());
        for piece in pieces {
            if !blocks.iter().any(|block| Arc::ptr_eq(block, &piece)) {
                blocks.push(piece);
            }
        }

        // the blocks are in the file's row order, south-up files are flipped afterwards
        // off the task that polls all tiles of the query, so that tiles compose in parallel
        let window = level_window.window;
        let (grid, properties) = crate::util::spawn_blocking(move || {
            let grid = compose(window, &blocks);
            let properties = blocks.first().map(|block| block.properties.clone());
            let grid = flip_grid_y_if_needed(grid, read_advise.flip_y)
                .set_grid_bounds(read_advise.read_window_bounds);
            (grid, properties)
        })
        .await
        .map_err(|source| IpcProcessError::IpcOther {
            msg: format!("could not compose blocks: {source}"),
        })?;
        let grid = grid.map_err(|source| grid_error(params, source))?;

        Ok(GdalProcessReadResult::Grid(Box::new(GridAndProperties {
            grid,
            properties: properties.unwrap_or_default(),
        })))
    }

    /// Reads the pixels `picked` of `level_window`, for a read that resamples a level.
    ///
    /// The window can be many times the output: a level 64 from the full resolution spans 64
    /// times the output per axis. So the window is never composed. Each unit is fetched, its
    /// picked pixels are written into the output, and it is dropped; the cache keeps its pieces
    /// within its size limit. The read thus holds the output and the units in flight, which the
    /// worker pool bounds.
    #[allow(clippy::too_many_arguments)]
    async fn read_picked<T>(
        &self,
        params: &GdalDatasetParameters,
        file: &Arc<str>,
        level_window: &UnitWindow,
        picked: &Picked,
        read_advise: GdalReadAdvise,
        cache_hint: CacheHint,
        source: &UnitSource,
    ) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let mut units: FuturesUnordered<_> = level_window
            .pieces_in(level_window.window)
            .enumerate()
            .filter(|&(_, piece)| picked.has_pixels_in(level_window.piece_bounds(piece)))
            .map(|(index, piece)| async move {
                let unit = self
                    .piece::<T>(params, file, level_window, piece, cache_hint, source)
                    .await;
                (index, piece, unit)
            })
            .collect();

        let pixels = picked.rows.len() * picked.columns.len();
        let mut data = vec![T::zero(); pixels];
        let mut valid = vec![false; pixels];
        let mut any_valid = false;
        // of the first piece in piece order, as for reads that compose
        let mut properties = None;
        while let Some((index, piece, unit)) = units.next().await {
            let Some(unit) = unit? else {
                return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
            };
            // A unit that was just read comes back for each of its pieces. Each piece writes
            // only its own pixels, so none is written twice.
            any_valid |= picked.blit_from(
                &unit,
                level_window.piece_bounds(piece),
                &mut data,
                &mut valid,
            );
            if properties.as_ref().is_none_or(|&(first, _)| index < first) {
                properties = Some((index, unit.properties.clone()));
            }
        }

        let properties = properties.map(|(_, properties)| properties);
        picked_grid(
            params,
            picked,
            data,
            valid,
            any_valid,
            properties.unwrap_or_default(),
            read_advise,
        )
    }

    /// One piece from the cache, or else the whole unit it is in. `None` if the file is missing
    /// and counts as no data.
    async fn piece<T>(
        &self,
        params: &GdalDatasetParameters,
        file: &Arc<str>,
        level_window: &UnitWindow,
        piece: [usize; 2],
        cache_hint: CacheHint,
        source: &UnitSource,
    ) -> UnitResult<T>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        match self
            .cache
            .get_block::<T>(block_key::<T>(file, source.factor(), piece))
            .await
        {
            Ok(Some(tile)) => {
                if let Ok(grid) = tile
                    .grid_array
                    .set_grid_bounds(level_window.piece_bounds(piece))
                {
                    return Ok(Some(Arc::new(Block {
                        grid,
                        properties: tile.properties,
                    })));
                }
            }
            Ok(None) => {}
            Err(err) => tracing::warn!("Failed to load a cached file block: {err}"),
        }

        let this = self.clone();
        let (params, file_id, level_window, source) =
            (params.clone(), file.clone(), *level_window, source.clone());
        let unit_key = block_key::<T>(file, source.factor(), level_window.unit_of(piece));
        let unit = self
            .cache
            .block_reads()
            .read(unit_key, async move {
                T::map_unit_to_enum(
                    this.read_unit::<T>(params, file_id, level_window, piece, cache_hint, source)
                        .await,
                )
            })
            .await
            .map_err(|source| IpcProcessError::IpcOther {
                msg: source.to_string(),
            })?;
        T::map_enum_to_unit(unit).map_err(|source| IpcProcessError::IpcOther {
            msg: source.to_string(),
        })?
    }

    /// Reads the unit of `piece` and caches all its pieces.
    async fn read_unit<T>(
        self,
        params: GdalDatasetParameters,
        file: Arc<str>,
        level_window: UnitWindow,
        piece: [usize; 2],
        cache_hint: CacheHint,
        source: UnitSource,
    ) -> UnitResult<T>
    where
        T: Pixel + GdalType + FromPrimitive + SupportedRasterDataType,
    {
        let unit_bounds = level_window.unit_bounds(piece);
        let read_advise = GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new(unit_bounds.min_index(), unit_bounds.grid_shape()),
            read_window_bounds: unit_bounds,
            bounds_of_target: unit_bounds,
            flip_y: false,
        };
        let factor = source.factor();
        let read = match source {
            UnitSource::Level(factor) => {
                self.reader
                    .read_level_data::<T>(params, factor, read_advise)
                    .await?
            }
            UnitSource::Md(slice) => {
                self.reader
                    .read_md_slice_data::<T>(
                        params,
                        read_advise,
                        slice.group.as_deref(),
                        &slice.array_name,
                        slice.z_index,
                        &slice.axis_mapping,
                    )
                    .await?
            }
        };
        let data = match read {
            GdalProcessReadResult::Grid(data) => *data,
            GdalProcessReadResult::FileNotFoundAsNoData => return Ok(None),
        };
        let unit = Arc::new(data);

        let units = std::slice::from_ref(&unit);
        let inserts = level_window.pieces_in(unit_bounds).map(|other| {
            let tile = RasterTile2D::new_with_properties(
                TimeInterval::default(),
                TileIdx::new_y_x(0, 0),
                0,
                GeoTransform::new_unchecked((0., 0.).into(), 1., -1.),
                compose(level_window.piece_bounds(other), units).unbounded(),
                unit.properties.clone(),
                block_cache_hint(cache_hint, self.min_ttl),
            );
            self.cache
                .insert_block(block_key::<T>(&file, factor, other), tile)
        });
        for inserted in join_all(inserts).await {
            if let Err(err) = inserted {
                tracing::warn!("Failed to cache a file block: {err}");
            }
        }

        Ok(Some(unit))
    }
}

/// The read of the `picked` pixels, given their values and validity in row order: empty if none
/// is valid, flipped for a south-up file and placed at the bounds of `read_advise`.
fn picked_grid<T: Pixel>(
    params: &GdalDatasetParameters,
    picked: &Picked,
    data: Vec<T>,
    valid: Vec<bool>,
    any_valid: bool,
    properties: RasterProperties,
    read_advise: GdalReadAdvise,
) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
    let bounds = GridBoundingBox2D::new_min_max(
        0,
        picked.rows.len() as isize - 1,
        0,
        picked.columns.len() as isize - 1,
    )
    .map_err(|source| grid_error(params, source))?;
    // as for window reads, a read without valid pixels is empty
    let grid: GridOrEmpty<GridBoundingBox2D, T> = if any_valid {
        Grid::new(bounds, data)
            .and_then(|data| MaskedGrid::new(data, Grid::new(bounds, valid)?))
            .map_err(|source| grid_error(params, source))?
            .into()
    } else {
        EmptyGrid::new(bounds).into()
    };
    // the pixels are in the file's row order, south-up files are flipped afterwards
    let grid = flip_grid_y_if_needed(grid, read_advise.flip_y)
        .set_grid_bounds(read_advise.read_window_bounds)
        .map_err(|source| grid_error(params, source))?;

    Ok(GdalProcessReadResult::Grid(Box::new(GridAndProperties {
        grid,
        properties,
    })))
}

/// The `picked` pixels of `window`, a read of an MD slice at its full resolution whose bounds are
/// the pixels of the slice, placed by `read_advise`: the coarser read of an MD slice without
/// blocks, which picks the same pixels as [`BlockIo::read_md_picked`].
///
/// # Errors
/// Returns an error if the picked pixels do not make a grid.
pub(crate) fn pick_from_window<T: Pixel>(
    params: &GdalDatasetParameters,
    window: GdalProcessReadResult<T>,
    picked: &Picked,
    read_advise: GdalReadAdvise,
) -> Result<GdalProcessReadResult<T>, GdalProcessPoolError> {
    let block = match window {
        GdalProcessReadResult::Grid(block) => *block,
        GdalProcessReadResult::FileNotFoundAsNoData => {
            return Ok(GdalProcessReadResult::FileNotFoundAsNoData);
        }
    };
    let pixels = picked.rows.len() * picked.columns.len();
    let mut data = vec![T::zero(); pixels];
    let mut valid = vec![false; pixels];
    let any_valid = picked.blit_from(&block, block.grid.bounding_box(), &mut data, &mut valid);
    picked_grid(
        params,
        picked,
        data,
        valid,
        any_valid,
        block.properties,
        read_advise,
    )
}

impl UnitWindow {
    /// The pieces that intersect `bounds`.
    fn pieces_in(&self, bounds: GridBoundingBox2D) -> impl Iterator<Item = [usize; 2]> + use<> {
        let [piece_y, piece_x] = self.piece_size;
        let ys = (bounds.y_min() as usize / piece_y)..=(bounds.y_max() as usize / piece_y);
        let xs = (bounds.x_min() as usize / piece_x)..=(bounds.x_max() as usize / piece_x);
        ys.flat_map(move |y| xs.clone().map(move |x| [y, x]))
    }

    /// The pixels of a piece, clipped to the level.
    fn piece_bounds(&self, [y, x]: [usize; 2]) -> GridBoundingBox2D {
        self.clipped_cell(self.piece_size, [y, x])
    }

    /// The index of the unit of a piece.
    fn unit_of(&self, [y, x]: [usize; 2]) -> [usize; 2] {
        let [piece_y, piece_x] = self.piece_size;
        let [unit_y, unit_x] = self.block_size;
        [y * piece_y / unit_y, x * piece_x / unit_x]
    }

    /// The pixels of the unit of a piece, clipped to the level.
    fn unit_bounds(&self, piece: [usize; 2]) -> GridBoundingBox2D {
        self.clipped_cell(self.block_size, self.unit_of(piece))
    }

    fn clipped_cell(&self, [cell_y, cell_x]: [usize; 2], [y, x]: [usize; 2]) -> GridBoundingBox2D {
        let [size_y, size_x] = self.level_size;
        GridBoundingBox2D::new_min_max(
            (y * cell_y) as isize,
            (((y + 1) * cell_y).min(size_y) - 1) as isize,
            (x * cell_x) as isize,
            (((x + 1) * cell_x).min(size_x) - 1) as isize,
        )
        .expect("a cell index of the window lies in the level")
    }
}

/// The pixels of `blocks` in `window`. As for window reads, a window without valid pixels is
/// empty, also if its blocks have valid pixels elsewhere.
fn compose<T: Pixel>(
    window: GridBoundingBox2D,
    blocks: &[Arc<Block<T>>],
) -> GridOrEmpty<GridBoundingBox2D, T> {
    let mut grid = GridOrEmpty::from(EmptyGrid::new(window));
    for block in blocks {
        grid.grid_blit_from(&block.grid);
    }
    if grid
        .as_masked_grid()
        .is_some_and(|grid| !grid.validity_mask.data.contains(&true))
    {
        return EmptyGrid::new(window).into();
    }
    grid
}

/// The file's header, see [`BlockIo::header`].
struct Header {
    info: RasterInfo,
    /// Whether this call put the header into the cache: once per file and cache lifetime, so
    /// that what the header tells, such as a missing level, is logged once and not per tile.
    newly_cached: bool,
}

/// A level of a file: its index in the file's levels (0 is the full resolution) and how many
/// times coarser than the full resolution it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileLevel {
    index: usize,
    factor: NonZeroUsize,
}

/// The read of a file level for a read of the wanted level, see [`level_read`].
struct LevelRead {
    /// The window of the file level to read.
    advise: GdalReadAdvise,
    /// The pixels of that window the output takes, unless it takes them all one to one.
    picked: Option<Picked>,
}

/// Pixels of a level that a read takes, per axis, counted in the level from 0 and ascending. The
/// output pixel (i, j) is the level pixel (`rows[i]`, `columns[j]`).
pub(crate) struct Picked {
    pub(crate) rows: Vec<usize>,
    pub(crate) columns: Vec<usize>,
}

impl Picked {
    /// The positions in `pixels` (rows or columns) of those in `min..=max`.
    fn positions(pixels: &[usize], min: isize, max: isize) -> std::ops::Range<usize> {
        pixels.partition_point(|&pixel| (pixel as isize) < min)
            ..pixels.partition_point(|&pixel| pixel as isize <= max)
    }

    /// Whether one of the pixels lies in `bounds` of the level.
    fn has_pixels_in(&self, bounds: GridBoundingBox2D) -> bool {
        !Self::positions(&self.rows, bounds.y_min(), bounds.y_max()).is_empty()
            && !Self::positions(&self.columns, bounds.x_min(), bounds.x_max()).is_empty()
    }

    /// Writes the pixels that lie in `bounds` of the level from `block`, which covers `bounds`,
    /// to their places in `data` and `valid`, the output in row order. Returns whether one of
    /// them is valid.
    fn blit_from<T: Pixel>(
        &self,
        block: &Block<T>,
        bounds: GridBoundingBox2D,
        data: &mut [T],
        valid: &mut [bool],
    ) -> bool {
        let GridOrEmpty::Grid(grid) = &block.grid else {
            return false;
        };
        let block_bounds = grid.inner_grid.shape;
        let [_, block_width] = block_bounds.axis_size();
        let rows = Self::positions(&self.rows, bounds.y_min(), bounds.y_max());
        let columns = Self::positions(&self.columns, bounds.x_min(), bounds.x_max());
        let mut any_valid = false;
        for row in rows {
            let from_row = (self.rows[row] as isize - block_bounds.y_min()) as usize * block_width;
            let to_row = row * self.columns.len();
            for column in columns.clone() {
                let from =
                    from_row + (self.columns[column] as isize - block_bounds.x_min()) as usize;
                let is_valid = grid.validity_mask.data[from];
                data[to_row + column] = grid.inner_grid.data[from];
                valid[to_row + column] = is_valid;
                any_valid |= is_valid;
            }
        }
        any_valid
    }
}

/// The coarsest level of the file with a whole-number factor below `factor`: the level GDAL
/// resamples from. That is the full resolution if the file has no overview below `factor`.
fn finer_level(info: &RasterInfo, factor: NonZeroUsize) -> Option<FileLevel> {
    (1..factor.get())
        .rev()
        .filter_map(NonZeroUsize::new)
        .find_map(|finer| {
            info.level_of_factor(finer).map(|index| FileLevel {
                index,
                factor: finer,
            })
        })
}

/// The read of `file_level` for `read_advise` of the level `factor`: its window, and the pixels
/// of it that the output takes, unless those are the whole window. `None` if the read is not
/// inside the file. A file `file_factor` times coarser than the dataset has its full size in
/// the dataset's pixels, as `read_advise`.
fn level_read(
    info: &RasterInfo,
    file_level: FileLevel,
    factor: NonZeroUsize,
    file_factor: NonZeroUsize,
    read_advise: GdalReadAdvise,
) -> Option<LevelRead> {
    let layout = info.levels.get(file_level.index)?;
    let full = info.levels.first()?;
    let (start_x, start_y) = read_advise.gdal_read_widow.gdal_window_start();
    let [out_y, out_x] = read_advise.read_window_bounds.axis_size();
    // a file without pixels has no read inside it
    let full_y = NonZeroUsize::new(full.size_y.checked_mul(file_factor.get())?)?;
    let full_x = NonZeroUsize::new(full.size_x.checked_mul(file_factor.get())?)?;
    let rows = source_pixels(start_y, out_y, factor, layout.size_y, full_y)?;
    let columns = source_pixels(start_x, out_x, factor, layout.size_x, full_x)?;
    let (&first_row, &last_row) = (rows.first()?, rows.last()?);
    let (&first_column, &last_column) = (columns.first()?, columns.last()?);
    // the read's size in the file's own full-resolution pixels; for a coarser file, the pixels
    // of the level the output takes, as the size in the dataset's pixels is not the file's
    let (size_x, size_y) = if file_factor == NonZeroUsize::MIN {
        read_advise.gdal_read_widow.gdal_window_size()
    } else {
        (
            (last_column - first_column + 1) * file_level.factor.get(),
            (last_row - first_row + 1) * file_level.factor.get(),
        )
    };
    // the pixels the output takes, as a read of the finer level starting at its first one
    let advise = GdalReadAdvise {
        gdal_read_widow: GdalReadWindow::new(
            GridIdx2D::new([
                (first_row * file_level.factor.get()) as isize,
                (first_column * file_level.factor.get()) as isize,
            ]),
            GridShape2D::new([size_y, size_x]),
        ),
        read_window_bounds: GridBoundingBox2D::new_min_max(
            0,
            (last_row - first_row) as isize,
            0,
            (last_column - first_column) as isize,
        )
        .ok()?,
        ..read_advise
    };
    // pixels next to each other are the window as it is: nothing to pick
    let is_window = |pixels: &[usize]| pixels.windows(2).all(|pair| pair[1] == pair[0] + 1);
    let picked = (!is_window(&rows) || !is_window(&columns)).then_some(Picked { rows, columns });
    Some(LevelRead { advise, picked })
}

/// Per axis, the pixels of a level of `level_size` that `out` output pixels of the level `factor`
/// take: the one under each output pixel's center, and the level's last pixel for centers beyond
/// it. As GDAL, this scales by the sizes of the level and the full resolution (`full_size`), not
/// by the level's nominal factor: GDAL sizes a level 3 of 64 px 22 px, 2.9 times smaller.
/// `start` is the read's first pixel at full resolution.
///
/// Note: GDAL's window read does not return these pixels for every window. It rounds the start
/// and the size of each window in the level to whole pixels and takes the pixels from there, so
/// it moves a whole window by a pixel where this rule decides pixel by pixel. Where the factor
/// does not divide the file evenly (level 16 of 10 980 px has 687 px), a tile read through blocks
/// can therefore differ from a window read by one level pixel, in the part of the file where
/// the two scales are half a pixel or more apart. Unlike GDAL's, the pixels here do not depend
/// on the tile grid. This is a deliberate choice: one rule for every tile, not GDAL's per window.
fn source_pixels(
    start: isize,
    out: usize,
    factor: NonZeroUsize,
    level_size: usize,
    full_size: NonZeroUsize,
) -> Option<Vec<usize>> {
    let factor = factor.get();
    let first = usize::try_from(start).ok()? / factor;
    let last_pixel = level_size.checked_sub(1)?;
    Some(
        (first..first + out)
            .map(|pixel| {
                ((2 * pixel + 1) * factor * level_size / (2 * full_size.get())).min(last_pixel)
            })
            .collect(),
    )
}

/// The pixels read from a file do not form the grid of the read.
fn grid_error(
    params: &GdalDatasetParameters,
    source: impl std::fmt::Display,
) -> GdalProcessPoolError {
    IpcProcessError::IpcOther {
        msg: format!(
            "could not build the grid of a read of {}: {source}",
            params.file_path.display()
        ),
    }
    .into()
}

/// The id of an MD slice in the cache: its file and the slice.
fn md_file_id(params: &GdalDatasetParameters, slice: &MdSlice) -> Arc<str> {
    format!(
        "{}{}",
        file_id(params),
        serde_json::to_string(slice).expect("an MD slice serializes to JSON")
    )
    .into()
}

/// Identifies a file and everything that changes how its pixels and properties are read.
///
/// It keys the file's blocks and its header in the pool's header cache, so a header cached
/// under this key elsewhere spares the first block read of the file its header read.
///
/// # Panics
/// Never: dataset parameters always serialize to JSON.
pub fn file_id(params: &GdalDatasetParameters) -> Arc<str> {
    serde_json::to_string(params)
        .expect("dataset parameters serialize to JSON")
        .into()
}

fn block_key<T: Pixel>(file: &Arc<str>, factor: NonZeroUsize, block: [usize; 2]) -> BlockKey {
    BlockKey {
        file: file.clone(),
        factor,
        block,
        data_type: T::TYPE,
    }
}

fn block_cache_hint(cache_hint: CacheHint, min_ttl: CacheTtlSeconds) -> CacheHint {
    if cache_hint.expires().seconds_to_expiration() < min_ttl.seconds() {
        CacheHint::seconds(min_ttl.seconds())
    } else {
        cache_hint
    }
}

/// The window of the read in `level` of the file, with the blocks it is cached in. `None` if the
/// read does not start at a pixel of the level or reaches beyond it.
fn level_window(
    info: &RasterInfo,
    level: usize,
    factor: NonZeroUsize,
    read_advise: GdalReadAdvise,
) -> Option<UnitWindow> {
    let level_layout = info.levels.get(level)?;
    let window = level_read_advise(read_advise, factor)?.gdal_read_widow;
    let (x_min, y_min) = window.gdal_window_start();
    let (size_x, size_y) = window.gdal_window_size();
    let (x_min, y_min) = (usize::try_from(x_min).ok()?, usize::try_from(y_min).ok()?);
    if size_x == 0 || size_y == 0 {
        return None;
    }
    let (x_max, y_max) = (x_min + size_x - 1, y_min + size_y - 1);
    if x_max >= level_layout.size_x || y_max >= level_layout.size_y {
        return None;
    }

    let block_pixels = level_layout.block_size_x * level_layout.block_size_y;
    let block_size = if (MIN_BLOCK_PIXELS..=MAX_BLOCK_PIXELS).contains(&block_pixels) {
        // whole blocks, so that the worker decodes each block once per unit
        [level_layout.block_size_y, level_layout.block_size_x]
            .map(|size| size * MIN_UNIT_SIZE.div_ceil(size))
    } else {
        [VIRTUAL_UNIT_SIZE, VIRTUAL_UNIT_SIZE]
    };

    Some(UnitWindow {
        window: GridBoundingBox2D::new_min_max(
            y_min as isize,
            y_max as isize,
            x_min as isize,
            x_max as isize,
        )
        .ok()?,
        level_size: [level_layout.size_y, level_layout.size_x],
        block_size,
        piece_size: piece_size(block_size),
    })
}

/// The window of an MD read in its z-slice, which is `params.width` x `params.height`. `None` if the read resamples or reaches beyond the slice.
fn md_unit_window(
    params: &GdalDatasetParameters,
    read_advise: GdalReadAdvise,
) -> Option<UnitWindow> {
    let window = read_advise.gdal_read_widow;
    let (x_min, y_min) = window.gdal_window_start();
    let (size_x, size_y) = window.gdal_window_size();
    let (x_min, y_min) = (usize::try_from(x_min).ok()?, usize::try_from(y_min).ok()?);
    let read_shape = read_advise.read_window_bounds.grid_shape();
    if size_x == 0
        || size_y == 0
        || [size_y, size_x] != [read_shape.axis_size_y(), read_shape.axis_size_x()]
    {
        return None;
    }
    let (x_max, y_max) = (x_min + size_x - 1, y_min + size_y - 1);
    if x_max >= params.width || y_max >= params.height {
        return None;
    }

    // the array's chunks are not known: read the whole slice if it is small enough
    let block_size = if params.width * params.height <= MAX_BLOCK_PIXELS {
        [params.height, params.width]
    } else {
        [VIRTUAL_UNIT_SIZE, VIRTUAL_UNIT_SIZE]
    };

    Some(UnitWindow {
        window: GridBoundingBox2D::new_min_max(
            y_min as isize,
            y_max as isize,
            x_min as isize,
            x_max as isize,
        )
        .ok()?,
        level_size: [params.height, params.width],
        block_size,
        piece_size: piece_size(block_size),
    })
}

/// Units that divide into pieces of `PIECE_SIZE` are cached in those, others whole.
fn piece_size(block_size: [usize; 2]) -> [usize; 2] {
    block_size.map(|size| {
        if size.is_multiple_of(PIECE_SIZE) {
            PIECE_SIZE
        } else {
            size
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::gdal_worker_process::RasterLevelLayout;
    use geoengine_datatypes::raster::RasterProperties;
    use geoengine_datatypes::raster::{Grid, GridIndexAccess, MaskedGrid};

    fn factor(factor: usize) -> NonZeroUsize {
        NonZeroUsize::new(factor).expect("not zero")
    }

    fn advise(start: [isize; 2], size: [usize; 2], out: [usize; 2]) -> GdalReadAdvise {
        let bounds =
            GridBoundingBox2D::new_min_max(0, out[0] as isize - 1, 0, out[1] as isize - 1).unwrap();
        GdalReadAdvise {
            gdal_read_widow: GdalReadWindow::new(start.into(), size.into()),
            read_window_bounds: bounds,
            bounds_of_target: bounds,
            flip_y: false,
        }
    }

    fn raster_info(levels: Vec<RasterLevelLayout>) -> RasterInfo {
        RasterInfo {
            data_type: geoengine_datatypes::raster::RasterDataType::U16,
            spatial_reference:
                geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
            geo_transform: None,
            no_data_value: None,
            levels,
        }
    }

    fn level(size: usize, block: usize) -> RasterLevelLayout {
        RasterLevelLayout {
            size_x: size,
            size_y: size,
            block_size_x: block,
            block_size_y: block,
        }
    }

    #[test]
    fn it_takes_the_pixel_under_each_center_of_any_whole_number_level() {
        // level 4 of 64 px from its level 3 of 22 px, as GDAL with the ratio 4 * 22 / 64
        assert_eq!(
            source_pixels(0, 5, factor(4), 22, factor(64)),
            Some(vec![0, 2, 3, 4, 6])
        );
        // a read starting at the output pixel 8, i.e. at 32 px: centers at 34 and 38 px
        assert_eq!(
            source_pixels(32, 2, factor(4), 22, factor(64)),
            Some(vec![11, 13])
        );
        // level 8 of 60 px from its level 4 of 15 px: every second pixel, the last center beyond
        assert_eq!(
            source_pixels(0, 8, factor(8), 15, factor(60)),
            Some(vec![1, 3, 5, 7, 9, 11, 13, 14])
        );
    }

    #[test]
    fn it_blits_the_picked_pixels_of_a_piece() {
        // the level pixels (2, 4, 5) x (2, 4, 6, 9): a 3 x 4 output
        let picked = Picked {
            rows: vec![2, 4, 5],
            columns: vec![2, 4, 6, 9],
        };
        let bounds = |y_min, y_max, x_min, x_max| {
            GridBoundingBox2D::new_min_max(y_min, y_max, x_min, x_max).unwrap()
        };
        // a unit of the level pixels (0..=7, 0..=7) whose values are `y * 10 + x`
        let unit_bounds = bounds(0, 7, 0, 7);
        let mut unit = MaskedGrid::new_with_data(
            Grid::new(
                unit_bounds,
                (0..64_u16).map(|i| i / 8 * 10 + i % 8).collect(),
            )
            .unwrap(),
        );
        // (5, 6) is no data
        unit.validity_mask.data[5 * 8 + 6] = false;
        let unit = Block {
            grid: GridOrEmpty::from(unit),
            properties: RasterProperties::default(),
        };

        let mut data = vec![0_u16; 12];
        let mut valid = vec![false; 12];
        // the piece (4..=7, 4..=7) of the unit: only its pixels are written
        let piece = bounds(4, 7, 4, 7);
        assert!(picked.has_pixels_in(piece));
        assert!(picked.blit_from(&unit, piece, &mut data, &mut valid));
        assert_eq!(data, vec![0, 0, 0, 0, 0, 44, 46, 0, 0, 54, 56, 0]);
        assert_eq!(
            valid,
            vec![
                false, false, false, false, false, true, true, false, false, true, false, false
            ]
        );
        // the piece (0..=3, 0..=3) holds the pixel (2, 2) only
        assert!(picked.blit_from(&unit, bounds(0, 3, 0, 3), &mut data, &mut valid));
        assert_eq!(data[0], 22);
        assert!(valid[0]);

        // pieces without picked pixels: no picked row, no picked column
        assert!(!picked.has_pixels_in(bounds(6, 7, 0, 7)));
        assert!(!picked.has_pixels_in(bounds(0, 7, 7, 8)));
        // the piece of the column 9 alone, at the edge of its bounds
        assert!(picked.has_pixels_in(bounds(0, 7, 9, 15)));

        // an empty block writes nothing and has no valid pixel
        let empty = Block::<u16> {
            grid: EmptyGrid::new(unit_bounds).into(),
            properties: RasterProperties::default(),
        };
        let before = data.clone();
        assert!(!picked.blit_from(&empty, piece, &mut data, &mut valid));
        assert_eq!(data, before);
    }

    /// One rule for every read: a level whose size fits its factor, and the full resolution, are
    /// read as they are; a level whose size does not fit, and a missing level, are resampled.
    #[test]
    fn it_resamples_only_where_the_level_does_not_fit() {
        // 64 px with a level 4 of 16 px: fits
        let fits = raster_info(vec![level(64, 16), level(16, 16)]);
        let full = FileLevel {
            index: 0,
            factor: factor(1),
        };
        let level_4 = FileLevel {
            index: 1,
            factor: factor(4),
        };
        // the full resolution: the window as it is
        let read = level_read(
            &fits,
            full,
            factor(1),
            factor(1),
            advise([8, 8], [16, 16], [16, 16]),
        )
        .unwrap();
        assert!(read.picked.is_none());
        assert_eq!(read.advise.gdal_read_widow.gdal_window_start(), (8, 8));
        // the level itself: its window as it is
        let read = level_read(
            &fits,
            level_4,
            factor(4),
            factor(1),
            advise([0, 0], [64, 64], [16, 16]),
        );
        assert!(read.unwrap().picked.is_none());
        // level 8 from level 4: every second pixel
        let read = level_read(
            &fits,
            level_4,
            factor(8),
            factor(1),
            advise([0, 0], [64, 64], [8, 8]),
        );
        assert_eq!(
            read.unwrap().picked.unwrap().rows,
            vec![1, 3, 5, 7, 9, 11, 13, 15]
        );

        // 61 px with a level 4 of 16 px, 3.8 times fewer: resampled from itself
        let shifted = raster_info(vec![level(61, 16), level(16, 16)]);
        let read = level_read(
            &shifted,
            level_4,
            factor(4),
            factor(1),
            advise([0, 0], [61, 61], [16, 16]),
        );
        let picked = read.unwrap().picked.unwrap();
        assert_eq!(picked.rows.len(), 16);
        assert_ne!(picked.rows, (0..16).collect::<Vec<_>>());
    }

    /// A file 6 times coarser than the dataset, like the 60 m file of a 10 m band: 60 px with a
    /// level 2 of 30 px under a dataset of 360 px. Each output pixel takes the pixel of the
    /// file's level under its center, placed in the dataset's pixels.
    #[test]
    fn it_picks_the_pixels_of_a_coarser_file_under_the_output_pixels() {
        let coarser = raster_info(vec![level(60, 16), level(30, 16)]);
        // the pixel of a level of `level_factor` under the center of output pixel `p` of level
        // `factor`, both in the dataset's pixels: the file's pixels are 6 of them wide
        let expected = |factor: usize, level_factor: usize| -> Vec<usize> {
            (0..8)
                .map(|p| (2 * p + 1) * factor / (2 * 6 * level_factor))
                .collect()
        };

        // level 8 reads the file's full resolution (6 of the dataset's pixels per pixel)
        let full = FileLevel {
            index: 0,
            factor: factor(1),
        };
        let read = level_read(
            &coarser,
            full,
            factor(8),
            factor(6),
            advise([0, 0], [360, 360], [45, 45]),
        )
        .unwrap();
        let picked = read.picked.unwrap();
        assert_eq!(picked.rows[..8], expected(8, 1)[..]);
        assert_eq!(picked.rows[..5], [0, 2, 3, 4, 6]);
        // the read covers the picked pixels of the file's full resolution
        assert_eq!(read.advise.gdal_read_widow.gdal_window_start(), (0, 0));
        assert_eq!(read.advise.gdal_read_widow.gdal_window_size(), (60, 60));

        // level 16 reads the file's level 2 (12 of the dataset's pixels per pixel)
        let level_2 = FileLevel {
            index: 1,
            factor: factor(2),
        };
        let read = level_read(
            &coarser,
            level_2,
            factor(16),
            factor(6),
            advise([0, 0], [352, 352], [22, 22]),
        )
        .unwrap();
        let picked = read.picked.unwrap();
        assert_eq!(picked.rows[..8], expected(16, 2)[..]);
        assert_eq!(picked.rows[..3], [0, 2, 3]);
    }

    #[test]
    fn it_finds_the_coarsest_finer_level_of_a_whole_number_factor() {
        let level = |size: usize| RasterLevelLayout {
            size_x: size,
            size_y: size,
            block_size_x: 16,
            block_size_y: 16,
        };
        // levels 2, 3 and 6
        let info = raster_info(vec![level(64), level(32), level(22), level(11)]);
        assert_eq!(
            finer_level(&info, factor(16)),
            Some(FileLevel {
                index: 3,
                factor: factor(6)
            })
        );
        assert_eq!(
            finer_level(&info, factor(4)),
            Some(FileLevel {
                index: 2,
                factor: factor(3)
            })
        );
        assert_eq!(
            finer_level(&info, factor(3)),
            Some(FileLevel {
                index: 1,
                factor: factor(2)
            })
        );
        let info = raster_info(vec![level(64)]);
        assert_eq!(
            finer_level(&info, factor(8)),
            Some(FileLevel {
                index: 0,
                factor: factor(1)
            }),
            "a file without overviews is resampled from its full resolution"
        );
    }

    #[test]
    fn it_keeps_blocks_as_long_as_the_dataset_says_and_at_least_the_minimum() {
        let min_ttl = CacheTtlSeconds::new(60);
        let seconds = |hint: CacheHint| hint.expires().seconds_to_expiration();

        assert!(seconds(block_cache_hint(CacheHint::no_cache(), min_ttl)) >= 59);
        assert!(seconds(block_cache_hint(CacheHint::seconds(10), min_ttl)) >= 59);
        assert!(seconds(block_cache_hint(CacheHint::seconds(1000), min_ttl)) >= 999);
    }

    #[test]
    fn it_composes_a_window_without_valid_pixels_as_empty() {
        let bounds = GridBoundingBox2D::new([0, 0], [3, 3]).unwrap();
        let mut validity = vec![false; 16];
        validity[0] = true;
        let block = Block {
            grid: GridOrEmpty::from(
                MaskedGrid::new(
                    Grid::new(bounds, vec![7_u8; 16]).unwrap(),
                    Grid::new(bounds, validity).unwrap(),
                )
                .unwrap(),
            ),
            properties: RasterProperties::default(),
        };
        let blocks = [Arc::new(block)];

        let with_valid_pixel = compose(GridBoundingBox2D::new([0, 0], [1, 1]).unwrap(), &blocks);
        assert_eq!(with_valid_pixel.get_at_grid_index([0, 0]).unwrap(), Some(7));
        assert_eq!(with_valid_pixel.get_at_grid_index([1, 1]).unwrap(), None);
        assert!(compose(GridBoundingBox2D::new([2, 2], [3, 3]).unwrap(), &blocks).is_empty());
    }

    #[test]
    fn it_finds_levels_by_factor_with_rounded_up_sizes() {
        let layout = raster_info(vec![
            level(10_980, 1024),
            level(5490, 512),
            level(2745, 512),
            level(1373, 512),
        ]);
        assert_eq!(layout.level_of_factor(factor(1)), Some(0));
        assert_eq!(layout.level_of_factor(factor(2)), Some(1));
        assert_eq!(layout.level_of_factor(factor(4)), Some(2));
        assert_eq!(
            layout.level_of_factor(factor(8)),
            Some(3),
            "ceil(10 980 / 8) = 1 373"
        );
        assert_eq!(layout.level_of_factor(factor(16)), None);
    }

    #[test]
    fn it_maps_a_read_onto_the_pixels_and_units_of_its_level() {
        let layout = raster_info(vec![level(4096, 512), level(2048, 256), level(1024, 128)]);

        let window = level_window(
            &layout,
            1,
            factor(2),
            advise([1024, 512], [1024, 1024], [512, 512]),
        )
        .expect("inside overview 2");
        // the read starts at y 1024, x 512 of the full resolution
        assert_eq!(
            window.window,
            GridBoundingBox2D::new_min_max(512, 1023, 256, 767).unwrap()
        );
        // the 256 px blocks of overview 2 are read in units of 2 x 2
        assert_eq!(window.block_size, [512, 512]);
        assert_eq!(
            window.pieces_in(window.window).collect::<Vec<_>>(),
            vec![[1, 0], [1, 1]]
        );
    }

    #[test]
    fn it_groups_small_blocks_into_units_of_whole_blocks() {
        let unit = |block_x, block_y| {
            let layout = raster_info(vec![RasterLevelLayout {
                size_x: 4096,
                size_y: 4096,
                block_size_x: block_x,
                block_size_y: block_y,
            }]);
            level_window(
                &layout,
                0,
                factor(1),
                advise([0, 0], [512, 512], [512, 512]),
            )
            .expect("full resolution")
            .block_size
        };
        assert_eq!(unit(256, 256), [512, 512]);
        assert_eq!(unit(128, 128), [512, 512]);
        assert_eq!(unit(300, 300), [600, 600], "whole blocks, not a cut one");
        assert_eq!(unit(512, 512), [512, 512]);
        assert_eq!(
            unit(1024, 1024),
            [1024, 1024],
            "large blocks are units of their own"
        );
        assert_eq!(unit(2048, 64), [512, 2048], "rows of a wide block");
    }

    #[test]
    fn it_caches_large_units_in_pieces_and_reads_them_whole() {
        let layout = raster_info(vec![level(2600, 1024)]);
        let window = level_window(
            &layout,
            0,
            factor(1),
            advise([500, 1000], [512, 512], [512, 512]),
        )
        .expect("full resolution");
        assert_eq!(window.block_size, [1024, 1024]);
        assert_eq!(window.piece_size, [PIECE_SIZE, PIECE_SIZE]);
        assert_eq!(
            window.pieces_in(window.window).collect::<Vec<_>>(),
            vec![[0, 1], [0, 2], [1, 1], [1, 2]]
        );
        assert_eq!(
            window.piece_bounds([1, 3]),
            GridBoundingBox2D::new_min_max(512, 1023, 1536, 2047).unwrap()
        );
        assert_eq!(
            window.unit_bounds([1, 3]),
            GridBoundingBox2D::new_min_max(0, 1023, 1024, 2047).unwrap()
        );
        // the last unit and piece are clipped to the level
        assert_eq!(
            window.unit_bounds([5, 5]),
            GridBoundingBox2D::new_min_max(2048, 2599, 2048, 2599).unwrap()
        );
        assert_eq!(
            window.piece_bounds([5, 5]),
            GridBoundingBox2D::new_min_max(2560, 2599, 2560, 2599).unwrap()
        );
    }

    #[test]
    fn it_reads_the_partial_last_pixel_of_an_overview() {
        // 1001 px: overview 2 has 501 px, the last one covers only full-resolution pixel 1000
        let layout = raster_info(vec![level(1001, 256), level(501, 256)]);
        let window = level_window(
            &layout,
            1,
            factor(2),
            advise([768, 0], [233, 233], [117, 117]),
        )
        .expect("the last overview pixel is inside the level");
        assert_eq!(
            window.window,
            GridBoundingBox2D::new_min_max(384, 500, 0, 116).unwrap()
        );
    }

    #[test]
    fn it_rejects_misaligned_reads_and_reads_beyond_the_level() {
        let layout = raster_info(vec![level(1024, 256), level(512, 256)]);
        assert!(
            level_window(
                &layout,
                1,
                factor(2),
                advise([1, 0], [256, 256], [128, 128])
            )
            .is_none(),
            "starts inside an overview pixel"
        );
        assert!(
            level_window(
                &layout,
                1,
                factor(2),
                advise([0, 0], [1024, 1024], [513, 513])
            )
            .is_none(),
            "ends beyond the overview"
        );
    }

    #[test]
    fn it_clips_edge_blocks_to_the_level() {
        let layout = raster_info(vec![level(1000, 256)]);
        let window = level_window(
            &layout,
            0,
            factor(1),
            advise([768, 768], [232, 232], [232, 232]),
        )
        .expect("full resolution");
        assert_eq!(
            window.pieces_in(window.window).collect::<Vec<_>>(),
            vec![[1, 1]]
        );
        assert_eq!(
            window.piece_bounds([1, 1]),
            GridBoundingBox2D::new_min_max(512, 999, 512, 999).unwrap()
        );
    }

    #[test]
    fn it_caches_strips_and_huge_blocks_in_virtual_blocks() {
        let strips = raster_info(vec![RasterLevelLayout {
            size_x: 3600,
            size_y: 1800,
            block_size_x: 3600,
            block_size_y: 1,
        }]);
        let window = level_window(
            &strips,
            0,
            factor(1),
            advise([600, 300], [512, 512], [512, 512]),
        )
        .expect("full resolution");
        assert_eq!(window.block_size, [VIRTUAL_UNIT_SIZE, VIRTUAL_UNIT_SIZE]);
        assert_eq!(
            window.pieces_in(window.window).collect::<Vec<_>>(),
            vec![[1, 0], [1, 1], [2, 0], [2, 1]]
        );

        let one_block = raster_info(vec![level(4096, 4096)]);
        let window = level_window(
            &one_block,
            0,
            factor(1),
            advise([0, 0], [512, 512], [512, 512]),
        )
        .expect("full resolution");
        assert_eq!(window.block_size, [VIRTUAL_UNIT_SIZE, VIRTUAL_UNIT_SIZE]);
    }
}
