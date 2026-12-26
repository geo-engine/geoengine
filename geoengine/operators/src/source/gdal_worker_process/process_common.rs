use bytemuck::{AnyBitPattern, NoUninit};
use geoengine_datatypes::raster::{
    Grid, GridBoundingBox2D, GridIdx2D, GridOrEmpty, GridShape2D, GridSize, MaskedGrid,
    NoDataValueGrid, Pixel, RasterDataType, RasterProperties, RasterPropertiesEntry,
    RasterPropertiesKey,
};
use geoengine_error::{Classification, ErrorLevel, classified_error};
use ipc_channel::IpcError;
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU32, NonZeroUsize};
use std::{
    borrow::Cow,
    hash::{Hash, Hasher},
};

use super::throttle::{ThrottleEvent, throttling_status_of_error_message};
use super::{GdalDatasetGeoTransform, GdalDatasetParameters, GridAndProperties};
use crate::util::retry::RetryProgress;

/// This struct is used to advise the GDAL reader how to read the data from the dataset.
/// The Processing graph is as follows:
/// 1. The `gdal_read_window` is the window in the pixel space of the dataset that should be read.
/// 2. The `read_window_bounds` is the area in the target pixel space where the data should be placed.
///    2.1 The data read in step one is read to the width and height of the `read_window_bounds`.
///    2.2 if `flip_y` is true the data is flipped in the y direction. And should be unflipped after reading.
/// 3. The `bounds_of_target` is the area in the target pixel space where the data should be placed.
///    3.1 The `read_window_bounds` might be offset from the `bounds_of_target` or might have a different size.
///    Then, the data needs to be placed in the target pixel space accordingly. Other parts of the target pixel space should be filled with nodata.
#[allow(dead_code)]
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, Hash)]
pub struct GdalReadAdvise {
    pub gdal_read_widow: GdalReadWindow,
    pub read_window_bounds: GridBoundingBox2D,
    pub bounds_of_target: GridBoundingBox2D,
    pub flip_y: bool,
}

impl GdalReadAdvise {
    pub fn direct_read(&self) -> bool {
        self.read_window_bounds == self.bounds_of_target
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub struct GdalReadWindow {
    pub(crate) start_x: isize, // pixelspace origin
    pub(crate) start_y: isize,
    pub(crate) size_x: usize, // pixelspace size
    pub(crate) size_y: usize,
}

/// The role of one source-array dimension in a multidimensional raster read.
///
/// A dimension that is neither spatial nor time is pinned with [`Self::Fixed`], so a source
/// whose band or level dimension is not the time axis is read as one variable per fixed index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
pub enum MdAxisMapping {
    X,
    Y,
    /// The z axis as time steps: every slice is one time step of the array.
    Time,
    Fixed {
        index: u64,
    },
}

/// Why an axis mapping is invalid, on its own or for an array.
#[classified_error(strict)]
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum MdAxisMappingError {
    #[error(
        invalid_input,
        "The axis mapping must contain exactly one X and one Y, and at most one Time axis; found {x} X, {y} Y and {time} Time"
    )]
    AxisRoles { x: usize, y: usize, time: usize },

    #[error(
        invalid_input,
        "The axis mapping has {entries} entries for an array with {dimensions} dimensions"
    )]
    DimensionCount { entries: usize, dimensions: usize },

    #[error(
        invalid_input,
        "The fixed index {index} for dimension {dimension} is outside its size {size}"
    )]
    FixedIndexOutOfRange {
        index: u64,
        dimension: usize,
        size: usize,
    },
}

/// Validates the roles of an axis mapping: exactly one X, exactly one Y, at most one Time.
///
/// Needs no axis sizes, so it also runs where the array is not opened (e.g. external MD rows).
pub fn validate_md_axis_roles(mapping: &[MdAxisMapping]) -> Result<(), MdAxisMappingError> {
    let (mut x, mut y, mut time) = (0, 0, 0);
    for role in mapping {
        match role {
            MdAxisMapping::X => x += 1,
            MdAxisMapping::Y => y += 1,
            MdAxisMapping::Time => time += 1,
            MdAxisMapping::Fixed { .. } => {}
        }
    }

    if (x, y) != (1, 1) || time > 1 {
        return Err(MdAxisMappingError::AxisRoles { x, y, time });
    }

    Ok(())
}

/// Validates one mapping entry per source dimension and checks fixed indices against sizes.
pub fn validate_md_axis_mapping(
    mapping: &[MdAxisMapping],
    axis_sizes: &[usize],
) -> Result<(), MdAxisMappingError> {
    if mapping.len() != axis_sizes.len() {
        return Err(MdAxisMappingError::DimensionCount {
            entries: mapping.len(),
            dimensions: axis_sizes.len(),
        });
    }

    for (dimension, (&role, &size)) in mapping.iter().zip(axis_sizes).enumerate() {
        if let MdAxisMapping::Fixed { index } = role
            && !usize::try_from(index).is_ok_and(|index| index < size)
        {
            return Err(MdAxisMappingError::FixedIndexOutOfRange {
                index,
                dimension,
                size,
            });
        }
    }

    validate_md_axis_roles(mapping)
}

impl GdalReadWindow {
    pub fn new(start: GridIdx2D, size: GridShape2D) -> Self {
        Self {
            start_x: start.x(),
            start_y: start.y(),
            size_x: size.axis_size_x(),
            size_y: size.axis_size_y(),
        }
    }

    pub fn gdal_window_start(&self) -> (isize, isize) {
        (self.start_x, self.start_y)
    }

    pub fn gdal_window_size(&self) -> (usize, usize) {
        (self.size_x, self.size_y)
    }
}

/// What a [`IpcChannelMessagePayload`] asks the worker for: pixels, or only a header.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Hash)]
pub enum GdalRequest {
    /// Read pixels of the window `read_advise` as `data_type`.
    Read {
        read_advise: GdalReadAdvise,
        /// We use this to know what type we serialize
        data_type: RasterDataType,
        kind: GdalReadKind,
    },
    /// Read a header only, without any pixel data.
    Header(GdalHeaderKind),
}

/// The kind of pixel read: a classic 2D rasterband read or a multidimensional (MD) array read.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Hash)]
pub enum GdalReadKind {
    /// Classic 2D rasterband read (`rasterband_channel` selects the band).
    Raster {
        /// `None`: read `gdal_read_widow` from the full-resolution band, resampled to
        /// `read_window_bounds`. `Some(factor)`: read it at one level of the band, at native size
        /// and without resampling: 1 is the full resolution, `f` the overview of size
        /// `ceil(size / f)`, see [`RasterInfo::level_of_factor`]. `read_window_bounds` must have
        /// the window's size. A missing level is an error, never a resampled read.
        level_factor: Option<NonZeroUsize>,
    },
    /// Multidim array read, see [`MdArrayRead`].
    MdArray(MdArrayRead),
}

/// A multidim array read: read the array `array_name` (in the MD group `group`, `None` = root
/// group) at the z-slice `z_index` (file-local).
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Hash)]
pub struct MdArrayRead {
    /// The MD group to read the array from, or `None` for the root group.
    pub group: Option<String>,
    /// The name of the array to read.
    pub array_name: String,
    /// The z-slice index to read, in file-local coordinates.
    pub z_index: usize,
    /// Role of each source-array dimension, in source order.
    pub axis_mapping: Vec<MdAxisMapping>,
    /// Every `step`-th row and column of the window, from its first, for a coarser level of
    /// the slice; `read_window_bounds` has their shape. 1 reads all of them.
    pub step: NonZeroUsize,
}

/// The kind of header read.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Hash)]
pub enum GdalHeaderKind {
    /// The data type and levels of band `rasterband_channel` and the dataset's CRS.
    Raster,
    /// The data type, shape and declared CRS of the MD array `array_name` (in `group`).
    MdArray {
        group: Option<String>,
        array_name: String,
    },
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, PartialEq)]
pub struct IpcChannelMessagePayload {
    pub dataset_params: GdalDatasetParameters,
    /// Correlation ID for tracing: `{hash}-{nanos}`. Used to link the main process
    /// caller span with the worker process span for the same logical read.
    #[serde(default)]
    pub read_id: Option<String>,
    pub request: GdalRequest,
}

impl IpcChannelMessagePayload {
    /// The pixels of the file a read covers, in full-resolution pixels, so that reads of different
    /// levels compare; `None` for header reads.
    pub fn full_resolution_read_bounds(&self) -> Option<GridBoundingBox2D> {
        let GdalRequest::Read {
            read_advise, kind, ..
        } = &self.request
        else {
            return None;
        };
        // a resampled read (`None`) and an MD read read their window from the full resolution
        let factor = match kind {
            GdalReadKind::Raster {
                level_factor: Some(factor),
            } => factor.get() as isize,
            _ => 1,
        };
        let (x, y) = read_advise.gdal_read_widow.gdal_window_start();
        let (size_x, size_y) = read_advise.gdal_read_widow.gdal_window_size();
        GridBoundingBox2D::new_min_max(
            y * factor,
            (y + size_y as isize) * factor - 1,
            x * factor,
            (x + size_x as isize) * factor - 1,
        )
        .ok()
    }
}

/// Result payload of a worker request: the pixels of a read, or a header.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub enum IpcChannelResult {
    /// Result of a [`GdalRequest::Read`]: a rasterband read, or the z-slice of an MD array
    /// read, gathered into rows and columns by the worker.
    Raster(GdalIpcBytePayload),
    /// Header result of [`GdalHeaderKind::MdArray`].
    MdArrayInfo(MdArrayInfo),
    /// Header result of [`GdalHeaderKind::Raster`].
    RasterInfo(RasterInfo),
}

/// The data type, no-data value and levels of one band and the CRS and geo transform of a raster,
/// as read from its header.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct RasterInfo {
    pub data_type: RasterDataType,
    /// unreferenced if the file declares no CRS
    pub spatial_reference: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
    /// `None` if the file has no geo transform or one with a zero or non-finite pixel size
    pub geo_transform: Option<GdalDatasetGeoTransform>,
    #[serde(with = "crate::util::input::float_option_with_nan")]
    pub no_data_value: Option<f64>,
    /// level 0 is the full resolution, level `i` the overview `i - 1` in GDAL's order
    pub levels: Vec<RasterLevelLayout>,
}

impl RasterInfo {
    /// See [`level_of_factor`].
    pub fn level_of_factor(&self, factor: NonZeroUsize) -> Option<usize> {
        level_of_factor(&self.levels, factor)
    }

    /// The first of the power-of-two overview levels `2..=max_overview_level` the band lacks.
    /// `max_overview_level` 1 declares no overview.
    pub fn missing_overview_level(&self, max_overview_level: NonZeroU32) -> Option<NonZeroU32> {
        let two = NonZeroU32::MIN.saturating_add(1);
        let missing = largest_overview_level(&self.levels).checked_mul(two)?;
        (missing <= max_overview_level).then_some(missing)
    }
}

/// The index in `levels`, the full resolution first, of the level `factor` times coarser than the
/// full resolution. GDAL drivers size an overview `ceil(size / factor)` (`gdaladdo`, COG, JPEG2000
/// resolution levels), so its pixel `i` covers the full-resolution pixels
/// `[i * factor, (i + 1) * factor)`.
pub fn level_of_factor(levels: &[RasterLevelLayout], factor: NonZeroUsize) -> Option<usize> {
    let full = levels.first()?;
    if factor.get() == 1 {
        return Some(0);
    }
    let size = (
        full.size_x.div_ceil(factor.get()),
        full.size_y.div_ceil(factor.get()),
    );
    levels
        .iter()
        .skip(1)
        .position(|level| (level.size_x, level.size_y) == size)
        .map(|index| index + 1)
}

/// The largest power-of-two level `f` such that `levels` has all the overviews `2, 4, …, f`. 1 if
/// it has none.
pub fn largest_overview_level(levels: &[RasterLevelLayout]) -> NonZeroU32 {
    let two = NonZeroU32::MIN.saturating_add(1);
    std::iter::successors(Some(two), |level| level.checked_mul(two))
        .take_while(|level| {
            NonZeroUsize::new(level.get() as usize)
                .and_then(|factor| level_of_factor(levels, factor))
                .is_some()
        })
        .last()
        .unwrap_or(NonZeroU32::MIN)
}

/// The size and the natural block size of one level of a band, in pixels.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct RasterLevelLayout {
    pub size_x: usize,
    pub size_y: usize,
    pub block_size_x: usize,
    pub block_size_y: usize,
}

/// The data type, shape and declared CRS of a multidim array, as read from its header.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct MdArrayInfo {
    /// the stored type, before scale and offset are applied, as an MD read returns its values
    pub data_type: RasterDataType,
    /// the size of each array dimension, in source order
    pub axis_sizes: Vec<usize>,
    /// the array's CRS as GDAL resolves it, else its `crs`, `spatial_ref` or `grid_mapping`
    /// attribute, if any
    pub crs: Option<geoengine_datatypes::spatial_reference::SpatialReference>,
    /// one entry per dimension, in source order: its coordinate variable, if it has a 1-D one
    /// in degrees or metres
    pub coordinates: Vec<Option<MdAxisCoordinates>>,
}

/// The cell-centre coordinates along one dimension of an MD array.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
pub struct MdAxisCoordinates {
    pub first: geoengine_datatypes::util::FiniteF64,
    pub last: geoengine_datatypes::util::FiniteF64,
    /// whether the spacing is constant, i.e. an affine transform can describe the axis
    pub uniform: bool,
}

pub type IpcProcessRasterResult = Result<IpcChannelResult, IpcProcessError>;

/// Commands executed sequentially by each GDAL worker.
#[derive(Debug, Serialize, Deserialize)]
pub enum WorkerRequest {
    /// Reads the message. With a `retry`, its retries continue from it, and rate limited attempts
    /// are not retried by the worker but answered with [`WorkerResponse::HandedBack`].
    Read {
        message: Box<IpcChannelMessage>,
        retry: Option<RetryProgress>,
    },
    ClearCaches,
}

/// Read result or acknowledgement returned by a GDAL worker.
#[derive(Debug, Serialize, Deserialize)]
pub enum WorkerResponse {
    ReadResult(IpcProcessRasterResult),
    CachesCleared,
    /// A request of the running read was rate limited and is retried, the read goes on. A
    /// worker sends any number of these before the `ReadResult` or `HandedBack` of the read, so
    /// that users hear of the rate limit while they wait, see [`super::throttle`].
    Throttled(ThrottleEvent),
    /// The data source rate limited the read for longer than the worker waits itself, and the
    /// pool is to retry it later. Ends the read instead of a `ReadResult`.
    HandedBack(HandedBackRead),
}

impl WorkerResponse {
    /// The name of the variant, for errors about unexpected responses.
    pub fn variant_name(&self) -> &'static str {
        match self {
            Self::ReadResult(_) => "ReadResult",
            Self::CachesCleared => "CachesCleared",
            Self::Throttled(_) => "Throttled",
            Self::HandedBack(_) => "HandedBack",
        }
    }
}

/// A read that its data source rate limited, which a worker hands back to the pool to retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandedBackRead {
    /// The rate limit; the read is to be retried after its `retry_in`.
    pub event: ThrottleEvent,
    /// Where the retries of the read continue.
    pub progress: RetryProgress,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub struct GdalIpcBytePayload {
    pub dimensions: GridBoundingBox2D,
    pub properties: GdalIpcRasterProperties,
    pub data_variant: GdalDataGridByteVariant,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum GdalIpcRasterPropertiesEntry {
    Number(f64),
    String(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GdalIpcRasterProperties {
    pub offset: Option<f64>,
    pub scale: Option<f64>,
    pub description: Option<String>,
    pub properties_map: Vec<(RasterPropertiesKey, GdalIpcRasterPropertiesEntry)>,
}

impl From<RasterProperties> for GdalIpcRasterProperties {
    fn from(
        RasterProperties {
            offset,
            scale,
            description,
            properties_map,
        }: RasterProperties,
    ) -> Self {
        Self {
            offset,
            scale,
            description,
            properties_map: properties_map
                .into_iter()
                .map(|(k, v)| {
                    let v_converted = match v {
                        RasterPropertiesEntry::Number(n) => GdalIpcRasterPropertiesEntry::Number(n),
                        RasterPropertiesEntry::String(s) => GdalIpcRasterPropertiesEntry::String(s),
                    };
                    (k, v_converted)
                })
                .collect(),
        }
    }
}

impl From<GdalIpcRasterProperties> for RasterProperties {
    fn from(
        GdalIpcRasterProperties {
            offset,
            scale,
            description,
            properties_map,
        }: GdalIpcRasterProperties,
    ) -> Self {
        Self {
            offset,
            scale,
            description,
            properties_map: properties_map
                .into_iter()
                .map(|(k, v)| {
                    let v_converted = match v {
                        GdalIpcRasterPropertiesEntry::Number(n) => RasterPropertiesEntry::Number(n),
                        GdalIpcRasterPropertiesEntry::String(s) => RasterPropertiesEntry::String(s),
                    };
                    (k, v_converted)
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GdalIpcRasterPropertiesKey {
    pub domain: Option<String>,
    pub key: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
pub enum GdalDataGridByteVariant {
    /// Represents an Empty Grid (zero allocation for pixels or masks)
    Empty,

    /// GDAL Native: Every single pixel in the buffer is valid.
    /// ZERO mask data is written to or read from the IPC pipe.
    AllValid {
        #[serde(with = "serde_bytes")]
        raw_bytes: Vec<u8>,
    },

    /// GDAL Native: Invalid pixels are defined by a specific scalar value.
    /// The mask vector is completely omitted from the wire and calculated by the caller.
    WithNoData {
        #[serde(with = "serde_bytes")]
        raw_bytes: Vec<u8>,
        no_data_value: f64, // Stored as f64 to easily cover all primitive type limits
    },

    /// Fallback: Used only if an irregular mask band is present
    WithExplicitMask {
        #[serde(with = "serde_bytes")]
        raw_bytes: Vec<u8>,
        #[serde(with = "serde_bytes")]
        validity_mask: Vec<u8>, // 1 byte per pixel: 1 = valid, 0 = invalid
    },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct GdalIpcPayload<T> {
    pub dimensions: GridBoundingBox2D,
    pub properties: RasterProperties,
    pub data_variant: GdalDataGridVariant<T>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum GdalDataGridVariant<T> {
    /// Represents an Empty Grid (zero allocation for pixels or masks)
    Empty,
    AllValid {
        data: Vec<T>,
    },

    WithNoData {
        data: Vec<T>,
        no_data_value: f64, // Stored as f64 to easily cover all primitive type limits
    },

    WithExplicitMask {
        data: Vec<T>,
        validity_mask: Vec<u8>, // 1 byte per pixel: 1 = valid, 0 = invalid
    },
}

impl<T> TryFrom<GdalIpcPayload<T>> for GdalIpcBytePayload
where
    T: bytemuck::NoUninit,
{
    type Error = bytemuck::PodCastError;

    fn try_from(value: GdalIpcPayload<T>) -> Result<Self, Self::Error> {
        Ok(Self {
            dimensions: value.dimensions,
            properties: value.properties.into(),
            data_variant: value.data_variant.try_into()?,
        })
    }
}

impl<T> TryFrom<GdalDataGridVariant<T>> for GdalDataGridByteVariant
where
    T: NoUninit,
{
    type Error = bytemuck::PodCastError;

    fn try_from(value: GdalDataGridVariant<T>) -> Result<Self, Self::Error> {
        match value {
            GdalDataGridVariant::Empty => Ok(GdalDataGridByteVariant::Empty),
            GdalDataGridVariant::AllValid { data } => {
                bytemuck::try_cast_slice::<T, u8>(&data).map(|s| {
                    GdalDataGridByteVariant::AllValid {
                        raw_bytes: s.to_vec(),
                    }
                })
            }
            GdalDataGridVariant::WithNoData {
                data,
                no_data_value,
            } => bytemuck::try_cast_slice::<T, u8>(&data).map(|s| {
                GdalDataGridByteVariant::WithNoData {
                    raw_bytes: s.to_vec(),
                    no_data_value,
                }
            }),
            GdalDataGridVariant::WithExplicitMask {
                data,
                validity_mask,
            } => bytemuck::try_cast_slice::<T, u8>(&data).map(|s| {
                GdalDataGridByteVariant::WithExplicitMask {
                    raw_bytes: s.to_vec(),
                    validity_mask,
                }
            }),
        }
    }
}

impl<T> TryFrom<&GdalDataGridByteVariant> for GdalDataGridVariant<T>
where
    T: AnyBitPattern,
{
    type Error = bytemuck::PodCastError;

    fn try_from(value: &GdalDataGridByteVariant) -> Result<Self, Self::Error> {
        match value {
            GdalDataGridByteVariant::Empty => Ok(GdalDataGridVariant::Empty),
            GdalDataGridByteVariant::AllValid { raw_bytes } => {
                // We borrow the well-aligned bytes from the Arc, cast them, and allocate Vec<T>
                let data = bytemuck::try_cast_slice::<u8, T>(raw_bytes)?.to_vec();
                Ok(GdalDataGridVariant::AllValid { data })
            }
            GdalDataGridByteVariant::WithNoData {
                raw_bytes,
                no_data_value,
            } => {
                let data = bytemuck::try_cast_slice::<u8, T>(raw_bytes)?.to_vec();
                Ok(GdalDataGridVariant::WithNoData {
                    data,
                    no_data_value: *no_data_value,
                })
            }
            GdalDataGridByteVariant::WithExplicitMask {
                raw_bytes,
                validity_mask,
            } => {
                let data = bytemuck::try_cast_slice::<u8, T>(raw_bytes)?.to_vec();
                Ok(GdalDataGridVariant::WithExplicitMask {
                    data,
                    validity_mask: validity_mask.clone(), // Mask is u8, so clone is cheap and safe
                })
            }
        }
    }
}

impl<T> TryFrom<&GdalIpcBytePayload> for GdalIpcPayload<T>
where
    T: bytemuck::AnyBitPattern,
{
    type Error = bytemuck::PodCastError;

    fn try_from(value: &GdalIpcBytePayload) -> Result<Self, Self::Error> {
        Ok(Self {
            dimensions: value.dimensions,
            properties: value.properties.clone().into(),
            data_variant: (&value.data_variant).try_into()?,
        })
    }
}

impl<T> From<GdalIpcPayload<T>> for GridAndProperties<T, GridBoundingBox2D>
where
    T: Pixel,
{
    fn from(value: GdalIpcPayload<T>) -> Self {
        match value.data_variant {
            GdalDataGridVariant::Empty => GridAndProperties {
                grid: GridOrEmpty::new_empty_shape(value.dimensions),
                properties: value.properties,
            },
            GdalDataGridVariant::AllValid { data } => GridAndProperties {
                grid: GridOrEmpty::new_grid(MaskedGrid::new_with_data(
                    Grid::new(value.dimensions, data).expect("shape and data match"),
                )),
                properties: value.properties,
            },
            GdalDataGridVariant::WithNoData {
                data,
                no_data_value,
            } => {
                let no_data_t = T::from_(no_data_value);
                // converts all-no-data grids to `Empty`
                GridAndProperties {
                    grid: NoDataValueGrid::new(
                        Grid::new(value.dimensions, data).expect("shape and data match"),
                        Some(no_data_t),
                    )
                    .into(),
                    properties: value.properties,
                }
            }
            GdalDataGridVariant::WithExplicitMask { validity_mask, .. }
                if validity_mask.iter().all(|&m| m == 0) =>
            {
                GridAndProperties {
                    grid: GridOrEmpty::new_empty_shape(value.dimensions),
                    properties: value.properties,
                }
            }
            GdalDataGridVariant::WithExplicitMask {
                data,
                validity_mask,
            } => GridAndProperties {
                grid: GridOrEmpty::new_grid(
                    MaskedGrid::new(
                        Grid::new(value.dimensions, data).expect("shape and data match"),
                        Grid::new(
                            value.dimensions,
                            validity_mask.iter().map(|&m| m > 0).collect(),
                        )
                        .expect("shape and data match"),
                    )
                    .expect("dimensions must match"),
                ),
                properties: value.properties,
            },
        }
    }
}

/// The kind of a GDAL error. `Display` is a short text for users, `Debug` adds how to fix it, for
/// admins and logs.
#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq, Eq)]
pub enum IpcProcessGdalErrorKind {
    FileNotFound,
    AccessDenied,
    InvalidDataset,
    ConnectionTimeout,
    /// The data source rate limits requests (HTTP 429, or 503 like S3's `SlowDown`). Retrying
    /// later can help.
    RateLimited,
    /// The netCDF driver needs `userfaultfd` to read files on remote `/vsi` file systems, and the
    /// kernel or a seccomp profile does not allow the syscall.
    UserfaultfdUnavailable,
    Unknown,
}

impl IpcProcessGdalErrorKind {
    /// The [`Classification`] of a GDAL error of this kind.
    /// Timeouts and rate limits come from remote data sources and are transient.
    /// The other kinds cannot tell a local from a remote file and stay internal.
    pub fn classification(self) -> Classification {
        match self {
            Self::ConnectionTimeout | Self::RateLimited => Classification::external().transient(),
            Self::FileNotFound
            | Self::AccessDenied
            | Self::InvalidDataset
            | Self::UserfaultfdUnavailable
            | Self::Unknown => Classification::internal(),
        }
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Copy, PartialEq, Eq)]
pub enum IpcProcessIoErrorKind {
    NotFound,
    PermissionDenied,
    ConnectionRefused,
    ConnectionAborted,
    UnexpectedEof,
    Other,
}

#[classified_error(visibility = pub, strict)]
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub enum IpcProcessError {
    #[error(internal, "Serialization error: {msg}")]
    SerializationError {
        // Cow allows zero-allocation compilation-string sharing on creation.
        // On the receiving side of ipc-channel, serde automatically hydrates this into Cow::Owned.
        msg: String,
    },

    #[error(internal, "IO error ({kind:?}): {context}")]
    Io {
        kind: IpcProcessIoErrorKind,
        context: String,
    },

    #[error(internal, "IPC channel disconnected")]
    Disconnected,

    #[error(internal, "Unsupported or invalid data type: {datatype}")]
    DataType { datatype: Cow<'static, str> },

    #[error(with = gdal_error_classification(kind), "GDAL operational error ({kind}): {details}")]
    GdalError {
        kind: IpcProcessGdalErrorKind,
        details: String,
    },

    #[error(internal, "Raster Arrow conversion failure: {msg}")]
    RasterArrowConversion { msg: String },

    #[error(internal, "Unhandled worker exception: {msg}")]
    IpcOther { msg: String },

    #[error(wrapping, "Cannot open MD group '{group}' of array '{array}'")]
    OpenMdGroup {
        group: String,
        array: String,
        source: Box<IpcProcessError>,
    },

    #[error(
        internal,
        caused_by,
        "The axis mapping does not fit the MD array '{array}'"
    )]
    InvalidMdAxisMapping {
        array: String,
        source: MdAxisMappingError,
    },

    #[error(
        internal,
        "File {file} has no overview level {factor}, but its dataset declares it"
    )]
    MissingOverviewLevel { file: String, factor: NonZeroUsize },

    #[error(
        internal,
        "Gdal buffer len {buffer_len} does not match grid shape {shape:?}"
    )]
    ShapeBufferMissmatch {
        shape: GridShape2D,
        buffer_len: usize,
    },

    #[error(internal, "Error casting data to bytes for IPC transmission: {error}")]
    PocCastError { error: String },

    #[error(
        internal,
        "The dataset uses alpha mask but its not allowed in dataset params"
    )]
    AlphaBandAsMaskNotAllowed,

    #[error(
        internal,
        "The coordinate variable of MD dimension `{dimension}` is not finite"
    )]
    NonFiniteMdCoordinate { dimension: String },

    #[error(
        internal,
        "The coordinate variable of MD dimension `{dimension}` has {size} values, more than the {limit} that are read"
    )]
    TooManyMdCoordinates {
        dimension: String,
        size: usize,
        limit: usize,
    },
}

impl std::fmt::Display for IpcProcessGdalErrorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::FileNotFound => "file not found",
            Self::AccessDenied => "access denied",
            Self::InvalidDataset => "invalid dataset",
            Self::ConnectionTimeout => "connection timeout",
            Self::RateLimited => "the data source is rate limiting requests",
            Self::UserfaultfdUnavailable => "remote NetCDF files cannot be read on this server",
            Self::Unknown => "unknown",
        })
    }
}

impl std::fmt::Debug for IpcProcessGdalErrorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::FileNotFound => "FileNotFound",
            Self::AccessDenied => "AccessDenied",
            Self::InvalidDataset => "InvalidDataset",
            Self::ConnectionTimeout => "ConnectionTimeout",
            Self::RateLimited => {
                "RateLimited: the data source answered with HTTP 429 or 503. Lower \
                 `max_active_processes` or `GDAL_NUM_THREADS`, or raise the limit of the data source"
            }
            Self::UserfaultfdUnavailable => {
                "UserfaultfdUnavailable: GDAL reads remote NetCDF files through the Linux \
                 `userfaultfd` syscall. In a container, allow it with a seccomp profile that \
                 permits `userfaultfd`, e.g. `--security-opt seccomp=unconfined`"
            }
            Self::Unknown => "Unknown",
        })
    }
}

/// A GDAL error is classified by its kind; its details are internal, since they contain paths
/// and URLs.
#[allow(
    clippy::trivially_copy_pass_by_ref,
    reason = "`with = ...` in `#[error(...)]` passes the fields of a variant by reference"
)]
fn gdal_error_classification(kind: &IpcProcessGdalErrorKind) -> ErrorLevel<'static> {
    kind.classification().internal_message().into()
}

impl IpcProcessError {
    /// Convenience checker for your parent-side retry loop and fallback handlers
    pub fn is_file_not_found(&self) -> bool {
        matches!(
            self,
            Self::GdalError {
                kind: IpcProcessGdalErrorKind::FileNotFound,
                ..
            } | Self::Io {
                kind: IpcProcessIoErrorKind::NotFound,
                ..
            }
        )
    }

    /// Whether retrying cannot help: the file does not exist, access to it is denied, or it
    /// cannot be read in this environment.
    /// Whether the data source rate limited the request, e.g. with HTTP 429.
    pub fn is_rate_limited(&self) -> bool {
        matches!(
            self,
            Self::GdalError {
                kind: IpcProcessGdalErrorKind::RateLimited,
                ..
            }
        )
    }

    /// This error as a rate limit with `http_status`, for an attempt during which GDAL reported
    /// a rate limit but failed with another error, see
    /// [`super::throttle::note_gdal_error_message`].
    #[must_use]
    pub fn into_rate_limited(self, http_status: u16) -> Self {
        Self::GdalError {
            kind: IpcProcessGdalErrorKind::RateLimited,
            details: format!("HTTP response code: {http_status} of a request of the read: {self}"),
        }
    }

    /// The [`ThrottleEvent`] of a rate limited request that is retried after `retry_in`, `None`
    /// for other errors.
    pub fn throttle_event(&self, retry_in: std::time::Duration) -> Option<ThrottleEvent> {
        let Self::GdalError {
            kind: IpcProcessGdalErrorKind::RateLimited,
            details,
        } = self
        else {
            return None;
        };
        Some(ThrottleEvent {
            http_status: throttling_status_of_error_message(details).unwrap_or(429),
            retry_in,
        })
    }

    pub fn is_permanent(&self) -> bool {
        self.is_file_not_found()
            || matches!(
                self,
                Self::GdalError {
                    kind: IpcProcessGdalErrorKind::AccessDenied
                        | IpcProcessGdalErrorKind::UserfaultfdUnavailable,
                    ..
                } | Self::Io {
                    kind: IpcProcessIoErrorKind::PermissionDenied,
                    ..
                }
            )
    }
}

impl From<std::io::Error> for IpcProcessError {
    fn from(err: std::io::Error) -> Self {
        let kind = match err.kind() {
            std::io::ErrorKind::NotFound => IpcProcessIoErrorKind::NotFound,
            std::io::ErrorKind::PermissionDenied => IpcProcessIoErrorKind::PermissionDenied,
            std::io::ErrorKind::ConnectionRefused => IpcProcessIoErrorKind::ConnectionRefused,
            std::io::ErrorKind::ConnectionAborted => IpcProcessIoErrorKind::ConnectionAborted,
            std::io::ErrorKind::UnexpectedEof => IpcProcessIoErrorKind::UnexpectedEof,
            _ => IpcProcessIoErrorKind::Other,
        };
        IpcProcessError::Io {
            kind,
            context: err.to_string(),
        }
    }
}

/// Whether the message of a failed `GDALOpenEx` says that the file does not exist: a local file,
/// an HTTP 404, or a missing object or bucket in an object store (GDAL's `CPLE_ObjectNotFound`
/// and `CPLE_BucketNotFound`, e.g. `ObjectNotFound: NoSuchKey` from S3).
fn is_open_file_not_found_message(msg: &str) -> bool {
    msg == "HTTP response code: 404"
        || msg.ends_with("No such file or directory")
        || [
            "ObjectNotFound",
            "NoSuchKey",
            "BucketNotFound",
            "NoSuchBucket",
        ]
        .iter()
        .any(|pattern| msg.contains(pattern))
}

/// Whether the message of a failed `GDALOpenEx` says that access to the file was denied, as
/// object stores report it (GDAL's `CPLE_AccessDenied`, `CPLE_InvalidCredentials` and
/// `CPLE_SignatureDoesNotMatch`), or an HTTP 403.
fn is_open_access_denied_message(msg: &str) -> bool {
    msg == "HTTP response code: 403"
        || [
            "AccessDenied",
            "InvalidCredentials",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
        ]
        .iter()
        .any(|pattern| msg.contains(pattern))
}

impl From<gdal::errors::GdalError> for IpcProcessError {
    /// Maps a raw GDAL library error into a strongly-typed structural variant
    /// before serialization across the IPC channel.
    fn from(err: gdal::errors::GdalError) -> Self {
        let err_string = err.to_string();

        // Parse the error structural context cleanly
        let kind = match &err {
            _ if err_string.contains("userfaultfd") => {
                IpcProcessGdalErrorKind::UserfaultfdUnavailable
            }
            _ if throttling_status_of_error_message(&err_string).is_some() => {
                IpcProcessGdalErrorKind::RateLimited
            }
            gdal::errors::GdalError::NullPointer { method_name, msg }
                if *method_name == "GDALOpenEx" && is_open_file_not_found_message(msg) =>
            {
                IpcProcessGdalErrorKind::FileNotFound
            }
            gdal::errors::GdalError::NullPointer { method_name, msg }
                if *method_name == "GDALOpenEx" && is_open_access_denied_message(msg) =>
            {
                IpcProcessGdalErrorKind::AccessDenied
            }
            gdal::errors::GdalError::NullPointer { .. }
            | gdal::errors::GdalError::OgrError { .. } => IpcProcessGdalErrorKind::InvalidDataset,
            _ if err_string.contains("No such file or directory") || err_string.contains("404") => {
                IpcProcessGdalErrorKind::FileNotFound
            }
            _ if err_string.contains("Permission denied") || err_string.contains("403") => {
                IpcProcessGdalErrorKind::AccessDenied
            }
            _ if err_string.contains("timeout") || err_string.contains("Connection timed out") => {
                IpcProcessGdalErrorKind::ConnectionTimeout
            }
            _ => IpcProcessGdalErrorKind::Unknown,
        };

        if kind == IpcProcessGdalErrorKind::UserfaultfdUnavailable {
            tracing::error!(kind = ?kind, "cannot read a remote NetCDF file: {err_string}");
        }

        IpcProcessError::GdalError {
            kind,
            details: err_string,
        }
    }
}

impl From<IpcError> for IpcProcessError {
    fn from(err: IpcError) -> Self {
        match err {
            IpcError::SerializationError(serde_err) => IpcProcessError::SerializationError {
                msg: serde_err.to_string(),
            },
            IpcError::Io(io_err) => {
                // Automatically delegates to our optimized From<std::io::Error> implementation
                IpcProcessError::from(io_err)
            }
            IpcError::Disconnected => IpcProcessError::Disconnected,
        }
    }
}

impl From<bytemuck::PodCastError> for IpcProcessError {
    fn from(error: bytemuck::PodCastError) -> Self {
        IpcProcessError::PocCastError {
            error: error.to_string(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct IpcChannelMessage(pub IpcChannelMessagePayload);

impl IpcChannelMessage {
    pub fn new_request_tile_message(data: IpcChannelMessagePayload) -> Self {
        Self(data)
    }

    pub fn full_hash<H: Hasher>(&self, state: &mut H) {
        self.0.dataset_params.full_hash(state);
        self.0.request.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md_axis_mapping_survives_ipc_encoding() {
        let mapping = vec![
            MdAxisMapping::Time,
            MdAxisMapping::Fixed { index: 3 },
            MdAxisMapping::Y,
            MdAxisMapping::X,
        ];
        let (sender, receiver) = ipc_channel::ipc::channel::<Vec<MdAxisMapping>>().unwrap();
        sender.send(mapping.clone()).unwrap();

        assert_eq!(receiver.recv().unwrap(), mapping);
    }

    #[test]
    fn validate_md_axis_mapping_cases() {
        use MdAxisMapping::{Fixed, Time, X, Y};

        assert!(validate_md_axis_mapping(&[Y, X], &[10, 20]).is_ok());
        assert!(validate_md_axis_mapping(&[Time, Y, X], &[3, 10, 20]).is_ok());
        assert!(
            validate_md_axis_mapping(&[Fixed { index: 1 }, Time, Y, X], &[2, 3, 10, 20]).is_ok()
        );

        assert!(validate_md_axis_mapping(&[Time, Time, Y, X], &[3, 2, 10, 20]).is_err());
        assert!(validate_md_axis_mapping(&[Time, Y], &[3, 10]).is_err());
        assert!(validate_md_axis_mapping(&[Y, X, X], &[10, 20, 20]).is_err());
        assert!(validate_md_axis_mapping(&[Fixed { index: 2 }, Y, X], &[2, 10, 20]).is_err());
        assert!(validate_md_axis_mapping(&[Y, X], &[10]).is_err());
    }

    #[test]
    fn validate_md_axis_roles_needs_no_sizes() {
        use MdAxisMapping::{Fixed, Time, X, Y};

        assert!(validate_md_axis_roles(&[Y, X]).is_ok());
        assert!(validate_md_axis_roles(&[Fixed { index: 7 }, Time, Y, X]).is_ok());

        assert!(validate_md_axis_roles(&[Time, Time, Y, X]).is_err());
        assert!(validate_md_axis_roles(&[Y]).is_err());
        assert!(validate_md_axis_roles(&[Y, X, X]).is_err());
    }

    fn to_grid(data_variant: GdalDataGridVariant<f32>) -> GridOrEmpty<GridBoundingBox2D, f32> {
        GridAndProperties::from(GdalIpcPayload {
            dimensions: GridBoundingBox2D::new([0, 0], [1, 1]).expect("valid bounds"),
            properties: RasterProperties::default(),
            data_variant,
        })
        .grid
    }

    #[test]
    fn it_converts_all_no_data_to_empty() {
        assert!(
            to_grid(GdalDataGridVariant::WithNoData {
                data: vec![-1.; 4],
                no_data_value: -1.,
            })
            .is_empty()
        );
        assert!(
            to_grid(GdalDataGridVariant::WithNoData {
                data: vec![f32::NAN; 4],
                no_data_value: f64::NAN,
            })
            .is_empty()
        );
        assert!(
            to_grid(GdalDataGridVariant::WithExplicitMask {
                data: vec![1.; 4],
                validity_mask: vec![0; 4],
            })
            .is_empty()
        );
    }

    #[test]
    fn it_keeps_grids_with_valid_pixels() {
        assert!(
            to_grid(GdalDataGridVariant::WithNoData {
                data: vec![-1., -1., 2., -1.],
                no_data_value: -1.,
            })
            .is_grid()
        );
        assert!(
            to_grid(GdalDataGridVariant::WithExplicitMask {
                data: vec![1.; 4],
                validity_mask: vec![0, 0, 255, 0],
            })
            .is_grid()
        );
    }

    #[test]
    fn it_classifies_a_missing_userfaultfd_and_says_how_to_fix_it() {
        let error = IpcProcessError::from(gdal::errors::GdalError::NullPointer {
            method_name: "GDALOpenEx",
            msg: "Opening a /vsi file with the netCDF driver requires Linux userfaultfd to be \
                  available. If running from Docker, --security-opt seccomp=unconfined might be \
                  needed."
                .to_string(),
        });

        assert!(matches!(
            error,
            IpcProcessError::GdalError {
                kind: IpcProcessGdalErrorKind::UserfaultfdUnavailable,
                ..
            }
        ));
        // users get a short message, admins the fix in the debug output
        assert!(!error.to_string().contains("Linux `userfaultfd` syscall"));
        assert!(format!("{error:?}").contains("seccomp profile that permits `userfaultfd`"));
    }
}
