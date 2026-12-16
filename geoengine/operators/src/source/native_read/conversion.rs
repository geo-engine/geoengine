//! From what the reader read to what block reads take: the header, the grid with its mask, and
//! the properties, by the rules the GDAL workers follow.

use super::*;
use crate::source::gdal_worker_process::{GdalDatasetGeoTransform, GdalDatasetParameters};
use crate::source::level_source::{LevelReadError, RasterInfo, RasterLevelLayout};
use geoengine_datatypes::raster::{
    Grid, GridBoundingBox2D, GridOrEmpty, MaskedGrid, NoDataValueGrid, Pixel, RasterDataType,
    RasterProperties, RasterPropertiesEntry, RasterPropertiesEntryType,
};
use geoengine_datatypes::spatial_reference::{SpatialReference, SpatialReferenceAuthority};
use geoengine_datatypes::util::helpers::equals_or_both_nan;
use geoengine_raster_reader::{DataType, Header, Pixels};

pub(super) fn raster_info(header: &Header) -> RasterInfo {
    RasterInfo {
        data_type: data_type(header.data_type),
        spatial_reference: header
            .epsg
            .map(|code| SpatialReference::new(SpatialReferenceAuthority::Epsg, code))
            .into(),
        geo_transform: header
            .geo_transform
            .and_then(|transform| GdalDatasetGeoTransform::try_from(transform).ok()),
        no_data_value: header.nodata,
        levels: header
            .levels
            .iter()
            .map(|level| RasterLevelLayout {
                size_x: to_usize(level.width),
                size_y: to_usize(level.height),
                block_size_x: to_usize(level.block_width),
                block_size_y: to_usize(level.block_height),
            })
            .collect(),
    }
}

pub(super) fn data_type(data_type: DataType) -> RasterDataType {
    match data_type {
        DataType::U8 => RasterDataType::U8,
        DataType::U16 => RasterDataType::U16,
        DataType::U32 => RasterDataType::U32,
        DataType::U64 => RasterDataType::U64,
        DataType::I8 => RasterDataType::I8,
        DataType::I16 => RasterDataType::I16,
        DataType::I32 => RasterDataType::I32,
        DataType::I64 => RasterDataType::I64,
        DataType::F32 => RasterDataType::F32,
        DataType::F64 => RasterDataType::F64,
    }
}

/// The part of a read block that the window covers: its corner in the block, and its size.
pub(super) struct Crop {
    pub(super) x: usize,
    pub(super) y: usize,
    pub(super) width: usize,
    pub(super) height: usize,
}

impl Crop {
    /// The window's rows in the `values` of a block `stride` pixels wide.
    pub(super) fn rows<'a, V>(
        &self,
        values: &'a [V],
        stride: usize,
    ) -> impl Iterator<Item = &'a [V]> {
        (self.y..self.y + self.height).filter_map(move |row| {
            let start = row * stride + self.x;
            values.get(start..start + self.width)
        })
    }
}

/// The cropped samples, if they have the read's type `T`; [`plan`] checked that they do. No
/// conversion is compiled, which would be one per pair of types.
pub(super) fn crop_pixels<T: Pixel>(
    pixels: &mut Pixels,
    crop: &Crop,
    stride: usize,
) -> Option<Vec<T>> {
    macro_rules! crop {
        ($($variant:ident),*) => {
            match pixels {
                $(Pixels::$variant(values) => (values as &mut dyn std::any::Any).downcast_mut(),)*
            }
        };
    }
    let values: &mut Vec<T> = crop!(U8, U16, U32, U64, I8, I16, I32, I64, F32, F64)?;
    // a crop that is the whole read takes its pixels
    if (crop.x, crop.y, crop.width) == (0, 0, stride) && crop.width * crop.height == values.len() {
        return Some(std::mem::take(values));
    }
    let mut cropped = Vec::with_capacity(crop.width * crop.height);
    for row in crop.rows(values, stride) {
        cropped.extend_from_slice(row);
    }
    Some(cropped)
}

/// The grid of a read by the rules the workers follow: a mask wins, then the file's nodata
/// value (the dataset's override first), then all pixels are valid. A grid without a valid pixel
/// is empty, and so is an area a sparse file never stored if its fill value counts as nodata.
pub(super) fn grid<T: Pixel>(
    bounds: GridBoundingBox2D,
    params: &GdalDatasetParameters,
    read: &WindowRead,
    data: Vec<T>,
) -> Result<GridOrEmpty<GridBoundingBox2D, T>, LevelReadError> {
    let (block, crop) = (&read.block, &read.crop);
    let mismatch = |error: geoengine_datatypes::error::Error| {
        LevelReadError::failed(
            file_name(params),
            format!("the read pixels do not form its grid: {error}"),
        )
    };
    let nodata = params.no_data_value.or(read.nodata);
    if !block.stored {
        let fill = T::from_(read.nodata.unwrap_or(0.));
        if read.has_mask || nodata.is_some_and(|value| equals_or_both_nan(&T::from_(value), &fill))
        {
            return Ok(GridOrEmpty::new_empty_shape(bounds));
        }
    }
    let data = Grid::new(bounds, data).map_err(mismatch)?;
    if let Some(mask) = &block.mask {
        let valid: Vec<bool> = crop.rows(mask, block.width).flatten().copied().collect();
        if !valid.contains(&true) {
            return Ok(GridOrEmpty::new_empty_shape(bounds));
        }
        let valid = Grid::new(bounds, valid).map_err(mismatch)?;
        return Ok(GridOrEmpty::new_grid(
            MaskedGrid::new(data, valid).map_err(mismatch)?,
        ));
    }
    // GDAL does not mask by a file's value that the type cannot hold; the dataset's own is cast,
    // as the workers do
    let of_file = read.nodata.filter(|&value| holds::<T>(value));
    Ok(match params.no_data_value.or(of_file) {
        // converts all-nodata grids to empty ones
        Some(value) => NoDataValueGrid::new(data, Some(T::from_(value))).into(),
        None => GridOrEmpty::new_grid(MaskedGrid::new_with_data(data)),
    })
}

/// Whether rasters of `T` can hold `value`, by GDAL's rule for nodata values
/// (`GDALNoDataMaskBand::IsNoDataInRange`): float types also hold what is not a finite number.
pub(super) fn holds<T: Pixel>(value: f64) -> bool {
    let (min, max): (f64, f64) = (T::min_value().as_(), T::max_value().as_());
    let float = matches!(T::TYPE, RasterDataType::F32 | RasterDataType::F64);
    (min..=max).contains(&value) || (float && !value.is_finite())
}

/// The properties by the workers' rules (`read_raster_properties`): the scale, offset and
/// description (empty if it has none), then the mapped metadata items, of the dataset and then
/// of the band.
///
/// The items of the `GDAL_METADATA` tag and `AREA_OR_POINT` are mapped. Files with mappings of
/// other metadata GDAL reports (`TIFFTAG_*`, other domains) are not read by this reader, see
/// [`NativeRasterReader::target`].
pub(super) fn properties(
    header: &Header,
    band: u16,
    params: &GdalDatasetParameters,
) -> RasterProperties {
    let mut properties = RasterProperties::default();
    if let Some(scale) = header
        .band_role(band, "scale")
        .and_then(|v| v.trim().parse().ok())
    {
        properties.set_scale(scale);
    }
    if let Some(offset) = header
        .band_role(band, "offset")
        .and_then(|v| v.trim().parse().ok())
    {
        properties.set_offset(offset);
    }
    properties.set_description(
        header
            .band_role(band, "description")
            .unwrap_or_default()
            .to_string(),
    );

    for mapping in params.properties_mapping.iter().flatten() {
        let domain = mapping.source_key.domain.as_deref().unwrap_or("");
        // the dataset's item first, then the band's, which wins as in the workers
        for sample in [None, Some(u32::from(band))] {
            let item = header.metadata.iter().find(|item| {
                item.role.is_none()
                    && item.sample == sample
                    // GDAL finds metadata items by name without case
                    && item.name.eq_ignore_ascii_case(&mapping.source_key.key)
                    && item.domain.as_deref().unwrap_or("") == domain
            });
            if let Some(item) = item {
                let entry = match mapping.target_type {
                    RasterPropertiesEntryType::Number => item.value.parse::<f64>().map_or_else(
                        |_| RasterPropertiesEntry::String(item.value.clone()),
                        RasterPropertiesEntry::Number,
                    ),
                    RasterPropertiesEntryType::String => {
                        RasterPropertiesEntry::String(item.value.clone())
                    }
                };
                properties.insert_property(mapping.target_key.clone(), entry);
            }
        }
    }
    properties
}
