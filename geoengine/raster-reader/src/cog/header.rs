//! The header of a COG from its IFDs: which files the reader reads, their levels, geo transform
//! and GDAL metadata.

use super::LevelIfds;
use crate::error::{Error, InvalidSnafu, Result, UnsupportedSnafu};
use crate::raster::{BlockGrid, BlockShape, DataType, Header, HeaderLimits, Level, MetadataItem};
use async_tiff::ImageFileDirectory;
use async_tiff::tags::{
    Compression, ExtraSamples, PhotometricInterpretation, PlanarConfiguration, Predictor,
    SampleFormat, Tag,
};
use quick_xml::escape::unescape;
use quick_xml::events::Event;
use snafu::ensure;
use std::borrow::Cow;
use std::num::NonZeroU64;
use std::ops::Range;

/// `NewSubfileType` bits: a reduced-resolution image (an overview), a transparency mask.
const REDUCED: u32 = 1;
const MASK: u32 = 4;

/// The `SubIFDs` tag, which async-tiff does not name.
const SUB_IFDS: u16 = 330;

/// The `GeoKey` value of a user-defined code.
const USER_DEFINED: u16 = 32767;

/// The `GTRasterTypeGeoKey` value of rasters whose pixels are points, not areas.
const PIXEL_IS_POINT: u16 = 2;

/// What a file is to a raster: the raster itself, or a file next to it with its overviews (`.ovr`)
/// or its masks (`.msk` and `.msk.ovr`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Role {
    Raster,
    Overviews,
    Masks,
}

/// An image (IFD) of the file `file` (an index into the raster's files).
pub(super) struct Image {
    pub file: usize,
    pub role: Role,
    pub ifd: ImageFileDirectory,
}

/// The header of a COG from the images of its files, the raster's own first, or why the native
/// reader does not read it.
pub(super) fn check(
    location: &str,
    images: Vec<Image>,
    limits: HeaderLimits,
) -> Result<(Header, Vec<LevelIfds>)> {
    let Some(first) = images.first().map(|image| &image.ifd) else {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no image".to_string(),
        }
        .fail();
    };
    let sample_type = data_type(first).ok_or_else(|| unsupported(location, "its sample type"))?;
    let bands = first.samples_per_pixel();
    ensure!(
        bands > 0,
        InvalidSnafu {
            location: location.to_string(),
            message: "no samples per pixel".to_string(),
        }
    );

    let as_level = |ifd: &ImageFileDirectory| {
        if data_type(ifd) != Some(sample_type) {
            return Err(unsupported(location, "levels of different sample types"));
        }
        if ifd.samples_per_pixel() != bands {
            return Err(unsupported(location, "levels with other bands"));
        }
        level_of(location, ifd, limits)
    };
    let Images {
        mut levels,
        mut masks,
        mask_bands,
    } = levels_and_masks(location, images, as_level)?;
    ensure!(
        !levels.is_empty(),
        InvalidSnafu {
            location: location.to_string(),
            message: "no image but masks".to_string(),
        }
    );
    levels[1..].sort_by_key(|(level, _, _)| std::cmp::Reverse(level.width));

    let first = &levels[0].2;
    let nodata: Option<f64> = first.gdal_nodata().and_then(|v| v.trim().parse().ok());
    let mask_is_alpha = masks.is_empty() && nodata.is_none() && ends_with_alpha(first, sample_type);
    let (transform, epsg) = georeference(location, first);
    let header = Header {
        levels: levels.iter().map(|(level, _, _)| *level).collect(),
        data_type: sample_type,
        nodata,
        geo_transform: transform,
        geo_transform_of_negative_scale_y: geo_transform(first, true)
            .filter(|&honoured| Some(honoured) != transform),
        epsg,
        bands,
        has_mask: !masks.is_empty() || mask_is_alpha,
        mask_is_alpha,
        metadata: metadata(first),
    };
    let ifds = levels
        .into_iter()
        .map(|(level, data_file, ifd)| {
            let mask = masks
                .iter()
                .position(|(_, m)| {
                    u64::from(m.image_width()) == level.width
                        && u64::from(m.image_height()) == level.height
                })
                .map(|i| masks.swap_remove(i));
            // mask blocks are read and placed by the data's block grid
            if let Some((_, mask)) = &mask
                && level_of(location, mask, limits)? != level
            {
                return Err(unsupported(
                    location,
                    "a mask with other blocks than its data",
                ));
            }
            if mask.as_ref().is_some_and(|(_, mask)| !is_mask(mask)) {
                return Err(unsupported(
                    location,
                    "a mask that is not one band of 1 or 8 bits",
                ));
            }
            let (mask_file, mask) = mask.unzip();
            let mask_file = mask_file.unwrap_or(data_file);
            // of the data's file
            let same_file = mask.as_ref().filter(|_| mask_file == data_file);
            let mask_bands = mask_bands
                .iter()
                .find(|(file, _)| *file == mask_file)
                .map(|(_, bands)| bands.clone());
            Ok(LevelIfds {
                span: span(std::iter::once(&ifd).chain(same_file)),
                data: ifd,
                mask,
                data_file,
                mask_file,
                mask_bands,
            })
        })
        .collect::<Result<_>>()?;
    Ok((header, ifds))
}

/// Whether a mask is as GDAL writes them; others would be copied as if they were.
fn is_mask(ifd: &ImageFileDirectory) -> bool {
    ifd.samples_per_pixel() == 1
        && matches!(ifd.bits_per_sample(), [1 | 8])
        && matches!(ifd.sample_format(), [] | [SampleFormat::Uint])
}

/// The bytes from the first to the end of the last stored block of `ifds`; `None` if they store
/// none, or if offsets from the file overflow.
fn span<'a>(ifds: impl Iterator<Item = &'a ImageFileDirectory>) -> Option<Range<u64>> {
    let mut span: Option<Range<u64>> = None;
    for ifd in ifds {
        let (Some(offsets), Some(counts)) = (ifd.tile_offsets(), ifd.tile_byte_counts()) else {
            continue;
        };
        // a block without bytes was never stored (a sparse file)
        for (&offset, &count) in offsets.iter().zip(counts).filter(|(_, count)| **count > 0) {
            let end = offset.checked_add(count)?;
            span = Some(span.map_or(offset..end, |s| s.start.min(offset)..s.end.max(end)));
        }
    }
    span
}

/// Whether GDAL takes the last band as the mask of the others, if the file has no nodata value
/// and no mask: 2 or 4 bands of 8 or 16 bits, the last one alpha
/// (`GDALRasterBand::GetMaskBand`). Any other alpha band is a band as the others.
fn ends_with_alpha(ifd: &ImageFileDirectory, sample_type: DataType) -> bool {
    matches!(ifd.samples_per_pixel(), 2 | 4)
        && matches!(sample_type, DataType::U8 | DataType::U16)
        && ifd.photometric_interpretation() != PhotometricInterpretation::CMYK
        && matches!(
            ifd.extra_samples().and_then(<[_]>::last),
            Some(ExtraSamples::AssociatedAlpha | ExtraSamples::UnassociatedAlpha)
        )
}

/// The images of a raster by what they are, each with the index of its file.
struct Images {
    levels: Vec<(Level, usize, ImageFileDirectory)>,
    masks: Vec<(usize, ImageFileDirectory)>,
    /// the bands that the masks of a mask file are for, by the file
    mask_bands: Vec<(usize, Vec<u16>)>,
}

/// The levels and masks among `images`, each with its file, and the bands that the masks of a
/// mask file are for, by the file. `as_level` gives the level of an image of the raster's data.
fn levels_and_masks(
    location: &str,
    images: Vec<Image>,
    as_level: impl Fn(&ImageFileDirectory) -> Result<Level>,
) -> Result<Images> {
    let mut levels: Vec<(Level, usize, ImageFileDirectory)> = Vec::new();
    let mut masks: Vec<(usize, ImageFileDirectory)> = Vec::new();
    // of the files next to the raster
    let (mut overviews, mut overview_masks, mut mask_file) = (Vec::new(), Vec::new(), Vec::new());
    for (index, Image { file, role, ifd }) in images.into_iter().enumerate() {
        if ifd
            .other_tags()
            .contains_key(&Tag::from_u16_exhaustive(SUB_IFDS))
        {
            // GDAL lists the images of SubIFDs as overviews, async-tiff does not read them
            return Err(unsupported(location, "SubIFDs"));
        }
        if let (Some(offsets), Some(counts)) = (ifd.tile_offsets(), ifd.tile_byte_counts())
            && offsets.iter().zip(counts).any(|(&o, &c)| o != 0 && c == 0)
        {
            // GDAL reads such blocks by the size in front of their bytes, this reader as empty
            return Err(unsupported(location, "a stored block without a byte count"));
        }
        let kind = ifd.new_subfile_type().unwrap_or(0);
        match role {
            Role::Raster if kind & MASK != 0 => masks.push((file, ifd)),
            Role::Raster if index == 0 || kind & REDUCED != 0 => {
                levels.push((as_level(&ifd)?, file, ifd));
            }
            // other images, e.g. thumbnails of another kind, are ignored as GDAL does
            Role::Raster => {}
            Role::Overviews if kind & MASK != 0 => overview_masks.push((file, ifd)),
            Role::Overviews => overviews.push((as_level(&ifd)?, file, ifd)),
            Role::Masks => mask_file.push((file, ifd)),
        }
    }
    // GDAL reads the overview file only of a raster without overviews of its own, and the mask
    // file only of one without a mask of its own
    if levels.len() == 1 {
        levels.append(&mut overviews);
        masks.append(&mut overview_masks);
    }
    // the bands a file of masks is for, by its index
    let mut mask_bands: Vec<(usize, Vec<u16>)> = Vec::new();
    if masks.is_empty() {
        for (file, ifd) in &mask_file {
            // the first image of a file says it
            if mask_bands.iter().all(|(known, _)| known != file) {
                mask_bands.push((*file, bands_of_mask_file(location, ifd)?));
            }
        }
        masks = mask_file;
    }
    Ok(Images {
        levels,
        masks,
        mask_bands,
    })
}

/// The bands (from 0) that the masks of a mask file are for. GDAL writes it into the file as
/// `INTERNAL_MASK_FLAGS_<band>`, 2 for one mask for all bands, and reads the mask only for the
/// bands named there: the overviews of a mask name the first band only.
fn bands_of_mask_file(location: &str, first: &ImageFileDirectory) -> Result<Vec<u16>> {
    let items = first.gdal_metadata().map_or_default(metadata_items);
    let mut bands = Vec::new();
    for item in &items {
        if let Some(band) = item.name.strip_prefix("INTERNAL_MASK_FLAGS_") {
            let band = band.parse::<u16>().ok().and_then(|b| b.checked_sub(1));
            let (Some(band), "2") = (band, item.value.as_str()) else {
                return Err(unsupported(location, "a mask file with a mask per band"));
            };
            bands.push(band);
        }
    }
    Ok(bands)
}

fn unsupported(location: &str, what: &str) -> Error {
    UnsupportedSnafu {
        what: format!("{location}: {what}"),
    }
    .build()
}

/// The size and block size of the level in `ifd`, if the reader reads it.
fn level_of(location: &str, ifd: &ImageFileDirectory, limits: HeaderLimits) -> Result<Level> {
    let (Some(block_width), Some(block_height)) = (ifd.tile_width(), ifd.tile_height()) else {
        return Err(unsupported(location, "strips"));
    };
    if !matches!(
        ifd.predictor(),
        None | Some(Predictor::None | Predictor::Horizontal | Predictor::FloatingPoint)
    ) {
        return Err(unsupported(
            location,
            &format!("{:?} predictor", ifd.predictor()),
        ));
    }
    if !matches!(
        ifd.compression(),
        Compression::None
            | Compression::LZW
            | Compression::Deflate
            | Compression::OldDeflate
            | Compression::ZSTD
            | Compression::LZMA
            | Compression::PackBits
    ) {
        // JPEG decodes other pixels than GDAL's libjpeg, LERC gives 0 for NaN, and no WebP
        // decoder here is checked against GDAL's pixels: these stay with GDAL
        return Err(unsupported(
            location,
            &format!("{:?} compression", ifd.compression()),
        ));
    }
    // the pixels of a palette image are read as they are stored: indices into its colours
    if ifd.photometric_interpretation() == PhotometricInterpretation::YCbCr {
        return Err(unsupported(
            location,
            &format!("{:?} images", ifd.photometric_interpretation()),
        ));
    }
    // a block of bands interleaved by pixel decodes to all of them
    let interleaved = if ifd.planar_configuration() == PlanarConfiguration::Planar {
        1
    } else {
        u64::from(ifd.samples_per_pixel())
    };
    let block_pixels = u64::from(block_width) * u64::from(block_height);
    let shape = NonZeroU64::new(block_width.into())
        .zip(NonZeroU64::new(block_height.into()))
        .filter(|_| block_pixels.saturating_mul(interleaved) <= limits.max_block_pixels);
    let Some((width, height)) = shape else {
        // a property of the file, which GDAL reads: not a limit of one read
        return UnsupportedSnafu {
            what: format!("{location}: blocks of {block_width} by {block_height} pixels"),
        }
        .fail();
    };
    let level = Level {
        width: u64::from(ifd.image_width()),
        height: u64::from(ifd.image_height()),
        block: BlockShape { width, height },
    };
    // async-tiff takes a block's place and the bits of a sample by index
    let BlockGrid { columns, rows } = level.blocks();
    let blocks = (columns * rows).saturating_mul(
        u64::from(ifd.samples_per_pixel())
            .checked_div(interleaved)
            .unwrap_or(1),
    );
    let lists_all = |list: Option<&[u64]>| list.is_some_and(|list| list.len() as u64 >= blocks);
    ensure!(
        lists_all(ifd.tile_offsets())
            && lists_all(ifd.tile_byte_counts())
            && !ifd.bits_per_sample().is_empty(),
        InvalidSnafu {
            location,
            message: "fewer block offsets or byte counts than blocks, or no bits per sample"
                .to_string(),
        }
    );
    Ok(level)
}

/// The type of the samples, if all bands have it and the reader reads it.
fn data_type(ifd: &ImageFileDirectory) -> Option<DataType> {
    let formats = ifd.sample_format();
    let format = formats.first().copied().unwrap_or(SampleFormat::Uint);
    let all_bits = ifd.bits_per_sample();
    let bits = all_bits.first().copied()?;
    if formats.iter().any(|&f| f != format) || all_bits.iter().any(|&b| b != bits) {
        return None;
    }
    Some(match (format, bits) {
        (SampleFormat::Uint, 8) => DataType::U8,
        (SampleFormat::Uint, 16) => DataType::U16,
        (SampleFormat::Uint, 32) => DataType::U32,
        (SampleFormat::Uint, 64) => DataType::U64,
        (SampleFormat::Int, 8) => DataType::I8,
        (SampleFormat::Int, 16) => DataType::I16,
        (SampleFormat::Int, 32) => DataType::I32,
        (SampleFormat::Int, 64) => DataType::I64,
        (SampleFormat::Float, 32) => DataType::F32,
        (SampleFormat::Float, 64) => DataType::F64,
        _ => return None,
    })
}

/// The geo transform and EPSG code of `ifd`; logs a georeference that is there but not read.
fn georeference(location: &str, ifd: &ImageFileDirectory) -> (Option<[f64; 6]>, Option<u32>) {
    let (transform, epsg) = (geo_transform(ifd, false), epsg(ifd));
    let unread_crs = epsg.is_none()
        && ifd.geo_key_directory().is_some_and(|keys| {
            keys.model_type.is_some()
                || keys.projected_type.is_some()
                || keys.geographic_type.is_some()
        });
    let unread_geo_transform = transform.is_none()
        && (ifd.model_pixel_scale().is_some()
            || ifd.model_tiepoint().is_some()
            || ifd.model_transformation().is_some());
    if unread_crs || unread_geo_transform {
        tracing::warn!(
            location,
            unread_crs,
            unread_geo_transform,
            "the native reader reads this TIFF without its georeference"
        );
    }
    (transform, epsg)
}

/// The EPSG code of the projected or else the geographic CRS, if the file names one.
fn epsg(ifd: &ImageFileDirectory) -> Option<u32> {
    let keys = ifd.geo_key_directory()?;
    epsg_of_geo_keys(keys.model_type, keys.projected_type, keys.geographic_type)
}

/// The EPSG code of the `GeoKeys` model type, projected and geographic CRS; also of `GeoJP2`.
pub(crate) fn epsg_of_geo_keys(
    model_type: Option<u16>,
    projected_type: Option<u16>,
    geographic_type: Option<u16>,
) -> Option<u32> {
    const MODEL_TYPE_PROJECTED: u16 = 1;
    // a projection of the file's own has no code; its geographic base CRS is not the raster's
    let code = if projected_type.is_some() || model_type == Some(MODEL_TYPE_PROJECTED) {
        projected_type
    } else {
        geographic_type
    };
    code.filter(|&code| code != USER_DEFINED).map(u32::from)
}

/// The geo transform as GDAL reads it: from a pixel scale without zeros and a tiepoint, else from
/// the transformation matrix. GDAL takes a negative Y scale for a mistake and the file as north-up,
/// unless `honour_negative_scale_y` (its `GTIFF_HONOUR_NEGATIVE_SCALEY`).
fn geo_transform(ifd: &ImageFileDirectory, honour_negative_scale_y: bool) -> Option<[f64; 6]> {
    let scale = ifd
        .model_pixel_scale()
        .filter(|scale| scale.len() >= 2 && !scale[..2].contains(&0.0));
    let mut transform = if let Some(&[sx, sy, ..]) = scale {
        let &[i, j, _, x, y, ..] = ifd.model_tiepoint()? else {
            return None;
        };
        let height = if sy < 0.0 && !honour_negative_scale_y {
            sy
        } else {
            -sy
        };
        [x - i * sx, sx, 0.0, y - j * height, 0.0, height]
    } else if let Some(&[a, b, _, d, e, f, _, h, ..]) = ifd.model_transformation() {
        [d, a, b, h, e, f]
    } else {
        return None;
    };
    if ifd.geo_key_directory().and_then(|keys| keys.raster_type) == Some(PIXEL_IS_POINT) {
        transform[0] -= f64::midpoint(transform[1], transform[2]);
        transform[3] -= f64::midpoint(transform[4], transform[5]);
    }
    Some(transform)
}

/// The dataset's metadata as GDAL reports it in the default domain: `AREA_OR_POINT` from the
/// raster type `GeoKey`, then the items of the `GDAL_METADATA` tag.
fn metadata(ifd: &ImageFileDirectory) -> Vec<MetadataItem> {
    let mut items = ifd.gdal_metadata().map_or_default(metadata_items);
    let raster_type = ifd.geo_key_directory().and_then(|keys| keys.raster_type);
    let area_or_point = match raster_type {
        Some(PIXEL_IS_POINT) => Some("Point"),
        Some(_) => Some("Area"),
        None => None,
    };
    if let Some(value) = area_or_point
        && !items
            .iter()
            .any(|item| item.sample.is_none() && item.name == "AREA_OR_POINT")
    {
        items.insert(
            0,
            MetadataItem {
                name: "AREA_OR_POINT".to_string(),
                sample: None,
                role: None,
                domain: None,
                value: value.to_string(),
            },
        );
    }
    items
}

/// The `<Item>` entries of GDAL's metadata XML, up to the first broken markup. Unknown markup is
/// skipped.
pub(super) fn metadata_items(xml: &str) -> Vec<MetadataItem> {
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut items = Vec::new();
    loop {
        let (element, has_value) = match reader.read_event() {
            Ok(Event::Start(element)) => (element, true),
            Ok(Event::Empty(element)) => (element, false),
            Ok(Event::Eof) | Err(_) => break,
            Ok(_) => continue,
        };
        if element.name().as_ref() != b"Item" {
            continue;
        }
        let attribute = |name: &str| {
            let value = element
                .try_get_attribute(name)
                .ok()??
                .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                .ok()?;
            Some(value.into_owned())
        };
        let value = if has_value {
            let Ok(text) = reader.read_text(element.name()) else {
                break;
            };
            // GDAL escapes item values twice and unescapes them twice, for backward
            // compatibility (`gtiffdataset_write.cpp`); attributes are escaped once
            let unescaped =
                |text: &str| unescape(text).map_or_else(|_| text.to_owned(), Cow::into_owned);
            unescaped(&unescaped(&text.decode().unwrap_or_default()))
        } else {
            String::new()
        };
        if let Some(name) = attribute("name") {
            items.push(MetadataItem {
                name,
                sample: attribute("sample").and_then(|s| s.parse().ok()),
                role: attribute("role"),
                domain: attribute("domain"),
                value,
            });
        }
    }
    items
}
