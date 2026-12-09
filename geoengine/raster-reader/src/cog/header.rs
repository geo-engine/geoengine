//! The header of a COG from its IFDs: which files the reader reads, their levels, geo transform
//! and GDAL metadata.

use super::LevelIfds;
use crate::error::{Error, InvalidSnafu, LimitExceededSnafu, Result, UnsupportedSnafu};
use crate::raster::{DataType, Header, HeaderLimits, Level, MetadataItem};
use async_tiff::ImageFileDirectory;
use async_tiff::tags::{
    Compression, ExtraSamples, PhotometricInterpretation, PlanarConfiguration, Predictor,
    SampleFormat, Tag,
};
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

/// The header of a COG from its IFDs, or why the native reader does not read it.
pub(super) fn check(
    location: &str,
    ifds: Vec<ImageFileDirectory>,
    limits: HeaderLimits,
) -> Result<(Header, Vec<LevelIfds>)> {
    let Some(first) = ifds.first() else {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no image".to_string(),
        }
        .fail();
    };
    let sample_type = data_type(first).ok_or_else(|| unsupported(location, "its sample type"))?;
    let bands = first.samples_per_pixel();
    if bands == 0 {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no samples per pixel".to_string(),
        }
        .fail();
    }

    let mut levels: Vec<(Level, ImageFileDirectory)> = Vec::new();
    let mut masks: Vec<ImageFileDirectory> = Vec::new();
    for (index, ifd) in ifds.into_iter().enumerate() {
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
        if kind & MASK != 0 {
            masks.push(ifd);
        } else if index == 0 || kind & REDUCED != 0 {
            if data_type(&ifd) != Some(sample_type) {
                return Err(unsupported(location, "levels of different sample types"));
            }
            if ifd.samples_per_pixel() != bands {
                return Err(unsupported(location, "levels with other bands"));
            }
            levels.push((level_of(location, &ifd, limits)?, ifd));
        }
        // other images, e.g. thumbnails of another kind, are ignored as GDAL does
    }
    if levels.is_empty() {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no image but masks".to_string(),
        }
        .fail();
    }
    levels[1..].sort_by_key(|(level, _)| std::cmp::Reverse(level.width));

    let first = &levels[0].1;
    let nodata: Option<f64> = first.gdal_nodata().and_then(|v| v.trim().parse().ok());
    let mask_is_alpha = masks.is_empty() && nodata.is_none() && ends_with_alpha(first, sample_type);
    let header = Header {
        levels: levels.iter().map(|(level, _)| *level).collect(),
        data_type: sample_type,
        nodata,
        geo_transform: geo_transform(first),
        epsg: first.geo_key_directory().and_then(|keys| {
            keys.projected_type
                .filter(|&code| code != USER_DEFINED)
                .or(keys.geographic_type.filter(|&code| code != USER_DEFINED))
                .map(u32::from)
        }),
        bands,
        has_mask: !masks.is_empty() || mask_is_alpha,
        mask_is_alpha,
        metadata: metadata(first),
    };
    let ifds = levels
        .into_iter()
        .map(|(level, ifd)| {
            let mask = masks
                .iter()
                .position(|m| {
                    u64::from(m.image_width()) == level.width
                        && u64::from(m.image_height()) == level.height
                })
                .map(|i| masks.swap_remove(i));
            // mask blocks are read and placed by the data's block grid
            if let Some(mask) = &mask
                && level_of(location, mask, limits)? != level
            {
                return Err(unsupported(
                    location,
                    "a mask with other blocks than its data",
                ));
            }
            Ok(LevelIfds {
                span: span(std::iter::once(&ifd).chain(&mask)),
                data: ifd,
                mask,
            })
        })
        .collect::<Result<_>>()?;
    Ok((header, ifds))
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
        // JPEG decodes other pixels than GDAL's libjpeg, LERC gives 0 for NaN, and LERC and
        // WebP would run C code in the server: these stay with GDAL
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
    let block_pixels = u64::from(block_width) * u64::from(block_height);
    // a block of bands interleaved by pixel decodes to all of them
    let interleaved = if ifd.planar_configuration() == PlanarConfiguration::Planar {
        1
    } else {
        u64::from(ifd.samples_per_pixel())
    };
    if block_pixels == 0 || block_pixels * interleaved > limits.max_block_pixels {
        return LimitExceededSnafu {
            what: format!("{location}: blocks of {block_width} by {block_height} pixels"),
        }
        .fail();
    }
    Ok(Level {
        width: u64::from(ifd.image_width()),
        height: u64::from(ifd.image_height()),
        block_width: u64::from(block_width),
        block_height: u64::from(block_height),
    })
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

/// The geo transform as GDAL reports it, from a transformation matrix or a tie point and a pixel
/// scale; shifted by half a pixel for `PixelIsPoint`, as GDAL does by default.
fn geo_transform(ifd: &ImageFileDirectory) -> Option<[f64; 6]> {
    let mut transform = if let Some(&[a, b, _, d, e, f, _, h, ..]) = ifd.model_transformation() {
        [d, a, b, h, e, f]
    } else {
        let (&[i, j, _, x, y, ..], &[sx, sy, ..]) =
            (ifd.model_tiepoint()?, ifd.model_pixel_scale()?)
        else {
            return None;
        };
        [x - i * sx, sx, 0.0, y + j * sy, 0.0, -sy]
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

/// The `<Item>` entries of GDAL's metadata XML. Unknown markup is skipped.
pub(super) fn metadata_items(xml: &str) -> Vec<MetadataItem> {
    let mut items = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Item") {
        rest = &rest[start + 5..];
        let Some(open_end) = rest.find('>') else {
            break;
        };
        let attributes = &rest[..open_end];
        rest = &rest[open_end + 1..];
        let (value, self_closing) = if attributes.ends_with('/') {
            (String::new(), true)
        } else {
            let Some(close) = rest.find("</Item>") else {
                break;
            };
            // GDAL escapes item values twice and unescapes them twice, for backward
            // compatibility (`gtiffdataset_write.cpp`); attributes are escaped once
            let value = unescape(&unescape(&rest[..close]));
            rest = &rest[close + 7..];
            (value, false)
        };
        let attribute = |name: &str| {
            let key = format!("{name}=\"");
            let at = attributes.find(&key)? + key.len();
            let end = attributes[at..].find('"')?;
            Some(unescape(&attributes[at..at + end]))
        };
        if let Some(name) = attribute("name") {
            items.push(MetadataItem {
                name,
                sample: attribute("sample").and_then(|s| s.parse().ok()),
                role: attribute("role"),
                domain: attribute("domain"),
                value: if self_closing { String::new() } else { value },
            });
        }
    }
    items
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}
