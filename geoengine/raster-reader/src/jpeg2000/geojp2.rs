//! The georeference of the `GeoJP2` boxes of a JP2 file, as GDAL reads it: each box holds a tiny
//! `GeoTIFF` of which GDAL reads the CRS, the pixel scale and tiepoint or the transformation
//! matrix (`ParseJP2GeoTIFF` in `gdaljp2metadata.cpp`, `GTIFWktFromMemBufEx` in
//! `gt_wkt_srs.cpp`). The `GeoTIFF`s GDAL writes lack tags that `async-tiff` requires, so the
//! few tags are read here.

use super::gml::Georeference;

/// The georeference of `tiffs`, the contents of the `GeoJP2` boxes: of the first two, the first
/// with a CRS, else the last with a geo transform, without a CRS. `None` if none has either.
pub(super) fn georeference(tiffs: &[&[u8]]) -> Result<Option<Georeference>, &'static str> {
    let read = tiffs
        .iter()
        .take(2)
        .map(|tiff| tags(tiff).ok_or("a GeoJP2 box that is not read here"))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(tags) = read.iter().find(|tags| tags.has_crs()) {
        let epsg = tags.epsg().ok_or("a GeoJP2 CRS without an EPSG code")?;
        let geo_transform = tags
            .geo_transform()?
            .ok_or("a GeoJP2 CRS without a geo transform")?;
        return Ok(Some(Georeference {
            geo_transform,
            epsg: Some(epsg),
        }));
    }
    for tags in read.iter().rev() {
        if let Some(geo_transform) = tags.geo_transform()? {
            return Ok(Some(Georeference {
                geo_transform,
                epsg: None,
            }));
        }
    }
    Ok(None)
}

/// The `GeoTIFF` tags of the first image of a TIFF.
#[derive(Default)]
struct Tags {
    pixel_scale: Vec<f64>,
    tiepoints: Vec<f64>,
    transformation: Vec<f64>,
    /// the `GeoKeyDirectory`: a header of four numbers, then four per key
    geo_keys: Vec<u16>,
}

const PIXEL_SCALE: u16 = 33550;
const TIEPOINTS: u16 = 33922;
const TRANSFORMATION: u16 = 34264;
const GEO_KEYS: u16 = 34735;
/// The TIFF types of the tags: `SHORT` and `DOUBLE`.
const SHORT: u16 = 3;
const DOUBLE: u16 = 12;
/// The `GeoKeys` the georeference needs, and the values it compares them with.
const MODEL_TYPE: u16 = 1024;
const RASTER_TYPE: u16 = 1025;
const GEOGRAPHIC_TYPE: u16 = 2048;
const PROJECTED_TYPE: u16 = 3072;
const MODEL_TYPE_PROJECTED: u16 = 1;
const PIXEL_IS_POINT: u16 = 2;
const USER_DEFINED: u16 = 32767;

/// The tags of the first image of the classic TIFF `tiff`; `None` if it is none or they do not
/// have the types GDAL writes.
fn tags(tiff: &[u8]) -> Option<Tags> {
    let little = match tiff.get(..4)? {
        b"II*\0" => true,
        b"MM\0*" => false,
        _ => return None,
    };
    let number = |at: usize, size: usize| {
        let bytes = tiff.get(at..at.checked_add(size)?)?;
        let fold = |n: u64, byte: &u8| (n << 8) | u64::from(*byte);
        Some(if little {
            bytes.iter().rev().fold(0, fold)
        } else {
            bytes.iter().fold(0, fold)
        })
    };
    let offset = |at: usize| usize::try_from(number(at, 4)?).ok();
    let ifd = offset(4)?;
    let mut tags = Tags::default();
    for entry in 0..usize::try_from(number(ifd, 2)?).ok()? {
        let entry = ifd + 2 + 12 * entry;
        let (tag, kind) = (number(entry, 2)?, number(entry + 2, 2)?);
        let (tag, kind) = (u16::try_from(tag).ok()?, u16::try_from(kind).ok()?);
        let size = match (tag, kind) {
            (PIXEL_SCALE | TIEPOINTS | TRANSFORMATION, DOUBLE) => 8,
            (GEO_KEYS, SHORT) => 2,
            (PIXEL_SCALE | TIEPOINTS | TRANSFORMATION | GEO_KEYS, _) => return None,
            _ => continue,
        };
        let count = offset(entry + 4)?;
        let length = count.checked_mul(size)?;
        // values of up to four bytes are in the entry itself
        let start = if length <= 4 {
            entry + 8
        } else {
            offset(entry + 8)?
        };
        tiff.get(start..start.checked_add(length)?)?;
        let values = (0..count).map(|n| number(start + n * size, size));
        match tag {
            GEO_KEYS => {
                tags.geo_keys = values
                    .map(|v| u16::try_from(v?).ok())
                    .collect::<Option<_>>()?;
            }
            _ => {
                let values = values
                    .map(|v| v.map(f64::from_bits))
                    .collect::<Option<_>>()?;
                match tag {
                    PIXEL_SCALE => tags.pixel_scale = values,
                    TIEPOINTS => tags.tiepoints = values,
                    _ => tags.transformation = values,
                }
            }
        }
    }
    Some(tags)
}

impl Tags {
    /// The value of the `GeoKey` `id`, if it is a number.
    fn key(&self, id: u16) -> Option<u16> {
        let keys = usize::from(*self.geo_keys.get(3)?);
        let entries = self.geo_keys.get(4..)?.as_chunks::<4>().0;
        (entries.iter().take(keys))
            .find(|key| key[0] == id && key[1] == 0)
            .map(|key| key[3])
    }

    /// Whether GDAL reads a CRS: from any `GeoKey`, if only a local one.
    fn has_crs(&self) -> bool {
        self.geo_keys.get(3).is_some_and(|&keys| keys > 0)
    }

    /// The EPSG code of the projected or else the geographic CRS, as for a COG.
    fn epsg(&self) -> Option<u32> {
        let projected = self.key(PROJECTED_TYPE);
        let code = if projected.is_some() || self.key(MODEL_TYPE) == Some(MODEL_TYPE_PROJECTED) {
            projected
        } else {
            self.key(GEOGRAPHIC_TYPE)
        };
        code.filter(|&code| code != USER_DEFINED).map(u32::from)
    }

    /// The geo transform as GDAL reads it from a `GeoJP2` box, which differs from its `GeoTIFF`
    /// driver: the Y scale is always negative, and only a tiepoint is shifted for
    /// `PixelIsPoint`. `None` for none or the identity.
    #[allow(clippy::float_cmp, reason = "GDAL compares with the identity exactly")]
    fn geo_transform(&self) -> Result<Option<[f64; 6]>, &'static str> {
        let tiepoint = self.tiepoints.get(..6);
        let transform = if let &[sx, sy, ..] = &self.pixel_scale[..] {
            let height = -sy.abs();
            if let Some(&[i, j, _, x, y, _]) = tiepoint {
                let mut transform = [x - i * sx, sx, 0.0, y - j * height, 0.0, height];
                if self.key(RASTER_TYPE) == Some(PIXEL_IS_POINT) {
                    transform[0] -= sx * 0.5;
                    transform[3] -= height * 0.5;
                }
                transform
            } else {
                [0.0, sx, 0.0, 0.0, 0.0, height]
            }
        } else if tiepoint.is_some() {
            return Err("GeoJP2 ground control points");
        } else if let &[a, b, _, d, e, f, _, h, ..] = &self.transformation[..]
            && self.transformation.len() == 16
        {
            [d, a, b, h, e, f]
        } else {
            return Ok(None);
        };
        Ok((transform != [0.0, 1.0, 0.0, 0.0, 0.0, 1.0]).then_some(transform))
    }
}
