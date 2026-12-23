//! The georeference of a JP2 file from its first `GeoJP2` box or else its GMLJP2 box, before or
//! after the codestream, as GDAL reports it (`gdaljp2metadata.cpp`). A `GeoJP2` box holds a tiny
//! `GeoTIFF` (`geojp2`).
//!
//! The GMLJP2 box is an `asoc` box labelled `gml.data`, holding an `asoc` box labelled
//! `gml.root-instance` with an `xml ` box: a GML `RectifiedGrid` with an origin and two offset
//! vectors in a CRS (`srsName`). In GML the origin is the centre of the first cell, so the geo
//! transform starts half a pixel before it, as in GDAL.
//!
//! A CRS that lists northing or latitude first has its numbers in that order, and GDAL swaps
//! them, unless the grid names its first axis east or longitude and its second north or latitude;
//! which CRS does is taken from the EPSG registry of `crs-constants`.

use super::geojp2::GeoJp2;
use crs_constants::{Authority, AxisOrder, CrsBounds};
use quick_xml::events::Event;

/// The geo transform and EPSG code of a file; no code if it has no CRS.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Georeference {
    pub geo_transform: [f64; 6],
    pub epsg: Option<u32>,
}

/// The box type of `uuid` boxes and the UUIDs of `GeoJP2` and `MSIG` (a world file).
const UUID: &[u8; 4] = b"uuid";
const GEOJP2: [u8; 16] = [
    0xb1, 0x4b, 0xf8, 0xbd, 0x08, 0x3d, 0x4b, 0x43, 0xa5, 0xae, 0x8c, 0xd7, 0xd5, 0xa6, 0xce, 0x03,
];
const MSIG: [u8; 16] = [
    0x96, 0xa9, 0xf1, 0xf1, 0xdc, 0x98, 0x40, 0x2d, 0xa7, 0xae, 0xd6, 0x8e, 0x34, 0x45, 0x18, 0x09,
];

/// The text that makes GDAL read the offset vectors of a GMLJP2 grid in another order.
const ALT_ORDER: &[u8] = b"GDAL_JP2K_ALT_OFFSETVECTOR_ORDER=TRUE";

/// The georeference in the boxes of a file: `head` is the file from offset 0 up to at least its
/// codestream box, `tail` the boxes after it. `None` if it has none, `Err` naming what it has
/// that GDAL reads a georeference from and that is not read here. Logs the georeferences of
/// `location` GDAL may read that are never read here.
pub fn georeference(
    location: &str,
    head: &[u8],
    tail: &[u8],
) -> Result<Option<Georeference>, &'static str> {
    let top = boxes(head)
        .take_while(|(kind, _)| *kind != b"jp2c")
        .chain(boxes(tail));
    let (mut geojp2, mut geojp2_boxes, mut gml, mut xml) = (None, 0, false, None);
    for (kind, content) in top {
        let uuid = |id: &[u8; 16]| kind == UUID && content.get(..16) == Some(id);
        if uuid(&GEOJP2) {
            geojp2 = geojp2.or(Some(&content[16..]));
            geojp2_boxes += 1;
        } else if kind == b"asoc" && labelled(content, b"gml.data") {
            gml = true;
            xml = xml.or_else(|| gml_root_instance(content));
        } else if uuid(&MSIG) || kind == b"jumb" {
            // without a georeference read here, the GDAL workers give it
            let skipped = if kind == b"jumb" {
                "a JUMBF box"
            } else {
                "an MSIG box"
            };
            tracing::debug!(
                location,
                skipped,
                "a georeference the native reader does not read"
            );
        }
    }
    if let Some(tiff) = geojp2 {
        match super::geojp2::georeference(tiff)? {
            GeoJp2::Georeference(georeference) => return Ok(Some(georeference)),
            GeoJp2::Nothing => {}
            // GDAL takes them instead of any later georeference
            GeoJp2::ControlPoints => {
                let skipped = "ground control points";
                tracing::debug!(
                    location,
                    skipped,
                    "a georeference the native reader does not read"
                );
                return Ok(None);
            }
        }
    }
    if gml {
        // GDAL then swaps the offset vectors otherwise, which is not followed here
        if xml.is_some_and(|xml| xml.windows(ALT_ORDER.len()).any(|text| text == ALT_ORDER)) {
            return Err("a GMLJP2 georeference of the alternate offset vector order");
        }
        return xml
            .and_then(|xml| parse(std::str::from_utf8(xml).ok()?))
            .map(Some)
            .ok_or("a GMLJP2 georeference that is not read here");
    }
    match geojp2_boxes {
        0 | 1 => Ok(None),
        _ => Err("a second GeoJP2 box"),
    }
}

/// The boxes in `bytes`, as type and content; ends at the first box that does not fit.
pub(super) fn boxes(bytes: &[u8]) -> impl Iterator<Item = (&[u8; 4], &[u8])> {
    let mut rest = bytes;
    std::iter::from_fn(move || {
        let length = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?);
        let kind: &[u8; 4] = rest.get(4..8)?.try_into().ok()?;
        let (start, end) = match length {
            0 => (8, rest.len()),
            1 => (
                16,
                usize::try_from(u64::from_be_bytes(rest.get(8..16)?.try_into().ok()?)).ok()?,
            ),
            n => (8, usize::try_from(n).ok()?),
        };
        let content = rest.get(start..end)?;
        rest = rest.get(end..)?;
        Some((kind, content))
    })
}

/// Whether the label box that starts the content of an `asoc` box says `name`, as GDAL compares
/// it: as a C string, up to its first NUL, and in any case.
fn labelled(asoc: &[u8], name: &[u8]) -> bool {
    match boxes(asoc).next() {
        Some((b"lbl ", text)) => text
            .split(|&byte| byte == 0)
            .next()
            .is_some_and(|text| text.eq_ignore_ascii_case(name)),
        _ => false,
    }
}

/// The XML of the `asoc` box labelled `gml.root-instance` in the content of `gml.data`.
fn gml_root_instance(gml_data: &[u8]) -> Option<&[u8]> {
    boxes(gml_data)
        .filter(|(kind, content)| kind == &b"asoc" && labelled(content, b"gml.root-instance"))
        .find_map(|(_, content)| {
            boxes(content).find_map(|(kind, xml)| (kind == b"xml ").then_some(xml))
        })
}

/// The element of a `RectifiedGrid` whose text [`parse`] reads next.
#[derive(Clone, Copy)]
enum GridText {
    AxisName,
    Pos,
    OffsetVector,
}

/// The `srsName` of an element, if it has one.
fn srs_name(element: &quick_xml::events::BytesStart) -> Option<String> {
    let attribute = element.try_get_attribute("srsName").ok()??;
    String::from_utf8(attribute.value.to_vec()).ok()
}

/// The georeference of the first `RectifiedGrid` of a GMLJP2 document. Its steps:
///
/// 1. the grid's origin, its first two offset vectors and its axis names, and the CRS in GDAL's
///    order (`ParseGMLCoverageDesc`): of the origin's `Point`, else of the root
///    `FeatureCollection/boundedBy/Envelope`, else of the grid;
/// 2. the two offset vectors and the EPSG code;
/// 3. the numbers swapped where GDAL swaps them;
/// 4. the geo transform, from the centre of the first pixel.
fn parse(xml: &str) -> Option<Georeference> {
    // 1. the grid's values
    let mut reader = quick_xml::Reader::from_str(xml);
    // an empty element as a start and an end, so that it is on the path, too
    reader.config_mut().expand_empty_elements = true;
    // the local names of the open elements, and how many of them are the grid and its parents
    let mut path: Vec<Vec<u8>> = Vec::new();
    let mut grid_depth: Option<usize> = None;
    let mut grid_read = false;
    let (mut point_srs, mut envelope_srs, mut grid_srs) = (None, None, None);
    let mut origin: Option<[f64; 2]> = None;
    let mut vectors: Vec<[f64; 2]> = Vec::new();
    let mut axes: Vec<String> = Vec::new();
    let mut text_of: Option<GridText> = None;
    loop {
        match reader.read_event().ok()? {
            Event::Start(element) => {
                path.push(element.local_name().as_ref().to_vec());
                // the path below the grid
                let in_grid: Option<Vec<&[u8]>> =
                    grid_depth.map(|depth| path[depth..].iter().map(Vec::as_slice).collect());
                text_of = match in_grid.as_deref() {
                    Some([b"axisName"]) => Some(GridText::AxisName),
                    Some([b"offsetVector"]) if vectors.len() < 2 => Some(GridText::OffsetVector),
                    Some([b"origin", b"Point"]) => {
                        point_srs = point_srs.or(Some(srs_name(&element)));
                        None
                    }
                    Some([b"origin", b"Point", b"pos"]) => Some(GridText::Pos),
                    Some(_) => None,
                    None => {
                        if !grid_read && path.last().is_some_and(|name| name == b"RectifiedGrid") {
                            grid_depth = Some(path.len());
                            grid_srs = srs_name(&element);
                        } else if path == [&b"FeatureCollection"[..], b"boundedBy", b"Envelope"] {
                            envelope_srs = envelope_srs.or(Some(srs_name(&element)));
                        }
                        None
                    }
                };
            }
            Event::Text(text) => {
                let Some(of) = text_of.take() else { continue };
                let text = text.decode().ok()?;
                match of {
                    GridText::AxisName => axes.push(text.trim().to_ascii_lowercase()),
                    GridText::Pos => origin = origin.or(Some(pair(&text)?)),
                    GridText::OffsetVector => vectors.push(pair(&text)?),
                }
            }
            Event::End(_) => {
                text_of = None;
                if grid_depth == Some(path.len()) {
                    (grid_depth, grid_read) = (None, true);
                }
                path.pop();
            }
            // GDAL parses the whole document
            Event::Eof => break,
            _ => text_of = None,
        }
    }

    // 2. the vectors and the CRS
    let (mut origin, [mut x, mut y]) = (origin?, <[[f64; 2]; 2]>::try_from(vectors).ok()?);
    // GDAL takes the first `Point` and the first `Envelope`, with a name or without
    let srs = point_srs
        .flatten()
        .or(envelope_srs.flatten())
        .or(grid_srs)?;
    let epsg = epsg(&srs)?;

    // 3. GDAL does not swap where the first axis is named east or longitude and the second north
    // or latitude (`gdaljp2metadata.cpp`)
    let named = |axis: Option<&String>, prefixes: [&str; 2]| {
        axis.is_some_and(|axis| prefixes.iter().any(|prefix| axis.starts_with(prefix)))
    };
    let east_north = named(axes.first(), ["east", "long"]) && named(axes.get(1), ["north", "lat"]);
    match CrsBounds::lookup(Authority::Epsg, epsg)?.axis_order? {
        AxisOrder::EastNorth => {}
        AxisOrder::NorthEast if east_north => {}
        AxisOrder::NorthEast if srs.starts_with("urn:ogc:def:crs:EPSG:") => {
            for pair in [&mut origin, &mut x, &mut y] {
                pair.swap(0, 1);
            }
        }
        AxisOrder::NorthEast => return None,
    }

    // 4. the geo transform
    Some(Georeference {
        geo_transform: [
            origin[0] - f64::midpoint(x[0], y[0]),
            x[0],
            y[0],
            origin[1] - f64::midpoint(x[1], y[1]),
            x[1],
            y[1],
        ],
        epsg: Some(epsg),
    })
}

/// Two numbers separated by white space.
fn pair(text: &str) -> Option<[f64; 2]> {
    // correctly rounded; GDAL's `OGRFastAtof` can be one ulp off for long fractions
    let mut numbers = text.split_whitespace().map(str::parse::<f64>);
    let pair = [numbers.next()?.ok()?, numbers.next()?.ok()?];
    numbers.next().is_none().then_some(pair)
}

/// The EPSG code in a CRS name like `urn:ogc:def:crs:EPSG::32632` or `EPSG:32632`.
fn epsg(srs_name: &str) -> Option<u32> {
    let (authority, code) = srs_name.rsplit_once(':')?;
    let is_epsg = authority.to_ascii_uppercase().contains("EPSG");
    code.parse().ok().filter(|_| is_epsg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use gdal::raster::{Buffer, RasterCreationOptions};
    use gdal::spatial_ref::SpatialRef;
    use gdal::{Dataset, DriverManager};

    /// A JP2 file of 64 by 64 pixels written by GDAL with `geo_transform` in `epsg`, with
    /// GMLJP2 and without `GeoJP2` unless `options` say otherwise.
    fn write(
        dir: &std::path::Path,
        epsg: u32,
        geo_transform: [f64; 6],
        options: &[&str],
    ) -> Vec<u8> {
        let mut dataset = DriverManager::get_driver_by_name("MEM")
            .unwrap()
            .create_with_band_type::<u8, _>("", 64, 64, 1)
            .unwrap();
        dataset.set_geo_transform(&geo_transform).unwrap();
        dataset
            .set_spatial_ref(&SpatialRef::from_epsg(epsg).unwrap())
            .unwrap();
        dataset
            .rasterband(1)
            .unwrap()
            .write(
                (0, 0),
                (64, 64),
                &mut Buffer::new((64, 64), vec![7_u8; 64 * 64]),
            )
            .unwrap();
        let path = dir.join(format!("{epsg}.jp2"));
        let options = RasterCreationOptions::from_iter(
            // GDAL takes the first value of an option
            options
                .iter()
                .chain(&["GMLJP2=YES", "GeoJP2=NO"])
                .map(|o| (*o).to_string()),
        );
        dataset
            .create_copy(
                &DriverManager::get_driver_by_name("JP2OpenJPEG").unwrap(),
                &path,
                &options,
            )
            .unwrap();
        std::fs::read(path).unwrap()
    }

    /// A box of `kind` with `content`.
    fn boxed(kind: [u8; 4], content: &[u8]) -> Vec<u8> {
        let length = u32::try_from(content.len() + 8).unwrap().to_be_bytes();
        [&length[..], &kind, content].concat()
    }

    /// A `gml.data` box with `xml` as its root instance.
    fn gml_data_box(xml: &str) -> Vec<u8> {
        labelled_gml_box(b"gml.data", b"gml.root-instance", xml)
    }

    /// [`gml_data_box`] with other labels.
    fn labelled_gml_box(data: &[u8], root_instance: &[u8], xml: &str) -> Vec<u8> {
        let root = [
            boxed(*b"lbl ", root_instance),
            boxed(*b"xml ", xml.as_bytes()),
        ];
        let data = [boxed(*b"lbl ", data), boxed(*b"asoc", &root.concat())];
        boxed(*b"asoc", &data.concat())
    }

    /// A `RectifiedGrid` in EPSG:32632 that is read here.
    const UTM_GRID: &str = r#"<gml:RectifiedGrid xmlns:gml="http://www.opengis.net/gml">
        <gml:origin><gml:Point srsName="urn:ogc:def:crs:EPSG::32632"><gml:pos>399965 5900035</gml:pos>
        </gml:Point></gml:origin><gml:offsetVector>10 0</gml:offsetVector>
        <gml:offsetVector>0 -10</gml:offsetVector></gml:RectifiedGrid>"#;

    /// GDAL compares labels as C strings, up to the first NUL, and in any case.
    #[test]
    fn it_reads_labels_as_gdal_does() {
        for (data, root_instance) in [
            (&b"gml.data"[..], &b"gml.root-instance"[..]),
            (b"GML.DATA", b"GML.Root-Instance"),
            (b"gml.data\0", b"gml.root-instance\0"),
            (b"gml.data\0\0", b"gml.root-instance\0junk"),
        ] {
            let file = labelled_gml_box(data, root_instance, UTM_GRID);
            assert!(
                matches!(georeference("test", &file, &[]), Ok(Some(_))),
                "{data:?} {root_instance:?}"
            );
        }
        let other = labelled_gml_box(b"gml.dat", b"gml.root-instance", UTM_GRID);
        assert_eq!(georeference("test", &other, &[]), Ok(None), "another label");
    }

    /// The boxes after the codestream count, the codestream's own bytes not. `MSIG` and JUMBF
    /// boxes are skipped.
    #[test]
    fn it_reads_the_boxes_around_the_codestream() {
        let gml = gml_data_box(UTM_GRID);
        let utm = georeference("test", &gml, &[]).unwrap();
        assert!(utm.is_some());
        assert_eq!(
            georeference("test", &[], &gml),
            Ok(utm),
            "after the codestream"
        );
        let codestream = boxed(*b"jp2c", &[0xff, 0x4f]);
        assert_eq!(
            georeference("test", &[codestream, gml.clone()].concat(), &[]),
            Ok(None)
        );
        let msig = boxed(*b"uuid", &[&MSIG[..], b"MSIG/"].concat());
        let jumbf = boxed(*b"jumb", &[]);
        let file = [msig.clone(), jumbf, msig, gml].concat();
        assert_eq!(georeference("test", &file, &[]), Ok(utm));
    }

    /// UTM zones and Web Mercator list easting first; the others northing or latitude. Of GMLJP2
    /// and `GeoJP2`, `GeoJP2` goes first.
    #[test]
    fn it_reads_the_georeference_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        for (epsg, geo_transform) in [
            (32632, [399_960.0, 10.0, 0.0, 5_900_040.0, 0.0, -10.0]),
            (32733, [600_000.0, 20.0, 0.0, 8_000_020.0, 0.0, -20.0]),
            (32601, [166_021.4, 60.0, 0.0, 9_329_005.2, 0.0, -60.0]),
            (3857, [1_000_000.0, 30.0, 0.0, 6_000_000.0, 0.0, -30.0]),
            (4326, [-10.0, 0.1, 0.0, 80.0, 0.0, -0.05]),
            (3035, [4_000_000.0, 100.0, 0.0, 3_000_000.0, 0.0, -50.0]),
            (31467, [3_400_000.0, 25.0, 0.0, 5_800_000.0, 0.0, -20.0]),
            // rotated: the vectors have both parts
            (32632, [399_960.0, 10.0, 2.0, 5_900_040.0, 3.0, -10.0]),
            (3035, [4_000_000.0, 100.0, 7.0, 3_000_000.0, 3.0, -50.0]),
        ] {
            for boxes in [&[][..], &["GeoJP2=NO"], &["GMLJP2=NO", "GeoJP2=YES"]] {
                let file = write(dir.path(), epsg, geo_transform, boxes);
                let gdal = Dataset::open(dir.path().join(format!("{epsg}.jp2"))).unwrap();
                assert_eq!(
                    georeference("test", &file, &[]),
                    Ok(Some(Georeference {
                        geo_transform: gdal.geo_transform().unwrap(),
                        epsg: Some(epsg),
                    })),
                    "EPSG:{epsg} {boxes:?}"
                );
            }
            let gdal = Dataset::open(dir.path().join(format!("{epsg}.jp2"))).unwrap();
            // GDAL itself does not read a rotation as it wrote it
            if geo_transform[2] == 0.0 {
                assert_eq!(gdal.geo_transform().unwrap(), geo_transform, "EPSG:{epsg}");
            }
        }
    }

    #[test]
    fn it_reports_what_it_does_not_read() {
        let grid = |srs: &str, axes: &str| {
            format!(
                r#"<gml:RectifiedGrid xmlns:gml="http://www.opengis.net/gml">{axes}
                <gml:origin><gml:Point srsName="{srs}"><gml:pos>80 -10</gml:pos></gml:Point>
                </gml:origin><gml:offsetVector>0 0.1</gml:offsetVector>
                <gml:offsetVector>-0.1 0</gml:offsetVector></gml:RectifiedGrid>"#
            )
        };
        let urn = "urn:ogc:def:crs:EPSG::4326";
        assert!(parse(&grid(urn, "")).is_some());
        assert_eq!(
            parse(&grid("EPSG:4326", "")),
            None,
            "northing first, no URN"
        );
        assert_eq!(
            parse(&grid("urn:ogc:def:crs:EPSG::2046", "")),
            None,
            "unknown axes"
        );
        assert_eq!(
            parse(&grid("urn:ogc:def:crs:EPSG::99999", "")),
            None,
            "unknown CRS"
        );

        let read = gml_data_box(&grid(urn, ""));
        assert!(
            matches!(georeference("test", &read, &[]), Ok(Some(_))),
            "a GMLJP2 box read"
        );
        let unknown_crs = grid("urn:ogc:def:crs:EPSG::99999", "");
        let gml_data = gml_data_box(&unknown_crs);
        assert!(
            georeference("test", &gml_data, &[]).is_err(),
            "a GMLJP2 box not read"
        );
        assert_eq!(
            georeference("test", b"\x00\x00\x00\x0cjP  \r\n\x87\n", &[]),
            Ok(None),
            "no GML"
        );
    }

    /// GDAL reads the offset vectors in another order where the GML says so in a comment: not
    /// read here, so the GDAL workers give the georeference.
    #[test]
    fn it_does_not_read_the_alternate_offset_vector_order() {
        let xml = UTM_GRID.replace(
            "<gml:offsetVector>",
            "<!-- GDAL_JP2K_ALT_OFFSETVECTOR_ORDER=TRUE --><gml:offsetVector>",
        );
        assert!(georeference("test", &gml_data_box(&xml), &[]).is_err());
    }

    /// GDAL swaps the numbers of a CRS that lists latitude first unless the grid's first axis is
    /// named east or longitude and its second north or latitude. The GML box is put after the
    /// codestream of a file without a georeference of its own, which GDAL reads too.
    #[test]
    fn it_reads_named_axes_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        // latitude first, as EPSG:4326 lists it, and longitude first
        let (lat_long, long_lat) = (["80 -10", "0 0.1", "-0.1 0"], ["-10 80", "0.1 0", "0 -0.1"]);
        for (axes, [origin, x, y]) in [
            (&["Lat", "Long"][..], lat_long),
            (&["Long", "Lat"], long_lat),
            (&["Easting", "Northing"], long_lat),
            (&["Easting"], lat_long),
            (&["Lat", "Easting"], lat_long),
        ] {
            let axes = axes
                .iter()
                .map(|axis| ["<gml:axisName>", axis, "</gml:axisName>"].concat())
                .collect::<String>();
            let xml = format!(
                r#"<gml:RectifiedGrid xmlns:gml="http://www.opengis.net/gml" dimension="2">
                {axes}<gml:origin><gml:Point srsName="urn:ogc:def:crs:EPSG::4326">
                <gml:pos>{origin}</gml:pos></gml:Point></gml:origin>
                <gml:offsetVector>{x}</gml:offsetVector><gml:offsetVector>{y}</gml:offsetVector>
                </gml:RectifiedGrid>"#
            );
            let (file, gml, gdal) = after_the_codestream(dir.path(), &xml);
            assert_eq!(georeference("test", &file, &gml), Ok(Some(gdal)), "{axes}");
            assert_eq!(gdal.epsg, Some(4326), "{axes}");
        }
    }

    /// A file without a georeference of its own and `xml` in a GML box after its codestream, as
    /// file and box, and the georeference GDAL reads from them.
    fn after_the_codestream(dir: &std::path::Path, xml: &str) -> (Vec<u8>, Vec<u8>, Georeference) {
        let file = write(
            dir,
            4326,
            [0.0, 1.0, 0.0, 0.0, 0.0, -1.0],
            &["GMLJP2=NO", "GeoJP2=NO"],
        );
        let path = dir.join("4326.jp2");
        // a georeference that GDAL could not write into the file
        let _ = std::fs::remove_file(dir.join("4326.jp2.aux.xml"));
        let gml = gml_data_box(xml);
        std::fs::write(&path, [&file[..], &gml].concat()).unwrap();
        let gdal = Dataset::open(&path).unwrap();
        let epsg = gdal.spatial_ref().unwrap().auth_code().unwrap();
        let georeference = Georeference {
            geo_transform: gdal.geo_transform().unwrap(),
            epsg: Some(u32::try_from(epsg).unwrap()),
        };
        (file, gml, georeference)
    }

    /// GDAL takes the origin and the offset vectors of the grid only, and the CRS of the origin's
    /// point, else of the root's envelope, else of the grid: not the CRS or a `pos` of an envelope
    /// before the grid.
    #[test]
    fn it_takes_the_crs_and_the_origin_in_gdals_order() {
        let dir = tempfile::tempdir().unwrap();
        let utm = "urn:ogc:def:crs:EPSG::32632";
        let wgs84 = "urn:ogc:def:crs:EPSG::4326";
        let corners =
            "<gml:lowerCorner>50 8</gml:lowerCorner><gml:upperCorner>51 9</gml:upperCorner>";
        // GML 3.0
        let positions = "<gml:pos>50 8</gml:pos><gml:pos>51 9</gml:pos>";
        let srs = |name: &str| format!(r#" srsName="{name}""#);
        for (envelope, point, grid) in [
            (
                format!("<gml:Envelope{}>{corners}</gml:Envelope>", srs(wgs84)),
                srs(utm),
                String::new(),
            ),
            (
                format!("<gml:Envelope{}>{positions}</gml:Envelope>", srs(utm)),
                String::new(),
                srs(wgs84),
            ),
            (
                format!("<gml:Envelope>{positions}</gml:Envelope>"),
                String::new(),
                srs(utm),
            ),
        ] {
            let xml = format!(
                r#"<gml:FeatureCollection xmlns:gml="http://www.opengis.net/gml">
                <gml:boundedBy>{envelope}</gml:boundedBy><gml:featureMember>
                <gml:RectifiedGrid dimension="2"{grid}><gml:origin><gml:Point{point}>
                <gml:pos>399965 5900035</gml:pos></gml:Point></gml:origin>
                <gml:offsetVector>10 0</gml:offsetVector><gml:offsetVector>0 -10</gml:offsetVector>
                </gml:RectifiedGrid></gml:featureMember></gml:FeatureCollection>"#
            );
            let (file, gml, gdal) = after_the_codestream(dir.path(), &xml);
            assert_eq!(georeference("test", &file, &gml), Ok(Some(gdal)), "{xml}");
            assert_eq!(
                gdal,
                Georeference {
                    geo_transform: [399_960.0, 10.0, 0.0, 5_900_040.0, 0.0, -10.0],
                    epsg: Some(32632),
                },
                "{xml}"
            );
        }
    }

    /// Numbers with long fractions are parsed correctly rounded, not as GDAL parses them: its
    /// `OGRFastAtof` reads the origin `4895767.000000000000000` of this file one unit in the last
    /// place too large.
    #[test]
    fn it_parses_long_fractions_correctly_rounded_where_gdal_is_off() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "test_data/gdal_autotest/files/gdrivers/data/jpeg2000/\
             gmljp2_epsg3035_easting_northing.jp2",
        );
        let file = std::fs::read(&path).unwrap();
        let ours = georeference("test", &file, &[]).unwrap().unwrap();
        // its GML: the centre of the first pixel at 4895767 2296945, offset vectors 2 0 and 0 -2,
        // axes named easting and northing, so not swapped
        assert_eq!(
            ours,
            Georeference {
                geo_transform: [4_895_766.0, 2.0, 0.0, 2_296_946.0, 0.0, -2.0],
                epsg: Some(3035),
            }
        );
        let gdal = Dataset::open(&path).unwrap().geo_transform().unwrap();
        let off = (gdal[0] - ours.geo_transform[0]).abs();
        assert!(off > 0.0 && off < 1e-6, "GDAL's origin x {}", gdal[0]);
        assert_eq!(gdal[1..], ours.geo_transform[1..]);
    }

    /// The header of Sentinel-2's GMLJP2, which numbers its pixels from 1.
    #[test]
    fn it_reads_the_georeference_of_sentinel_2() {
        let xml = r#"<gml:FeatureCollection xmlns:gml="http://www.opengis.net/gml">
          <gml:featureMember><gml:FeatureCollection><gml:featureMember>
            <gml:RectifiedGridCoverage dimension="2" gml:id="RGC0001">
              <gml:rectifiedGridDomain><gml:RectifiedGrid dimension="2">
                <gml:limits><gml:GridEnvelope>
                  <gml:low>1 1</gml:low><gml:high>10980 10980</gml:high>
                </gml:GridEnvelope></gml:limits>
                <gml:axisName>x</gml:axisName><gml:axisName>y</gml:axisName>
                <gml:origin>
                  <gml:Point gml:id="P0001" srsName="urn:ogc:def:crs:EPSG::32630">
                    <gml:pos>399965 5900035</gml:pos>
                  </gml:Point>
                </gml:origin>
                <gml:offsetVector srsName="urn:ogc:def:crs:EPSG::32630">10 0</gml:offsetVector>
                <gml:offsetVector srsName="urn:ogc:def:crs:EPSG::32630">0 -10</gml:offsetVector>
              </gml:RectifiedGrid></gml:rectifiedGridDomain>
            </gml:RectifiedGridCoverage>
          </gml:featureMember></gml:FeatureCollection></gml:featureMember>
        </gml:FeatureCollection>"#;
        // GDAL's geo transform of the benches' B02.jp2, whose box this is
        assert_eq!(
            parse(xml),
            Some(Georeference {
                geo_transform: [399_960.0, 10.0, 0.0, 5_900_040.0, 0.0, -10.0],
                epsg: Some(32630),
            })
        );
    }
}
