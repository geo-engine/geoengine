//! The georeference of a JP2 file from its `GeoJP2`, GMLJP2 or `MSIG` box, as GDAL reports it
//! (`gdaljp2metadata.cpp`): the first of them in this order that GDAL reads, in the boxes before and
//! after the codestream and in JUMBF boxes.
//!
//! A `GeoJP2` box holds a tiny `GeoTIFF` (`geojp2`). An `MSIG` box is a world file, without a
//! CRS.
//!
//! The GMLJP2 box is an `asoc` box labelled `gml.data`, holding an `asoc` box labelled
//! `gml.root-instance` with an `xml ` box: a GML `RectifiedGrid` with an origin and two offset
//! vectors in a CRS (`srsName`). Like GDAL, the origin is taken as the centre of the first pixel,
//! so the geo transform starts half a pixel before it.
//!
//! A CRS that lists northing or latitude first has its numbers in that order, and GDAL swaps
//! them; which CRS does is taken from the EPSG registry of `crs-constants`.
//!
//! A georeference that is not read here is left to GDAL: a CRS without an EPSG code, ground
//! control points, a GMLJP2 CRS not in that registry, one that lists northing first but is named
//! in another form than `urn:ogc:def:crs:EPSG:…` or names its axes by direction (GDAL then swaps
//! by other rules).

use crs_constants::{AxisOrder, EpsgBounds};
use quick_xml::events::Event;

/// The geo transform and EPSG code of a file; no code if it has no CRS (`MSIG`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Georeference {
    pub geo_transform: [f64; 6],
    pub epsg: Option<u32>,
}

/// The box type of `uuid` boxes and the UUIDs of `GeoJP2` and `MSIG` (a world file), which
/// GDAL reads besides GMLJP2 (`gdaljp2metadata.cpp`).
const UUID: &[u8; 4] = b"uuid";
const GEOJP2: [u8; 16] = [
    0xb1, 0x4b, 0xf8, 0xbd, 0x08, 0x3d, 0x4b, 0x43, 0xa5, 0xae, 0x8c, 0xd7, 0xd5, 0xa6, 0xce, 0x03,
];
const MSIG: [u8; 16] = [
    0x96, 0xa9, 0xf1, 0xf1, 0xdc, 0x98, 0x40, 0x2d, 0xa7, 0xae, 0xd6, 0x8e, 0x34, 0x45, 0x18, 0x09,
];

/// The georeference in the boxes of a file: `head` is the file from offset 0 up to at least its
/// codestream box, `tail` the boxes after it. `None` if the file has none, `Err` with the reason
/// if it has one that is not read here.
pub fn georeference(head: &[u8], tail: &[u8]) -> Result<Option<Georeference>, &'static str> {
    let top = boxes(head)
        .take_while(|(kind, _)| *kind != b"jp2c")
        .chain(boxes(tail));
    let (mut geojp2, mut msig, mut gml, mut xml) = (Vec::new(), None, false, None);
    for (kind, content) in with_jumbf_children(top) {
        let uuid =
            |id: &[u8; 16]| (kind == UUID && content.get(..16) == Some(id)).then(|| &content[16..]);
        if let Some(tiff) = uuid(&GEOJP2) {
            geojp2.push(tiff);
        } else if let Some(data) = uuid(&MSIG) {
            // GDAL keeps the first one that holds a world file
            if data.len() >= 70 && data.starts_with(b"MSIG/") {
                msig = msig.or(Some(data));
            }
        } else if kind == b"asoc" && labelled(content, b"gml.data") {
            gml = true;
            xml = xml.or_else(|| gml_root_instance(content));
        }
    }
    if let Some(georeference) = super::geojp2::georeference(&geojp2)? {
        return Ok(Some(georeference));
    }
    if gml {
        return xml
            .and_then(|xml| parse(std::str::from_utf8(xml).ok()?))
            .map(Some)
            .ok_or("a GMLJP2 georeference that is not read here");
    }
    Ok(msig.map(from_msig))
}

/// The boxes of `top` with the children of JUMBF boxes in their place, as GDAL reads them.
fn with_jumbf_children<'a>(
    top: impl Iterator<Item = (&'a [u8; 4], &'a [u8])>,
) -> Vec<(&'a [u8; 4], &'a [u8])> {
    let mut found = Vec::new();
    for (kind, content) in top {
        if kind != b"jumb" {
            found.push((kind, content));
            continue;
        }
        // a stack, not recursion: JUMBF boxes may nest as deep as the file is long
        let mut stack = vec![boxes(content)];
        while let Some(children) = stack.last_mut() {
            match children.next() {
                Some((b"jumb", content)) => stack.push(boxes(content)),
                Some(child) => found.push(child),
                None => _ = stack.pop(),
            }
        }
    }
    found
}

/// The world file of an `MSIG` box, of the pixels' centres, as GDAL reads it (`ParseMSIG`).
fn from_msig(data: &[u8]) -> Georeference {
    let values = data[22..70].as_chunks::<8>().0;
    // a world file's order: x size, y skew, x skew, y size, x and y of the first pixel's centre
    let world: [f64; 6] = std::array::from_fn(|n| f64::from_le_bytes(values[n]));
    let mut geo_transform = [world[4], world[0], world[2], world[5], world[1], world[3]];
    // GDAL's steps, so that the numbers are the same to the last bit
    geo_transform[0] -= 0.5 * geo_transform[1];
    geo_transform[0] -= 0.5 * geo_transform[2];
    geo_transform[3] -= 0.5 * geo_transform[4];
    geo_transform[3] -= 0.5 * geo_transform[5];
    Georeference {
        geo_transform,
        epsg: None,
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

/// The georeference of the first `RectifiedGrid` of a GMLJP2 document.
fn parse(xml: &str) -> Option<Georeference> {
    let mut reader = quick_xml::Reader::from_str(xml);
    let mut srs: Option<String> = None;
    let mut origin: Option<[f64; 2]> = None;
    let mut vectors: Vec<[f64; 2]> = Vec::new();
    let mut axes: Vec<String> = Vec::new();
    // the element whose text is read next
    let mut text_of: Option<&'static str> = None;
    loop {
        match reader.read_event().ok()? {
            Event::Start(element) => {
                let name = element.local_name();
                if let Ok(Some(attribute)) = element.try_get_attribute("srsName") {
                    srs = srs.or_else(|| String::from_utf8(attribute.value.to_vec()).ok());
                }
                text_of = match name.as_ref() {
                    b"axisName" => Some("axisName"),
                    b"pos" => Some("pos"),
                    b"offsetVector" => Some("offsetVector"),
                    _ => None,
                };
            }
            Event::Text(text) => {
                let Some(of) = text_of.take() else { continue };
                let text = text.decode().ok()?;
                if of == "axisName" {
                    axes.push(text.trim().to_ascii_lowercase());
                    continue;
                }
                let numbers = pair(&text)?;
                if of == "pos" {
                    origin = origin.or(Some(numbers));
                } else {
                    vectors.push(numbers);
                }
            }
            Event::End(element) if element.local_name().as_ref() == b"RectifiedGrid" => break,
            Event::Eof => break,
            _ => text_of = None,
        }
    }
    let (mut origin, [mut x, mut y]) = (origin?, <[[f64; 2]; 2]>::try_from(vectors).ok()?);
    let srs = srs?;
    let epsg = epsg(&srs)?;
    // axes named by their direction say the order themselves, and GDAL follows them
    let named = |prefixes: [&str; 2]| {
        let named = |axis: &String| prefixes.iter().any(|prefix| axis.starts_with(prefix));
        axes.iter().any(named)
    };
    let says_order = named(["east", "long"]) || named(["north", "lat"]);
    match EpsgBounds::from_code(u16::try_from(epsg).ok()?)?.axis_order? {
        AxisOrder::EastNorth => {}
        AxisOrder::NorthEast if srs.starts_with("urn:ogc:def:crs:EPSG:") && !says_order => {
            for pair in [&mut origin, &mut x, &mut y] {
                pair.swap(0, 1);
            }
        }
        AxisOrder::NorthEast => return None,
    }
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
                matches!(georeference(&file, &[]), Ok(Some(_))),
                "{data:?} {root_instance:?}"
            );
        }
        let other = labelled_gml_box(b"gml.dat", b"gml.root-instance", UTM_GRID);
        assert_eq!(georeference(&other, &[]), Ok(None), "another label");
    }

    /// GMLJP2 goes before `MSIG`, whose world file has no CRS; GDAL also finds the boxes in
    /// JUMBF boxes and after the codestream.
    #[test]
    fn it_reads_msig_jumbf_and_boxes_after_the_codestream_as_gdal_does() {
        let gml = gml_data_box(UTM_GRID);
        let utm = georeference(&gml, &[]).unwrap();
        let world: Vec<u8> = [10.0, 0.0, 0.0, -10.0, 399_965.0, 5_900_035.0]
            .iter()
            .flat_map(|value: &f64| value.to_le_bytes())
            .collect();
        let msig = boxed(*b"uuid", &[&MSIG[..], b"MSIG/", &[0; 17], &world].concat());
        assert_eq!(
            georeference(&[msig.clone(), gml.clone()].concat(), &[]),
            Ok(utm)
        );
        assert_eq!(
            georeference(&msig, &[]),
            Ok(Some(Georeference {
                geo_transform: [399_960.0, 10.0, 0.0, 5_900_040.0, 0.0, -10.0],
                epsg: None,
            }))
        );
        let nested = boxed(*b"jumb", &boxed(*b"jumb", &gml));
        assert_eq!(georeference(&nested, &[]), Ok(utm), "JUMBF");
        assert_eq!(georeference(&[], &gml), Ok(utm), "after the codestream");
        let codestream = boxed(*b"jp2c", &[0xff, 0x4f]);
        assert_eq!(
            georeference(&[codestream, gml].concat(), &[]),
            Ok(None),
            "the codestream's own bytes"
        );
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
            for boxes in [&[][..], &["GeoJP2=YES"], &["GMLJP2=NO", "GeoJP2=YES"]] {
                let file = write(dir.path(), epsg, geo_transform, boxes);
                let gdal = Dataset::open(dir.path().join(format!("{epsg}.jp2"))).unwrap();
                assert_eq!(
                    georeference(&file, &[]),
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
    fn it_leaves_what_it_does_not_know_to_gdal() {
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
        let named = "<gml:axisName>Easting</gml:axisName>";
        assert_eq!(parse(&grid(urn, named)), None, "northing first, named axes");
        assert_eq!(
            parse(&grid("EPSG:4326", "")),
            None,
            "northing first, no URN"
        );
        assert_eq!(
            parse(&grid("urn:ogc:def:crs:EPSG::2263", "")),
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
            matches!(georeference(&read, &[]), Ok(Some(_))),
            "a GMLJP2 box read"
        );
        let unknown_crs = grid("urn:ogc:def:crs:EPSG::99999", "");
        let gml_data = gml_data_box(&unknown_crs);
        assert!(
            georeference(&gml_data, &[]).is_err(),
            "a GMLJP2 box not read"
        );
        assert_eq!(
            georeference(b"\x00\x00\x00\x0cjP  \r\n\x87\n", &[]),
            Ok(None),
            "no GML"
        );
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
