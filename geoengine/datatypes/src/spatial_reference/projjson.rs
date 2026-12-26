//! The parts of a CRS in PROJJSON (<https://proj.org/specifications/projjson.html>) that Geo Engine
//! reads: its name and the axes of its horizontal coordinate system, with their unit.

use crate::spatial_reference::AxisOrder;
use serde::Deserialize;

/// A CRS as PROJ exports it as PROJJSON, see [`crate::spatial_reference::ProjDefinition`].
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProjJsonCrs {
    pub name: String,
    #[serde(default)]
    coordinate_system: Option<ProjJsonCoordinateSystem>,
    /// The CRSs of a `CompoundCRS`, the horizontal one first
    #[serde(default)]
    components: Vec<ProjJsonCrs>,
    /// The CRS of a `BoundCRS`, which adds a transformation to WGS 84 (`+towgs84`)
    #[serde(default)]
    source_crs: Option<Box<ProjJsonCrs>>,
    #[serde(default)]
    datum: Option<ProjJsonDatum>,
    #[serde(default)]
    datum_ensemble: Option<ProjJsonDatum>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct ProjJsonCoordinateSystem {
    #[serde(default)]
    axis: Vec<ProjJsonAxis>,
}

/// An axis of a coordinate system
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct ProjJsonAxis {
    pub name: String,
    /// e.g., `east`, `north`, `south` or `up`
    pub direction: String,
    #[serde(default)]
    unit: Option<ProjJsonUnit>,
}

/// A unit: the well-known ones by name, all others with their factor to meters or radians
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
enum ProjJsonUnit {
    Name(String),
    Unit {
        #[serde(rename = "type")]
        unit_type: String,
        conversion_factor: f64,
    },
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct ProjJsonDatum {
    #[serde(default)]
    ellipsoid: Option<ProjJsonEllipsoid>,
}

/// An ellipsoid, or a sphere with a radius, in meters
#[derive(Debug, Clone, PartialEq, Deserialize)]
struct ProjJsonEllipsoid {
    #[serde(default)]
    semi_major_axis: Option<ProjJsonLength>,
    #[serde(default)]
    radius: Option<ProjJsonLength>,
}

/// A length in meters, or a value with its unit
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
enum ProjJsonLength {
    Meters(f64),
    WithUnit { value: f64, unit: ProjJsonUnit },
}

/// The unit of an axis
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ProjJsonUnitKind {
    /// A length, with its meters per unit
    Linear(f64),
    /// An angle, with its radians per unit
    Angular(f64),
}

impl ProjJsonCrs {
    /// The CRS whose coordinate system has the horizontal axes: the first component of a
    /// `CompoundCRS`, the source of a `BoundCRS`, else the CRS itself.
    fn horizontal(&self) -> &Self {
        if let Some(first) = self.components.first() {
            return first.horizontal();
        }
        if let Some(source) = &self.source_crs {
            return source.horizontal();
        }
        self
    }

    /// The axes of the horizontal coordinate system
    pub fn axes(&self) -> &[ProjJsonAxis] {
        self.horizontal()
            .coordinate_system
            .as_ref()
            .map_or(&[], |cs| cs.axis.as_slice())
    }

    /// The order of the first two axes, if they point east and north
    pub fn axis_order(&self) -> Option<AxisOrder> {
        match self.axes() {
            [first, second, ..] => match (first.direction.as_str(), second.direction.as_str()) {
                ("east", "north") => Some(AxisOrder::EastNorth),
                ("north", "east") => Some(AxisOrder::NorthEast),
                _ => None,
            },
            _ => None,
        }
    }

    /// The unit of the first axis
    pub fn unit(&self) -> Option<ProjJsonUnitKind> {
        self.axes().first()?.unit.as_ref()?.kind()
    }

    /// How many meters one unit of the first axis is. Geographic CRSs measure angles, so their
    /// meters per unit are taken along the equator.
    pub fn meters_per_unit(&self) -> Option<f64> {
        match self.unit()? {
            ProjJsonUnitKind::Linear(meters) => Some(meters),
            ProjJsonUnitKind::Angular(radians) => Some(radians * self.semi_major_axis()?),
        }
    }

    /// The equatorial radius of the ellipsoid of the horizontal CRS, in meters
    fn semi_major_axis(&self) -> Option<f64> {
        let horizontal = self.horizontal();
        let ellipsoid = horizontal
            .datum
            .as_ref()
            .or(horizontal.datum_ensemble.as_ref())?
            .ellipsoid
            .as_ref()?;
        ellipsoid
            .semi_major_axis
            .as_ref()
            .or(ellipsoid.radius.as_ref())?
            .meters()
    }
}

impl ProjJsonUnit {
    fn kind(&self) -> Option<ProjJsonUnitKind> {
        match self {
            Self::Name(name) => match name.as_str() {
                "metre" => Some(ProjJsonUnitKind::Linear(1.)),
                "degree" => Some(ProjJsonUnitKind::Angular(std::f64::consts::PI / 180.)),
                _ => None,
            },
            Self::Unit {
                unit_type,
                conversion_factor,
            } => match unit_type.as_str() {
                "LinearUnit" => Some(ProjJsonUnitKind::Linear(*conversion_factor)),
                "AngularUnit" => Some(ProjJsonUnitKind::Angular(*conversion_factor)),
                _ => None,
            },
        }
    }
}

impl ProjJsonLength {
    fn meters(&self) -> Option<f64> {
        match self {
            Self::Meters(meters) => Some(*meters),
            Self::WithUnit { value, unit } => match unit.kind()? {
                ProjJsonUnitKind::Linear(meters) => Some(value * meters),
                ProjJsonUnitKind::Angular(_) => None,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use float_cmp::assert_approx_eq;
    use serde_json::json;

    fn crs(json: serde_json::Value) -> ProjJsonCrs {
        serde_json::from_value(json).unwrap()
    }

    fn axis(direction: &str, unit: &serde_json::Value) -> serde_json::Value {
        json!({"name": direction, "abbreviation": "", "direction": direction, "unit": unit})
    }

    #[test]
    fn it_reads_a_geographic_crs() {
        let wgs84 = crs(json!({
            "type": "GeographicCRS",
            "name": "WGS 84",
            "datum_ensemble": {"ellipsoid": {"semi_major_axis": 6_378_137, "inverse_flattening": 298.257}},
            "coordinate_system": {"axis": [axis("north", &json!("degree")), axis("east", &json!("degree"))]}
        }));
        assert_eq!(wgs84.axis_order(), Some(AxisOrder::NorthEast));
        assert_approx_eq!(
            f64,
            wgs84.meters_per_unit().unwrap(),
            111_319.490_793_273_57
        );
    }

    #[test]
    fn it_reads_units_with_a_conversion_factor() {
        let feet = json!({"type": "LinearUnit", "name": "US survey foot", "conversion_factor": 0.304_800_609_601_219});
        let new_york = crs(json!({
            "type": "ProjectedCRS",
            "name": "NAD83 / New York Long Island (ftUS)",
            "coordinate_system": {"axis": [axis("east", &feet), axis("north", &feet)]}
        }));
        assert_eq!(new_york.axis_order(), Some(AxisOrder::EastNorth));
        assert_eq!(new_york.meters_per_unit(), Some(0.304_800_609_601_219));

        let grad = json!({"type": "AngularUnit", "name": "grad", "conversion_factor": 0.015_707_963_267_948_9});
        let paris = crs(json!({
            "type": "GeographicCRS",
            "name": "NTF (Paris)",
            "datum": {"ellipsoid": {"semi_major_axis": 6_378_249.2, "semi_minor_axis": 6_356_515}},
            "coordinate_system": {"axis": [axis("north", &grad), axis("east", &grad)]}
        }));
        assert_approx_eq!(
            f64,
            paris.meters_per_unit().unwrap(),
            0.015_707_963_267_948_9 * 6_378_249.2
        );
    }

    #[test]
    fn it_reads_the_horizontal_crs_of_compound_and_bound_crss() {
        let utm = json!({
            "type": "ProjectedCRS",
            "name": "ETRS89 / UTM zone 32N",
            "coordinate_system": {"axis": [axis("east", &json!("metre")), axis("north", &json!("metre"))]}
        });
        let compound = crs(json!({
            "type": "CompoundCRS",
            "name": "ETRS89 / UTM zone 32N + DHHN92 height",
            "components": [utm, {
                "type": "VerticalCRS",
                "name": "DHHN92 height",
                "coordinate_system": {"axis": [axis("up", &json!("metre"))]}
            }]
        }));
        assert_eq!(compound.axis_order(), Some(AxisOrder::EastNorth));
        assert_eq!(compound.meters_per_unit(), Some(1.));

        let bound = crs(json!({
            "type": "BoundCRS",
            "name": "unknown",
            "source_crs": {
                "type": "GeographicCRS",
                "name": "unknown",
                "datum": {"ellipsoid": {"name": "Sphere", "radius": 6_371_008.771_4}},
                "coordinate_system": {"axis": [axis("east", &json!("degree")), axis("north", &json!("degree"))]}
            }
        }));
        assert_eq!(bound.axis_order(), Some(AxisOrder::EastNorth));
        assert_approx_eq!(
            f64,
            bound.meters_per_unit().unwrap(),
            6_371_008.771_4 * std::f64::consts::PI / 180.
        );
    }

    #[test]
    fn it_has_no_axis_order_for_other_directions() {
        let polar = crs(json!({
            "type": "ProjectedCRS",
            "name": "WGS 84 / NSIDC Sea Ice Polar Stereographic North",
            "coordinate_system": {"axis": [axis("south", &json!("metre")), axis("south", &json!("metre"))]}
        }));
        assert_eq!(polar.axis_order(), None);
        assert_eq!(polar.meters_per_unit(), Some(1.));
    }
}
