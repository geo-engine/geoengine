use proj::Proj;
use proj_sys::{
    PJ, PJ_CONTEXT, PJ_COORDINATE_SYSTEM_TYPE_PJ_CS_TYPE_ELLIPSOIDAL,
    PJ_PROJ_STRING_TYPE_PJ_PROJ_4, PJ_TYPE_PJ_TYPE_BOUND_CRS, PJ_TYPE_PJ_TYPE_COMPOUND_CRS,
    proj_as_proj_string, proj_as_projjson, proj_context_create, proj_context_destroy, proj_create,
    proj_crs_get_coordinate_system, proj_crs_get_sub_crs, proj_cs_get_axis_info, proj_cs_get_type,
    proj_destroy, proj_ellipsoid_get_parameters, proj_get_ellipsoid, proj_get_source_crs,
    proj_get_type,
};
use std::ffi::CString;
use std::ptr::null_mut;
use tracing::instrument;

use crate::{
    error::{self, BoxedResultExt},
    operations::reproject::Reproject,
    primitives::{AxisAlignedRectangle, BoundingBox2D, Coordinate2D},
    spatial_reference::{
        AxisOrder, CoordinateProjection, CrsMetadata, CrsMetadataLookup, SpatialReference,
    },
    util::{PositiveFiniteF64, Result},
};

/// A coordinate projector backed by the PROJ library (via the `proj` crate),
/// using its well-known-CRS pipeline for the given pair of spatial references.
/// This is the most feature-complete backend: it supports every CRS pair that
/// PROJ's database knows.
pub struct ProjCoordinateProjector {
    /// The CRS coordinates are projected from.
    pub from: SpatialReference,
    /// The CRS coordinates are projected to.
    pub to: SpatialReference,
    p: Proj,
}

impl CoordinateProjection for ProjCoordinateProjector {
    #[instrument]
    fn from_known_srs(from: SpatialReference, to: SpatialReference) -> Result<Self> {
        let p = Proj::new_known_crs(&from.srs_string(), &to.srs_string(), None)
            .map_err(|_| error::Error::NoCoordinateProjector { from, to })?;

        Ok(ProjCoordinateProjector { from, to, p })
    }

    #[instrument(skip(self))]
    fn project_coordinate(&self, c: Coordinate2D) -> Result<Coordinate2D> {
        self.p.convert(c).map_err(Into::into)
    }

    #[instrument(skip_all)]
    fn project_coordinates<A: AsRef<[Coordinate2D]>>(
        &self,
        coords: A,
    ) -> Result<Vec<Coordinate2D>> {
        let c_ref = coords.as_ref();

        let mut cc = Vec::from(c_ref);
        self.p.convert_array(&mut cc)?;

        Ok(cc)
    }

    fn source_srs(&self) -> SpatialReference {
        self.from
    }

    fn target_srs(&self) -> SpatialReference {
        self.to
    }
}

impl ProjCoordinateProjector {
    // TODO: this uses the project bounds method of proj, which might produce other results then our current implementation.
    fn _project_bounds<B: AxisAlignedRectangle>(&self, bounds: B) -> Result<B> {
        let start_time: std::time::Instant = std::time::Instant::now();

        let x = self.p.transform_bounds(
            bounds.lower_left().x,
            bounds.lower_left().y,
            bounds.upper_right().x,
            bounds.upper_right().y,
            21,
        )?;

        tracing::trace!(
            "CoordinateProjection::project_coordinates Proj transform_bounds took {}",
            start_time.elapsed().as_nanos()
        );

        let new_left = x[0];
        let new_right = x[2];

        // TODO: how to handle x-axis flip in lat/lon?
        let new_right = if self.to.code() == 4326 && new_right < new_left {
            new_right + 360.
        } else {
            new_right
        };

        B::from_min_max(
            Coordinate2D {
                x: new_left,
                y: x[1],
            },
            Coordinate2D {
                x: new_right,
                y: x[3],
            },
        )
    }
}

impl Clone for ProjCoordinateProjector {
    #[instrument(skip(self))]
    fn clone(&self) -> Self {
        let start_time: std::time::Instant = std::time::Instant::now();

        let p = Proj::new_known_crs(&self.from.to_string(), &self.to.to_string(), None)
                .expect("the Proj object creation should work because it already worked in the creation of the `CoordinateProjector`");

        tracing::trace!(
            "CoordinateProjection::clone Proj new_known_crs took {}",
            start_time.elapsed().as_nanos()
        );

        ProjCoordinateProjector {
            from: self.from,
            to: self.to,
            p,
        }
    }
}

impl AsRef<ProjCoordinateProjector> for ProjCoordinateProjector {
    fn as_ref(&self) -> &ProjCoordinateProjector {
        self
    }
}

/// A [`CrsMetadataLookup`] that asks PROJ's database on every call, which opens a PROJ context
/// and its SQLite database each time.
///
/// Prefer [`crate::spatial_reference::MixedCrsMetadataProvider`], which asks PROJ only for spatial
/// references outside the static registry, and cache its results where it runs often.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProjCrsMetadataProvider;

impl CrsMetadataLookup for ProjCrsMetadataProvider {
    fn lookup(&self, def: SpatialReference) -> Result<CrsMetadata> {
        let proj = Proj::new(&def.proj_string()?)
            .map_err(|_| error::Error::ProjStringUnresolvable { spatial_ref: def })?;

        let area_of_use = match proj.area_of_use() {
            Ok((area, _name)) => area,
            Err(proj::ProjError::UnknownAreaOfUse) => None,
            Err(source) => return Err(error::Error::ProjInternal { source }),
        };
        // an area of use across the antimeridian, with west > east, is no bounding box
        let area_of_use = area_of_use.and_then(|area| {
            BoundingBox2D::new(
                (area.west, area.south).into(),
                (area.east, area.north).into(),
            )
            .ok()
        });

        let area_of_use_projected = match area_of_use {
            Some(area) if def == SpatialReference::epsg_4326() => Some(area),
            Some(area) => {
                ProjCoordinateProjector::from_known_srs(SpatialReference::epsg_4326(), def)
                    .and_then(|projector| area.reproject(&projector))
                    .ok()
            }
            None => None,
        };

        let axes = ProjAxes::of(def)?;

        Ok(CrsMetadata::new(
            def,
            area_of_use,
            area_of_use_projected,
            axes.meters_per_unit,
            axes.uses_meters,
            axes.axis_order,
        ))
    }
}

/// The single CRS inside a CRS whose coordinate system describes the axes, with the objects that
/// PROJ created on the way, which the caller destroys
struct SingleCrs {
    /// The horizontal CRS of a compound CRS, or null
    horizontal: *mut PJ,
    /// The source CRS of a bound CRS, or null
    source: *mut PJ,
    /// `crs`, `horizontal` or `source`
    single: *mut PJ,
}

impl SingleCrs {
    /// # Safety
    /// `ctx` must be a valid context and `crs` an object of it, or null.
    unsafe fn of(ctx: *mut PJ_CONTEXT, crs: *mut PJ) -> Self {
        // SAFETY: see above; every object is checked for null before it is used
        unsafe {
            // a compound CRS (e.g. with heights) has no coordinate system, its horizontal CRS has
            let horizontal = if !crs.is_null() && proj_get_type(crs) == PJ_TYPE_PJ_TYPE_COMPOUND_CRS
            {
                proj_crs_get_sub_crs(ctx, crs, 0)
            } else {
                null_mut()
            };
            let outer = if horizontal.is_null() {
                crs
            } else {
                horizontal
            };
            // a CRS with a transformation to WGS 84 (`+towgs84`) is a bound CRS around the actual one
            let source = if !outer.is_null() && proj_get_type(outer) == PJ_TYPE_PJ_TYPE_BOUND_CRS {
                proj_get_source_crs(ctx, outer)
            } else {
                null_mut()
            };
            Self {
                horizontal,
                source,
                single: if source.is_null() { outer } else { source },
            }
        }
    }
}

/// What PROJ knows about the axes of a CRS
struct ProjAxes {
    /// How many meters one unit of the CRS's first axis is. Geographic CRSs measure angles, so
    /// their meters per unit are taken along the equator.
    meters_per_unit: PositiveFiniteF64,
    /// Whether the unit is linear and the meter
    uses_meters: bool,
    /// The order of the first two axes, if they point east and north
    axis_order: Option<AxisOrder>,
}

impl ProjAxes {
    fn of(def: SpatialReference) -> Result<Self> {
        let srs = CString::new(def.proj_string()?).boxed_context(error::ProjInternal2)?;

        // SAFETY: every object is checked for null before it is used and destroyed exactly once;
        // PROJ accepts null for the out parameters and in `proj_destroy`, and the direction
        // strings are copied before their objects are destroyed
        let (factor, angular, semi_major, directions) = unsafe {
            let ctx = proj_context_create();
            let crs = proj_create(ctx, srs.as_ptr());
            let SingleCrs {
                horizontal,
                source,
                single,
            } = SingleCrs::of(ctx, crs);
            let cs = if single.is_null() {
                null_mut()
            } else {
                proj_crs_get_coordinate_system(ctx, single)
            };

            // the unit's factor to SI, i.e. meters or radians, and the direction of each axis
            let mut factor = 0.0;
            let mut directions: [Option<String>; 2] = [None, None];
            let mut has_axis = false;
            if !cs.is_null() {
                for (index, direction) in directions.iter_mut().enumerate() {
                    let mut c_direction: *const std::ffi::c_char = std::ptr::null();
                    let mut axis_factor = 0.0;
                    let found = proj_cs_get_axis_info(
                        ctx,
                        cs,
                        index as i32,
                        null_mut(),
                        null_mut(),
                        &raw mut c_direction,
                        &raw mut axis_factor,
                        null_mut(),
                        null_mut(),
                        null_mut(),
                    ) == 1;
                    if found && index == 0 {
                        has_axis = true;
                        factor = axis_factor;
                    }
                    if found && !c_direction.is_null() {
                        *direction = std::ffi::CStr::from_ptr(c_direction)
                            .to_str()
                            .ok()
                            .map(str::to_lowercase);
                    }
                }
            }
            let angular = !cs.is_null()
                && proj_cs_get_type(ctx, cs) == PJ_COORDINATE_SYSTEM_TYPE_PJ_CS_TYPE_ELLIPSOIDAL;

            let ellipsoid = if angular {
                proj_get_ellipsoid(ctx, single)
            } else {
                null_mut()
            };
            let mut semi_major = 0.0;
            let has_ellipsoid = !ellipsoid.is_null()
                && proj_ellipsoid_get_parameters(
                    ctx,
                    ellipsoid,
                    &raw mut semi_major,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                ) == 1;

            for object in [ellipsoid, cs, source, horizontal, crs] {
                proj_destroy(object);
            }
            proj_context_destroy(ctx);

            (
                has_axis.then_some(factor),
                angular,
                has_ellipsoid.then_some(semi_major),
                directions,
            )
        };

        let unresolvable = || error::Error::ProjStringUnresolvable { spatial_ref: def };
        let factor = factor.ok_or_else(unresolvable)?;
        let (meters_per_unit, linear) = if angular {
            // radians per unit times the equatorial radius in meters
            (semi_major.ok_or_else(unresolvable)? * factor, false)
        } else {
            (factor, true)
        };

        let axis_order = match directions {
            [Some(first), Some(second)] => match (first.as_str(), second.as_str()) {
                ("east", "north") => Some(AxisOrder::EastNorth),
                ("north", "east") => Some(AxisOrder::NorthEast),
                _ => None,
            },
            _ => None,
        };

        Ok(Self {
            meters_per_unit: PositiveFiniteF64::new(meters_per_unit).map_err(|_| unresolvable())?,
            uses_meters: linear && float_cmp::approx_eq!(f64, meters_per_unit, 1.0),
            axis_order,
        })
    }
}

/// The definition of a CRS as PROJ exports it from its database
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjDefinition {
    /// The definition as PROJJSON
    pub projjson: String,
    /// The definition as PROJ string, if it has one, e.g., not EPSG:32600, the UTM grid system
    pub proj_string: Option<String>,
}

impl ProjDefinition {
    /// Looks up the definition of `def` in PROJ's database, which opens a PROJ context and its
    /// SQLite database.
    pub fn lookup(def: SpatialReference) -> Result<Self> {
        let unresolvable = || error::Error::ProjStringUnresolvable { spatial_ref: def };
        let definition = CString::new(def.proj_string()?).map_err(|_| unresolvable())?;

        tracing::debug!(spatial_reference = %def, "resolving a spatial reference with PROJ");

        // SAFETY: the object is checked for null before it is used and destroyed exactly once,
        // and the exported strings are copied before it is destroyed
        let (projjson, proj_string) = unsafe {
            let ctx = proj_context_create();
            let c_proj = proj_create(ctx, definition.as_ptr());

            let strings = if c_proj.is_null() {
                (None, None)
            } else {
                // null if PROJ cannot export the CRS
                let copy = |c_buf: *const std::ffi::c_char| {
                    (!c_buf.is_null())
                        .then(|| std::ffi::CStr::from_ptr(c_buf).to_str().ok())
                        .flatten()
                        .map(ToOwned::to_owned)
                };
                (
                    copy(proj_as_projjson(ctx, c_proj, std::ptr::null())),
                    copy(proj_as_proj_string(
                        ctx,
                        c_proj,
                        PJ_PROJ_STRING_TYPE_PJ_PROJ_4,
                        std::ptr::null(),
                    )),
                )
            };

            proj_destroy(c_proj);
            proj_context_destroy(ctx);

            strings
        };

        Ok(Self {
            projjson: projjson.ok_or_else(unresolvable)?,
            proj_string,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn it_reads_the_unit_of_the_crs() {
        for (srs, uses_meters, meters_per_unit) in [
            ("EPSG:3857", true, 1.0),
            ("ESRI:54009", true, 1.0),
            ("SR-ORG:81", true, 1.0),
            // meters with a false easting of 60 500 000
            ("EPSG:3389", true, 1.0),
            ("EPSG:2964", false, 0.304_800_609_601_219_2), // US survey foot
            ("EPSG:3139", false, 0.201_168),               // link
            ("EPSG:4326", false, 111_319.490_793_273_58),
            // Clarke 1880 (international foot), whose axis proj.db stores in feet
            ("EPSG:4748", false, 111_322.446_850_446_34),
            // grads
            ("EPSG:4807", false, 100_189.304_147_424_89),
        ] {
            let metadata = ProjCrsMetadataProvider
                .lookup(SpatialReference::from_str(srs).unwrap())
                .unwrap();
            assert_eq!(metadata.uses_meters(), uses_meters, "{srs}");
            float_cmp::assert_approx_eq!(
                f64,
                metadata.meters_per_unit().get(),
                meters_per_unit,
                epsilon = 1e-6
            );
        }
    }

    /// The static registry is generated with `pyproj`, whose PROJ may differ from the one the
    /// server links, so the values must agree with what the server's PROJ resolves.
    #[test]
    fn it_resolves_what_the_static_registry_knows() {
        use crate::primitives::BoundingBox2D;
        use crate::spatial_reference::StaticCrsMetadataProvider;

        for srs in [
            "EPSG:4326",
            "EPSG:3857",
            "EPSG:32632",
            "ESRI:102033",
            "ESRI:54009",
        ] {
            let spatial_reference = SpatialReference::from_str(srs).unwrap();
            let proj = ProjCrsMetadataProvider.lookup(spatial_reference).unwrap();
            let registry = StaticCrsMetadataProvider::find(spatial_reference).unwrap();

            assert_eq!(proj.axis_order(), registry.axis_order(), "{srs}");
            assert_eq!(proj.uses_meters(), registry.uses_meters(), "{srs}");
            float_cmp::assert_approx_eq!(
                f64,
                proj.meters_per_unit().get(),
                registry.meters_per_unit().get(),
                epsilon = 1e-6
            );
            let [proj_area, registry_area] =
                [proj, registry].map(|metadata| metadata.area_of_use::<BoundingBox2D>().unwrap());
            // the registry rounds the area of use to two decimals
            for (a, b) in [
                (proj_area.lower_left(), registry_area.lower_left()),
                (proj_area.upper_right(), registry_area.upper_right()),
            ] {
                assert!(
                    (a.x - b.x).abs() <= 0.01 && (a.y - b.y).abs() <= 0.01,
                    "{srs}"
                );
            }
        }
    }

    #[test]
    fn it_has_no_area_of_use_for_a_geostationary_satellite() {
        let metadata = ProjCrsMetadataProvider
            .lookup(SpatialReference::from_str("SR-ORG:81").unwrap())
            .unwrap();
        assert!(
            metadata
                .area_of_use::<crate::primitives::BoundingBox2D>()
                .is_err()
        );
        assert!(metadata.uses_meters());
        assert_eq!(metadata.axis_order(), Some(AxisOrder::EastNorth));
    }

    /// A compound CRS has no coordinate system of its own, the axes are those of its horizontal CRS
    #[test]
    fn it_reads_the_axes_of_a_compound_crs() {
        // ETRS89 / UTM zone 32N + DHHN92 height
        let metadata = ProjCrsMetadataProvider
            .lookup(SpatialReference::from_str("EPSG:5972").unwrap())
            .unwrap();
        assert!(metadata.uses_meters());
        assert_eq!(metadata.axis_order(), Some(AxisOrder::EastNorth));
        assert!(
            metadata
                .area_of_use::<crate::primitives::BoundingBox2D>()
                .is_ok()
        );
    }

    #[test]
    fn it_looks_up_the_proj_definition() {
        let esri =
            ProjDefinition::lookup(SpatialReference::from_str("ESRI:102033").unwrap()).unwrap();
        assert!(
            esri.projjson.contains("\"ProjectedCRS\""),
            "{}",
            esri.projjson
        );
        assert!(esri.proj_string.unwrap().starts_with("+proj=aea"));

        // the UTM grid system has no PROJ string
        let utm =
            ProjDefinition::lookup(SpatialReference::from_str("EPSG:32600").unwrap()).unwrap();
        assert_eq!(utm.proj_string, None);

        assert!(
            ProjDefinition::lookup(SpatialReference::from_str("IAU2000:49900").unwrap()).is_err()
        );
    }
}
