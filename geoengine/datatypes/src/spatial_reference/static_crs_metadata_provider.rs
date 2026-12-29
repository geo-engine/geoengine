use crate::primitives::{BoundingBox2D, Coordinate2D};
use crate::spatial_reference::{
    CrsMetadata, CrsMetadataLookup, SpatialReference, SpatialReferenceAuthority,
    custom_crs_metadata,
};
use crate::util::{PositiveFiniteF64, Result};
use crs_constants::{Authority, CrsBounds};

/// A [`CrsMetadataLookup`] backed by the compile-time EPSG and ESRI metadata of the
/// `crs-constants` crate (generated from PROJ's database), and the metadata of the custom spatial
/// references of [`custom_crs_metadata`].
///
/// Unlike a library-backed provider it needs neither PROJ nor geodesy at
/// runtime, but it only knows the CRSs that are present in the generated
/// registries.
#[derive(Debug, Clone, Copy, Default)]
pub struct StaticCrsMetadataProvider;

impl StaticCrsMetadataProvider {
    /// The metadata of `spatial_reference` from the registry, without asking PROJ.
    /// `None` if the registry does not know it, or has no valid unit for it.
    pub fn find(spatial_reference: SpatialReference) -> Option<CrsMetadata> {
        let authority = match spatial_reference.authority() {
            SpatialReferenceAuthority::Epsg => Authority::Epsg,
            SpatialReferenceAuthority::Esri => Authority::Esri,
            SpatialReferenceAuthority::SrOrg => return custom_crs_metadata(spatial_reference),
            SpatialReferenceAuthority::Iau2000 => return None,
        };
        let CrsBounds {
            wgs84_bounds: [x1, y1, x2, y2],
            native_bounds,
            meters_per_unit,
            axis_order,
            ..
        } = CrsBounds::lookup(authority, spatial_reference.code())?;

        let bounds = |[x1, y1, x2, y2]: [f64; 4]| {
            BoundingBox2D::new(Coordinate2D { x: x1, y: y1 }, Coordinate2D { x: x2, y: y2 }).ok()
        };

        // an area of use across the antimeridian is no valid box, and the generator densified its
        // native bounds the wrong way around the globe, so neither is known, as with PROJ
        let area_of_use = bounds([*x1, *y1, *x2, *y2]);
        let area_of_use_projected = area_of_use.and(native_bounds.and_then(bounds));

        Some(CrsMetadata::new(
            spatial_reference,
            area_of_use,
            area_of_use_projected,
            PositiveFiniteF64::new(*meters_per_unit).ok()?,
            float_cmp::approx_eq!(f64, *meters_per_unit, 1.0),
            *axis_order,
        ))
    }
}

impl CrsMetadataLookup for StaticCrsMetadataProvider {
    fn lookup(&self, spatial_reference: SpatialReference) -> Result<CrsMetadata> {
        Self::find(spatial_reference).ok_or(crate::error::Error::NoAreaOfUseDefined {
            proj_string: spatial_reference.srs_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spatial_reference::AxisOrder;
    use std::str::FromStr;

    #[test]
    fn it_returns_the_static_axis_order() {
        let axis_order = |authority, code| {
            StaticCrsMetadataProvider::find(SpatialReference::new(authority, code))
                .and_then(|metadata| metadata.axis_order())
        };
        let epsg = SpatialReferenceAuthority::Epsg;
        assert_eq!(axis_order(epsg, 4326), Some(AxisOrder::NorthEast));
        assert_eq!(axis_order(epsg, 3857), Some(AxisOrder::EastNorth));
        // feet
        assert_eq!(axis_order(epsg, 2263), Some(AxisOrder::EastNorth));
        // south-pointing axes
        assert_eq!(axis_order(epsg, 3413), None);
        // 4326 + 2^16 must not wrap around onto 4326
        assert!(StaticCrsMetadataProvider::find(SpatialReference::new(epsg, 69_862)).is_none());
        assert!(
            StaticCrsMetadataProvider::find(SpatialReference::new(
                SpatialReferenceAuthority::Esri,
                4326
            ))
            .is_none()
        );
        assert_eq!(
            axis_order(SpatialReferenceAuthority::Esri, 102_033),
            Some(AxisOrder::EastNorth)
        );
    }

    /// The registry has an area of use across the antimeridian for EPSG:3338 (Alaska Albers), and
    /// native bounds that go around the other side of the globe
    #[test]
    fn it_knows_no_area_of_use_across_the_antimeridian() {
        let metadata =
            StaticCrsMetadataProvider::find(SpatialReference::from_str("EPSG:3338").unwrap())
                .unwrap();
        assert!(
            metadata
                .area_of_use::<crate::primitives::BoundingBox2D>()
                .is_err()
        );
        assert!(
            metadata
                .area_of_use_projected::<crate::primitives::BoundingBox2D>()
                .is_err()
        );
        assert!(metadata.uses_meters());
    }

    #[test]
    fn it_knows_esri_102033_without_proj() {
        let metadata = StaticCrsMetadataProvider::find(SpatialReference::new(
            SpatialReferenceAuthority::Esri,
            102_033,
        ))
        .unwrap();
        let area = metadata.area_of_use::<BoundingBox2D>().unwrap();
        assert!(area.contains_coordinate(&(-60., -32.).into()), "{area:?}");
        assert!(metadata.uses_meters());
        assert!(metadata.area_of_use_projected::<BoundingBox2D>().is_ok());
    }

    /// EPSG:4807 (NTF Paris) counts in grad from the Paris meridian, so its native bounds are not
    /// its area of use in WGS 84 degrees
    #[test]
    fn it_knows_the_native_bounds_of_geographic_crs_in_grad() {
        let metadata =
            StaticCrsMetadataProvider::find(SpatialReference::from_str("EPSG:4807").unwrap())
                .unwrap();
        let area = metadata.area_of_use::<BoundingBox2D>().unwrap();
        assert!(area.contains_coordinate(&(9., 41.5).into()), "{area:?}");
        let native = metadata.area_of_use_projected::<BoundingBox2D>().unwrap();
        assert!(
            native.contains_coordinate(&(-8., 56.8).into()),
            "{native:?}"
        );
        assert!(
            !native.contains_coordinate(&(9., 41.5).into()),
            "{native:?}"
        );
    }
}
