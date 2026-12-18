use crate::primitives::{BoundingBox2D, Coordinate2D};
use crate::spatial_reference::{
    CrsMetadata, CrsMetadataLookup, SpatialReference, SpatialReferenceAuthority,
};
use crate::util::{PositiveFiniteF64, Result};
use crs_constants::{Authority, CrsBounds};

/// A [`CrsMetadataLookup`] backed by the compile-time EPSG and ESRI metadata of the
/// `crs-constants` crate (generated from PROJ's database).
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
            SpatialReferenceAuthority::SrOrg | SpatialReferenceAuthority::Iau2000 => return None,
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

        Some(CrsMetadata::new(
            spatial_reference,
            bounds([*x1, *y1, *x2, *y2]),
            native_bounds.and_then(bounds),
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

    #[test]
    fn it_returns_the_static_axis_order() {
        let axis_order = |authority, code| {
            StaticCrsMetadataProvider::find(SpatialReference::new(authority, code))
                .and_then(|metadata| metadata.axis_order())
        };
        let epsg = SpatialReferenceAuthority::Epsg;
        assert_eq!(axis_order(epsg, 4326), Some(AxisOrder::NorthEast));
        assert_eq!(axis_order(epsg, 3857), Some(AxisOrder::EastNorth));
        // feet, left to PROJ
        assert_eq!(axis_order(epsg, 2263), None);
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
}
