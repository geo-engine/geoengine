//! The metadata of spatial references that neither the static registry nor PROJ's database knows,
//! since they are defined by a PROJ string of their own, see [`SpatialReference::proj_string`].

use crate::primitives::{BoundingBox2D, Coordinate2D};
use crate::spatial_reference::{
    AxisOrder, CrsMetadata, SpatialReference, SpatialReferenceAuthority,
};
use crate::util::PositiveFiniteF64;

/// SR-ORG:81, the view of a geostationary satellite over longitude 0°, e.g., Meteosat Second
/// Generation
pub const GEOSTATIONARY_SATELLITE: SpatialReference =
    SpatialReference::new(SpatialReferenceAuthority::SrOrg, 81);

/// Half the size of the full disk that a geostationary satellite sees, in meters: the outer edge
/// of the 3712 × 3712 pixels of 3000.403 165 817 261 m of Meteosat Second Generation
pub const GEOSTATIONARY_SATELLITE_HALF_DISK: f64 = 5_570_248.477_339_745;

/// The largest longitude and latitude that a geostationary satellite over 0° sees: its horizon,
/// acos(a / (a + h)) ≈ 81.30°, slightly inside
const GEOSTATIONARY_SATELLITE_HORIZON_DEGREES: f64 = 81.29;

/// The metadata of `spatial_reference` if it is a custom one, without asking PROJ, which does
/// not know an area of use for a PROJ string
pub fn custom_crs_metadata(spatial_reference: SpatialReference) -> Option<CrsMetadata> {
    if spatial_reference != GEOSTATIONARY_SATELLITE {
        return None;
    }

    let box_around_origin = |half_size: f64| {
        BoundingBox2D::new_unchecked(
            Coordinate2D::new(-half_size, -half_size),
            Coordinate2D::new(half_size, half_size),
        )
    };

    Some(CrsMetadata::new(
        spatial_reference,
        Some(box_around_origin(GEOSTATIONARY_SATELLITE_HORIZON_DEGREES)),
        Some(box_around_origin(GEOSTATIONARY_SATELLITE_HALF_DISK)),
        PositiveFiniteF64::new_unchecked(1.),
        true,
        Some(AxisOrder::EastNorth),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::AxisAlignedRectangle;
    use crate::spatial_reference::{CrsMetadataLookup, MixedCrsMetadataProvider};
    use std::str::FromStr;

    #[test]
    fn it_has_an_area_of_use_for_a_geostationary_satellite() {
        let metadata = MixedCrsMetadataProvider::default()
            .lookup(SpatialReference::from_str("SR-ORG:81").unwrap())
            .unwrap();

        let area_of_use: BoundingBox2D = metadata.area_of_use().unwrap();
        assert_eq!(area_of_use.upper_right(), Coordinate2D::new(81.29, 81.29));
        let projected: BoundingBox2D = metadata.area_of_use_projected().unwrap();
        assert_eq!(
            projected.upper_right(),
            Coordinate2D::new(5_570_248.477_339_745, 5_570_248.477_339_745)
        );
        assert!(metadata.uses_meters());
        assert_eq!(metadata.axis_order(), Some(AxisOrder::EastNorth));
    }

    #[test]
    fn it_knows_no_other_custom_spatial_reference() {
        assert!(custom_crs_metadata(SpatialReference::from_str("SR-ORG:1").unwrap()).is_none());
        assert!(custom_crs_metadata(SpatialReference::epsg_4326()).is_none());
    }
}
