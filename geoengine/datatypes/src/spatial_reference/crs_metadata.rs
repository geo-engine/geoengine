use crate::error::Error;
use crate::primitives::{AxisAlignedRectangle, BoundingBox2D};
use crate::spatial_reference::{AxisOrder, SpatialReference};
use crate::util::{PositiveFiniteF64, Result};
use std::fmt::Debug;

/// Metadata about a coordinate reference system that the reprojection needs.
///
/// A [`CrsMetadataLookup`] provides it, e.g., from the static registry of the `crs-constants`
/// crate ([`crate::spatial_reference::StaticCrsMetadataProvider`]) or from PROJ's database
/// ([`crate::spatial_reference::ProjCrsMetadataProvider`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CrsMetadata {
    spatial_reference: SpatialReference,
    /// The area in which the CRS is defined to be used, in WGS 84 longitude/latitude degrees,
    /// if it has one
    area_of_use: Option<BoundingBox2D>,
    /// The area of use in the CRS's own units, if it can be represented
    area_of_use_projected: Option<BoundingBox2D>,
    /// How many meters correspond to one unit of the CRS: for geographic CRSs, one degree along
    /// the equator
    meters_per_unit: PositiveFiniteF64,
    /// Whether the unit of the CRS is the meter
    uses_meters: bool,
    /// The order of the axes, if they are east and north
    axis_order: Option<AxisOrder>,
}

impl CrsMetadata {
    pub fn new(
        spatial_reference: SpatialReference,
        area_of_use: Option<BoundingBox2D>,
        area_of_use_projected: Option<BoundingBox2D>,
        meters_per_unit: PositiveFiniteF64,
        uses_meters: bool,
        axis_order: Option<AxisOrder>,
    ) -> Self {
        Self {
            spatial_reference,
            area_of_use,
            area_of_use_projected,
            meters_per_unit,
            uses_meters,
            axis_order,
        }
    }

    /// The area in which the CRS is defined to be used, in WGS 84 longitude/latitude degrees.
    pub fn area_of_use<A: AxisAlignedRectangle>(&self) -> Result<A> {
        let area = self.area_of_use.ok_or_else(|| self.no_area_of_use())?;
        A::from_min_max(area.lower_left(), area.upper_right())
    }

    /// The area in which the CRS is defined to be used, in the CRS's own units.
    pub fn area_of_use_projected<A: AxisAlignedRectangle>(&self) -> Result<A> {
        let area = self
            .area_of_use_projected
            .ok_or_else(|| self.no_area_of_use())?;
        A::from_min_max(area.lower_left(), area.upper_right())
    }

    /// How many meters correspond to one unit of the CRS.
    ///
    /// Projected CRS: meters per the CRS's linear unit (e.g. 1.0 for meter, 0.3048 for foot).
    /// Geographic CRS: meters per degree (equatorial arc length).
    pub fn meters_per_unit(&self) -> PositiveFiniteF64 {
        self.meters_per_unit
    }

    /// Whether the unit of the CRS is the meter.
    pub fn uses_meters(&self) -> bool {
        self.uses_meters
    }

    /// The order of the axes, if they are east and north.
    pub fn axis_order(&self) -> Option<AxisOrder> {
        self.axis_order
    }

    fn no_area_of_use(&self) -> Error {
        Error::NoAreaOfUseDefined {
            proj_string: self.spatial_reference.srs_string(),
        }
    }
}

/// Looks up the [`CrsMetadata`] of a spatial reference.
///
/// The implementations in this crate look it up on every call. Code that runs in a server
/// shares one lookup that caches what PROJ resolves, e.g., through the execution context.
pub trait CrsMetadataLookup: Debug + Send + Sync {
    /// The metadata of `spatial_reference`.
    /// Fails if no metadata is available for the spatial reference.
    fn lookup(&self, spatial_reference: SpatialReference) -> Result<CrsMetadata>;
}

impl<L: CrsMetadataLookup + ?Sized> CrsMetadataLookup for std::sync::Arc<L> {
    fn lookup(&self, spatial_reference: SpatialReference) -> Result<CrsMetadata> {
        (**self).lookup(spatial_reference)
    }
}

impl<L: CrsMetadataLookup + ?Sized> CrsMetadataLookup for &L {
    fn lookup(&self, spatial_reference: SpatialReference) -> Result<CrsMetadata> {
        (**self).lookup(spatial_reference)
    }
}

/// Computes the bounding box of the area of use of `spatial_reference` that is also valid in
/// `other`, in the coordinates of `spatial_reference`. `None` if the areas do not intersect.
pub fn area_of_use_intersection<T>(
    metadata: &dyn CrsMetadataLookup,
    spatial_reference: SpatialReference,
    other: SpatialReference,
) -> Result<Option<T>>
where
    T: AxisAlignedRectangle,
{
    use crate::operations::reproject::area_of_use_in;
    use crate::spatial_reference::{CoordinateProjection, DefaultCoordinateProjector};

    // a projector from WGS 84 into the spatial reference whose coordinates are returned
    let valid_bounds_proj = DefaultCoordinateProjector::from_known_srs(
        SpatialReference::epsg_4326(),
        spatial_reference,
    )?;

    let area_out = metadata.lookup(spatial_reference)?.area_of_use::<T>()?;
    let area_other = metadata.lookup(other)?.area_of_use::<T>()?;

    Ok(area_out
        .intersection(&area_other)
        .map(|x| area_of_use_in(x, &valid_bounds_proj, metadata))
        .transpose()?
        .flatten())
}
