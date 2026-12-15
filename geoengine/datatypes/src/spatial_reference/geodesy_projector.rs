use crs_definitions;
use geodesy::{
    coord::{AngularUnits, CoordinateSet, CoordinateTuple},
    ctx::Context,
};
use geoengine_error::ClassifiedError;
use snafu::{ResultExt, Snafu};
use strum::IntoStaticStr;

use crate::{
    primitives::Coordinate2D,
    spatial_reference::{CoordinateProjection, SpatialReference, SpatialReferenceAuthority},
};

#[derive(Debug, Snafu, IntoStaticStr, ClassifiedError)]
pub enum Error {
    #[snafu(display("Cannot create the geodesy operation for EPSG:{code}"))]
    #[classify(internal)]
    CreateOperation { code: u16, source: geodesy::Error },
    #[snafu(display("Cannot transform coordinates from EPSG:{from} to EPSG:{to} with geodesy"))]
    #[classify(internal)]
    TransformCoordinates {
        from: u16,
        to: u16,
        source: geodesy::Error,
    },
    #[classify(invalid_input)]
    UnknownCrsCode { code: u32 },
    #[classify(invalid_input)]
    UnknownCrsAuthority { authority: String },
}

#[derive(Debug, Clone)]
/// A coordinate projector backed by the `geodesy` crate (Karney's geodesic and
/// projection library, using a PROJ-string based operation context).
///
/// The projector holds a geodesy context and the two operation handles for the
/// source and target CRS. Coordinates given in a latitude/longitude CRS are
/// converted to radians up front (geodesy operates in radians); whether a CRS
/// is lat/lon and whether the target needs degrees again is tracked per side
/// by the `*_latlon` flags.
pub struct GeodesyCoordinateProjector<C: geodesy::ctx::Context = geodesy::ctx::Minimal> {
    /// The geodesy context holding the compiled operations.
    ctx: C,
    /// The EPSG code of the source CRS.
    source_crs: u16,
    /// The compiled source operation handle in the context.
    source: geodesy::ctx::OpHandle,
    /// Whether the source CRS is a latitude/longitude CRS.
    source_latlon: bool,
    /// The EPSG code of the target CRS.
    target_crs: u16,
    /// The compiled target operation handle in the context.
    target: geodesy::ctx::OpHandle,
    /// Whether the target CRS is a latitude/longitude CRS (degrees out).
    target_latlon: bool,
}

impl GeodesyCoordinateProjector<geodesy::ctx::Minimal> {
    pub fn pro4_string_modifications(code: u16, proj4: &str) -> String {
        match (code, proj4) {
            (3857, _) => proj4.replace("merc", "webmerc"),
            _ => proj4.to_string(),
        }
    }

    pub fn from_spatial_references(
        source: SpatialReference,
        target: SpatialReference,
    ) -> Result<Self, Error> {
        if !matches!(source.authority(), SpatialReferenceAuthority::Epsg) {
            return Err(Error::UnknownCrsAuthority {
                authority: source.authority().to_string(),
            });
        }

        if !matches!(target.authority(), SpatialReferenceAuthority::Epsg) {
            return Err(Error::UnknownCrsAuthority {
                authority: target.authority().to_string(),
            });
        }

        if source.code() > u32::from(u16::MAX) {
            return Err(Error::UnknownCrsCode {
                code: source.code(),
            });
        }

        if target.code() > u32::from(u16::MAX) {
            return Err(Error::UnknownCrsCode {
                code: target.code(),
            });
        }

        GeodesyCoordinateProjector::from_epsg_codes(source.code() as u16, target.code() as u16)
    }

    pub fn from_epsg_codes(source_crs: u16, target_crs: u16) -> Result<Self, Error> {
        let start_time = std::time::Instant::now();

        let source_def = crs_definitions::from_code(source_crs).ok_or(Error::UnknownCrsCode {
            code: u32::from(source_crs),
        })?;
        let target_def = crs_definitions::from_code(target_crs).ok_or(Error::UnknownCrsCode {
            code: u32::from(target_crs),
        })?;
        let source_latlon = source_def.proj4.starts_with("+proj=longlat");
        let target_latlon = target_def.proj4.starts_with("+proj=longlat");

        let source_proj_string = Self::pro4_string_modifications(source_crs, source_def.proj4);
        let target_proj_string = Self::pro4_string_modifications(target_crs, target_def.proj4);

        let mut ctx = geodesy_ctx();

        let source = create_operation(&mut ctx, &source_proj_string)
            .context(CreateOperationSnafu { code: source_crs })?;
        let target = create_operation(&mut ctx, &target_proj_string)
            .context(CreateOperationSnafu { code: target_crs })?;

        let transformer = GeodesyCoordinateProjector {
            ctx,
            source_crs,
            source,
            source_latlon,
            target_crs,
            target,
            target_latlon,
        };

        tracing::trace!(
            "Transformer::from_epsg took {}",
            start_time.elapsed().as_nanos()
        );

        Ok(transformer)
    }

    pub fn transform_coord(&self, coord: Coordinate2D) -> Result<Coordinate2D, Error> {
        let mut geodesy_coord = if self.source_latlon {
            [geodesy::coord::Coor2D::gis(coord.x, coord.y)]
        } else {
            [geodesy::coord::Coor2D::raw(coord.x, coord.y)]
        };
        self.transform_in_place(&mut geodesy_coord)?;

        let (x, y) = if self.target_latlon {
            geodesy_coord[0].to_degrees().xy()
        } else {
            geodesy_coord[0].xy()
        };

        Ok(Coordinate2D::new(x, y))
    }
}

impl<C: geodesy::ctx::Context> GeodesyCoordinateProjector<C> {
    /// Transforms `coords` from the source to the target CRS in place.
    fn transform_in_place(&self, coords: &mut dyn CoordinateSet) -> Result<(), Error> {
        let mut transform = || {
            self.ctx
                .apply(self.source, geodesy::Direction::Inv, coords)?;
            self.ctx.apply(self.target, geodesy::Direction::Fwd, coords)
        };
        let from = self.source_crs;
        let to = self.target_crs;
        transform().context(TransformCoordinatesSnafu { from, to })?;
        Ok(())
    }

    pub fn transform_coords(&self, coords: &[Coordinate2D]) -> Result<Vec<Coordinate2D>, Error> {
        let mut geodesy_coords: Vec<geodesy::coord::Coor2D> = coords
            .iter()
            .map(|c| geodesy::coord::Coor2D::raw(c.x, c.y))
            .collect();

        if self.source_latlon {
            for c in &mut geodesy_coords {
                *c = c.to_radians();
            }
        }

        self.transform_in_place(&mut geodesy_coords)?;

        if self.target_latlon {
            for c in &mut geodesy_coords {
                *c = c.to_degrees();
            }
        }

        let transformed_coords: Result<Vec<Coordinate2D>, Error> = geodesy_coords
            .iter()
            .map(|c| Ok(Coordinate2D::new(c.x(), c.y())))
            .collect();

        transformed_coords
    }
}

/// Parses the proj string `proj_string` and creates its operation in `ctx`.
fn create_operation(
    ctx: &mut geodesy::ctx::Minimal,
    proj_string: &str,
) -> Result<geodesy::ctx::OpHandle, geodesy::Error> {
    let definition = geodesy::authoring::parse_proj(proj_string)?;
    tracing::trace!("Geodesy definition of {proj_string}: {definition}");
    ctx.op(&definition)
}

pub fn geodesy_ctx() -> geodesy::ctx::Minimal {
    geodesy::ctx::Minimal::new()
}

impl CoordinateProjection for GeodesyCoordinateProjector<geodesy::ctx::Minimal> {
    fn from_known_srs(from: SpatialReference, to: SpatialReference) -> super::Result<Self>
    where
        Self: Sized,
    {
        let start_time: std::time::Instant = std::time::Instant::now();

        let t = GeodesyCoordinateProjector::from_spatial_references(from, to)?;

        tracing::trace!(
            "CoordinateProjection::from_known_srs Geodesy creation took {}",
            start_time.elapsed().as_nanos()
        );

        Ok(t)
    }

    fn project_coordinate(&self, c: Coordinate2D) -> super::Result<Coordinate2D> {
        Ok(self.transform_coord(c)?)
    }

    fn project_coordinates<A: AsRef<[Coordinate2D]>>(
        &self,
        coords: A,
    ) -> super::Result<Vec<Coordinate2D>> {
        let start = std::time::Instant::now();

        let res = self.transform_coords(coords.as_ref())?;

        tracing::trace!(
            "CoordinateProjection::project_coordinates Geodesy convert_array took {}",
            start.elapsed().as_nanos()
        );

        Ok(res)
    }

    fn source_srs(&self) -> SpatialReference {
        SpatialReference::new(SpatialReferenceAuthority::Epsg, u32::from(self.source_crs))
    }

    fn target_srs(&self) -> SpatialReference {
        SpatialReference::new(SpatialReferenceAuthority::Epsg, u32::from(self.target_crs))
    }
}

#[cfg(test)]
mod tests {
    use float_cmp::approx_eq;

    use crate::util::well_known_data::{MARBURG_EPSG_3857, MARBURG_EPSG_4326};

    use super::*;

    #[test]
    fn transform_coordinate_4326_3857() -> Result<(), Error> {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857);
        let transformer = GeodesyCoordinateProjector::from_spatial_references(from, to)?;

        let rp = transformer.transform_coord(MARBURG_EPSG_4326)?;

        assert!(approx_eq!(f64, rp.x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.y, MARBURG_EPSG_3857.y));
        Ok(())
    }
}
