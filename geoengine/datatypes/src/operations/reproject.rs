use crate::{
    error,
    primitives::{
        AxisAlignedRectangle, BoundingBox2D, Coordinate2D, Line, MultiLineString,
        MultiLineStringAccess, MultiLineStringRef, MultiPoint, MultiPointAccess, MultiPointRef,
        MultiPolygon, MultiPolygonAccess, MultiPolygonRef, SpatialBounded, SpatialPartition2D,
        SpatialResolution,
    },
    raster::{
        BoundedGrid, GeoTransform, GridBoundingBox, GridBounds, GridIdx, GridIdx2D, GridShape,
        GridSize, SamplePoints, SpatialGridDefinition,
    },
    spatial_reference::{CoordinateProjection, CrsMetadataLookup, SpatialReference},
    util::Result,
};
use num_traits::Zero;
use snafu::ensure;

pub trait Reproject<P: CoordinateProjection> {
    type Out;
    fn reproject(&self, projector: &P) -> Result<Self::Out>;
}

impl<P> Reproject<P> for Coordinate2D
where
    P: CoordinateProjection,
{
    type Out = Coordinate2D;

    fn reproject(&self, projector: &P) -> Result<Self::Out> {
        projector.project_coordinate(*self)
    }
}

impl<P> Reproject<P> for MultiPoint
where
    P: CoordinateProjection,
{
    type Out = MultiPoint;
    fn reproject(&self, projector: &P) -> Result<MultiPoint> {
        let ps: Result<Vec<Coordinate2D>> = projector.project_coordinates(self.points());
        ps.and_then(MultiPoint::new)
    }
}

impl<P> Reproject<P> for MultiPointRef<'_>
where
    P: CoordinateProjection,
{
    type Out = MultiPoint;
    fn reproject(&self, projector: &P) -> Result<MultiPoint> {
        let ps: Result<Vec<Coordinate2D>> = projector.project_coordinates(self.points());
        ps.and_then(MultiPoint::new)
    }
}

impl<P> Reproject<P> for Line
where
    P: CoordinateProjection,
{
    type Out = Line;

    fn reproject(&self, projector: &P) -> Result<Self::Out> {
        Ok(Line {
            start: self.start.reproject(projector)?,
            end: self.end.reproject(projector)?,
        })
    }
}

impl<P> Reproject<P> for MultiLineString
where
    P: CoordinateProjection,
{
    type Out = MultiLineString;
    fn reproject(&self, projector: &P) -> Result<MultiLineString> {
        let ls: Result<Vec<Vec<Coordinate2D>>> = self
            .lines()
            .iter()
            .map(|line| projector.project_coordinates(line))
            .collect();
        ls.and_then(MultiLineString::new)
    }
}

impl<P> Reproject<P> for MultiLineStringRef<'_>
where
    P: CoordinateProjection,
{
    type Out = MultiLineString;
    fn reproject(&self, projector: &P) -> Result<MultiLineString> {
        let ls: Result<Vec<Vec<Coordinate2D>>> = self
            .lines()
            .iter()
            .map(|line| projector.project_coordinates(line))
            .collect();
        ls.and_then(MultiLineString::new)
    }
}

impl<P> Reproject<P> for MultiPolygon
where
    P: CoordinateProjection,
{
    type Out = MultiPolygon;
    fn reproject(&self, projector: &P) -> Result<MultiPolygon> {
        let ls: Result<Vec<Vec<Vec<Coordinate2D>>>> = self
            .polygons()
            .iter()
            .map(|poly| {
                poly.iter()
                    .map(|ring| projector.project_coordinates(ring))
                    .collect()
            })
            .collect();
        ls.and_then(MultiPolygon::new)
    }
}

impl<P> Reproject<P> for MultiPolygonRef<'_>
where
    P: CoordinateProjection,
{
    type Out = MultiPolygon;
    fn reproject(&self, projector: &P) -> Result<MultiPolygon> {
        let ls: Result<Vec<Vec<Vec<Coordinate2D>>>> = self
            .polygons()
            .iter()
            .map(|poly| {
                poly.iter()
                    .map(|ring| projector.project_coordinates(ring))
                    .collect()
            })
            .collect();
        ls.and_then(MultiPolygon::new)
    }
}

impl<P, A> Reproject<P> for A
where
    P: CoordinateProjection,
    A: AxisAlignedRectangle,
{
    type Out = A;
    fn reproject(&self, projector: &P) -> Result<A> {
        const POINTS_PER_LINE: i32 = 7;
        let upper_line = Line::new(self.upper_left(), self.upper_right())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let right_line = Line::new(self.upper_right(), self.lower_right())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let lower_line = Line::new(self.lower_right(), self.lower_left())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let left_line = Line::new(self.lower_left(), self.upper_left())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);

        let outline_coordinates: Vec<Coordinate2D> = upper_line
            .chain(right_line)
            .chain(lower_line)
            .chain(left_line)
            .collect();

        let proj_outline_coordinates = projector.project_coordinates(outline_coordinates)?;

        let bbox = MultiPoint::new_unchecked(proj_outline_coordinates).spatial_bounds();

        ensure!(
            bbox.size_x() > 0. && bbox.size_y() > 0.,
            error::OutputBboxEmpty { bbox }
        );

        A::from_min_max(bbox.lower_left(), bbox.upper_right())
    }
}

/// The latitude of the poles, as in GDAL's warper: some projections fail to round-trip the longitude
/// at exactly ±90°.
const POLE_LATITUDE: f64 = 89.9999;

/// The poles of the earth in `from` and the bounds they cover in `to`, which the projected outline
/// of bounds around a pole misses (see [`PoleBounds::extend`]).
///
/// Creating the projectors from EPSG:4326 can take milliseconds, so code that projects many bounds,
/// e.g. one per tile, computes this once.
#[derive(Debug, Clone, Copy)]
pub struct PoleBounds([Option<(Coordinate2D, SpatialPartition2D)>; 2]);

impl PoleBounds {
    /// No poles, e.g. if `from` and `to` are the same.
    pub fn none() -> Self {
        Self([None, None])
    }

    /// Without a projection from EPSG:4326 into `from` or `to`, e.g. between spatial references
    /// of another celestial body, no pole is known and bounds are projected by their outline only.
    pub fn new<P: CoordinateProjection>(from: SpatialReference, to: SpatialReference) -> Self {
        Self::sampled::<P>(from, to, [POLE_LATITUDE, -POLE_LATITUDE], (-180., 180.))
    }

    /// As [`PoleBounds::new`], but within the area of use of `to`, for projecting the bounds of a
    /// whole raster or query into `to`: where `to` cannot show a pole, e.g. Web Mercator, the
    /// bounds reach to the edge of the area of use towards it. Without a known area of use, no pole.
    fn in_area_of_use<P: CoordinateProjection>(
        from: SpatialReference,
        to: SpatialReference,
        metadata: &dyn CrsMetadataLookup,
    ) -> Self {
        let Ok(area) = metadata
            .lookup(to)
            .and_then(|to| to.area_of_use::<SpatialPartition2D>())
        else {
            return Self::none();
        };
        let (lower_left, upper_right) = (area.lower_left(), area.upper_right());
        Self::sampled::<P>(
            from,
            to,
            [
                upper_right.y.min(POLE_LATITUDE),
                lower_left.y.max(-POLE_LATITUDE),
            ],
            (lower_left.x, upper_right.x),
        )
    }

    /// The poles of `from`, each with the bounds in `to` of its latitude in `to_latitudes` (north,
    /// south) between the `longitudes`.
    fn sampled<P: CoordinateProjection>(
        from: SpatialReference,
        to: SpatialReference,
        to_latitudes: [f64; 2],
        (min_longitude, max_longitude): (f64, f64),
    ) -> Self {
        let wgs84 = SpatialReference::epsg_4326();
        let finite = |c: &Coordinate2D| c.x.is_finite() && c.y.is_finite();
        let Ok(to_from) = P::from_known_srs(wgs84, from) else {
            return Self::none();
        };
        let poles = [POLE_LATITUDE, -POLE_LATITUDE].map(|latitude| {
            to_from
                .project_coordinate(Coordinate2D::new(0., latitude))
                .ok()
                .filter(finite)
        });
        // most spatial references, e.g. EPSG:3857, have no pole, so they need no projector into `to`
        if poles.iter().all(Option::is_none) {
            return Self::none();
        }

        let Ok(to_to) = P::from_known_srs(wgs84, to) else {
            return Self::none();
        };
        // at every degree, since the pole is a point in `to`, a line (geographic) or an arc (e.g.
        // Albers with a central meridian)
        let steps = ((max_longitude - min_longitude).ceil() as usize).max(1);
        Self(std::array::from_fn(|i| {
            let (pole, latitude) = (poles[i]?, to_latitudes[i]);
            // a pole outside of the area of use of `to` has no pixels
            let to_bounds = (0..=steps)
                .filter_map(|step| {
                    let longitude = min_longitude
                        + (max_longitude - min_longitude) * step as f64 / steps as f64;
                    to_to
                        .project_coordinate(Coordinate2D::new(longitude, latitude))
                        .ok()
                        .filter(finite)
                })
                .map(|c| SpatialPartition2D::new_unchecked(c, c))
                .reduce(|a, b| a.extended(&b))?;
            Some((pole, to_bounds))
        }))
    }

    /// Extends `projected`, the projection of `bounds` from `from` to `to`, by the poles inside
    /// `bounds`.
    ///
    /// # Errors
    /// Never for valid `projected` bounds.
    pub fn extend<B, A>(&self, bounds: &B, projected: A) -> Result<A>
    where
        B: AxisAlignedRectangle,
        A: AxisAlignedRectangle,
    {
        let (lower_left, upper_right) = (bounds.lower_left(), bounds.upper_right());
        let (mut min, mut max) = (projected.lower_left(), projected.upper_right());
        for (pole, to_bounds) in self.0.iter().flatten() {
            if (lower_left.x..=upper_right.x).contains(&pole.x)
                && (lower_left.y..=upper_right.y).contains(&pole.y)
            {
                min = min.min_elements(to_bounds.lower_left());
                max = max.max_elements(to_bounds.upper_right());
            }
        }
        A::from_min_max(min, max)
    }
}

pub trait ReprojectClipped<P: CoordinateProjection> {
    type Out;
    /// Reproject and clip with respect to the area of use of the projection, which `metadata`
    /// knows
    fn reproject_clipped(
        &self,
        projector: &P,
        metadata: &dyn CrsMetadataLookup,
    ) -> Result<Option<Self::Out>>;
}

impl<P, A> ReprojectClipped<P> for A
where
    P: CoordinateProjection,
    A: AxisAlignedRectangle,
{
    type Out = A;
    fn reproject_clipped(
        &self,
        projector: &P,
        metadata: &dyn CrsMetadataLookup,
    ) -> Result<Option<A>> {
        const POINTS_PER_LINE: i32 = 7;

        // clip bbox to the area of use of the target projection
        let area_of_use_projector =
            P::from_known_srs(SpatialReference::epsg_4326(), projector.source_srs())?;
        let source_area_of_use = metadata
            .lookup(projector.source_srs())?
            .area_of_use::<A>()?;
        let target_area_of_use = metadata
            .lookup(projector.target_srs())?
            .area_of_use::<A>()?;
        let area_of_use = source_area_of_use.intersection(&target_area_of_use);
        let area_of_use_proj = area_of_use
            .map(|use_area| area_of_use_in(use_area, &area_of_use_projector, metadata))
            .transpose()?
            .flatten();

        let Some(area_of_use_proj) = area_of_use_proj else {
            return Ok(None);
        };

        let clipped_bbox = self.intersection(&area_of_use_proj);

        let Some(clipped_bbox) = clipped_bbox else {
            return Ok(None);
        };

        // project points on the bbox
        let upper_line = Line::new(clipped_bbox.upper_left(), clipped_bbox.upper_right())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let right_line = Line::new(clipped_bbox.upper_right(), clipped_bbox.lower_right())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let lower_line = Line::new(clipped_bbox.lower_right(), clipped_bbox.lower_left())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);
        let left_line = Line::new(clipped_bbox.lower_left(), clipped_bbox.upper_left())
            .with_additional_equi_spaced_coords(POINTS_PER_LINE);

        let outline_coordinates: Vec<Coordinate2D> = upper_line
            .chain(right_line)
            .chain(lower_line)
            .chain(left_line)
            .collect();

        let mut proj_outline_coordinates: Vec<Coordinate2D> =
            project_finite_coordinates(&outline_coordinates, projector)
                .into_iter()
                .flatten()
                .collect();
        // a part of the outline lies outside of the domain of the projection, e.g., beyond the
        // horizon of a geostationary satellite view, so the inside of the bounds reaches beyond the
        // points of the outline that remain
        if proj_outline_coordinates.len() < outline_coordinates.len() {
            proj_outline_coordinates.extend(project_up_to_the_domain(&clipped_bbox, projector));
        }
        if proj_outline_coordinates.is_empty() {
            return Ok(None);
        }

        let out = MultiPoint::new(proj_outline_coordinates)?.spatial_bounds();
        // the outline misses a pole inside the bounds
        let out = PoleBounds::in_area_of_use::<P>(
            projector.source_srs(),
            projector.target_srs(),
            metadata,
        )
        .extend(&clipped_bbox, out)?;

        ensure!(
            out.size_x() > 0. && out.size_y() > 0.,
            error::OutputBboxEmpty { bbox: out }
        );

        Some(A::from_min_max(out.lower_left(), out.upper_right())).transpose()
    }
}

/// The projected points of a grid over `bounds`, and where the domain of the projection ends
/// between two neighbors of the grid, e.g., at the horizon of a geostationary satellite view, the
/// projected point at its edge. For bounds whose outline does not tell how far the projection of
/// their inside reaches, since a part of it lies outside of the domain.
fn project_up_to_the_domain<A: AxisAlignedRectangle, P: CoordinateProjection>(
    bounds: &A,
    projector: &P,
) -> Vec<Coordinate2D> {
    const INTERVALS: usize = 32;
    const BISECTIONS: usize = 16;

    let (lower_left, upper_right) = (bounds.lower_left(), bounds.upper_right());
    let at = |min: f64, max: f64, i: usize| min + (max - min) * i as f64 / INTERVALS as f64;
    let grid: Vec<Coordinate2D> = (0..=INTERVALS)
        .flat_map(|row| {
            (0..=INTERVALS).map(move |column| {
                Coordinate2D::new(
                    at(lower_left.x, upper_right.x, column),
                    at(lower_left.y, upper_right.y, row),
                )
            })
        })
        .collect();
    let projected = project_finite_coordinates(&grid, projector);
    let index = |row: usize, column: usize| row * (INTERVALS + 1) + column;

    // the edge of the domain between a point inside and one outside of it
    let edge = |inside: Coordinate2D, outside: Coordinate2D| {
        let (mut inside, mut outside, mut projected_inside) = (inside, outside, None);
        for _ in 0..BISECTIONS {
            let middle = (inside + outside) / 2.;
            match project_finite_coordinates(&[middle], projector)[0] {
                Some(projected) => {
                    inside = middle;
                    projected_inside = Some(projected);
                }
                None => outside = middle,
            }
        }
        projected_inside
    };
    let neighbors = (0..=INTERVALS).flat_map(|row| {
        (0..=INTERVALS).flat_map(move |column| {
            [
                (column < INTERVALS).then(|| (index(row, column), index(row, column + 1))),
                (row < INTERVALS).then(|| (index(row, column), index(row + 1, column))),
            ]
            .into_iter()
            .flatten()
        })
    });
    let edges: Vec<Coordinate2D> = neighbors
        .filter_map(|(a, b)| match (projected[a], projected[b]) {
            (Some(_), None) => edge(grid[a], grid[b]),
            (None, Some(_)) => edge(grid[b], grid[a]),
            _ => None,
        })
        .collect();

    projected.into_iter().flatten().chain(edges).collect()
}

/// The `area_of_use` in WGS 84 in the target of `projector`, which projects from WGS 84.
///
/// The corners of an area of use can lie outside of the domain of the target, e.g., beyond the
/// horizon of a geostationary satellite view. Then, the outline is sampled at every degree and the
/// projected points are clipped to the projected area of use of the target.
pub(crate) fn area_of_use_in<P: CoordinateProjection, A: AxisAlignedRectangle>(
    area_of_use: A,
    projector: &P,
    metadata: &dyn CrsMetadataLookup,
) -> Result<Option<A>> {
    if let Ok(projected) = area_of_use.reproject(projector) {
        return Ok(Some(projected));
    }

    let (lower_left, upper_right) = (area_of_use.lower_left(), area_of_use.upper_right());
    let points_per_line = |size: f64| (size.ceil() as i32).max(1);
    let lines = [
        (area_of_use.upper_left(), upper_right, area_of_use.size_x()),
        (upper_right, area_of_use.lower_right(), area_of_use.size_y()),
        (area_of_use.lower_right(), lower_left, area_of_use.size_x()),
        (lower_left, area_of_use.upper_left(), area_of_use.size_y()),
    ];
    let outline: Vec<Coordinate2D> = lines
        .into_iter()
        .flat_map(|(from, to, size)| {
            Line::new(from, to).with_additional_equi_spaced_coords(points_per_line(size))
        })
        .collect();

    let projected: Vec<Coordinate2D> = project_coordinates_fail_tolerant(&outline, projector)
        .into_iter()
        .flatten()
        .filter(|c| c.x.is_finite() && c.y.is_finite())
        .collect();
    if projected.is_empty() {
        return Ok(None);
    }
    let bounds = MultiPoint::new(projected)?.spatial_bounds();

    let target_area_of_use = metadata
        .lookup(projector.target_srs())?
        .area_of_use_projected::<A>()?;
    Ok(A::from_min_max(bounds.lower_left(), bounds.upper_right())?
        .intersection(&target_area_of_use))
}

#[inline]
fn euclidian_pixel_distance<B: AxisAlignedRectangle>(
    bbox: B,
    spatial_resolution: SpatialResolution,
) -> Result<f64> {
    ensure!(
        !(bbox.size_x().is_zero() || bbox.size_y().is_zero()),
        error::EmptySpatialBounds {
            lower_left_coordinate: bbox.lower_left(),
            upper_right_coordinate: bbox.upper_right(),
        }
    );

    // calculate the number of pixels per axis
    let x_pixels = (bbox.size_x() / spatial_resolution.x().get()).abs();
    let y_pixels = (bbox.size_y() / spatial_resolution.y().get()).abs();

    let diag_pixels: f64 = x_pixels.hypot(y_pixels);
    Ok(diag_pixels)
}

#[inline]
fn projected_diag_distance<P: CoordinateProjection>(
    edge_a: Coordinate2D,
    edge_b: Coordinate2D,
    projector: &P,
) -> Result<f64> {
    // reproject the upper left and lower right coordinates to the target srs.
    // NOTE: the edges of the projected bbox might differ.
    let proj_ul_coord = edge_a.reproject(projector)?;
    let proj_lr_coord = edge_b.reproject(projector)?;

    Ok(diag_distance(proj_ul_coord, proj_lr_coord))
}

#[inline]
fn diag_distance(ul_coord: Coordinate2D, lr_coord: Coordinate2D) -> f64 {
    // calculate the distance between upper left and lower right coordinate in srs units
    let proj_ul_lr_vector = ul_coord - lr_coord;
    proj_ul_lr_vector.x.hypot(proj_ul_lr_vector.y)
}

pub fn suggest_pixel_size_like_gdal_helper<B: AxisAlignedRectangle, P: CoordinateProjection>(
    bbox: B,
    spatial_resolution: SpatialResolution,
    source_srs: SpatialReference,
    target: SpatialReference,
    metadata: &dyn CrsMetadataLookup,
) -> Result<SpatialResolution> {
    let projector = P::from_known_srs(source_srs, target)?;

    suggest_pixel_size_like_gdal(bbox, spatial_resolution, &projector, metadata)
}

/// This method calculates a suggested pixel size for the translation of a raster into a different projection.
/// The source raster is described using a `BoundingBox2D` and a pixel size as `SpatialResolution`.
/// A suggested pixel size is calculated using the approach used by GDAL:
/// The upper left and the lower right coordinates of the bounding box are projected in the target SRS.
/// Then, the distance between both points in the target SRS is devided by the distance in pixels of the source.
///
/// Layer bounds can span regions that the target projection cannot represent: the poles
/// blow up to astronomic values in Web Mercator and coordinates outside the CRS domain
/// (e.g. latitudes below -90 from metadata quirks) are rejected by the projector. To stay
/// in the GDAL-like regime, the traditional corner math is used when both corners project
/// into the target's projected area of use; otherwise the suggestion is derived from the
/// clipped, edge-sampled extent instead of trusting invalid or polar corners.
pub fn suggest_pixel_size_like_gdal<P: CoordinateProjection, B>(
    bbox: B,
    spatial_resolution: SpatialResolution,
    projector: &P,
    metadata: &dyn CrsMetadataLookup,
) -> Result<SpatialResolution>
where
    B: AxisAlignedRectangle + ReprojectClipped<P, Out = B>,
{
    // The GDAL-style corner math, only valid when both corners project into the target's
    // projected area of use.
    let corners_valid = (|| {
        let ul = bbox.upper_left().reproject(projector).ok()?;
        let lr = bbox.lower_right().reproject(projector).ok()?;
        let target_area = metadata
            .lookup(projector.target_srs())
            .and_then(|target| target.area_of_use_projected::<BoundingBox2D>())
            .ok()?;
        let valid = target_area.contains_coordinate(&ul) && target_area.contains_coordinate(&lr);
        valid.then_some((ul, lr))
    })();

    if let Some((proj_ul, proj_lr)) = corners_valid {
        let proj_diag = diag_distance(proj_ul, proj_lr);
        let diag_pixels = euclidian_pixel_distance(bbox, spatial_resolution)?;
        let pixel_size = proj_diag / diag_pixels;
        return Ok(SpatialResolution::new_unchecked(pixel_size, pixel_size));
    }

    // The corners are invalid or span poles: derive the suggestion from the clipped,
    // edge-sampled extent instead of trusting the raw corners. Like GDAL, the pixel size
    // is always related to the diagonal of the *full* source raster, not the clipped part.
    let Some(clipped_bbox) = bbox.reproject_clipped(projector, metadata)? else {
        // the bbox lies completely outside of what the target projection can represent
        return Err(crate::error::Error::NoIntersectionWithTargetProjection {
            srs_in: projector.source_srs(),
            srs_out: projector.target_srs(),
            bounds: bbox.as_bbox(),
        });
    };

    let clip_diag = diag_distance(clipped_bbox.upper_left(), clipped_bbox.lower_right());
    let diag_pixels = euclidian_pixel_distance(bbox, spatial_resolution)?;

    // derive the pixel size by deviding srs unit distance by pixel distance in the source bbox
    let pixel_size = clip_diag / diag_pixels;
    Ok(SpatialResolution::new_unchecked(pixel_size, pixel_size))
}

pub fn suggest_output_spatial_grid_like_gdal_helper<P: CoordinateProjection>(
    spatial_grid: &SpatialGridDefinition,
    source_srs: SpatialReference,
    target_srs: SpatialReference,
    metadata: &dyn CrsMetadataLookup,
) -> Result<SpatialGridDefinition> {
    let projector = P::from_known_srs(source_srs, target_srs)?;

    suggest_output_spatial_grid_like_gdal(spatial_grid, &projector, metadata)
}

pub fn reproject_spatial_grid_bounds<P: CoordinateProjection, A: AxisAlignedRectangle>(
    spatial_grid: &SpatialGridDefinition,
    projector: &P,
    metadata: &dyn CrsMetadataLookup,
) -> Result<Option<A>> {
    const SAMPLE_POINT_STEPS: usize = 2;

    // the outline and the sample points miss a pole inside the grid
    let poles =
        PoleBounds::in_area_of_use::<P>(projector.source_srs(), projector.target_srs(), metadata);
    let spatial_partition = spatial_grid.spatial_partition();

    // First, try to reproject the bounds:
    let full_bounds: std::result::Result<BoundingBox2D, error::Error> = spatial_partition
        .as_bbox()
        .reproject(projector)
        .and_then(|projected| poles.extend(&spatial_partition, projected));

    if let Ok(projected_bounds) = full_bounds {
        let res = A::from_min_max(
            projected_bounds.lower_left(),
            projected_bounds.upper_right(),
        );
        return Some(res).transpose();
    }

    // Second, create a grid of coordinates project that and use the valid bounds.
    // To do this, we generate a `SpatialGridDefinition` ...
    let sample_bounds = SpatialGridDefinition::new(
        spatial_grid.geo_transform,
        GridBoundingBox::new_unchecked(
            spatial_grid.grid_bounds.min_index(),
            spatial_grid.grid_bounds.max_index() + GridIdx2D::new_y_x(1, 1),
        ),
    );
    // Then the the obvious way to generate sample points is to use all the pixels in the grid like this:
    // let coord_grid = spatial_grid.generate_coord_grid_upper_left_edge();
    // However, this creates a lot of redundant points == work.
    // The better way, also employed by GDAL is to use a "Haus vom Nikolaus" strategy which is done below:
    let mut coord_grid_sample = sample_bounds.sample_outline(SAMPLE_POINT_STEPS);
    coord_grid_sample.append(&mut sample_bounds.sample_diagonals(SAMPLE_POINT_STEPS));
    coord_grid_sample.append(&mut sample_bounds.sample_cross(SAMPLE_POINT_STEPS));
    // Then, we try to reproject the sample coordinates and gather all the valid coordinates.
    let proj_outline_coordinates: Vec<Coordinate2D> =
        project_coordinates_fail_tolerant(&coord_grid_sample, projector)
            .into_iter()
            .flatten()
            .collect();
    // TODO: we need a way to indicate that the operator might produce no data, e.g. if no points are valid after reprojection.
    if proj_outline_coordinates.is_empty() {
        return Ok(None);
    }
    // Then, the maximum bounding box is generated from the valid coordinates.
    let out = poles.extend(
        &spatial_partition,
        MultiPoint::new(proj_outline_coordinates)?.spatial_bounds(),
    )?;
    // Finally, the requested bound type is returned.
    Some(A::from_min_max(out.lower_left(), out.upper_right())).transpose()
}

pub fn suggest_output_spatial_grid_like_gdal<P: CoordinateProjection>(
    spatial_grid: &SpatialGridDefinition,
    projector: &P,
    metadata: &dyn CrsMetadataLookup,
) -> Result<SpatialGridDefinition> {
    const ROUND_UP_SIZE: bool = false;

    let in_x_pixels = spatial_grid.grid_bounds().axis_size_x();
    let in_y_pixels = spatial_grid.grid_bounds().axis_size_y();

    let proj_bbox_option: Option<BoundingBox2D> =
        reproject_spatial_grid_bounds(spatial_grid, projector, metadata)?;

    let Some(proj_bbox) = proj_bbox_option else {
        return Err(error::Error::NoIntersectionWithTargetProjection {
            srs_in: projector.source_srs(),
            srs_out: projector.target_srs(),
            bounds: spatial_grid.spatial_partition().as_bbox(),
        });
    };

    let out_x_distance = proj_bbox.size_x();
    let out_y_distance = proj_bbox.size_y();

    let out_diagonal_dist =
        (out_x_distance * out_x_distance + out_y_distance * out_y_distance).sqrt();

    let pixel_size =
        out_diagonal_dist / ((in_x_pixels * in_x_pixels + in_y_pixels * in_y_pixels) as f64).sqrt();

    let x_pixels_with_frac = out_x_distance / pixel_size;
    let y_pixels_with_frac = out_y_distance / pixel_size;

    let (x_pixels, y_pixels) = if ROUND_UP_SIZE {
        const EPS_FROM_GDAL: f64 = 1e-5;
        (
            (x_pixels_with_frac - EPS_FROM_GDAL).ceil() as usize,
            (y_pixels_with_frac - EPS_FROM_GDAL).ceil() as usize,
        )
    } else {
        (
            (x_pixels_with_frac + 0.5) as usize,
            (y_pixels_with_frac + 0.5) as usize,
        )
    };

    // TODO: gdal does some magic to fit to the bounds which might change the pixel size again.
    // let x_pixel_size = out_x_distance / x_pixels as f64;
    // let y_pixel_size = out_y_distance / y_pixels as f64;
    let x_pixel_size = pixel_size;
    let y_pixel_size = pixel_size;

    let geo_transform = GeoTransform::new(proj_bbox.upper_left(), x_pixel_size, -y_pixel_size)?;
    let grid_bounds = GridShape::new_2d(y_pixels, x_pixels).bounding_box();
    let out_spatial_grid = SpatialGridDefinition::new(geo_transform, grid_bounds);

    // if the input grid is anchored at the upper left idx then we don't have to move the origin of the geo transform
    if spatial_grid.grid_bounds.min_index() == GridIdx([0, 0]) {
        return Ok(SpatialGridDefinition::new(geo_transform, grid_bounds));
    }

    let proj_origin = spatial_grid
        .geo_transform()
        .origin_coordinate()
        .reproject(projector)?;

    let out_spatial_grid_moved_origin =
        out_spatial_grid.with_moved_origin_to_nearest_grid_edge(proj_origin);

    Ok(out_spatial_grid_moved_origin.replace_origin(proj_origin))
}

pub fn suggest_pixel_size_from_diag_cross_helper<
    B: AxisAlignedRectangle,
    P: CoordinateProjection,
>(
    bbox: B,
    spatial_resolution: SpatialResolution,
    source_srs: SpatialReference,
    target: SpatialReference,
) -> Result<SpatialResolution> {
    let projector = P::from_known_srs(source_srs, target)?;

    suggest_pixel_size_from_diag_cross(bbox, spatial_resolution, &projector)
}

/// This approach uses the GDAL way to suggest the pixel size. However, we check both diagonals and take the smaller one.
/// This method fails if the bbox cannot be projected
pub fn suggest_pixel_size_from_diag_cross<P: CoordinateProjection, B: AxisAlignedRectangle>(
    bbox: B,
    spatial_resolution: SpatialResolution,
    projector: &P,
) -> Result<SpatialResolution> {
    let diag_pixels = euclidian_pixel_distance(bbox, spatial_resolution)?;

    let proj_ul_lr_distance =
        projected_diag_distance(bbox.upper_left(), bbox.lower_right(), projector);

    let proj_ll_ur_distance: std::prelude::v1::Result<f64, error::Error> =
        projected_diag_distance(bbox.lower_left(), bbox.upper_right(), projector);

    let min_dist_r = match (proj_ul_lr_distance, proj_ll_ur_distance) {
        (Ok(ul_lr), Ok(ll_ur)) => Ok(ul_lr.min(ll_ur)),
        (Ok(ul_lr), Err(_)) => Ok(ul_lr),
        (Err(_), Ok(ll_ur)) => Ok(ll_ur),
        (Err(e), Err(_)) => Err(e),
    };

    min_dist_r.map(|d| SpatialResolution::new_unchecked(d / diag_pixels, d / diag_pixels))
}

/// A version of `suggest_pixel_size_from_diag_cross` that takes a `partition` and a projected counterpart as input
/// The `spatial_resolution` corresponds to the `bbox`. The output of the function is the suggested resolution for
/// the `bbox_projected` rectangle.
pub fn suggest_pixel_size_from_diag_cross_projected<B: AxisAlignedRectangle>(
    bbox: B,
    bbox_projected: B,
    spatial_resolution: SpatialResolution,
) -> Result<SpatialResolution> {
    let diag_pixels = euclidian_pixel_distance(bbox, spatial_resolution)?;

    let proj_ul_lr_distance =
        diag_distance(bbox_projected.upper_left(), bbox_projected.lower_right());

    let proj_ll_ur_distance =
        diag_distance(bbox_projected.lower_left(), bbox_projected.upper_right());

    let min_dist_r = proj_ul_lr_distance.min(proj_ll_ur_distance);

    Ok(SpatialResolution::new_unchecked(
        min_dist_r / diag_pixels,
        min_dist_r / diag_pixels,
    ))
}

/// Tries to reproject all coordinates at once. If this fails, tries to reproject coordinate by coordinate.
/// It returns all coordinates in input order.
/// In case of success it returns `Some(Coordinate2D)` and `None` otherwise.
pub fn project_coordinates_fail_tolerant<P: CoordinateProjection>(
    i: &[Coordinate2D],
    p: &P,
) -> Vec<Option<Coordinate2D>> {
    if let Ok(projected_all) = p.project_coordinates(i) {
        return projected_all
            .into_iter()
            .map(Some)
            .collect::<Vec<Option<Coordinate2D>>>();
    }

    let individual_projected: Vec<Option<Coordinate2D>> = i
        .iter()
        .map(|&c| (c, c.reproject(p)))
        //.inspect(|(c, c_p)| {
        //    dbg!(c, c_p);
        //})
        .map(|(_, c_p)| c_p.ok())
        .collect();
    // For debuging use this to find oput how many coordinates could be transformed.
    //dbg!(
    //    individual_projected.iter().filter(|c| c.is_some()).count(),
    //    i.len()
    //);
    individual_projected
}

/// As [`project_coordinates_fail_tolerant`], but a coordinate that projects to infinity counts as
/// failed: for some projections, PROJ returns infinite coordinates instead of an error outside of
/// their domain, e.g., the inverse of Mollweide (ESRI:54009) outside of its ellipse.
fn project_finite_coordinates<P: CoordinateProjection>(
    coordinates: &[Coordinate2D],
    projector: &P,
) -> Vec<Option<Coordinate2D>> {
    project_coordinates_fail_tolerant(coordinates, projector)
        .into_iter()
        .map(|projected| projected.filter(|c| c.x.is_finite() && c.y.is_finite()))
        .collect()
}

/// this method performs the transformation of a query rectangle in `target` projection
/// to a new query rectangle with coordinates in the `source` projection
pub fn reproject_spatial_query<S: AxisAlignedRectangle, P: CoordinateProjection>(
    spatial_bounds: S,
    source: SpatialReference,
    target: SpatialReference,
    force_clipping: bool,
    metadata: &dyn CrsMetadataLookup,
) -> Result<Option<S>> {
    let (Some(_s_bbox), Some(p_bbox)) = reproject_and_unify_bbox_internal::<_, P>(
        spatial_bounds,
        target,
        source,
        force_clipping,
        metadata,
    )?
    else {
        return Ok(None);
    };

    Ok(Some(p_bbox))
}

/// Reproject a bounding box to the `target` projection and return the input and output bounding box
/// as a pair where both elements cover the same area of the original `source_bbox` in WGS84.
/// The pair is structured as `(source_bbox_clipped, target_bbox_clipped)`
pub fn reproject_and_unify_bbox<T: AxisAlignedRectangle, P: CoordinateProjection>(
    source_bbox: T,
    source: SpatialReference,
    target: SpatialReference,
    metadata: &dyn CrsMetadataLookup,
) -> Result<(Option<T>, Option<T>)> {
    reproject_and_unify_bbox_internal::<T, P>(source_bbox, source, target, true, metadata)
}

fn reproject_and_unify_bbox_internal<T: AxisAlignedRectangle, P: CoordinateProjection>(
    source_bbox: T,
    source: SpatialReference,
    target: SpatialReference,
    force_clipping: bool,
    metadata: &dyn CrsMetadataLookup,
) -> Result<(Option<T>, Option<T>)> {
    let proj_from_to = P::from_known_srs(source, target)?;
    let proj_to_from = P::from_known_srs(target, source)?;

    let target_bbox_clipped = source_bbox.reproject_clipped(&proj_from_to, metadata)?;

    if force_clipping {
        if let Some(target_b_clipped) = target_bbox_clipped {
            // If the non-clipped bbox reprojection failed, we use the clipped bbox
            let source_bbox_clipped = reproject_back(target_b_clipped, &proj_to_from, metadata)?;
            return Ok((Some(source_bbox_clipped), target_bbox_clipped));
        }
        return Ok((None, None));
    }

    let target_bbox_non_clipped = source_bbox.reproject(&proj_from_to).ok();

    if let (Some(target_b_clipped), Some(target_b_non_clipped)) =
        (target_bbox_clipped, target_bbox_non_clipped)
    {
        // If both bbox reprojections succeeded, we combine them
        let source_bbox_clipped = reproject_back(target_b_clipped, &proj_to_from, metadata)?;
        let source_bbox_non_clipped =
            reproject_back(target_b_non_clipped, &proj_to_from, metadata)?;
        let source_bbox_union = source_bbox_clipped.union(&source_bbox_non_clipped);
        let target_bbox_union = target_b_clipped.union(&target_b_non_clipped);
        Ok((Some(source_bbox_union), Some(target_bbox_union)))
    } else if let Some(target_b_clipped) = target_bbox_clipped {
        // If the non-clipped bbox reprojection failed, we use the clipped bbox
        let source_bbox_clipped = reproject_back(target_b_clipped, &proj_to_from, metadata)?;
        Ok((Some(source_bbox_clipped), target_bbox_clipped))
    } else if let Some(target_b_non_clipped) = target_bbox_non_clipped {
        // If the clipped bbox reprojection failed, we use the non-clipped bbox
        let source_bbox_non_clipped =
            reproject_back(target_b_non_clipped, &proj_to_from, metadata)?;
        Ok((Some(source_bbox_non_clipped), target_bbox_non_clipped))
    } else {
        // If both bbox reprojections failed, we return None
        Ok((None, None))
    }
}

/// Reproject the area of use of the `source` projection to the `target` projection and back. Return the back projected bounds and the area of use in the `target` projection.
pub fn reproject_and_unify_proj_bounds<T: AxisAlignedRectangle, P: CoordinateProjection>(
    source: SpatialReference,
    target: SpatialReference,
    metadata: &dyn CrsMetadataLookup,
) -> Result<(Option<T>, Option<T>)> {
    let proj_from_to = P::from_known_srs(source, target)?;
    let proj_to_from = P::from_known_srs(target, source)?;

    let target_bbox_clipped = metadata
        .lookup(source)?
        .area_of_use_projected::<T>()?
        .reproject_clipped(&proj_from_to, metadata)?; // TODO: can we intersect areas of use first?

    if let Some(target_b) = target_bbox_clipped {
        let source_bbox_clipped = reproject_back(target_b, &proj_to_from, metadata)?;
        Ok((Some(source_bbox_clipped), target_bbox_clipped))
    } else {
        Ok((None, None))
    }
}

/// Projects `bbox` back into the source, clipped to the area of use if a corner lies outside of the
/// domain of the projection, e.g., beyond the horizon of a geostationary satellite view
fn reproject_back<T: AxisAlignedRectangle, P: CoordinateProjection>(
    bbox: T,
    projector: &P,
    metadata: &dyn CrsMetadataLookup,
) -> Result<T> {
    bbox.reproject(projector)
        .or_else(|error| bbox.reproject_clipped(projector, metadata)?.ok_or(error))
}

#[cfg(test)]
mod tests {

    use crate::primitives::{BoundingBox2D, SpatialPartition2D};
    use crate::spatial_reference::{
        DefaultCoordinateProjector, GEOSTATIONARY_SATELLITE, GEOSTATIONARY_SATELLITE_HALF_DISK,
        GeodesyCoordinateProjector, MixedCrsMetadataProvider, ProjCoordinateProjector,
        SpatialReferenceAuthority,
    };
    use crate::util::well_known_data::{
        COLOGNE_EPSG_3857, COLOGNE_EPSG_4326, HAMBURG_EPSG_3857, HAMBURG_EPSG_4326,
        MARBURG_EPSG_3857, MARBURG_EPSG_4326,
    };
    use float_cmp::{approx_eq, assert_approx_eq};

    use super::*;

    /// The outline of bounds around a pole stays below it and misses longitudes.
    #[test]
    fn it_reprojects_bounds_around_a_pole_with_the_pole() {
        let ups_north = SpatialReference::new(SpatialReferenceAuthority::Epsg, 5041);
        let around_pole = SpatialPartition2D::new_unchecked(
            (500_000., 3_500_000.).into(),
            (3_500_000., 500_000.).into(),
        );
        let reprojected = |to| {
            around_pole
                .reproject_clipped(
                    &DefaultCoordinateProjector::from_known_srs(ups_north, to).unwrap(),
                    &MixedCrsMetadataProvider::default(),
                )
                .unwrap()
                .unwrap()
        };

        let geographic = reprojected(SpatialReference::epsg_4326());
        assert!(geographic.upper_left().y >= 89.99, "{geographic:?}");
        assert!(geographic.upper_left().x <= -179.9, "{geographic:?}");
        assert!(geographic.lower_right().x >= 179.9, "{geographic:?}");

        // Web Mercator cannot show the pole: up to the edge of its area of use, far above the
        // outline at about 76°
        let mercator = reprojected(SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857));
        assert!(
            mercator.upper_left().y >= 0.999 * 20_037_508.,
            "{mercator:?}"
        );
    }

    /// In Albers with a central meridian of −96°, the pole is an arc that a few longitudes miss.
    #[test]
    fn it_bounds_a_pole_that_is_an_arc_in_the_target() {
        let epsg = |code| SpatialReference::new(SpatialReferenceAuthority::Epsg, code);
        let [Some((_, in_bounds)), _] =
            PoleBounds::new::<DefaultCoordinateProjector>(epsg(5041), epsg(5070)).0
        else {
            panic!("UPS North has a north pole");
        };

        let to_albers =
            DefaultCoordinateProjector::from_known_srs(SpatialReference::epsg_4326(), epsg(5070))
                .unwrap();
        // the arc bulges a little between the samples
        let tolerance = in_bounds.size_x().max(in_bounds.size_y()) / 1000.;
        let (min, max) = (in_bounds.upper_left(), in_bounds.lower_right());
        for longitude in (-1800..=1800).map(|l| f64::from(l) / 10.) {
            let c = to_albers
                .project_coordinate(Coordinate2D::new(longitude, 89.9999))
                .unwrap();
            assert!(
                c.x >= min.x - tolerance
                    && c.x <= max.x + tolerance
                    && c.y >= max.y - tolerance
                    && c.y <= min.y + tolerance,
                "{longitude}°: {c:?} is outside of {in_bounds:?}"
            );
        }
    }

    // For testing, we use the default coordinate projector which may change!
    // TODO: we need to test all the different projectors!
    type CoordinateProjector = DefaultCoordinateProjector;

    #[test]
    fn new_proj() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to);
        assert!(p.is_ok());
    }

    #[test]
    fn new_proj_fail() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 8_008_135);
        let p = CoordinateProjector::new(from, to);
        assert!(p.is_err());
    }

    #[test]
    fn proj_coordinate_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();
        let rp = p.project_coordinate(MARBURG_EPSG_4326).unwrap();

        assert!(approx_eq!(f64, rp.x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.y, MARBURG_EPSG_3857.y));
    }

    #[test]
    fn reproject_coordinate_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();
        let rp = MARBURG_EPSG_4326.reproject(&p).unwrap();

        assert!(approx_eq!(f64, rp.x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.y, MARBURG_EPSG_3857.y));
    }

    #[test]
    fn reproject_line_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();

        let l = Line {
            start: MARBURG_EPSG_4326,
            end: COLOGNE_EPSG_4326,
        };
        let rl = l.reproject(&p).unwrap();

        assert!(approx_eq!(f64, rl.start.x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rl.start.y, MARBURG_EPSG_3857.y));
        assert!(approx_eq!(f64, rl.end.x, COLOGNE_EPSG_3857.x));
        assert!(approx_eq!(f64, rl.end.y, COLOGNE_EPSG_3857.y));
    }

    #[test]
    fn reproject_bounding_box_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();

        let bbox =
            BoundingBox2D::from_coord_ref_iter(&[MARBURG_EPSG_4326, COLOGNE_EPSG_4326]).unwrap();

        let rl = bbox.reproject(&p).unwrap();

        assert!(approx_eq!(f64, rl.lower_left().x, COLOGNE_EPSG_3857.x));
        assert!(approx_eq!(f64, rl.lower_left().y, MARBURG_EPSG_3857.y));
        assert!(approx_eq!(f64, rl.upper_right().x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rl.upper_right().y, COLOGNE_EPSG_3857.y));
    }

    #[test]
    fn reproject_multi_point_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();

        let cs = vec![MARBURG_EPSG_4326, COLOGNE_EPSG_4326];

        let mp = MultiPoint::new(cs).unwrap();
        let rp = mp.reproject(&p).unwrap();

        assert!(approx_eq!(f64, rp.points()[0].x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.points()[0].y, MARBURG_EPSG_3857.y));
        assert!(approx_eq!(f64, rp.points()[1].x, COLOGNE_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.points()[1].y, COLOGNE_EPSG_3857.y));
    }

    #[test]
    fn reproject_multi_line_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();

        let cs = vec![vec![
            MARBURG_EPSG_4326,
            COLOGNE_EPSG_4326,
            HAMBURG_EPSG_4326,
        ]];

        let mp = MultiLineString::new(cs).unwrap();
        let rp = mp.reproject(&p).unwrap();

        assert!(approx_eq!(f64, rp.lines()[0][0].x, MARBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.lines()[0][0].y, MARBURG_EPSG_3857.y));
        assert!(approx_eq!(f64, rp.lines()[0][1].x, COLOGNE_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.lines()[0][1].y, COLOGNE_EPSG_3857.y));
        assert!(approx_eq!(f64, rp.lines()[0][2].x, HAMBURG_EPSG_3857.x));
        assert!(approx_eq!(f64, rp.lines()[0][2].y, HAMBURG_EPSG_3857.y));
    }

    #[test]
    fn reproject_multi_polygon_4326_900913() {
        let from = SpatialReference::epsg_4326();
        let to = SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913);
        let p = CoordinateProjector::new(from, to).unwrap();

        let cs = vec![vec![vec![
            MARBURG_EPSG_4326,
            COLOGNE_EPSG_4326,
            HAMBURG_EPSG_4326,
            MARBURG_EPSG_4326,
        ]]];

        let mp = MultiPolygon::new(cs).unwrap();
        let rp = mp.reproject(&p).unwrap();

        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][0].x,
            MARBURG_EPSG_3857.x
        ));
        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][0].y,
            MARBURG_EPSG_3857.y
        ));
        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][1].x,
            COLOGNE_EPSG_3857.x
        ));
        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][1].y,
            COLOGNE_EPSG_3857.y
        ));
        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][2].x,
            HAMBURG_EPSG_3857.x
        ));
        assert!(approx_eq!(
            f64,
            rp.polygons()[0][0][2].y,
            HAMBURG_EPSG_3857.y
        ));
    }

    #[test]
    fn reproject_clipped_bbox_4326_3857() {
        let bbox = BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into());
        let p = CoordinateProjector::new(
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
        )
        .unwrap();

        let projected = bbox
            .reproject_clipped(&p, &MixedCrsMetadataProvider::default())
            .unwrap()
            .unwrap();
        let expected = BoundingBox2D::new_unchecked(
            (-20_037_508.342_789_244, -20_048_966.104_014_6).into(),
            (20_037_508.342_789_244, 20_048_966.104_014_594).into(),
        );

        assert!(approx_eq!(
            BoundingBox2D,
            projected,
            expected,
            epsilon = 0.000_001
        ));
    }

    #[test]
    fn reproject_clipped_bbox_3857_900913() {
        let bbox = BoundingBox2D::new_unchecked(
            (-20_037_508.342_789_244, -20_048_966.104_014_6).into(),
            (20_037_508.342_789_244, 20_048_966.104_014_594).into(),
        );
        let p = CoordinateProjector::new(
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 900_913),
        )
        .unwrap();

        let projected = bbox
            .reproject_clipped(&p, &MixedCrsMetadataProvider::default())
            .unwrap()
            .unwrap();
        let expected = BoundingBox2D::new_unchecked(
            (-20_037_508.342_789_244, -20_048_966.104_014_6).into(),
            (20_037_508.342_789_244, 20_048_966.104_014_594).into(),
        );

        assert!(approx_eq!(
            BoundingBox2D,
            projected,
            expected,
            epsilon = 0.000_001
        ));
    }

    #[test]
    fn suggest_pixel_size_gdal() {
        // This test uses the specs of the SRTM tile "srtm_38_03.tif"
        let ul_c = (5.0, 50.0).into();
        let lr_c = (10.0, 45.0).into();
        let x_pixels: f64 = 6000.;
        let y_pixels = 6000.;

        let bbox = BoundingBox2D::new_upper_left_lower_right(ul_c, lr_c).unwrap();

        let spatial_resolution =
            SpatialResolution::new_unchecked(bbox.size_x() / x_pixels, bbox.size_y() / y_pixels);

        assert!(approx_eq!(
            f64,
            spatial_resolution.x().get(),
            0.000_833_333,
            epsilon = 0.000_000_1
        ));
        assert!(approx_eq!(
            f64,
            spatial_resolution.y().get(),
            0.000_833_333,
            epsilon = 0.000_000_1
        ));

        let projector = CoordinateProjector::new(
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632), //EPSG4326 --> UTM 32 N
        )
        .unwrap();

        let sugg_pixel_size = suggest_pixel_size_like_gdal(
            bbox,
            spatial_resolution,
            &projector,
            &MixedCrsMetadataProvider::default(),
        )
        .unwrap();

        assert!(approx_eq!(
            f64,
            sugg_pixel_size.x().get(),
            sugg_pixel_size.y().get()
        ));
        assert!(approx_eq!(
            f64,
            sugg_pixel_size.x().get(),
            79.088_974_450_690_5, // this is the pixel size GDAL generates when reprojecting the SRTM tile.
            epsilon = 0.000_000_1
        ));
    }

    #[test]
    fn suggest_pixel_size_cross() {
        // This test uses the specs of the SRTM tile "srtm_38_03.tif"
        let ul_c = (5.0, 50.0).into();
        let lr_c = (10.0, 45.0).into();
        let x_pixels: f64 = 6000.;
        let y_pixels = 6000.;

        let bbox = BoundingBox2D::new_upper_left_lower_right(ul_c, lr_c).unwrap();

        let spatial_resolution =
            SpatialResolution::new_unchecked(bbox.size_x() / x_pixels, bbox.size_y() / y_pixels);

        assert!(approx_eq!(
            f64,
            spatial_resolution.x().get(),
            0.000_833_333,
            epsilon = 0.000_000_1
        ));
        assert!(approx_eq!(
            f64,
            spatial_resolution.y().get(),
            0.000_833_333,
            epsilon = 0.000_000_1
        ));

        let projector = CoordinateProjector::new(
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632), //EPSG4326 --> UTM 32 N
        )
        .unwrap();

        let sugg_pixel_size =
            suggest_pixel_size_from_diag_cross(bbox, spatial_resolution, &projector).unwrap();

        assert!(approx_eq!(
            f64,
            sugg_pixel_size.x().get(),
            sugg_pixel_size.y().get()
        ));
        assert!(approx_eq!(
            f64,
            sugg_pixel_size.x().get(),
            79.088_974_450_690_5, // this is the pixel size GDAL generates when reprojecting the SRTM tile.
            epsilon = 0.000_000_1
        ));
    }

    /// Pins the pixel size suggestion for source layer bounds that reach regions the
    /// target projection cannot represent: a corner exactly on the EPSG:3857 pole
    /// singularity and a corner beyond the source CRS domain (latitude below -90). Such
    /// bounds are common for simple square world grids, and any projector must produce a
    /// finite, positive and plausible suggestion for them instead of an astronomic or
    /// failed value. All available projectors must agree on the result so consumers stay
    /// independent of the projector choice.
    ///
    /// This scenario originally surfaced as an HTTP 500 when serving such a layer
    /// through OGC API tiles, hence the concrete reprojection from EPSG 4326 to
    /// EPSG:3857 (`WebMercatorQuad` tiling).
    #[test]
    fn it_suggests_representable_pixel_sizes_for_unrepresentable_source_bounds() {
        let src = SpatialReference::epsg_4326();
        let tgt = SpatialReference::web_mercator();

        // The CI NDVI layer: GeoTransform((-180, 90), 0.1, -0.1), grid 1800x3600.
        let ul_c = (-180.0, 90.0).into();
        let lr_c = (0.0, -270.0).into();
        let bbox = BoundingBox2D::new_upper_left_lower_right(ul_c, lr_c).unwrap();
        let spatial_resolution = SpatialResolution::new_unchecked(0.1, 0.1);

        let proj_suggestion = {
            let projector = ProjCoordinateProjector::from_known_srs(src, tgt).unwrap();
            suggest_pixel_size_like_gdal(
                bbox,
                spatial_resolution,
                &projector,
                &MixedCrsMetadataProvider::default(),
            )
            .unwrap()
        };
        let geodesy_suggestion = {
            let projector = GeodesyCoordinateProjector::from_known_srs(src, tgt).unwrap();
            suggest_pixel_size_like_gdal(
                bbox,
                spatial_resolution,
                &projector,
                &MixedCrsMetadataProvider::default(),
            )
            .unwrap()
        };
        let default_suggestion = {
            let projector = DefaultCoordinateProjector::from_known_srs(src, tgt).unwrap();
            suggest_pixel_size_like_gdal(
                bbox,
                spatial_resolution,
                &projector,
                &MixedCrsMetadataProvider::default(),
            )
            .unwrap()
        };

        // Whatever the projector, the suggestion must be finite and positive and in a
        // plausible magnitude (~11.1 km/px for this layer). Anything outside this range
        // means the pole/invalid-corner handling regressed; in particular a suggestion
        // below ~0.0093 m/px (the finest WebMercatorQuad cell) degrades into an invalid
        // interpolation fraction in `find_next_best_resolution`.
        for (label, s) in [
            ("proj", &proj_suggestion),
            ("geodesy", &geodesy_suggestion),
            ("default", &default_suggestion),
        ] {
            assert!(
                s.x().is_finite() && s.y().is_finite(),
                "{label} suggested pixel size must be finite, got {s:?}"
            );
            assert!(
                s.x() > 0.0 && s.y() > 0.0,
                "{label} suggested pixel size must be positive, got {s:?}"
            );
            assert!(
                s.x() > 1_000.0 && s.x() < 100_000.0,
                "{label} suggested pixel size out of expected magnitude, got {s:?}"
            );
        }

        // The projectors must agree on the suggestion within floating point noise: they
        // were pinned to 11137.041708704 m/px after clipping the pole-spanning bounds.
        let reference = proj_suggestion.x().get();
        assert!(
            approx_eq!(
                f64,
                geodesy_suggestion.x().get(),
                reference,
                epsilon = 0.000_000_1
            ) && approx_eq!(
                f64,
                default_suggestion.x().get(),
                reference,
                epsilon = 0.000_000_1
            ),
            "projectors diverge: proj={proj_suggestion:?}, geodesy={geodesy_suggestion:?}, default={default_suggestion:?}"
        );
    }

    #[test]
    fn it_reprojects_and_unifies_bbox() {
        let bbox = SpatialPartition2D::new_unchecked((-180., 90.).into(), (180., -90.).into());

        let (input, output) = reproject_and_unify_bbox_internal::<_, CoordinateProjector>(
            bbox,
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
            true,
            &MixedCrsMetadataProvider::default(),
        )
        .unwrap();

        assert_approx_eq!(
            SpatialPartition2D,
            input.unwrap(),
            SpatialPartition2D::new_unchecked((-180., 85.06).into(), (180., -85.06).into())
        );

        assert_approx_eq!(
            SpatialPartition2D,
            output.unwrap(),
            SpatialPartition2D::new_unchecked(
                (-20_037_508.342_789_244, 20_048_966.104_014_594).into(),
                (20_037_508.342_789_244, -20_048_966.104_014_594).into()
            )
        );
    }

    /* This part of the tests is problematic since the valid bounds of UTM32 are a lot smaller then the wgs84 bounds and we put in "illegal" values for testing with clip which the static provider can not resolve

    #[test]
    fn it_projects_and_unifies_bbox_utm32() {
        let (input, output) = reproject_and_unify_bbox_internal::<_, CoordinateProjector>(
            bbox,
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 25832),
            false,
        )
        .unwrap();

        assert_eq!(
            input.unwrap(),
            SpatialPartition2D::new_unchecked(
                (-179.534_226_944_867_13, 84.365_580_084_111_7).into(),
                (180., -73.092_416_467_242_37).into()
            )
        );

        assert_eq!(
            output.unwrap(),
            SpatialPartition2D::new_unchecked(
                (239_323.444_975_331_9, 19_995_929.885_877_542).into(),
                (1_505_646.899_515_872, -17_479_695.521_371_62).into()
            )
        );

        let (input, output) = reproject_and_unify_bbox_internal::<_, CoordinateProjector>(
            bbox,
            SpatialReference::epsg_4326(),
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 25832),
            true,
        )
        .unwrap();

        assert_eq!(
            input.unwrap(),
            SpatialPartition2D::new_unchecked(
                (-13.447_614_202_942_217, 84.337_770_726_671_31).into(),
                (31.515_032_504_485_223, 38.721_273_539_513_95).into()
            )
        );

        assert_eq!(
            output.unwrap(),
            SpatialPartition2D::new_unchecked(
                (239_323.444_975_331_9, 9_365_801.909_364_037).into(),
                (761_545.650_790_771_2, 4_290_144.085_983_968).into()
            )
        );
    }
    */

    fn msg_full_disk() -> SpatialGridDefinition {
        let half_disk = GEOSTATIONARY_SATELLITE_HALF_DISK;
        let pixel_size = 2. * half_disk / 3712.;
        SpatialGridDefinition::new(
            GeoTransform::new((-half_disk, half_disk).into(), pixel_size, -pixel_size).unwrap(),
            GridBoundingBox::new_unchecked([0, 0], [3711, 3711]),
        )
    }

    /// The disk ends at the horizon of the satellite, inside the corners of its area of use.
    #[test]
    fn it_reprojects_bounds_into_a_geostationary_satellite_view() {
        let projector =
            CoordinateProjector::new(SpatialReference::epsg_4326(), GEOSTATIONARY_SATELLITE)
                .unwrap();
        let metadata = MixedCrsMetadataProvider::default();

        let world = BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into())
            .reproject_clipped(&projector, &metadata)
            .unwrap()
            .unwrap();
        assert!(approx_eq!(
            BoundingBox2D,
            world,
            BoundingBox2D::new_unchecked(
                (-5_434_177.740_974_26, -5_416_234.250_855_23).into(),
                (5_434_177.740_974_26, 5_416_234.250_855_23).into(),
            ),
            epsilon = 0.001
        ));

        let beyond_the_horizon =
            BoundingBox2D::new_unchecked((120., 0.).into(), (150., 30.).into())
                .reproject_clipped(&projector, &metadata)
                .unwrap();
        assert_eq!(beyond_the_horizon, None);
    }

    #[test]
    fn it_reprojects_bounds_out_of_a_geostationary_satellite_view() {
        let half_disk = GEOSTATIONARY_SATELLITE_HALF_DISK;
        let full_disk = BoundingBox2D::new_unchecked(
            (-half_disk, -half_disk).into(),
            (half_disk, half_disk).into(),
        );
        let metadata = MixedCrsMetadataProvider::default();

        let projector =
            CoordinateProjector::new(GEOSTATIONARY_SATELLITE, SpatialReference::epsg_4326())
                .unwrap();
        let wgs84 = full_disk
            .reproject_clipped(&projector, &metadata)
            .unwrap()
            .unwrap();
        // up to the horizon of the satellite at 81.2995° and 81.3282°, which the bisection of the
        // samples approaches from the inside
        let horizon = Coordinate2D::new(81.299_48, 81.328_2);
        assert!(approx_eq!(
            Coordinate2D,
            wgs84.upper_right(),
            horizon,
            epsilon = 0.01
        ));
        assert!(approx_eq!(
            Coordinate2D,
            wgs84.lower_left(),
            horizon * -1.,
            epsilon = 0.01
        ));
        assert!(wgs84.upper_right().x <= horizon.x && wgs84.upper_right().y <= horizon.y);

        // a query in the satellite view on a source in WGS 84
        let query = reproject_spatial_query::<_, CoordinateProjector>(
            full_disk,
            SpatialReference::epsg_4326(),
            GEOSTATIONARY_SATELLITE,
            true,
            &metadata,
        )
        .unwrap()
        .unwrap();
        assert!(approx_eq!(BoundingBox2D, query, wgs84, epsilon = 0.000_001));
    }

    #[test]
    fn it_suggests_grids_into_and_out_of_a_geostationary_satellite_view() {
        let metadata = MixedCrsMetadataProvider::default();

        let wgs84 = suggest_output_spatial_grid_like_gdal_helper::<CoordinateProjector>(
            &msg_full_disk(),
            GEOSTATIONARY_SATELLITE,
            SpatialReference::epsg_4326(),
            &metadata,
        )
        .unwrap();
        let wgs84_bounds = wgs84.spatial_partition();
        assert!(wgs84_bounds.lower_left().x > -81.3 && wgs84_bounds.upper_right().x < 81.3);
        assert!(wgs84_bounds.lower_left().y > -81.3 && wgs84_bounds.upper_right().y < 81.3);

        let world = SpatialGridDefinition::new(
            GeoTransform::new((-180., 90.).into(), 0.1, -0.1).unwrap(),
            GridBoundingBox::new_unchecked([0, 0], [1799, 3599]),
        );
        let disk = suggest_output_spatial_grid_like_gdal_helper::<CoordinateProjector>(
            &world,
            SpatialReference::epsg_4326(),
            GEOSTATIONARY_SATELLITE,
            &metadata,
        )
        .unwrap()
        .spatial_partition();
        let half_disk = GEOSTATIONARY_SATELLITE_HALF_DISK;
        assert!(disk.lower_left().x >= -half_disk && disk.upper_right().x <= half_disk);
        assert!(disk.lower_left().y >= -half_disk && disk.upper_right().y <= half_disk);
    }

    /// Bounds over the horizon reach as far as the earth inside of them, which the points of their
    /// outline beyond the horizon miss
    #[test]
    fn it_reprojects_bounds_over_the_horizon_of_a_geostationary_satellite_view() {
        let projector =
            CoordinateProjector::new(GEOSTATIONARY_SATELLITE, SpatialReference::epsg_4326())
                .unwrap();
        let over_the_horizon =
            BoundingBox2D::new_unchecked((0., 5_000_000.).into(), (1_500_000., 5_416_000.).into());

        let projected = over_the_horizon
            .reproject_clipped(&projector, &MixedCrsMetadataProvider::default())
            .unwrap()
            .unwrap();

        // the earth inside of the bounds reaches 59° E, the outline only 43° E
        assert!(projected.upper_right().x > 59., "{projected:?}");
        assert!(projected.upper_right().x < 81.3, "{projected:?}");
    }

    /// PROJ returns infinite coordinates for points outside of the ellipse of Mollweide, which
    /// count as outside of the domain
    #[test]
    fn it_reprojects_bounds_over_the_edge_of_mollweide() {
        let projector = CoordinateProjector::new(
            SpatialReference::new(SpatialReferenceAuthority::Esri, 54009),
            SpatialReference::epsg_4326(),
        )
        .unwrap();
        let over_the_edge = BoundingBox2D::new_unchecked(
            (12_000_000., 5_000_000.).into(),
            (18_000_000., 9_000_000.).into(),
        );

        let projected = over_the_edge
            .reproject_clipped(&projector, &MixedCrsMetadataProvider::default())
            .unwrap()
            .unwrap();

        for c in [projected.lower_left(), projected.upper_right()] {
            assert!(c.x.is_finite() && c.y.is_finite(), "{projected:?}");
        }
        assert!(projected.upper_right().x <= 180. && projected.upper_right().y <= 90.);
    }
}
