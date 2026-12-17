use super::{GeoTransformAccess, GridBoundingBox2D, GridBounds, GridIdx, GridIdx2D};
use crate::{
    error,
    primitives::{
        AxisAlignedRectangle, BoundingBox2D, Coordinate2D, SpatialPartition2D, SpatialResolution,
    },
    util::{NonZeroFiniteF64, Result, test::TestDefault},
};
use float_cmp::{ApproxEq, F64Margin, approx_eq};
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use typed_floats::tf64;

/// This is a typedef for the `GDAL GeoTransform`. It represents an affine transformation matrix.
pub type GdalGeoTransform = [f64; 6];

/// The largest distance, in pixels, at which [`GeoTransform::is_valid_pixel_edge`] still accepts a coordinate as a
/// pixel edge.
pub const PIXEL_EDGE_TOLERANCE: f64 = 1e-6;

/// The largest distance, in pixels, of a tile origin from the origin of its grid. Farther, the
/// float rounding of the distance exceeds [`PIXEL_EDGE_TOLERANCE`], so the nearest pixel edge is
/// no longer well defined; it also keeps pixel indices far from overflowing.
pub const MAX_TILE_ORIGIN_PIXELS: f64 = PIXEL_EDGE_TOLERANCE / f64::EPSILON;

/// The `GeoTransform` specifies the relation between pixel coordinates and geographic coordinates.
/// The pixel sizes are always finite and non-zero, which is enforced by their type.
/// Usually, the x pixel size is positive and the y pixel size is negative, but upside-down datasets
/// have a positive y pixel size. For raster tiles the origin is always the upper left corner.
/// In the global grid for the `TilingStrategy` the origin is always located at (0, 0).
#[derive(Copy, Clone, PartialEq, Debug, Serialize, Deserialize, ToSql, FromSql)]
#[serde(rename_all = "camelCase")]
pub struct GeoTransform {
    pub origin_coordinate: Coordinate2D,
    x_pixel_size: NonZeroFiniteF64,
    y_pixel_size: NonZeroFiniteF64,
}

impl GeoTransform {
    /// Generates a new `GeoTransform`, if the origin is finite and the pixel sizes are finite and non-zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use geoengine_datatypes::raster::{GeoTransform};
    ///
    /// let geo_transform = GeoTransform::new((0.0, 0.0).into(), 1.0, -1.0).unwrap();
    ///
    /// assert!(GeoTransform::new((0.0, 0.0).into(), 0.0, -1.0).is_err());
    /// ```
    ///
    #[inline]
    pub fn new(
        origin_coordinate: Coordinate2D,
        x_pixel_size: f64,
        y_pixel_size: f64,
    ) -> Result<Self> {
        let invalid = || error::InvalidGeoTransform {
            origin_coordinate,
            x_pixel_size,
            y_pixel_size,
        };

        ensure!(
            origin_coordinate.x.is_finite() && origin_coordinate.y.is_finite(),
            invalid()
        );
        let (Ok(x_pixel_size_typed), Ok(y_pixel_size_typed)) = (
            NonZeroFiniteF64::new(x_pixel_size),
            NonZeroFiniteF64::new(y_pixel_size),
        ) else {
            return invalid().fail();
        };

        Ok(Self::new_typed(
            origin_coordinate,
            x_pixel_size_typed,
            y_pixel_size_typed,
        ))
    }

    /// Generates a new `GeoTransform` from known-valid values, e.g. constants.
    ///
    /// # Panics
    ///
    /// If the origin is not finite or a pixel size is zero or not finite.
    #[inline]
    pub fn new_unchecked(
        origin_coordinate: Coordinate2D,
        x_pixel_size: f64,
        y_pixel_size: f64,
    ) -> Self {
        Self::new(origin_coordinate, x_pixel_size, y_pixel_size)
            .expect("the geo transform must be valid")
    }

    /// Generates a new `GeoTransform` from pixel sizes that are already validated.
    #[inline]
    pub fn new_typed(
        origin_coordinate: Coordinate2D,
        x_pixel_size: impl Into<NonZeroFiniteF64>,
        y_pixel_size: impl Into<NonZeroFiniteF64>,
    ) -> Self {
        Self {
            origin_coordinate,
            x_pixel_size: x_pixel_size.into(),
            y_pixel_size: y_pixel_size.into(),
        }
    }

    /// Generates a new `GeoTransform` with explicit x, y values of the upper left edge
    ///
    /// # Examples
    ///
    /// ```
    /// use geoengine_datatypes::raster::{GeoTransform};
    ///
    /// let geo_transform = GeoTransform::new_with_coordinate_x_y(0.0, 1.0, 0.0, -1.0).unwrap();
    /// ```
    #[inline]
    pub fn new_with_coordinate_x_y(
        origin_coordinate_x: f64,
        x_pixel_size: f64,
        origin_coordinate_y: f64,
        y_pixel_size: f64,
    ) -> Result<Self> {
        Self::new(
            (origin_coordinate_x, origin_coordinate_y).into(),
            x_pixel_size,
            y_pixel_size,
        )
    }

    /// Generates a new `GeoTransform` with explicit x, y values of the upper left edge from known-valid values, e.g. constants.
    ///
    /// # Panics
    ///
    /// If the origin is not finite or a pixel size is zero or not finite.
    #[inline]
    pub fn new_with_coordinate_x_y_unchecked(
        origin_coordinate_x: f64,
        x_pixel_size: f64,
        origin_coordinate_y: f64,
        y_pixel_size: f64,
    ) -> Self {
        Self::new_unchecked(
            (origin_coordinate_x, origin_coordinate_y).into(),
            x_pixel_size,
            y_pixel_size,
        )
    }

    pub fn x_pixel_size(&self) -> tf64::NonZeroNonNaNFinite {
        self.x_pixel_size.into()
    }

    pub fn y_pixel_size(&self) -> tf64::NonZeroNonNaNFinite {
        self.y_pixel_size.into()
    }

    pub fn y_axis_is_neg(&self) -> bool {
        self.y_pixel_size().is_sign_negative()
    }

    /// Transforms a grid coordinate (row, column) ~ (y, x) into a SRS coordinate (x,y)
    /// The resulting coordinate is the upper left coordinate of the pixel
    /// See GDAL documentation for more details (including the two ignored parameters): <https://gdal.org/user/raster_data_model.html>
    ///
    /// # Examples
    ///
    /// ```
    /// use geoengine_datatypes::raster::{GeoTransform};
    /// use geoengine_datatypes::primitives::{Coordinate2D};
    ///
    /// let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);
    /// assert_eq!(geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d([0, 0].into()), (0.0, 0.0).into())
    /// ```
    ///
    #[inline]
    pub fn grid_idx_to_pixel_upper_left_coordinate_2d(
        &self,
        grid_index: GridIdx2D,
    ) -> Coordinate2D {
        let GridIdx([.., grid_index_y, grid_index_x]) = grid_index;
        let coord_x = self.origin_coordinate.x + (grid_index_x as f64) * self.x_pixel_size().get();
        let coord_y = self.origin_coordinate.y + (grid_index_y as f64) * self.y_pixel_size().get();
        Coordinate2D::new(coord_x, coord_y)
    }

    /// Transforms a grid coordinate (row, column) ~ (y, x) into a SRS coordinate (x,y)
    /// The resulting coordinate is the coordinate of the center of the pixel
    #[inline]
    pub fn grid_idx_to_pixel_center_coordinate_2d(&self, grid_index: GridIdx2D) -> Coordinate2D {
        let GridIdx([.., grid_index_y, grid_index_x]) = grid_index;
        let coord_x =
            self.origin_coordinate.x + (grid_index_x as f64 + 0.5) * self.x_pixel_size().get();
        let coord_y =
            self.origin_coordinate.y + (grid_index_y as f64 + 0.5) * self.y_pixel_size().get();
        Coordinate2D::new(coord_x, coord_y)
    }

    /// Transforms an SRS coordinate (x,y) into a grid coordinate (row, column) ~ (y, x)
    /// This method selects the grid index with the center nearest to the coordinate.
    ///
    /// # Examples
    ///
    /// ```
    /// use geoengine_datatypes::raster::{GeoTransform};
    /// use geoengine_datatypes::primitives::{Coordinate2D};
    ///
    /// let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);
    /// assert_eq!(geo_transform.coordinate_to_grid_idx_2d((0.0, 0.0).into()), [0, 0].into())
    /// ```
    ///
    #[inline]
    pub fn coordinate_to_grid_idx_2d(&self, coord: Coordinate2D) -> GridIdx2D {
        let grid_x_index =
            ((coord.x - self.origin_coordinate.x) / self.x_pixel_size().get()).floor() as isize;
        let grid_y_index =
            ((coord.y - self.origin_coordinate.y) / self.y_pixel_size().get()).floor() as isize;
        [grid_y_index, grid_x_index].into()
    }

    /// create the worldfile content for this `GeoTransform`
    pub fn worldfile_string(&self) -> String {
        format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            self.x_pixel_size().get(),
            0.,
            0.,
            self.y_pixel_size().get(),
            self.origin_coordinate.x + (self.x_pixel_size().get() / 2.),
            self.origin_coordinate.y - (self.y_pixel_size().get() / 2.)
        )
    }

    pub fn spatial_resolution(&self) -> SpatialResolution {
        // TODO: should honor negative y size
        SpatialResolution::new_typed(self.x_pixel_size.abs(), self.y_pixel_size.abs())
    }

    /// The smallest and the largest pixel index, in grid order, that the rectangle between `a` and `b` covers, for
    /// pixel sizes of any sign. A rectangle that starts or ends within `tolerance` pixels of a pixel edge, e.g. by
    /// float noise, does not cover the pixel on the other side of that edge.
    fn covered_pixel_range(
        &self,
        a: Coordinate2D,
        b: Coordinate2D,
        tolerance: f64,
    ) -> (GridIdx2D, GridIdx2D) {
        let axis = |a: f64, b: f64, origin: f64, pixel_size: f64| {
            let (a, b) = ((a - origin) / pixel_size, (b - origin) / pixel_size);
            let (min, max) = (a.min(b), a.max(b));
            // never beyond the other end, e.g. in rectangles narrower than the tolerances
            let last = (max - tolerance).floor().max(min.floor());
            let first = (min + tolerance).floor().min(last);
            (first as isize, last as isize)
        };
        let (x_first, x_last) = axis(
            a.x,
            b.x,
            self.origin_coordinate.x,
            self.x_pixel_size().get(),
        );
        let (y_first, y_last) = axis(
            a.y,
            b.y,
            self.origin_coordinate.y,
            self.y_pixel_size().get(),
        );
        ([y_first, x_first].into(), [y_last, x_last].into())
    }

    /// Transform a `BoundingBox2D` into the `GridBoundingBox2D` of all pixels it intersects, including those it only
    /// touches at an edge.
    #[inline]
    pub fn bounding_box_2d_to_intersecting_grid_bounds(
        &self,
        bounding_box: &BoundingBox2D,
    ) -> GridBoundingBox2D {
        let (first, last) =
            self.covered_pixel_range(bounding_box.upper_left(), bounding_box.lower_right(), 0.);
        GridBoundingBox2D::new_unchecked(first, last)
    }

    /// Transform a `SpatialPartition2D` into a `GridBoundingBox`
    #[inline]
    pub fn spatial_to_grid_bounds(
        &self,
        spatial_partition: &SpatialPartition2D,
    ) -> GridBoundingBox2D {
        // the lower right edge is not part of the partition, and float noise at either edge adds no pixel
        let (first, last) = self.covered_pixel_range(
            spatial_partition.upper_left(),
            spatial_partition.lower_right(),
            PIXEL_EDGE_TOLERANCE,
        );
        GridBoundingBox2D::new_unchecked(first, last)
    }

    pub fn grid_to_spatial_bounds<S: GridBounds<IndexArray = [isize; 2]>>(
        &self,
        grid_bounds: &S,
    ) -> SpatialPartition2D {
        let a = self.grid_idx_to_pixel_upper_left_coordinate_2d(grid_bounds.min_index());
        let b = self.grid_idx_to_pixel_upper_left_coordinate_2d(grid_bounds.max_index() + 1);

        SpatialPartition2D::new_unchecked(
            (a.x.min(b.x), a.y.max(b.y)).into(),
            (a.x.max(b.x), a.y.min(b.y)).into(),
        )
    }

    pub fn origin_coordinate(&self) -> Coordinate2D {
        self.origin_coordinate
    }

    #[must_use]
    pub fn shift_by_pixel_offset(&self, offset: GridIdx2D) -> Self {
        GeoTransform::new_typed(
            self.grid_idx_to_pixel_upper_left_coordinate_2d(offset),
            self.x_pixel_size,
            self.y_pixel_size,
        )
    }

    /// The index of the pixel edge nearest to `coordinate`.
    /// If `coordinate` lies on a pixel centre, the tie goes to the larger index, independent of float noise.
    pub fn nearest_pixel_edge(&self, coordinate: Coordinate2D) -> GridIdx2D {
        let nearest = |value: f64, origin: f64, pixel_size: f64| {
            ((value - origin) / pixel_size + 0.5 + PIXEL_EDGE_TOLERANCE).floor() as isize
        };
        [
            nearest(
                coordinate.y,
                self.origin_coordinate.y,
                self.y_pixel_size().get(),
            ),
            nearest(
                coordinate.x,
                self.origin_coordinate.x,
                self.x_pixel_size().get(),
            ),
        ]
        .into()
    }

    /// A tile origin must be at most [`MAX_TILE_ORIGIN_PIXELS`] pixels from the origin in each axis.
    ///
    /// # Errors
    /// If it is farther or not finite.
    pub fn ensure_tile_origin_in_range(&self, tile_origin: Coordinate2D) -> Result<()> {
        let in_range = |value: f64, origin: f64, pixel_size: f64| {
            ((value - origin) / pixel_size).abs() <= MAX_TILE_ORIGIN_PIXELS
        };
        ensure!(
            in_range(
                tile_origin.x,
                self.origin_coordinate.x,
                self.x_pixel_size().get()
            ) && in_range(
                tile_origin.y,
                self.origin_coordinate.y,
                self.y_pixel_size().get()
            ),
            error::TileOriginOutOfRange {
                tile_origin,
                max_pixels: MAX_TILE_ORIGIN_PIXELS,
            }
        );
        Ok(())
    }

    pub fn nearest_pixel_edge_coordinate(&self, coordinate: Coordinate2D) -> Coordinate2D {
        self.grid_idx_to_pixel_upper_left_coordinate_2d(self.nearest_pixel_edge(coordinate))
    }

    /// `coordinate` is a valid pixel edge if it is approximately equal to the nearest pixel edge, within floating point
    /// precision or within [`PIXEL_EDGE_TOLERANCE`] pixels.
    ///
    /// The pixel tolerance covers grids whose pixel sizes differ in the last bits, e.g. when GDAL derives them from
    /// the coordinate vectors of `NetCDF` files: over thousands of pixels, the edges then drift apart by far more than
    /// the floating point precision of the coordinates, but by far less than a pixel.
    pub fn is_valid_pixel_edge(&self, coordinate: Coordinate2D) -> bool {
        let edge = self.nearest_pixel_edge(coordinate);
        let edge_coord = self.grid_idx_to_pixel_upper_left_coordinate_2d(edge);
        // compare x and y separately to account for difference in magnitude
        let is_edge = |value: f64, edge: f64, pixel_size: f64| {
            approx_eq!(f64, value, edge)
                || (value - edge).abs() <= pixel_size.abs() * PIXEL_EDGE_TOLERANCE
        };

        is_edge(coordinate.x, edge_coord.x, self.x_pixel_size().get())
            && is_edge(coordinate.y, edge_coord.y, self.y_pixel_size().get())
    }

    /// Whether `other` has the same pixel sizes, within float noise, and its origin on a pixel edge of this grid and
    /// vice versa. Pixel sizes derived from coordinate vectors differ in more than the last bits.
    pub fn is_compatible_grid(&self, other: GeoTransform) -> bool {
        // an ulp is 2^-53 to 2^-52 of the value, so 4500 ulps are a relative difference of at most 1e-12, for any
        // pixel size: the edges drift apart by at most 1e-12 pixels per pixel, i.e. `PIXEL_EDGE_TOLERANCE` pixels a
        // million pixels from the common origin; the epsilon keeps the absolute comparison for tiny pixel sizes
        let same_size = |a: f64, b: f64| approx_eq!(f64, a, b, epsilon = f64::EPSILON, ulps = 4500);
        // both ways, since the edge tolerance is measured in the pixels of the grid that is checked
        self.is_valid_pixel_edge(other.origin_coordinate)
            && other.is_valid_pixel_edge(self.origin_coordinate)
            && same_size(self.x_pixel_size().get(), other.x_pixel_size().get())
            && same_size(self.y_pixel_size().get(), other.y_pixel_size().get())
    }

    pub fn is_compatible_grid_generic<G: GeoTransformAccess>(&self, g: &G) -> bool {
        self.is_compatible_grid(g.geo_transform())
    }
}

impl TestDefault for GeoTransform {
    fn test_default() -> Self {
        GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0)
    }
}

impl TryFrom<GdalGeoTransform> for GeoTransform {
    type Error = crate::error::Error;

    fn try_from(gdal_geo_transform: GdalGeoTransform) -> Result<Self> {
        Self::new_with_coordinate_x_y(
            gdal_geo_transform[0],
            gdal_geo_transform[1],
            // gdal_geo_transform[2],
            gdal_geo_transform[3],
            // gdal_geo_transform[4],
            gdal_geo_transform[5],
        )
    }
}

impl From<GeoTransform> for GdalGeoTransform {
    fn from(geo_transform: GeoTransform) -> GdalGeoTransform {
        [
            geo_transform.origin_coordinate.x,
            geo_transform.x_pixel_size().get(),
            0.0, // self.x_rotation,
            geo_transform.origin_coordinate.y,
            0.0, // self.y_rotation,
            geo_transform.y_pixel_size().get(),
        ]
    }
}

impl ApproxEq for GeoTransform {
    type Margin = F64Margin;

    fn approx_eq<M: Into<Self::Margin>>(self, other: Self, margin: M) -> bool {
        let m: F64Margin = margin.into();

        self.origin_coordinate.approx_eq(other.origin_coordinate, m)
            && self.x_pixel_size.approx_eq(other.x_pixel_size, m)
            && self.y_pixel_size.approx_eq(other.y_pixel_size, m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        primitives::SpatialPartition2D,
        raster::{GeoTransform, GridIdx2D},
    };

    #[test]
    #[allow(clippy::float_cmp)]
    fn geo_transform_new() {
        let geo_transform = GeoTransform::new_unchecked((0.0, 1.0).into(), 2.0, -3.0);
        assert_eq!(geo_transform.origin_coordinate.x, 0.0);
        assert_eq!(geo_transform.origin_coordinate.y, 1.0);
        assert_eq!(geo_transform.x_pixel_size().get(), 2.0);
        assert_eq!(geo_transform.y_pixel_size().get(), -3.0);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn geo_transform_new_with_coordinate_x_y() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 2.0, -3.0);
        assert_eq!(geo_transform.origin_coordinate.x, 0.0);
        assert_eq!(geo_transform.x_pixel_size().get(), 1.0);
        assert_eq!(geo_transform.origin_coordinate.y, 2.0);
        assert_eq!(geo_transform.y_pixel_size().get(), -3.0);
    }

    #[test]
    fn geo_transform_grid_2d_to_coordinate_2d() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(5.0, 1.0, 5.0, -1.0);
        assert_eq!(
            geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d(GridIdx2D::new([0, 0])),
            (5.0, 5.0).into()
        );
        assert_eq!(
            geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d(GridIdx2D::new([1, 1])),
            (6.0, 4.0).into()
        );
        assert_eq!(
            geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d(GridIdx2D::new([2, 2])),
            (7.0, 3.0).into()
        );
        assert_eq!(
            geo_transform.grid_idx_to_pixel_upper_left_coordinate_2d(GridIdx2D::new([-1, -1])),
            (4.0, 6.0).into()
        );
    }

    #[test]
    fn geo_transform_coordinate_2d_to_grid_2d() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(5.0, 1.0, 5.0, -1.0);
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((5.0, 5.0).into()),
            GridIdx2D::new([0, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((6.0, 4.0).into()),
            GridIdx2D::new([1, 1])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((7.0, 3.0).into()),
            GridIdx2D::new([2, 2])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((4.0, 6.0).into()),
            GridIdx2D::new([-1, -1])
        );
    }

    #[test]
    fn geo_transform_coordinate_2d_to_global_grid_2d() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((0.0, 0.0).into()),
            GridIdx2D::new([0, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((0.5, 0.0).into()),
            GridIdx2D::new([0, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((0.5, 0.5).into()),
            GridIdx2D::new([-1, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((0.0, 0.5).into()),
            GridIdx2D::new([-1, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((0.5, -0.5).into()),
            GridIdx2D::new([0, 0])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((-0.5, 0.5).into()),
            GridIdx2D::new([-1, -1])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((-0.5, -0.5).into()),
            GridIdx2D::new([0, -1])
        );

        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((1.5, -0.5).into()),
            GridIdx2D::new([0, 1])
        );
        assert_eq!(
            geo_transform.coordinate_to_grid_idx_2d((-1.5, 1.5).into()),
            GridIdx2D::new([-2, -2])
        );
    }

    #[test]
    fn pixel_center() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(5.0, 1.0, 5.0, -1.0);
        assert_eq!(
            geo_transform.grid_idx_to_pixel_center_coordinate_2d(GridIdx2D::new([0, 0])),
            (5.5, 4.5).into()
        );
    }

    #[test]
    fn pixel_box_three_pixels() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);

        assert_eq!(
            geo_transform.spatial_to_grid_bounds(
                &SpatialPartition2D::new((6.0, 4.0).into(), (9.0, 1.0).into()).unwrap()
            ),
            GridBoundingBox2D::new(GridIdx2D::new([-4, 6]), GridIdx2D::new([-2, 8])).unwrap()
        );
    }

    #[test]
    fn pixel_box_one_pixel() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);

        assert_eq!(
            geo_transform.spatial_to_grid_bounds(
                &SpatialPartition2D::new((6.0, 4.0).into(), (7.0, 3.0).into()).unwrap()
            ),
            GridBoundingBox2D::new(GridIdx2D::new([-4, 6]), GridIdx2D::new([-4, 6])).unwrap()
        );
    }

    #[test]
    fn pixel_box_mini() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);

        assert_eq!(
            geo_transform.spatial_to_grid_bounds(
                &SpatialPartition2D::new((6.0, 4.0).into(), (6.1, 3.9).into()).unwrap()
            ),
            GridBoundingBox2D::new(GridIdx2D::new([-4, 6]), GridIdx2D::new([-4, 6])).unwrap()
        );
    }

    #[test]
    fn lower_right_pixel_index_edge() {
        let geo_transform = GeoTransform::test_default();

        let partition = SpatialPartition2D::new((1., 1.).into(), (8., -8.).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).max_index(),
            [7, 7].into()
        );

        let partition = SpatialPartition2D::new((1., 1.).into(), (8.5, -8.).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).max_index(),
            [7, 8].into()
        );

        let partition = SpatialPartition2D::new((1., 1.).into(), (8., -8.5).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).max_index(),
            [8, 7].into()
        );
    }

    #[test]
    fn lower_right_pixel_index_inside() {
        let geo_transform = GeoTransform::test_default();

        let partition = SpatialPartition2D::new((1., 1.).into(), (7.5, -7.5).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).max_index(),
            [7, 7].into()
        );
    }

    #[test]
    fn deserialze() {
        let gt = GeoTransform::new_with_coordinate_x_y_unchecked(-180.0, 1., 90.0, -1.);

        let test: GeoTransform = serde_json::from_str(
            r#"{
            "originCoordinate": {
              "x": -180.0,
              "y": 90.0
            },
            "xPixelSize": 1.0,
            "yPixelSize": -1.0
          }"#,
        )
        .unwrap();

        assert_eq!(gt, test);
    }

    #[test]
    fn it_rejects_invalid_pixel_sizes_on_deserialize() {
        let json = |x: &str, y: &str| {
            format!(
                r#"{{"originCoordinate": {{"x": -180.0, "y": 90.0}}, "xPixelSize": {x}, "yPixelSize": {y}}}"#
            )
        };

        // upside-down datasets have a positive y pixel size
        assert!(serde_json::from_str::<GeoTransform>(&json("1.0", "1.0")).is_ok());
        assert!(serde_json::from_str::<GeoTransform>(&json("-1.0", "-1.0")).is_ok());

        assert!(serde_json::from_str::<GeoTransform>(&json("0.0", "-1.0")).is_err());
        assert!(serde_json::from_str::<GeoTransform>(&json("1.0", "-0.0")).is_err());
    }

    #[test]
    fn it_rejects_invalid_geo_transforms() {
        assert!(GeoTransform::new((0.0, 0.0).into(), 1.0, -1.0).is_ok());
        assert!(GeoTransform::new((0.0, 0.0).into(), 1.0, 1.0).is_ok());

        for invalid in [0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(GeoTransform::new((0.0, 0.0).into(), invalid, -1.0).is_err());
            assert!(GeoTransform::new((0.0, 0.0).into(), 1.0, invalid).is_err());
            assert!(GeoTransform::new_with_coordinate_x_y(0.0, invalid, 0.0, -1.0).is_err());
            assert!(GeoTransform::new_with_coordinate_x_y(0.0, 1.0, 0.0, invalid).is_err());
        }

        for invalid in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(GeoTransform::new((invalid, 0.0).into(), 1.0, -1.0).is_err());
            assert!(GeoTransform::new((0.0, invalid).into(), 1.0, -1.0).is_err());
        }

        assert!(GeoTransform::try_from([0.0, 0.0, 0.0, 0.0, 0.0, -1.0]).is_err());
        assert!(GeoTransform::try_from([0.0, 1.0, 0.0, 0.0, 0.0, -1.0]).is_ok());
    }

    #[test]
    fn shift_by_pixel_offset() {
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0);
        let shifted = geo_transform.shift_by_pixel_offset([1, 1].into());
        assert_eq!(shifted.origin_coordinate, (1.0, -1.0).into());
    }

    #[test]
    fn coordinate_to_nearest_grid_center_idx_2d() {
        let geo_transform = GeoTransform::new_unchecked(Coordinate2D::new(0., 0.), 1., -1.);

        let coord = Coordinate2D::new(0.1, -0.1);
        let center_coord_idx = geo_transform.coordinate_to_grid_idx_2d(coord);
        assert_eq!(center_coord_idx, [0, 0].into());

        let coord = Coordinate2D::new(0.5, -0.5);
        let center_coord_idx = geo_transform.coordinate_to_grid_idx_2d(coord);
        assert_eq!(center_coord_idx, [0, 0].into());

        let coord = Coordinate2D::new(0.9, -0.9);
        let center_coord_idx = geo_transform.coordinate_to_grid_idx_2d(coord);
        assert_eq!(center_coord_idx, [0, 0].into());

        let coord = Coordinate2D::new(1.0, -1.0);
        let center_coord_idx = geo_transform.coordinate_to_grid_idx_2d(coord);
        assert_eq!(center_coord_idx, [1, 1].into());
    }

    #[test]
    fn it_detects_valid_pixel_edge_robustly() {
        let geo_transform = GeoTransform::new_unchecked((-180.0, 90.).into(), 0.2, -0.2);
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(-45.0, 22.4)));
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(-45.0, 22.399_999_999_999_99)));
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(-45.0, 22.4_f64.next_up())));
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(-45.0, 22.4_f64.next_down())));
        assert!(!geo_transform.is_valid_pixel_edge(Coordinate2D::new(-45.0, 22.41)));

        let geo_transform = GeoTransform::new_unchecked(
            (10_000_000_000_000_000_f64, -10_000_000_000_000_000_f64).into(),
            10_000_000_000_000_000_f64,
            -10_000_000_000_000_000_f64,
        );
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(
            10_000_000_000_000_000_f64,
            -10_000_000_000_000_000_f64
        )));
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(
            10_000_000_000_000_001_f64,
            -10_000_000_000_000_000_f64
        )));
        assert!(geo_transform.is_valid_pixel_edge(Coordinate2D::new(
            10_000_000_000_000_000_f64.next_up(),
            -10_000_000_000_000_000_f64.next_up()
        )));
    }

    #[test]
    fn it_breaks_ties_of_the_nearest_pixel_edge_towards_the_larger_index() {
        let edge = |origin: (f64, f64), x_size: f64, y_size: f64, c: (f64, f64)| {
            GeoTransform::new_unchecked(origin.into(), x_size, y_size)
                .nearest_pixel_edge_coordinate(c.into())
        };

        // (0, 0) lies on pixel centres of these grids, so both neighboring edges are equally near
        for (x, y) in [(-180.05, 90.05), (-5.05, -9.95), (-127.85, 90.05)] {
            let e = edge((x, y), 0.1, -0.1, (0., 0.));
            assert!((e.x - 0.05).abs() < 1e-9, "origin x {x}: edge {e:?}");
            assert!((e.y + 0.05).abs() < 1e-9, "origin y {y}: edge {e:?}");
        }

        // SRTM: pixel centres on whole degrees
        let srtm = 1. / 3600.;
        for x in [4. - srtm / 2., 5. - srtm / 2.] {
            let e = edge((x, 50.), srtm, -srtm, (0., 50.));
            assert!((e.x - srtm / 2.).abs() < 1e-12, "origin x {x}: edge {e:?}");
        }

        // snapping is idempotent
        let geo_transform = GeoTransform::new_unchecked((-180.05, 90.05).into(), 0.1, -0.1);
        let once = geo_transform.nearest_pixel_edge_coordinate((0., 0.).into());
        assert_eq!(
            geo_transform.nearest_pixel_edge(once),
            geo_transform.nearest_pixel_edge((0., 0.).into())
        );
    }

    #[test]
    fn it_accepts_pixel_edges_of_grids_whose_pixel_sizes_differ_in_the_last_bit() {
        // Sentinel-3 SYN NetCDF files: GDAL derives the pixel size from the coordinate vectors, so the files of
        // different regions of the same 1/112 degree grid differ in the last bit of the pixel size
        let asian_islands = GeoTransform::new_unchecked(
            (92.004_464_285_701_19, 28.995_535_714_287_925).into(),
            0.008_928_571_428_571_001,
            -0.008_928_571_428_571,
        );
        let europe_origin = Coordinate2D::new(-10.995_535_714_293_83, 75.004_464_285_714_29);
        assert!(asian_islands.is_valid_pixel_edge(europe_origin));

        // a coordinate a thousandth of a pixel off the grid is still no pixel edge
        assert!(!asian_islands.is_valid_pixel_edge(Coordinate2D::new(
            europe_origin.x + 0.008_928_571_428_571 * 1e-3,
            europe_origin.y
        )));
    }

    #[test]
    fn it_compares_pixel_sizes_relatively() {
        // 0.1° derived as `(x[n - 1] - x[0]) / (n - 1)`: globally (n = 3600) and for a subset
        // (n = 127 from index 2600), 19 float steps apart
        let global = GeoTransform::new_unchecked((0., 0.).into(), 0.099_999_999_999_999_99, -0.1);
        let subset = GeoTransform::new_unchecked((0., 0.).into(), 0.099_999_999_999_999_73, -0.1);
        assert!(global.is_compatible_grid(subset));
        assert!(subset.is_compatible_grid(global));

        let other = GeoTransform::new_unchecked((0., 0.).into(), 0.1 * (1. + 1e-9), -0.1);
        assert!(!global.is_compatible_grid(other));
        let other = GeoTransform::new_unchecked((0., 0.).into(), 0.1, -0.1 * (1. + 1e-9));
        assert!(!global.is_compatible_grid(other));
    }

    #[test]
    fn it_keeps_small_pixel_sizes_compatible_within_the_float_epsilon() {
        let a = GeoTransform::new_unchecked((0., 0.).into(), 1e-5, -1e-5);
        let b = GeoTransform::new_unchecked((0., 0.).into(), 1e-5 + 1e-16, -1e-5 - 1e-16);
        assert!(a.is_compatible_grid(b));
        assert!(b.is_compatible_grid(a));
    }

    #[test]
    fn it_checks_the_compatibility_of_grids_in_both_directions() {
        // the origin of `b` is within the edge tolerance in pixels of `a`, but `a`'s origin is not in pixels of `b`
        let a = GeoTransform::new_unchecked((0., 0.).into(), 1., -1.);
        let b = GeoTransform::new_unchecked((1e6 - 0.99e-6, 0.).into(), 1. + 0.9e-12, -1.);
        assert!(!a.is_compatible_grid(b));
        assert!(!b.is_compatible_grid(a));

        // within the edge tolerance of both grids
        let b = GeoTransform::new_unchecked((1e6 - 0.5e-6, 0.).into(), 1. + 0.4e-12, -1.);
        assert!(a.is_compatible_grid(b));
        assert!(b.is_compatible_grid(a));
    }

    #[test]
    fn it_clamps_the_upper_left_pixel_of_a_partition_narrower_than_the_tolerance() {
        let geo_transform = GeoTransform::new_unchecked((0., 0.).into(), 1., -1.);
        let partition =
            SpatialPartition2D::new_unchecked((1. - 1e-8, 0.).into(), (1. - 0.5e-8, -1.).into());
        let bounds = geo_transform.spatial_to_grid_bounds(&partition);
        assert_eq!((bounds.x_min(), bounds.x_max()), (0, 0));
    }

    #[test]
    fn it_computes_the_pixels_of_a_partition_for_all_pixel_directions() {
        // pixels 2..=4 in both axes, with the upper left 1e-8 pixels before an edge and the lower right on an edge
        let partition =
            SpatialPartition2D::new_unchecked((2. - 1e-8, -2. + 1e-8).into(), (5., -5.).into());
        for (x_size, y_size, origin) in [
            (1., -1., (0., 0.)),
            (1., 1., (0., -7.)),
            (-1., -1., (7., 0.)),
            (-1., 1., (7., -7.)),
        ] {
            let geo_transform = GeoTransform::new_unchecked(origin.into(), x_size, y_size);
            let bounds = geo_transform.spatial_to_grid_bounds(&partition);
            assert_eq!(
                (bounds.min_index(), bounds.max_index()),
                ([2, 2].into(), [4, 4].into()),
                "{x_size} {y_size}"
            );
            assert_eq!(
                geo_transform.grid_to_spatial_bounds(&bounds),
                SpatialPartition2D::new_unchecked((2., -2.).into(), (5., -5.).into()),
                "{x_size} {y_size}"
            );

            // the bounding box intersects the pixels it touches at either edge: pixel 1 where the noise is at the
            // start of the axis, pixel 5 at the end
            let bounds =
                geo_transform.bounding_box_2d_to_intersecting_grid_bounds(&partition.as_bbox());
            let first = |pixel_size_is_positive: bool| if pixel_size_is_positive { 1 } else { 2 };
            assert_eq!(
                (bounds.min_index(), bounds.max_index()),
                (
                    [first(y_size < 0.), first(x_size > 0.)].into(),
                    [5, 5].into()
                ),
                "{x_size} {y_size}"
            );
        }
    }

    #[test]
    fn it_does_not_add_a_pixel_at_the_upper_left_for_float_noise() {
        // (-10 + 179.7) / 0.1 = 1696.9999999999998 and (-50 - 89.7) / -0.1 = 1396.9999999999998
        let geo_transform =
            GeoTransform::new_with_coordinate_x_y_unchecked(-179.7, 0.1, 89.7, -0.1);
        let partition = SpatialPartition2D::new((-10., -50.).into(), (0., -60.).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition),
            GridBoundingBox2D::new([1397, 1697], [1496, 1796]).unwrap()
        );

        // a tiling origin of a grid at -179.95 with 0.1° pixels: (-9.95 + 0.049...) / 0.1 = -99.00000000000016
        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(
            -0.049_999_999_999_982_95,
            0.1,
            0.,
            -0.1,
        );
        let partition = SpatialPartition2D::new((-9.95, 10.).into(), (10.05, 0.).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).x_min(),
            -99
        );
    }

    #[test]
    fn it_keeps_the_upper_left_pixel_of_exact_edges_and_pixel_interiors() {
        let geo_transform =
            GeoTransform::new_with_coordinate_x_y_unchecked(-179.7, 0.1, 89.7, -0.1);
        // 0.3 pixels into pixel [1396, 1696]
        let partition =
            SpatialPartition2D::new((-10.03, -49.97).into(), (0., -60.).into()).unwrap();
        assert_eq!(
            geo_transform.spatial_to_grid_bounds(&partition).min_index(),
            [1396, 1696].into()
        );

        let geo_transform = GeoTransform::new_with_coordinate_x_y_unchecked(0., 1., 0., -1.);
        let ul = |x: f64, y: f64| {
            geo_transform
                .spatial_to_grid_bounds(
                    &SpatialPartition2D::new((x, y).into(), (10., -10.).into()).unwrap(),
                )
                .min_index()
        };
        // exact edges
        assert_eq!(ul(-3., 2.), [-2, -3].into());
        // just past an edge, inside the pixel
        assert_eq!(ul(-3. + 1e-5, 2. - 1e-5), [-2, -3].into());
        // just before an edge, beyond float noise
        assert_eq!(ul(-3. - 1e-3, 2. + 1e-3), [-3, -4].into());
    }
}
