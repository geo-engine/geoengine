use super::{
    FromIndexFn, GeoTransform, GeoTransformAccess, Grid, GridBoundingBox2D, GridBoundingBoxExt,
    GridBounds, GridIdx, GridIdx2D, GridIntersection, TilingSpecification, TilingStrategy,
};
use crate::{
    operations::reproject::{Reproject, ReprojectClipped, suggest_output_spatial_grid_like_gdal},
    primitives::{
        AxisAlignedRectangle, Coordinate2D, SpatialPartition2D, SpatialPartitioned,
        SpatialResolution,
    },
    spatial_reference::CoordinateProjection,
    util::Result,
};
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use typed_floats::tf64;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, ToSql, FromSql, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpatialGridDefinition {
    pub geo_transform: GeoTransform,
    pub grid_bounds: GridBoundingBox2D,
}

impl SpatialGridDefinition {
    pub fn new(geo_transform: GeoTransform, grid_bounds: GridBoundingBox2D) -> Self {
        Self {
            geo_transform,
            grid_bounds,
        }
    }

    pub fn new_generic<G: Into<GridBoundingBox2D>>(
        geo_transform: GeoTransform,
        grid_bounds: G,
    ) -> Self {
        let grid_bounds: GridBoundingBox2D = grid_bounds.into();
        Self::new(geo_transform, grid_bounds)
    }

    pub fn grid_bounds(&self) -> GridBoundingBox2D {
        self.grid_bounds
    }

    pub fn geo_transform(&self) -> GeoTransform {
        self.geo_transform
    }

    pub fn spatial_partition(&self) -> SpatialPartition2D {
        self.geo_transform.grid_to_spatial_bounds(&self.grid_bounds)
    }

    #[must_use]
    /// Moves the origin and bounds using a pixel offset. The spatial location stays the same!
    pub fn shift_bounds_relative_by_pixel_offset(&self, offset: GridIdx2D) -> Self {
        let grid_bounds = self.grid_bounds.shift_by_offset(offset);
        let geo_transform = self.geo_transform.shift_by_pixel_offset(-offset);
        Self::new(geo_transform, grid_bounds)
    }

    /// Moves the origin to another pixel edge. The spatial location stays the same!
    /// Check if you can use `shift_bounds_relative_by_pixel_offset`!
    pub fn with_moved_origin_exact_grid(&self, new_origin: Coordinate2D) -> Option<Self> {
        if self.geo_transform.is_valid_pixel_edge(new_origin) {
            Some(self.with_moved_origin_to_nearest_grid_edge(new_origin))
        } else {
            None
        }
    }

    /// This method moves the origin to the coordinate of the grid edge nearest to the supplied new origin reference
    #[must_use]
    pub fn with_moved_origin_to_nearest_grid_edge(
        &self,
        new_origin_referece: Coordinate2D,
    ) -> Self {
        let nearest_to_target = self.geo_transform.nearest_pixel_edge(new_origin_referece);
        self.shift_bounds_relative_by_pixel_offset(-nearest_to_target)
    }

    /// Creates a new spatial grid with the self shape and pixel size but new origin.
    #[must_use]
    pub fn replace_origin(&self, new_origin: Coordinate2D) -> Self {
        Self {
            geo_transform: GeoTransform::new_typed(
                new_origin,
                self.geo_transform.x_pixel_size(),
                self.geo_transform.y_pixel_size(),
            ),
            grid_bounds: self.grid_bounds,
        }
    }

    /// Merges two spatial grids
    /// If the second grid is not compatible with selfit returns None
    /// If the second grid has a different `GeoTransform` it is transformed to the `GroTransform` of self
    pub fn merge(&self, other: &Self) -> Option<Self> {
        if !self.is_compatible_grid_generic(other) {
            return None;
        }

        let other_shift =
            other.with_moved_origin_exact_grid(self.geo_transform.origin_coordinate)?;

        let merged_bounds = self.grid_bounds().extended(&other_shift.grid_bounds());

        Some(Self::new(self.geo_transform, merged_bounds))
    }

    pub fn is_compatible_grid_generic<G: GeoTransformAccess>(&self, g: &G) -> bool {
        self.geo_transform().is_compatible_grid(g.geo_transform())
    }

    /// Computes the intersection of self and other
    /// IF other is incompatible with self, None is returned.
    /// IF other has a different `GeoTransform` then self it is transformed to to the `GeoTransform` of self.
    pub fn intersection(&self, other: &SpatialGridDefinition) -> Option<SpatialGridDefinition> {
        if !self.is_compatible_grid_generic(other) {
            return None;
        }

        // `is_compatible_grid` already checked that the origin of other is a pixel edge of self
        let other_shift =
            other.with_moved_origin_to_nearest_grid_edge(self.geo_transform.origin_coordinate);

        let intersection_bounds = self
            .grid_bounds()
            .intersection(&(other_shift.grid_bounds()))?;

        Some(Self::new(self.geo_transform, intersection_bounds))
    }

    /// Creates a new spatial grid that has the same origin as self.
    /// The pixel sizes are changed and the grid bounds are adapted to cover the same spatial area.
    /// Note: if the new resolution is not a multiple of the old resolution the new grid might cover a larger spatial area then self.
    #[must_use]
    pub fn with_changed_resolution(&self, new_res: SpatialResolution) -> Self {
        let geo_transform = GeoTransform::new_typed(
            self.geo_transform.origin_coordinate,
            tf64::NonZeroNonNaNFinite::from(new_res.x()),
            -tf64::NonZeroNonNaNFinite::from(new_res.y()),
        );
        let grid_bounds = geo_transform.spatial_to_grid_bounds(&self.spatial_partition());
        SpatialGridDefinition::new(geo_transform, grid_bounds)
    }

    pub fn generate_coord_grid_upper_left_edge(&self) -> Grid<GridBoundingBox2D, Coordinate2D> {
        let map_fn = |idx: GridIdx2D| {
            self.geo_transform
                .grid_idx_to_pixel_upper_left_coordinate_2d(idx)
        };

        Grid::from_index_fn(&self.grid_bounds, map_fn)
    }

    pub fn generate_coord_grid_pixel_center(&self) -> Grid<GridBoundingBox2D, Coordinate2D> {
        let map_fn = |idx: GridIdx2D| {
            self.geo_transform
                .grid_idx_to_pixel_center_coordinate_2d(idx)
        };

        Grid::from_index_fn(&self.grid_bounds, map_fn)
    }

    #[must_use]
    pub fn spatial_bounds_to_compatible_spatial_grid(
        &self,
        spatial_partition: SpatialPartition2D,
    ) -> Self {
        let grid_bounds = self
            .geo_transform
            .spatial_to_grid_bounds(&spatial_partition);
        Self::new(self.geo_transform, grid_bounds)
    }

    #[must_use]
    pub fn flip_axis_y(&self) -> Self {
        let geo_transform = GeoTransform::new_typed(
            self.geo_transform.origin_coordinate,
            self.geo_transform.x_pixel_size(),
            -self.geo_transform.y_pixel_size(),
        );

        let y_min = -(self.grid_bounds.y_max() + 1); // since grid bounds are inclusive
        let y_max = -(self.grid_bounds.y_min() + 1);

        let grid_bounds = GridBoundingBox2D::new_unchecked(
            [y_min, self.grid_bounds.x_min()],
            [y_max, self.grid_bounds.x_max()],
        );

        Self::new(geo_transform, grid_bounds)
    }
}

impl SpatialPartitioned for SpatialGridDefinition {
    fn spatial_partition(&self) -> SpatialPartition2D {
        self.spatial_partition()
    }
}

impl GridBounds for SpatialGridDefinition {
    type IndexArray = [isize; 2];

    fn min_index(&self) -> GridIdx<Self::IndexArray> {
        self.grid_bounds.min_index()
    }

    fn max_index(&self) -> GridIdx<Self::IndexArray> {
        self.grid_bounds.max_index()
    }
}

impl GeoTransformAccess for SpatialGridDefinition {
    fn geo_transform(&self) -> GeoTransform {
        self.geo_transform()
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub struct TilingSpatialGridDefinition {
    // Don't make this public to avoid leaking inner
    element_grid_definition: SpatialGridDefinition,
    tiling_specification: TilingSpecification,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tile_origin: Option<Coordinate2D>,
}

impl TilingSpatialGridDefinition {
    pub fn new(
        element_grid_definition: SpatialGridDefinition,
        tiling_specification: TilingSpecification,
    ) -> Self {
        Self {
            element_grid_definition,
            tiling_specification,
            tile_origin: None,
        }
    }

    /// Anchors the tiles at the pixel edge nearest to `tile_origin`, `None` at the one nearest to
    /// (0, 0). The pixel grid itself is not moved, so the edge is snapped on every grid, e.g. on
    /// each overview level.
    #[must_use]
    pub fn with_tile_origin(mut self, tile_origin: Option<Coordinate2D>) -> Self {
        self.tile_origin = tile_origin;
        self
    }

    /// This tiling as without a tile origin, and the pixel index in it minus the index in this
    /// tiling. Resampling computes on it and shifts by whole pixels, so that float rounding does
    /// not depend on the tile origin.
    pub fn without_tile_origin(&self) -> (Self, GridIdx2D) {
        let without = self.with_tile_origin(None);
        let geo_transform = self.element_grid_definition.geo_transform;
        let shift = geo_transform.nearest_pixel_edge(self.tiling_origin_reference())
            - geo_transform.nearest_pixel_edge(without.tiling_origin_reference());
        (without, shift)
    }

    pub fn tiling_spatial_grid_definition(&self) -> SpatialGridDefinition {
        // TODO: maybe do this in new and store it?
        self.element_grid_definition
            .with_moved_origin_to_nearest_grid_edge(self.tiling_origin_reference())
    }

    fn tiling_origin_reference(&self) -> Coordinate2D {
        self.tile_origin
            .unwrap_or_else(|| self.tiling_specification.tiling_origin_reference())
    }

    pub fn tiling_geo_transform(&self) -> GeoTransform {
        self.tiling_spatial_grid_definition().geo_transform()
    }

    pub fn tiling_grid_bounds(&self) -> GridBoundingBox2D {
        self.tiling_spatial_grid_definition().grid_bounds()
    }

    pub fn is_compatible_grid_generic<G: GeoTransformAccess>(&self, g: &G) -> bool {
        self.element_grid_definition.is_compatible_grid_generic(g)
    }

    /// Grids on one pixel grid with the same tile size whose tiles start at the same pixel edge have
    /// the same tiles and pixel indices, whatever their bounds.
    pub fn is_same_tiled_grid(&self, other: &TilingSpatialGridDefinition) -> bool {
        let tiling = self.tiling_geo_transform();
        self.tiling_specification.tile_size == other.tiling_specification.tile_size
            && self.is_compatible_grid_generic(&other.element_grid_definition)
            && tiling.nearest_pixel_edge(other.tiling_geo_transform().origin_coordinate)
                == GridIdx2D::new([0, 0])
    }

    /// Returns the data tiling strategy for the given tile size in pixels.
    #[must_use]
    pub fn generate_data_tiling_strategy(&self) -> TilingStrategy {
        TilingStrategy {
            geo_transform: self.tiling_geo_transform(),
            tile_size: self.tiling_specification.tile_size,
        }
    }

    #[must_use]
    pub fn with_other_bounds(&self, new_bounds: GridBoundingBox2D) -> Self {
        Self {
            element_grid_definition: SpatialGridDefinition::new(
                self.tiling_geo_transform(),
                new_bounds,
            ),
            ..*self
        }
    }
}

impl SpatialPartitioned for TilingSpatialGridDefinition {
    fn spatial_partition(&self) -> SpatialPartition2D {
        // TODO: use tiling bounds and geotransform? must be equal!!!
        self.element_grid_definition.spatial_partition()
    }
}

impl<P: CoordinateProjection> Reproject<P> for SpatialGridDefinition {
    type Out = Self;

    fn reproject(&self, projector: &P) -> Result<Self::Out> {
        suggest_output_spatial_grid_like_gdal(self, projector)
    }
}

impl<P: CoordinateProjection> ReprojectClipped<P> for SpatialGridDefinition {
    type Out = Self;

    fn reproject_clipped(&self, projector: &P) -> Result<Option<Self::Out>> {
        let target_bounds_in_source_srs: Option<SpatialPartition2D> = projector
            .source_srs()
            .area_of_use_intersection(&projector.target_srs())?;
        if target_bounds_in_source_srs.is_none() {
            return Ok(None);
        }
        let target_bounds_in_source_srs = target_bounds_in_source_srs.expect("case checked above");
        let intersection_grid_bounds =
            target_bounds_in_source_srs.intersection(&self.spatial_partition());
        if intersection_grid_bounds.is_none() {
            return Ok(None);
        }
        let intersection_grid_bounds = intersection_grid_bounds.expect("case checked above");
        let intersecting_grid =
            self.spatial_bounds_to_compatible_spatial_grid(intersection_grid_bounds);
        let compatible_intersecting_grid = if target_bounds_in_source_srs
            .contains_coordinate(&self.geo_transform().origin_coordinate())
        {
            intersecting_grid
        } else {
            intersecting_grid.with_moved_origin_to_nearest_grid_edge(
                intersecting_grid.spatial_partition().upper_left(),
            )
        };
        compatible_intersecting_grid
            .reproject(projector)
            .map(Option::Some)
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        operations::reproject::suggest_output_spatial_grid_like_gdal_helper,
        primitives::AxisAlignedRectangle,
        raster::{BoundedGrid, GridShape, TileSize},
        spatial_reference::{
            DefaultCoordinateProjector, SpatialReference, SpatialReferenceAuthority,
        },
        test_data,
        util::gdal::gdal_open_dataset,
    };

    use float_cmp::approx_eq;

    use super::*;

    #[test]
    fn shift_bounds_relative_by_pixel_offset() {
        let s = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );
        let shifted_s = s.shift_bounds_relative_by_pixel_offset(GridIdx2D::new([1, 1]));
        assert_eq!(
            shifted_s.geo_transform(),
            GeoTransform::new_with_coordinate_x_y_unchecked(-1., 1.0, 1., -1.0)
        );
        assert_eq!(shifted_s.grid_bounds().min_index(), GridIdx2D::new([-1, 1]));
        assert_eq!(shifted_s.grid_bounds().max_index(), GridIdx2D::new([1, 3]));

        assert_eq!(s.spatial_partition(), shifted_s.spatial_partition());
    }

    #[test]
    fn merge() {
        let s = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        let s_2 = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(1.0, 1.0, -1.0, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        let merged = s.merge(&s_2).unwrap();

        assert_eq!(s.geo_transform, merged.geo_transform);
        assert_eq!(
            GridBoundingBox2D::new_min_max(-2, 1, 0, 3).unwrap(),
            merged.grid_bounds
        );

        let s_s2_spatial_partition = s.spatial_partition().extended(&s_2.spatial_partition());
        let merged_partition = merged.spatial_partition();

        assert!(approx_eq!(
            Coordinate2D,
            s_s2_spatial_partition.upper_left(),
            merged_partition.upper_left()
        ));
        assert!(approx_eq!(
            Coordinate2D,
            s_s2_spatial_partition.lower_right(),
            merged_partition.lower_right()
        ));
    }

    #[test]
    fn no_merge_origin() {
        let s = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        let s_2 = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(1.1, 1.0, -1.1, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        assert!(s.merge(&s_2).is_none());
    }

    #[test]
    fn no_merge_pixel_size() {
        let s = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(0.0, 1.0, 0.0, -1.0),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        let s_2 = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(1.0, 1.1, -1.0, -1.1),
            GridBoundingBox2D::new_min_max(-2, 0, 0, 2).unwrap(),
        );

        assert!(s.merge(&s_2).is_none());
    }

    #[test]
    fn source_resolution() {
        let epsg_4326 = SpatialReference::epsg_4326();
        let epsg_3857 = SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857);

        // use ndvi dataset that was reprojected using gdal as ground truth
        let dataset_4326 = gdal_open_dataset(test_data!(
            "raster/modis_ndvi/MOD13A2_M_NDVI_2014-04-01.TIFF"
        ))
        .unwrap();
        let geotransform_4326 = dataset_4326.geo_transform().unwrap();
        let res_4326 = SpatialResolution::new(geotransform_4326[1], -geotransform_4326[5]).unwrap();

        let dataset_3857 = gdal_open_dataset(test_data!(
            "raster/modis_ndvi/projected_3857/MOD13A2_M_NDVI_2014-04-01.TIFF"
        ))
        .unwrap();
        let geotransform_3857 = dataset_3857.geo_transform().unwrap();

        // ndvi was projected from 4326 to 3857. The calculated source_resolution for getting the raster in 3857 with `res_3857`
        // should thus roughly be like the original `res_4326`

        let spatial_grid_3857 = SpatialGridDefinition::new(
            geotransform_3857.try_into().unwrap(),
            GridShape::new_2d(dataset_3857.raster_size().1, dataset_3857.raster_size().0)
                .bounding_box(),
        );

        // NOTE: this uses the `DefaultCoordinateProjector` which might change.`
        let result_res =
            suggest_output_spatial_grid_like_gdal_helper::<DefaultCoordinateProjector>(
                &spatial_grid_3857,
                epsg_3857,
                epsg_4326,
            )
            .unwrap();

        assert!(
            1. - (result_res.geo_transform().x_pixel_size().get() / res_4326.x().get()).abs()
                < 0.02
        );
        assert!(
            1. - (result_res.geo_transform().y_pixel_size().get() / res_4326.y().get()).abs()
                < 0.02
        );
    }

    #[test]
    fn flip_axis_y() {
        let spatial_grid = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(20.0, 20.0), 3., 2.),
            GridBoundingBox2D::new_min_max(10, 25, 1, 2).unwrap(),
        );

        let fliped = spatial_grid.flip_axis_y();

        assert_eq!(
            fliped.geo_transform,
            GeoTransform::new_unchecked(Coordinate2D::new(20.0, 20.0), 3., -2.)
        );

        assert_eq!(
            fliped.grid_bounds,
            GridBoundingBox2D::new_min_max(-26, -11, 1, 2).unwrap()
        );
    }

    #[test]
    fn intersection_with_floating_point_discrepancies() {
        let a = SpatialGridDefinition {
            geo_transform: GeoTransform::new_unchecked((-180.0, 90.).into(), 0.2, -0.2),
            grid_bounds: GridBoundingBox2D::new([0, 0], [899, 1799]).unwrap(),
        };

        let b = SpatialGridDefinition {
            geo_transform: GeoTransform::new_unchecked(
                (-45.0, 22.399_999_999_999_99).into(),
                0.2,
                -0.2,
            ),
            grid_bounds: GridBoundingBox2D::new([0, 0], [561, 1124]).unwrap(),
        };

        assert_eq!(
            a.intersection(&b),
            Some(SpatialGridDefinition {
                geo_transform: GeoTransform::new_unchecked((-180.0, 90.).into(), 0.2, -0.2),
                grid_bounds: GridBoundingBox2D::new([338, 675], [899, 1799]).unwrap(),
            })
        );

        let a = SpatialGridDefinition {
            geo_transform: GeoTransform::new_unchecked((-180.0, 90.).into(), 0.2, -0.2),
            grid_bounds: GridBoundingBox2D::new([0, 0], [899, 1799]).unwrap(),
        };

        let b = SpatialGridDefinition {
            geo_transform: GeoTransform::new_unchecked((-45.0, 90.0).into(), 0.2, -0.2),
            grid_bounds: GridBoundingBox2D::new([0, 0], [561, 1124]).unwrap(),
        };

        assert_eq!(
            a.intersection(&b),
            Some(SpatialGridDefinition {
                geo_transform: GeoTransform::new_unchecked((-180.0, 90.).into(), 0.2, -0.2),
                grid_bounds: GridBoundingBox2D::new([0, 675], [561, 1799]).unwrap(),
            })
        );
    }

    #[test]
    fn it_intersects_grids_whose_pixel_sizes_differ_in_the_last_bit() {
        // Sentinel-3 SYN NetCDF files: GDAL derives the pixel size from the coordinate vectors, so the files of
        // different regions of the same 1/112 degree grid differ in the last bit of the pixel size
        let europe = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(
                (-10.995_535_714_293_83, 75.004_464_285_714_29).into(),
                0.008_928_571_428_571,
                -0.008_928_571_428_571,
            ),
            GridBoundingBox2D::new([0, 0], [7999, 15999]).unwrap(),
        );
        let asian_islands = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(
                (92.004_464_285_701_19, 28.995_535_714_287_925).into(),
                0.008_928_571_428_571_001,
                -0.008_928_571_428_571,
            ),
            GridBoundingBox2D::new([0, 0], [1999, 1999]).unwrap(),
        );

        assert_eq!(
            europe.intersection(&asian_islands),
            Some(SpatialGridDefinition::new(
                europe.geo_transform,
                GridBoundingBox2D::new([5153, 11536], [7152, 13535]).unwrap(),
            ))
        );
        assert_eq!(
            asian_islands.intersection(&europe),
            Some(SpatialGridDefinition::new(
                asian_islands.geo_transform,
                GridBoundingBox2D::new([0, 0], [1999, 1999]).unwrap(),
            ))
        );
    }

    #[test]
    fn move_origin_with_floating_point_discrepancies() {
        let tile = SpatialGridDefinition {
            geo_transform: GeoTransform::new_unchecked((0.0, 0.0).into(), 0.2, -0.2),
            grid_bounds: GridBoundingBox2D::new([0, 512], [511, 1023]).unwrap(),
        };

        assert_eq!(
            tile.with_moved_origin_exact_grid((-45.0, 22.399_999_999_999_99).into()),
            Some(SpatialGridDefinition {
                geo_transform: GeoTransform::new_unchecked(
                    (-45.0, 22.400_000_000_000_002).into(),
                    0.2,
                    -0.2
                ), // TODO: 22.3999..9 vs 22.4 vs. 22.40000..01
                grid_bounds: GridBoundingBox2D::new([112, 737], [623, 1248]).unwrap(),
            })
        );
    }

    /// A Sentinel-2 granule at 10 m, tiled from its upper left corner.
    fn granule_tiling(
        pixel_size: f64,
        tile_origin: Option<Coordinate2D>,
    ) -> TilingSpatialGridDefinition {
        let native = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(399_960., 10., 5_900_040., -10.),
            GridBoundingBox2D::new_min_max(0, 10_979, 0, 10_979).unwrap(),
        );
        TilingSpatialGridDefinition::new(
            native
                .with_changed_resolution(SpatialResolution::new_unchecked(pixel_size, pixel_size)),
            TilingSpecification::new(TileSize::new_unchecked(512, 512)),
        )
        .with_tile_origin(tile_origin)
    }

    fn assert_coordinate(a: Coordinate2D, b: Coordinate2D) {
        assert!(
            (a.x - b.x).abs() < 1e-6 && (a.y - b.y).abs() < 1e-6,
            "{a:?} {b:?}"
        );
    }

    #[test]
    fn it_starts_the_tiles_at_the_tile_origin_on_every_overview_level() {
        let origin = Coordinate2D::new(399_960., 5_900_040.);
        for pixel_size in [10., 20., 40., 80.] {
            let tiling = granule_tiling(pixel_size, Some(origin));
            assert_coordinate(tiling.tiling_geo_transform().origin_coordinate, origin);
            assert_eq!(
                tiling.tiling_grid_bounds().min_index(),
                GridIdx2D::new([0, 0])
            );
        }
    }

    #[test]
    fn it_snaps_the_tile_origin_to_the_nearest_pixel_edge() {
        for (offset, snapped) in [(4., 0.), (6., 10.), (-4., 0.)] {
            let tiling = granule_tiling(
                10.,
                Some(Coordinate2D::new(399_960. + offset, 5_900_040. - offset)),
            );
            assert_coordinate(
                tiling.tiling_geo_transform().origin_coordinate,
                Coordinate2D::new(399_960. + snapped, 5_900_040. - snapped),
            );
        }
    }

    #[test]
    fn it_keeps_the_columns_of_a_global_grid_tiled_from_its_corner() {
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(-180., 0.1, 90., -0.1),
            GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap(),
        );
        let tiling = TilingSpatialGridDefinition::new(
            grid,
            TilingSpecification::new(TileSize::new_unchecked(512, 512)),
        )
        .with_tile_origin(Some(Coordinate2D::new(-180., 90.)));

        assert_coordinate(
            tiling.tiling_geo_transform().origin_coordinate,
            Coordinate2D::new(-180., 90.),
        );
        assert_eq!(tiling.tiling_grid_bounds(), grid.grid_bounds());
    }

    #[test]
    fn it_shifts_to_the_tiling_without_a_tile_origin_by_whole_pixels() {
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(-180., 0.1, 90., -0.1),
            GridBoundingBox2D::new_min_max(0, 1799, 0, 3599).unwrap(),
        );
        let tiling = TilingSpatialGridDefinition::new(
            grid,
            TilingSpecification::new(TileSize::new_unchecked(512, 512)),
        )
        .with_tile_origin(Some(Coordinate2D::new(-180., 90.)));

        let (reference, shift) = tiling.without_tile_origin();
        assert_eq!(reference, tiling.with_tile_origin(None));
        assert_eq!(shift, GridIdx2D::new([-900, -1800]));
        assert_eq!(
            tiling.tiling_grid_bounds().shift_by_offset(shift),
            reference.tiling_grid_bounds()
        );
    }

    #[test]
    fn it_has_the_same_tiling_only_for_tiles_starting_at_the_same_pixel_edge() {
        let none = granule_tiling(10., None);
        // the pixel edge nearest to (0, 0) on this grid
        let zero_edge = none.tiling_geo_transform().origin_coordinate;
        let at = |pixels: f64| Some(Coordinate2D::new(zero_edge.x + pixels * 10., zero_edge.y));

        assert!(none.is_same_tiled_grid(&granule_tiling(10., at(0.))));
        assert!(none.is_same_tiled_grid(&granule_tiling(10., at(0.3))));
        assert!(!none.is_same_tiled_grid(&granule_tiling(10., at(60.))));
        // whole tiles apart: the same tiles, but other pixel indices, so queries would differ
        assert!(!none.is_same_tiled_grid(&granule_tiling(10., at(1024.))));
        assert!(granule_tiling(10., at(60.)).is_same_tiled_grid(&granule_tiling(10., at(60.2))));
    }

    /// An origin 3 pixels off the corner is exact at full resolution and snapped on overview
    /// levels to the nearest pixel edge, by at most half a coarse pixel; a tie (1.5 pixels at
    /// 20 m) goes to the larger pixel index, i.e. east and south.
    #[test]
    fn it_snaps_an_origin_off_the_overview_grids_per_level() {
        let origin = Coordinate2D::new(399_990., 5_900_010.);
        for (pixel_size, snapped) in [
            (10., origin),
            (20., Coordinate2D::new(400_000., 5_900_000.)),
            (40., Coordinate2D::new(400_000., 5_900_000.)),
            (80., Coordinate2D::new(399_960., 5_900_040.)),
        ] {
            let tiling = granule_tiling(pixel_size, Some(origin));
            assert_coordinate(tiling.tiling_geo_transform().origin_coordinate, snapped);
        }
    }

    #[test]
    fn it_snaps_ties_to_the_larger_pixel_index_at_negative_coordinates() {
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(-1000., 10., -2000., -10.),
            GridBoundingBox2D::new_min_max(0, 99, 0, 99).unwrap(),
        );
        let tiling = TilingSpatialGridDefinition::new(
            grid,
            TilingSpecification::new(TileSize::new_unchecked(16, 16)),
        )
        .with_tile_origin(Some(Coordinate2D::new(-1015., -2015.)));

        assert_coordinate(
            tiling.tiling_geo_transform().origin_coordinate,
            Coordinate2D::new(-1010., -2020.),
        );
    }

    /// Whether two tilings are the same is decided on the grid of the level that is read: origins
    /// one fine pixel apart differ at full resolution and snap to the same edge 8× coarser.
    #[test]
    fn it_compares_tilings_on_the_grid_of_the_level() {
        let a = Some(Coordinate2D::new(399_960., 5_900_040.));
        let b = Some(Coordinate2D::new(399_970., 5_900_040.));

        assert!(!granule_tiling(10., a).is_same_tiled_grid(&granule_tiling(10., b)));
        assert!(granule_tiling(80., a).is_same_tiled_grid(&granule_tiling(80., b)));
    }

    #[test]
    fn it_changes_the_resolution_without_an_extra_pixel_at_the_upper_left() {
        let resolution = 1. / 3600.;
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(5., 0.), resolution, -resolution),
            GridBoundingBox2D::new([0, -16372], [9, -16363]).unwrap(),
        );
        // the upper left is at -8186.000000000001 coarse pixels
        let coarse = grid.with_changed_resolution(SpatialResolution::new_unchecked(
            2. * resolution,
            2. * resolution,
        ));
        assert_eq!(coarse.grid_bounds.x_min(), -8186);
        assert_eq!(coarse.grid_bounds.x_max(), -8182);
        assert_eq!(coarse.grid_bounds.y_min(), 0);

        // a grid that starts inside a coarse pixel still takes that pixel
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_unchecked(Coordinate2D::new(5., 0.), resolution, -resolution),
            GridBoundingBox2D::new([1, -16371], [9, -16363]).unwrap(),
        );
        let coarse = grid.with_changed_resolution(SpatialResolution::new_unchecked(
            2. * resolution,
            2. * resolution,
        ));
        assert_eq!(coarse.grid_bounds.x_min(), -8186);
        assert_eq!(coarse.grid_bounds.y_min(), 0);
    }

    #[test]
    fn it_maps_query_bounds_on_a_grid_without_an_extra_pixel_at_the_upper_left() {
        // the path of WMS and WCS requests
        let grid = SpatialGridDefinition::new(
            GeoTransform::new_with_coordinate_x_y_unchecked(-179.7, 0.1, 89.7, -0.1),
            GridBoundingBox2D::new([0, 0], [1793, 3593]).unwrap(),
        );
        let query = grid.spatial_bounds_to_compatible_spatial_grid(
            SpatialPartition2D::new((-10., -50.).into(), (0., -60.).into()).unwrap(),
        );
        assert_eq!(
            query.grid_bounds(),
            GridBoundingBox2D::new([1397, 1697], [1496, 1796]).unwrap()
        );
    }
}
