use geoengine_datatypes::primitives::{AxisAlignedRectangle, BoundingBox2D, Coordinate2D};

use super::{
    circle_of_points::CircleOfPoints, circle_radius_model::CircleRadiusModel,
    hash_map::SeparateChainingHashMap,
};

/// A Grid that contains non-overlapping circles.
/// It merges circles automatically upon insert if there are multiples circles in a grid cell.
#[derive(Clone, Debug)]
pub struct Grid<C: CircleRadiusModel> {
    offset: Coordinate2D,
    cell_width: f64,
    cells: SeparateChainingHashMap<CellKey, CircleOfPoints>,
    radius_model: C,
}

/// The row of a cell in the upper and its column in the lower 32 bits
type CellKey = u64;

impl<C: CircleRadiusModel> Grid<C> {
    pub fn new(bbox: BoundingBox2D, radius_model: C) -> Self {
        // cell width s.th. every circle in the cell overlaps with every other circle in the cell
        let cell_width =
            (2. * radius_model.min_radius() + radius_model.delta()) / std::f64::consts::SQRT_2;

        let offset_x = (bbox.lower_left().x / cell_width).floor() * cell_width;
        let offset_y = (bbox.lower_left().y / cell_width).floor() * cell_width;

        Self {
            offset: Coordinate2D {
                x: offset_x,
                y: offset_y,
            },
            cell_width,
            cells: SeparateChainingHashMap::new(),
            radius_model,
        }
    }

    pub fn insert(&mut self, circle_of_points: CircleOfPoints) {
        let cell_key = self.cell_key(circle_of_points.circle.center());

        match self.cells.entry(cell_key) {
            super::hash_map::ValueRef::Vacant(entry_pos) => {
                self.cells.insert_unchecked(entry_pos, circle_of_points);
            }
            super::hash_map::ValueRef::Occupied(matched_circle_of_points) => {
                matched_circle_of_points.merge(&circle_of_points, &self.radius_model);
            }
        }
    }

    /// Cells left of or below the offset have negative indices,
    /// so points outside of the bounds are not moved into the cells at the border.
    fn cell_key(&self, center: Coordinate2D) -> CellKey {
        let column = ((center.x - self.offset.x) / self.cell_width).floor() as i32;
        let row = ((center.y - self.offset.y) / self.cell_width).floor() as i32;

        // uses XY-order, but could also use Z-order
        (CellKey::from(row.cast_unsigned()) << 32) | CellKey::from(column.cast_unsigned())
    }

    /// Creates a draining iterator that can be used to remove all circles from the grid.
    pub fn drain(self) -> impl Iterator<Item = CircleOfPoints> {
        self.cells.into_iter()
    }

    pub fn radius_model(&self) -> &C {
        &self.radius_model
    }
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::primitives::{Circle, TimeInterval};
    use geoengine_datatypes::util::{NonNegativeFiniteF64, PositiveFiniteF64};

    use crate::processing::circle_merging_quadtree::circle_radius_model::LogScaledRadius;

    use super::*;

    #[test]
    fn test_grid() {
        let mut grid = Grid::new(
            BoundingBox2D::new((0., 0.).into(), (10., 10.).into()).unwrap(),
            LogScaledRadius::new(
                PositiveFiniteF64::new_unchecked(2.),
                NonNegativeFiniteF64::new_unchecked(1.),
            ),
        );

        grid.insert(CircleOfPoints::new_with_one_point(
            Circle::new(1., 1., 1.),
            TimeInterval::default(),
            Default::default(),
        ));
        grid.insert(CircleOfPoints::new_with_one_point(
            Circle::new(2., 1., 1.),
            TimeInterval::default(),
            Default::default(),
        ));
        grid.insert(CircleOfPoints::new_with_one_point(
            Circle::new(6., 6., 1.),
            TimeInterval::default(),
            Default::default(),
        ));

        assert_eq!(
            grid.drain().collect::<Vec<_>>(),
            vec![
                CircleOfPoints::new(
                    Circle::new(1.5, 1., 2.693_147_180_559_945_4),
                    2,
                    TimeInterval::default(),
                    Default::default(),
                )
                .unwrap(),
                CircleOfPoints::new_with_one_point(
                    Circle::new(6., 6., 1.),
                    TimeInterval::default(),
                    Default::default(),
                ),
            ]
        );
    }

    /// The cell width is `(2 * 2 + 1) / sqrt(2)`, i.e. about 3.54.
    fn grid(lower_left: (f64, f64), upper_right: (f64, f64)) -> Grid<LogScaledRadius> {
        Grid::new(
            BoundingBox2D::new(lower_left.into(), upper_right.into()).unwrap(),
            LogScaledRadius::new(
                PositiveFiniteF64::new_unchecked(2.),
                NonNegativeFiniteF64::new_unchecked(1.),
            ),
        )
    }

    fn insert_point(grid: &mut Grid<LogScaledRadius>, x: f64, y: f64) {
        grid.insert(CircleOfPoints::new_with_one_point(
            Circle::new(x, y, 2.),
            TimeInterval::default(),
            Default::default(),
        ));
    }

    #[test]
    fn it_separates_rows_if_y_is_smaller_than_the_lower_x_bound() {
        let mut grid = grid((100., 0.), (110., 10.));

        insert_point(&mut grid, 101., 1.);
        insert_point(&mut grid, 101., 9.);

        assert_eq!(grid.drain().count(), 2);
    }

    #[test]
    fn it_separates_the_right_border_from_the_left_border_of_the_next_row() {
        // the lower x bound is not aligned to the cells, so the box touches four columns
        // although it is less than three cells wide
        let mut grid = grid((3., 0.), (13., 10.));

        insert_point(&mut grid, 12., 1.);
        insert_point(&mut grid, 3.2, 4.);

        assert_eq!(grid.drain().count(), 2);
    }

    #[test]
    fn it_separates_points_outside_of_the_bounds() {
        // multi-points that intersect the query can have points outside of it
        let mut grid = grid((0., 0.), (10., 10.));

        insert_point(&mut grid, 1., 1.);
        insert_point(&mut grid, -20., 1.);
        insert_point(&mut grid, 1., -20.);
        insert_point(&mut grid, 30., 1.);

        assert_eq!(grid.drain().count(), 4);
    }

    #[test]
    fn it_separates_all_cells_of_a_large_grid() {
        const CELLS_PER_AXIS: u32 = 300; // more cells than fit into a `u16`

        let cell_width = 5. / std::f64::consts::SQRT_2;
        let size = f64::from(CELLS_PER_AXIS) * cell_width;
        let mut grid = grid((0., 0.), (size, size));

        for y in 0..CELLS_PER_AXIS {
            for x in 0..CELLS_PER_AXIS {
                insert_point(
                    &mut grid,
                    (f64::from(x) + 0.5) * cell_width,
                    (f64::from(y) + 0.5) * cell_width,
                );
            }
        }

        assert_eq!(
            grid.drain().count(),
            (CELLS_PER_AXIS * CELLS_PER_AXIS) as usize
        );
    }

    // TODO: test dataset with close-by points and compare with same dataset after raster vector join
}
