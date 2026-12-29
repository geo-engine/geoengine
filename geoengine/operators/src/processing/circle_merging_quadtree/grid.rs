use std::num::NonZeroUsize;

use geoengine_datatypes::primitives::{
    Circle, FiniteBoundingBox2D, FiniteCoordinate2D, TimeInterval,
};
use geoengine_datatypes::util::{FiniteF64, PositiveFiniteF64};
use typed_floats::{InvalidNumber, tf64};

use super::{
    aggregates::{AttributeAggregate, PointAttributes},
    circle_of_points::{CircleOfPoints, weighted_center},
    circle_radius_model::CircleRadiusModel,
    hash_map::SeparateChainingHashMap,
};

/// A Grid that contains non-overlapping circles.
/// It merges points automatically upon insert if there are multiple points in a grid cell.
#[derive(Clone, Debug)]
pub struct Grid<C: CircleRadiusModel> {
    offset: FiniteCoordinate2D,
    cell_width: PositiveFiniteF64,
    cells: SeparateChainingHashMap<CellKey, GridCell>,
    radius_model: C,
}

/// The merged points of a grid cell.
///
/// It has no radius, because calculating it for each point is slow and only the last one is needed.
#[derive(Clone, Debug)]
struct GridCell {
    center: FiniteCoordinate2D,
    number_of_points: NonZeroUsize,
    time_aggregate: TimeInterval,
    attribute_aggregates: Vec<AttributeAggregate>,
}

impl GridCell {
    fn from_point(
        coordinate: FiniteCoordinate2D,
        time_interval: TimeInterval,
        attributes: PointAttributes,
    ) -> Self {
        Self {
            center: coordinate,
            number_of_points: NonZeroUsize::MIN, // one point
            time_aggregate: time_interval,
            attribute_aggregates: attributes.to_aggregates(coordinate),
        }
    }

    /// Merges a point without creating aggregates for its attributes.
    fn merge_point(
        &mut self,
        coordinate: FiniteCoordinate2D,
        time_interval: &TimeInterval,
        attributes: PointAttributes,
    ) {
        self.center = weighted_center(
            self.center,
            self.number_of_points,
            coordinate,
            NonZeroUsize::MIN,
        );
        self.number_of_points = self.number_of_points.saturating_add(1);
        self.time_aggregate = self.time_aggregate.extend(time_interval);
        attributes.merge_into(coordinate, &mut self.attribute_aggregates);
    }

    fn into_circle<C: CircleRadiusModel>(self, radius_model: &C) -> CircleOfPoints {
        CircleOfPoints {
            circle: Circle::new(
                self.center,
                radius_model.calculate_radius(self.number_of_points).into(),
            ),
            number_of_points: self.number_of_points,
            time_aggregate: self.time_aggregate,
            attribute_aggregates: self.attribute_aggregates,
        }
    }
}

/// The row of a cell in the upper and its column in the lower 32 bits
type CellKey = u64;

impl<C: CircleRadiusModel> Grid<C> {
    /// Fails if the cell width or the number of cells overflows to infinity.
    pub fn new(bbox: FiniteBoundingBox2D, radius_model: C) -> Result<Self, InvalidNumber> {
        // cell width s.th. every circle in the cell overlaps with every other circle in the cell
        let cell_width = (*PositiveFiniteF64::TWO * *radius_model.min_radius()
            + *radius_model.delta())
            / tf64::consts::SQRT_2;
        let cell_width = PositiveFiniteF64::try_from(cell_width)?;

        let align_to_cell =
            |value: FiniteF64| FiniteF64::try_from((*value / *cell_width).floor() * *cell_width);

        Ok(Self {
            offset: FiniteCoordinate2D {
                x: align_to_cell(bbox.lower_left().x)?,
                y: align_to_cell(bbox.lower_left().y)?,
            },
            cell_width,
            cells: SeparateChainingHashMap::new(),
            radius_model,
        })
    }

    pub fn insert(
        &mut self,
        coordinate: FiniteCoordinate2D,
        time_interval: TimeInterval,
        attributes: PointAttributes,
    ) {
        let cell_key = self.cell_key(coordinate);

        match self.cells.entry(cell_key) {
            super::hash_map::ValueRef::Vacant(entry_pos) => {
                let cell = GridCell::from_point(coordinate, time_interval, attributes);
                self.cells.insert_unchecked(entry_pos, cell);
            }
            super::hash_map::ValueRef::Occupied(cell) => {
                cell.merge_point(coordinate, &time_interval, attributes);
            }
        }
    }

    /// Cells left of or below the offset have negative indices,
    /// so points outside of the bounds are not moved into the cells at the border.
    fn cell_key(&self, center: FiniteCoordinate2D) -> CellKey {
        let cell_index = |value: FiniteF64, offset: FiniteF64| {
            ((*value - *offset) / *self.cell_width).floor().get() as i32
        };
        let column = cell_index(center.x, self.offset.x);
        let row = cell_index(center.y, self.offset.y);

        // uses XY-order, but could also use Z-order
        (CellKey::from(row.cast_unsigned()) << 32) | CellKey::from(column.cast_unsigned())
    }

    /// Creates a draining iterator that can be used to remove all circles from the grid.
    pub fn drain(self) -> impl Iterator<Item = CircleOfPoints> {
        let radius_model = self.radius_model;
        self.cells
            .into_iter()
            .map(move |cell| cell.into_circle(&radius_model))
    }

    pub fn radius_model(&self) -> &C {
        &self.radius_model
    }
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::primitives::BoundingBox2D;
    use geoengine_datatypes::util::NonNegativeFiniteF64;

    use crate::processing::circle_merging_quadtree::circle_radius_model::LogScaledRadius;

    use super::*;

    #[test]
    fn test_grid() {
        let mut grid = Grid::new(
            BoundingBox2D::new((0., 0.).into(), (10., 10.).into())
                .unwrap()
                .try_into()
                .unwrap(),
            LogScaledRadius::new(
                PositiveFiniteF64::new_unchecked(2.),
                NonNegativeFiniteF64::ONE,
            ),
        )
        .unwrap();

        grid.insert(
            FiniteCoordinate2D::new_unchecked(1., 1.),
            TimeInterval::default(),
            PointAttributes::default(),
        );
        grid.insert(
            FiniteCoordinate2D::new_unchecked(2., 1.),
            TimeInterval::default(),
            PointAttributes::default(),
        );
        grid.insert(
            FiniteCoordinate2D::new_unchecked(6., 6.),
            TimeInterval::default(),
            PointAttributes::default(),
        );

        assert_eq!(
            grid.drain().collect::<Vec<_>>(),
            vec![
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(1.5, 1.),
                        NonNegativeFiniteF64::new_unchecked(2.693_147_180_559_945_4)
                    ),
                    2,
                    TimeInterval::default(),
                    Default::default(),
                )
                .unwrap(),
                CircleOfPoints::new_with_one_point(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(6., 6.),
                        NonNegativeFiniteF64::new_unchecked(2.)
                    ),
                    TimeInterval::default(),
                    Default::default(),
                ),
            ]
        );
    }

    /// The cell width is `(2 * 2 + 1) / sqrt(2)`, i.e. about 3.54.
    fn grid(lower_left: (f64, f64), upper_right: (f64, f64)) -> Grid<LogScaledRadius> {
        Grid::new(
            BoundingBox2D::new(lower_left.into(), upper_right.into())
                .unwrap()
                .try_into()
                .unwrap(),
            LogScaledRadius::new(
                PositiveFiniteF64::new_unchecked(2.),
                NonNegativeFiniteF64::ONE,
            ),
        )
        .unwrap()
    }

    fn insert_point(grid: &mut Grid<LogScaledRadius>, x: f64, y: f64) {
        grid.insert(
            FiniteCoordinate2D::new_unchecked(x, y),
            TimeInterval::default(),
            PointAttributes::default(),
        );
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
}
