use geoengine_datatypes::{
    primitives::{Coordinate2D, FiniteBoundingBox2D, FiniteCoordinate2D},
    util::NonNegativeFiniteF64,
};

use super::circle_of_points::CircleOfPoints;

/// The quarters of a node in the order of [`FiniteBoundingBox2D::split_into_quarters`]
pub type Quarters = [Node; 4];

/// A node of the quadtree.
///
/// A circle belongs to the leaf that contains its center, even if it reaches into other nodes.
/// So no circles pile up in inner nodes because they lie on the border between two quarters.
/// To find all overlaps nevertheless, each node knows how far its circles can reach.
#[derive(Debug)]
pub struct Node {
    pub rectangle: FiniteBoundingBox2D,
    /// The circles of a leaf, always empty for inner nodes
    pub circles: Vec<CircleOfPoints>,
    pub quarters: Option<Box<Quarters>>,
    /// An upper bound for the radii of all circles below this node.
    /// It does not shrink if a circle is removed.
    max_radius: NonNegativeFiniteF64,
}

impl Node {
    pub fn new(rectangle: FiniteBoundingBox2D) -> Self {
        Node {
            rectangle,
            circles: Vec::new(),
            quarters: None,
            max_radius: NonNegativeFiniteF64::ZERO,
        }
    }

    /// Insert a circle that does not overlap with any other circle of the tree.
    ///
    /// Splitting ends, since the centers of circles that do not overlap have a minimum distance.
    pub fn insert(&mut self, circle: CircleOfPoints, max_items_per_node: usize) {
        self.max_radius = self.max_radius.max(circle.circle.radius());

        if let Some(quarters) = &mut self.quarters {
            let quarter = Self::quarter_index(&self.rectangle, circle.circle.center());
            quarters[quarter].insert(circle, max_items_per_node);
            return;
        }

        self.circles.push(circle);

        if self.circles.len() > max_items_per_node {
            self.split(max_items_per_node);
        }
    }

    fn split(&mut self, max_items_per_node: usize) {
        let mut quarters = Box::new(self.rectangle.split_into_quarters().map(Node::new));

        for circle in std::mem::take(&mut self.circles) {
            let quarter = Self::quarter_index(&self.rectangle, circle.circle.center());
            quarters[quarter].insert(circle, max_items_per_node);
        }

        self.quarters = Some(quarters);
    }

    /// Decides by the middle of the rectangle, so that every center belongs to exactly one quarter.
    fn quarter_index(rectangle: &FiniteBoundingBox2D, center: FiniteCoordinate2D) -> usize {
        let middle = rectangle.center();
        let is_right = center.x >= middle.x;
        let is_upper = center.y >= middle.y;

        2 * usize::from(is_upper) + usize::from(is_right)
    }

    /// Remove and return a circle that is closer than `epsilon_distance` to the `query` circle.
    pub fn remove_overlapping(
        &mut self,
        query: &CircleOfPoints,
        epsilon_distance: NonNegativeFiniteF64,
    ) -> Option<CircleOfPoints> {
        if !self.can_overlap(query, epsilon_distance) {
            return None;
        }

        if let Some(quarters) = &mut self.quarters {
            return quarters
                .iter_mut()
                .find_map(|quarter| quarter.remove_overlapping(query, epsilon_distance));
        }

        let index = self.circles.iter().position(|circle| {
            circle
                .circle
                .intersects_with_epsilon(&query.circle, epsilon_distance)
        })?;

        Some(self.circles.swap_remove(index))
    }

    /// Whether a circle with its center in this node can be close enough to the `query` circle
    fn can_overlap(&self, query: &CircleOfPoints, epsilon_distance: NonNegativeFiniteF64) -> bool {
        let center = Coordinate2D::from(query.circle.center());
        let lower_left = Coordinate2D::from(self.rectangle.lower_left());
        let upper_right = Coordinate2D::from(self.rectangle.upper_right());

        let distance_x = (lower_left.x - center.x)
            .max(center.x - upper_right.x)
            .max(0.);
        let distance_y = (lower_left.y - center.y)
            .max(center.y - upper_right.y)
            .max(0.);
        let reach = *query.circle.radius() + *self.max_radius + *epsilon_distance;

        distance_x * distance_x + distance_y * distance_y <= reach * reach
    }
}
