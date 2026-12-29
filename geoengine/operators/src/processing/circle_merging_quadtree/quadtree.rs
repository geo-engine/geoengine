use std::collections::VecDeque;

use geoengine_datatypes::primitives::{
    Circle, FiniteBoundingBox2D, FiniteCoordinate2D, TimeInterval,
};

use super::{circle_of_points::CircleOfPoints, circle_radius_model::CircleRadiusModel, node::Node};

/// The number of circles in a leaf before it is split.
/// Comparing a few circles is faster than descending further:
/// in benchmarks, 16 to 64 were about equally fast and took almost half the time of 1.
pub const MAX_ITEMS_PER_NODE: usize = 16;

#[derive(Debug)]
pub struct CircleMergingQuadtree<C: CircleRadiusModel> {
    head: Box<Node>,
    circle_radius_model: C,
    max_items_per_node: usize,
}

pub struct IntoIter {
    stack: Vec<Node>,
}

pub struct Iter<'t> {
    stack: Vec<&'t Node>,
    output: Vec<CircleOfPoints>,
}

pub struct RectangleIter<'a> {
    stack: VecDeque<&'a Node>,
}

impl<C> CircleMergingQuadtree<C>
where
    C: CircleRadiusModel,
{
    pub fn new(
        bounds: FiniteBoundingBox2D,
        circle_radius_model: C,
        max_items_per_node: usize,
    ) -> Self {
        CircleMergingQuadtree {
            head: Box::new(Node::new(bounds)),
            circle_radius_model,
            max_items_per_node,
        }
    }

    pub fn insert(&mut self, coordinate: FiniteCoordinate2D) {
        let new_circle = CircleOfPoints::new_with_one_point(
            Circle::new(coordinate, self.circle_radius_model.min_radius().into()),
            TimeInterval::default(),
            Vec::new(),
        );

        self.insert_circle(new_circle);
    }

    /// Use the output of a tree as input to another one.
    ///
    /// This is useful to build a lower resolution tree upon existing circles.
    pub fn insert_tree(&mut self, tree: CircleMergingQuadtree<C>) {
        for circle in tree {
            self.insert_circle(circle);
        }
    }

    /// Insert a circle and merge it with all circles it overlaps.
    ///
    /// The center must be inside of the bounds of the tree, otherwise overlaps can be missed.
    /// Merged circles stay inside, since their center lies between the centers of their parts.
    pub fn insert_circle(&mut self, new_circle: CircleOfPoints) {
        let mut new_circle = new_circle;

        while let Some(overlapping_circle) = self
            .head
            .remove_overlapping(&new_circle, self.circle_radius_model.delta())
        {
            new_circle.merge(&overlapping_circle, &self.circle_radius_model);
        }

        self.head.insert(new_circle, self.max_items_per_node);
    }

    pub fn iter_rectangles(&self) -> RectangleIter<'_> {
        let mut stack = VecDeque::new();
        stack.push_back(&*self.head);
        RectangleIter { stack }
    }
}

impl<C> IntoIterator for CircleMergingQuadtree<C>
where
    C: CircleRadiusModel,
{
    type Item = CircleOfPoints;
    type IntoIter = IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        IntoIter {
            stack: vec![*self.head],
        }
    }
}

impl Iterator for IntoIter {
    type Item = CircleOfPoints;

    fn next(&mut self) -> Option<Self::Item> {
        let mut top_node = self.stack.pop();

        while let Some(mut node) = top_node {
            match node.circles.pop() {
                Some(circle) => {
                    self.stack.push(node);
                    return Some(circle);
                }
                None => {
                    if let Some(quarters) = node.quarters {
                        self.stack.extend(quarters.into_iter().rev());
                    }
                    top_node = self.stack.pop();
                }
            }
        }

        None
    }
}

impl<'t, C> IntoIterator for &'t CircleMergingQuadtree<C>
where
    C: CircleRadiusModel,
{
    type Item = CircleOfPoints;
    type IntoIter = Iter<'t>;

    fn into_iter(self) -> Self::IntoIter {
        Iter {
            stack: vec![self.head.as_ref()],
            output: Vec::new(),
        }
    }
}

impl Iterator for Iter<'_> {
    type Item = CircleOfPoints;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(circle) = self.output.pop() {
            return Some(circle);
        }

        let mut top_node = self.stack.pop();

        while let Some(node) = top_node {
            self.output.append(&mut node.circles.clone());

            if let Some(quarters) = &node.quarters {
                self.stack.extend(quarters.iter().rev());
            }

            if self.output.is_empty() {
                top_node = self.stack.pop();
            } else {
                return self.output.pop();
            }
        }

        None
    }
}

impl<'a> Iterator for RectangleIter<'a> {
    type Item = &'a FiniteBoundingBox2D;

    fn next(&mut self) -> Option<Self::Item> {
        self.stack.pop_front().map(|node| {
            if let Some(quarters) = &node.quarters {
                self.stack.extend(quarters.iter());
            }

            &node.rectangle
        })
    }
}

#[cfg(test)]
mod test {
    use crate::processing::circle_merging_quadtree::circle_radius_model::LogScaledRadius;
    use geoengine_datatypes::primitives::{BoundingBox2D, Coordinate2D};
    use geoengine_datatypes::util::{NonNegativeFiniteF64, PositiveFiniteF64};

    use super::*;
    use std::num::NonZeroUsize;

    fn bounds_around(x: f64, y: f64, half_size: f64) -> FiniteBoundingBox2D {
        BoundingBox2D::new_from_center(Coordinate2D::new(x, y), half_size, half_size)
            .unwrap()
            .try_into()
            .unwrap()
    }

    #[test]
    fn insert_single_item() {
        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree =
            CircleMergingQuadtree::new(bounds_around(100.0, 100.0, 100.0), circle_radius_model, 1);

        let p1 = FiniteCoordinate2D::new_unchecked(0.0, 0.0);
        tree.insert(p1);

        let mut iter = tree.into_iter();
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(0.0, 0.0),
                        NonNegativeFiniteF64::new_unchecked(5.0)
                    ),
                    1,
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap()
            ),
            iter.next()
        );

        assert_eq!(None, iter.next());
    }

    #[test]
    fn insert_two_items_merge() {
        let points = vec![
            FiniteCoordinate2D::new_unchecked(50.0, 50.0),
            FiniteCoordinate2D::new_unchecked(50.0, 50.0),
        ];
        let points_size = NonZeroUsize::new(points.len()).unwrap();

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree =
            CircleMergingQuadtree::new(bounds_around(100.0, 100.0, 100.0), circle_radius_model, 1);

        for p in points {
            tree.insert(p);
        }

        let mut iter = tree.into_iter();
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(50.0, 50.0),
                        circle_radius_model.calculate_radius(points_size).into()
                    ),
                    points_size.get(),
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap()
            ),
            iter.next()
        );

        assert_eq!(None, iter.next());
    }

    #[test]
    fn insert_two_items_merge_with_move() {
        let points = vec![
            FiniteCoordinate2D::new_unchecked(48.0, 48.0),
            FiniteCoordinate2D::new_unchecked(50.0, 50.0),
        ];
        let points_size = NonZeroUsize::new(points.len()).unwrap();

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree =
            CircleMergingQuadtree::new(bounds_around(100.0, 100.0, 100.0), circle_radius_model, 1);

        for p in points {
            tree.insert(p);
        }

        let mut iter = tree.into_iter();
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(49.0, 49.0),
                        circle_radius_model.calculate_radius(points_size).into()
                    ),
                    points_size.get(),
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap()
            ),
            iter.next()
        );

        assert_eq!(None, iter.next());
    }

    #[test]
    fn insert_five_items_merge() {
        let points = vec![
            FiniteCoordinate2D::new_unchecked(20.0, 50.0),
            FiniteCoordinate2D::new_unchecked(20.0, 50.0),
            FiniteCoordinate2D::new_unchecked(20.0, 50.0),
            FiniteCoordinate2D::new_unchecked(20.0, 50.0),
            FiniteCoordinate2D::new_unchecked(20.0, 50.0),
        ];
        let points_size = points.len();

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree =
            CircleMergingQuadtree::new(bounds_around(100.0, 100.0, 100.0), circle_radius_model, 1);

        for p in points {
            tree.insert(p);
        }

        let mut iter = tree.into_iter();
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(20.0, 50.0),
                        circle_radius_model
                            .calculate_radius(NonZeroUsize::new(5).unwrap())
                            .into()
                    ),
                    points_size,
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap()
            ),
            iter.next()
        );

        assert_eq!(None, iter.next());
    }

    #[test]
    fn insert_two_items_no_merge() {
        let points = vec![
            FiniteCoordinate2D::new_unchecked(50.0, 50.0),
            FiniteCoordinate2D::new_unchecked(75.0, 75.0),
        ];

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree =
            CircleMergingQuadtree::new(bounds_around(100.0, 100.0, 100.0), circle_radius_model, 1);

        for p in points {
            tree.insert(p);
        }

        let mut results = Vec::with_capacity(2);
        for circle in tree {
            results.push(circle);
        }
        results.sort_by(|a, b| {
            a.circle
                .x()
                .total_cmp(&b.circle.x())
                .then(a.circle.y().total_cmp(&b.circle.y()))
        });

        let mut iter = results.into_iter();
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(50.0, 50.0),
                        NonNegativeFiniteF64::new_unchecked(5.0)
                    ),
                    1,
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap(),
            ),
            iter.next()
        );
        assert_eq!(
            Some(
                CircleOfPoints::new(
                    Circle::new(
                        FiniteCoordinate2D::new_unchecked(75.0, 75.0),
                        NonNegativeFiniteF64::new_unchecked(5.0)
                    ),
                    1,
                    TimeInterval::default(),
                    Default::default()
                )
                .unwrap(),
            ),
            iter.next()
        );

        assert_eq!(None, iter.next());
    }

    #[test]
    fn bounding_rectangle() {
        let bounds = bounds_around(100.0, 100.0, 100.0);

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let tree = CircleMergingQuadtree::new(bounds, circle_radius_model, 1);

        let mut iter = tree.iter_rectangles();
        assert_eq!(Some(&bounds), iter.next());

        assert_eq!(None, iter.next());
    }

    #[test]
    fn bounding_rectangle_after_split() {
        let bounds = bounds_around(100.0, 100.0, 100.0);

        let points = vec![
            FiniteCoordinate2D::new_unchecked(150.0, 150.0),
            FiniteCoordinate2D::new_unchecked(50.0, 50.0),
        ];

        let circle_radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(5.0),
            NonNegativeFiniteF64::ONE,
        );
        let mut tree = CircleMergingQuadtree::new(bounds, circle_radius_model, 1);

        for point in points {
            tree.insert(point);
        }

        let bounding_boxes = tree.iter_rectangles().collect::<Vec<_>>();

        assert_eq!(
            bounding_boxes,
            vec![
                &bounds,
                &bounds_around(50.0, 50.0, 50.0),
                &bounds_around(150.0, 50.0, 50.0),
                &bounds_around(50.0, 150.0, 50.0),
                &bounds_around(150.0, 150.0, 50.0),
            ]
        );
    }
}
