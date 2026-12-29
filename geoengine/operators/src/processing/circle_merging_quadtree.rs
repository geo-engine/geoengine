mod aggregates;
mod circle_of_points;
mod circle_radius_model;
mod grid;
mod hash_map;
mod node;
mod operator;
mod quadtree;

pub use aggregates::AttributeAggregateType;
pub use operator::{
    AttributeAggregateDef, InitializedVisualPointClustering, VisualPointClustering,
    VisualPointClusteringParams,
};

/// Compute a weighted mean using parts of Welford's incremental algorithm
fn weighted_mean(a_value: f64, a_n: usize, b_value: f64, b_n: usize) -> f64 {
    let total_n = (a_n + b_n) as f64;
    let b_n = b_n as f64;
    a_value + (b_n / total_n) * (b_value - a_value)
}

#[cfg(test)]
mod tests {
    use super::{
        circle_of_points::CircleOfPoints,
        circle_radius_model::{CircleRadiusModel, LogScaledRadius},
        grid::Grid,
        quadtree::CircleMergingQuadtree,
        *,
    };
    use geoengine_datatypes::{
        primitives::{AxisAlignedRectangle, BoundingBox2D, Circle, Coordinate2D, TimeInterval},
        util::{NonNegativeFiniteF64, PositiveFiniteF64},
    };
    use rand::{RngExt, SeedableRng, rngs::SmallRng, seq::SliceRandom};

    const NUMBER_OF_POINTS: usize = 2_000;

    fn cluster(points: &[Coordinate2D], bounds: BoundingBox2D) -> Vec<CircleOfPoints> {
        let radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(10.),
            NonNegativeFiniteF64::new_unchecked(1.),
        );

        let mut grid = Grid::new(bounds, radius_model);
        for point in points {
            grid.insert(CircleOfPoints::new_with_one_point(
                Circle::from_coordinate(point, radius_model.min_radius()),
                TimeInterval::default(),
                Default::default(),
            ));
        }

        let mut quadtree = CircleMergingQuadtree::new(bounds, radius_model, 1);
        for circle in grid.drain() {
            quadtree.insert_circle(circle);
        }

        quadtree.into_iter().collect()
    }

    /// Viewports with different aspect ratios and positions relative to the axes
    fn viewports() -> [BoundingBox2D; 4] {
        [
            ((0., 0.), (1000., 1000.)),
            ((-960., -540.), (960., 540.)),
            ((-1000., -500.), (1000., 500.)),
            ((5003., -1007.), (6923., 73.)), // all y are below the lower x bound
        ]
        .map(|(lower_left, upper_right)| {
            BoundingBox2D::new(lower_left.into(), upper_right.into()).unwrap()
        })
    }

    fn random_points(bounds: BoundingBox2D, rng: &mut SmallRng) -> Vec<Coordinate2D> {
        let (lower_left, upper_right) = (bounds.lower_left(), bounds.upper_right());
        (0..NUMBER_OF_POINTS)
            .map(|_| {
                Coordinate2D::new(
                    rng.random_range(lower_left.x..=upper_right.x),
                    rng.random_range(lower_left.y..=upper_right.y),
                )
            })
            .collect()
    }

    #[test]
    fn it_keeps_all_points_and_the_minimum_distance() {
        let mut rng = SmallRng::seed_from_u64(42);

        for bounds in viewports() {
            let circles = cluster(&random_points(bounds, &mut rng), bounds);

            assert_eq!(
                circles
                    .iter()
                    .map(CircleOfPoints::number_of_points)
                    .sum::<usize>(),
                NUMBER_OF_POINTS
            );

            for (i, a) in circles.iter().enumerate() {
                for b in &circles[i + 1..] {
                    assert!(
                        !a.circle.intersects_with_epsilon(&b.circle, 1.),
                        "{a:?} and {b:?} overlap in {bounds:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn it_only_merges_points_close_to_their_circle() {
        let mut rng = SmallRng::seed_from_u64(42);

        for bounds in viewports() {
            let points = random_points(bounds, &mut rng);
            let circles = cluster(&points, bounds);

            for point in &points {
                let distance = circles
                    .iter()
                    .map(|c| c.circle.center().euclidean_distance(point) - c.circle.radius())
                    .fold(f64::INFINITY, f64::min);

                assert!(
                    distance < 50.,
                    "{point:?} is {distance} away from the closest circle in {bounds:?}"
                );
            }
        }
    }

    #[test]
    fn it_is_independent_of_the_input_order() {
        let mut rng = SmallRng::seed_from_u64(42);

        for bounds in viewports() {
            let mut points = random_points(bounds, &mut rng);
            let expected = cluster(&points, bounds);

            points.shuffle(&mut rng);
            let shuffled = cluster(&points, bounds);

            assert_eq!(expected.len(), shuffled.len());
            for (a, b) in expected.iter().zip(&shuffled) {
                assert_eq!(a.number_of_points, b.number_of_points);
                // the order of the merges in a grid cell only affects the rounding
                assert!(a.circle.center().euclidean_distance(&b.circle.center()) < 1e-6);
            }
        }
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn it_computes_a_weighted_mean() {
        assert_eq!(weighted_mean(4., 1, 8., 1), 6.);
        assert_eq!(weighted_mean(4., 3, 8., 1), 5.);
    }
}
