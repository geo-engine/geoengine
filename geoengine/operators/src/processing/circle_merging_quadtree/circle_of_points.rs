use super::aggregates::{AttributeAggregate, PointAttributes};
use super::circle_radius_model::CircleRadiusModel;
use crate::error::Error;
use crate::processing::circle_merging_quadtree::weighted_mean;
use crate::util::Result;
use geoengine_datatypes::primitives::{Circle, FiniteCoordinate2D, TimeInterval};
use geoengine_datatypes::util::FiniteF64;
use std::num::NonZeroUsize;

/// A `Circle` type that is extended by the amount of submerged points.
#[derive(Clone, Debug, PartialEq)]
pub struct CircleOfPoints {
    pub circle: Circle,
    pub number_of_points: NonZeroUsize,
    pub time_aggregate: TimeInterval,
    /// One aggregate per aggregated column. All circles of a query have the same columns in the same order.
    pub attribute_aggregates: Vec<AttributeAggregate>,
}

impl CircleOfPoints {
    /// Create a new `CircleOfPoint` by giving a `Cirlce` and a number of submerged points.
    pub fn new(
        circle: Circle,
        number_of_points: usize,
        time_aggregate: TimeInterval,
        attribute_aggregates: Vec<AttributeAggregate>,
    ) -> Result<Self> {
        let number_of_points =
            NonZeroUsize::new(number_of_points).ok_or(Error::InputMustBeGreaterThanZero {
                scope: "VisualPointClustering",
                name: "number_of_points",
            })?;

        Ok(CircleOfPoints {
            circle,
            number_of_points,
            time_aggregate,
            attribute_aggregates,
        })
    }

    pub fn new_with_one_point(
        circle: Circle,
        time_aggregate: TimeInterval,
        attribute_aggregates: Vec<AttributeAggregate>,
    ) -> Self {
        CircleOfPoints {
            circle,
            // SAFETY: 1 is not zero
            number_of_points: unsafe { NonZeroUsize::new_unchecked(1) },
            time_aggregate,
            attribute_aggregates,
        }
    }

    /// Merge this `CircleOfPoint` with another one.
    ///
    /// Specify the `min_radius` to influence the computation of the new radius (log growth).
    /// This depends on the amount of points which is the sum of the both amounts.
    ///
    /// The `Circle` center is the weighted center of the two `Circle`s.
    pub fn merge<C>(&mut self, other: &CircleOfPoints, circle_radius_model: &C)
    where
        C: CircleRadiusModel,
    {
        self.merge_circles_and_number_of_points(
            other.circle.center(),
            other.number_of_points,
            circle_radius_model,
        );
        self.merge_time_intervals(&other.time_aggregate);
        self.merge_attributes(&other.attribute_aggregates);
    }

    /// Merge a single point into this circle without creating aggregates for its attributes.
    pub fn merge_point<C>(
        &mut self,
        coordinate: FiniteCoordinate2D,
        time_interval: &TimeInterval,
        attributes: PointAttributes,
        circle_radius_model: &C,
    ) where
        C: CircleRadiusModel,
    {
        self.merge_circles_and_number_of_points(coordinate, NonZeroUsize::MIN, circle_radius_model);
        self.merge_time_intervals(time_interval);
        attributes.merge_into(coordinate, &mut self.attribute_aggregates);
    }

    #[inline]
    fn merge_circles_and_number_of_points<C>(
        &mut self,
        other_center: FiniteCoordinate2D,
        other_number_of_points: NonZeroUsize,
        circle_radius_model: &C,
    ) where
        C: CircleRadiusModel,
    {
        // SAFETY: the sum of two positive numbers is positive, and there are far too few points to overflow a `usize`
        let total_number_of_points = unsafe {
            NonZeroUsize::new_unchecked(self.number_of_points.get() + other_number_of_points.get())
        };

        let weighted_mean = |value: FiniteF64, other_value: FiniteF64| {
            let mean = weighted_mean(
                value.get(),
                self.number_of_points.get(),
                other_value.get(),
                other_number_of_points.get(),
            );
            // the mean lies between both values, so it is finite unless their distance overflows
            FiniteF64::new(mean).unwrap_or(value)
        };

        let center = self.circle.center();
        let new_center = FiniteCoordinate2D {
            x: weighted_mean(center.x, other_center.x),
            y: weighted_mean(center.y, other_center.y),
        };

        self.number_of_points = total_number_of_points;

        self.circle = Circle::new(
            new_center,
            circle_radius_model
                .calculate_radius(self.number_of_points)
                .into(),
        );
    }

    #[inline]
    fn merge_attributes(&mut self, other_aggregates: &[AttributeAggregate]) {
        debug_assert_eq!(self.attribute_aggregates.len(), other_aggregates.len());

        for (aggregate, other_aggregate) in
            self.attribute_aggregates.iter_mut().zip(other_aggregates)
        {
            aggregate.merge(other_aggregate);
        }
    }

    #[inline]
    fn merge_time_intervals(&mut self, other_time_interval: &TimeInterval) {
        self.time_aggregate = self.time_aggregate.extend(other_time_interval);
    }

    pub fn number_of_points(&self) -> usize {
        self.number_of_points.get()
    }
}

#[cfg(test)]
mod tests {
    use crate::processing::circle_merging_quadtree::{
        aggregates::MeanAggregator, circle_radius_model::LogScaledRadius,
    };
    use geoengine_datatypes::util::{NonNegativeFiniteF64, PositiveFiniteF64};

    use super::*;

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_circle_merging() {
        let mut c1 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(1.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::default(),
            Default::default(),
        )
        .unwrap();
        let c2 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(2.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::default(),
            Default::default(),
        )
        .unwrap();

        let radius_model = LogScaledRadius::new(PositiveFiniteF64::ONE, NonNegativeFiniteF64::ZERO);

        c1.merge(&c2, &radius_model);

        assert_eq!(c1.number_of_points(), 2);
        assert_eq!(c1.circle.x(), 1.5);
        assert_eq!(c1.circle.y(), 1.0);
        assert_eq!(c1.circle.radius().get(), 1.0 + 2.0_f64.ln());
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_circle_merging_with_attribute() {
        let mut c1 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(1.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::default(),
            vec![AttributeAggregate::MeanNumber(MeanAggregator::from_value(
                42.,
            ))],
        )
        .unwrap();
        let c2 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(2.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::default(),
            vec![AttributeAggregate::MeanNumber(MeanAggregator::from_value(
                44.,
            ))],
        )
        .unwrap();

        let radius_model = LogScaledRadius::new(PositiveFiniteF64::ONE, NonNegativeFiniteF64::ZERO);

        c1.merge(&c2, &radius_model);

        assert_eq!(c1.number_of_points(), 2);
        assert_eq!(c1.circle.x(), 1.5);
        assert_eq!(c1.circle.y(), 1.0);
        assert_eq!(c1.circle.radius().get(), 1.0 + 2.0_f64.ln());
        assert_eq!(c1.attribute_aggregates[0].mean_number().unwrap().mean, 43.);
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_circle_merging_with_time() {
        let mut c1 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(1.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::new_unchecked(0, 4),
            Default::default(),
        )
        .unwrap();
        let c2 = CircleOfPoints::new(
            Circle::new(
                FiniteCoordinate2D::new_unchecked(2.0, 1.0),
                NonNegativeFiniteF64::ONE,
            ),
            1,
            TimeInterval::new_unchecked(5, 10),
            Default::default(),
        )
        .unwrap();

        let radius_model = LogScaledRadius::new(PositiveFiniteF64::ONE, NonNegativeFiniteF64::ZERO);

        c1.merge(&c2, &radius_model);

        assert_eq!(c1.number_of_points(), 2);
        assert_eq!(c1.circle.x(), 1.5);
        assert_eq!(c1.circle.y(), 1.0);
        assert_eq!(c1.circle.radius().get(), 1.0 + 2.0_f64.ln());
        assert_eq!(c1.attribute_aggregates, vec![]);
        assert_eq!(c1.time_aggregate, TimeInterval::new_unchecked(0, 10));
    }
}
