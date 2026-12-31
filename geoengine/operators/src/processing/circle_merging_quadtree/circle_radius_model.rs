use std::num::NonZeroUsize;

use geoengine_datatypes::util::{NonNegativeFiniteF64, PositiveFiniteF64};
use typed_floats::{InvalidNumber, tf64};

/// A radius model that is based on the number of points in the circle.
pub trait CircleRadiusModel {
    /// Scales the radii by the `resolution`.
    /// Fails if the scaled minimum radius overflows to infinity or underflows to zero.
    fn with_scaled_radii(&self, resolution: PositiveFiniteF64) -> Result<Self, InvalidNumber>
    where
        Self: Sized;

    fn min_radius(&self) -> PositiveFiniteF64;
    fn calculate_radius(&self, number_of_points: NonZeroUsize) -> PositiveFiniteF64;
    fn delta(&self) -> NonNegativeFiniteF64;
}

/// A radius model that scales circles based on the logarithm of the number of points.
#[derive(Clone, Debug, Copy)]
pub struct LogScaledRadius {
    min_radius: PositiveFiniteF64,
    delta: NonNegativeFiniteF64,
    resolution: PositiveFiniteF64,
}

impl LogScaledRadius {
    pub fn new(min_radius_px: PositiveFiniteF64, delta_px: NonNegativeFiniteF64) -> Self {
        LogScaledRadius {
            min_radius: min_radius_px,
            delta: delta_px,
            resolution: PositiveFiniteF64::ONE,
        }
    }
}

impl CircleRadiusModel for LogScaledRadius {
    fn with_scaled_radii(&self, resolution: PositiveFiniteF64) -> Result<Self, InvalidNumber>
    where
        Self: Sized,
    {
        Ok(Self {
            min_radius: (*self.min_radius * *resolution).try_into()?,
            delta: (*self.delta * *resolution).try_into()?,
            resolution,
        })
    }

    fn min_radius(&self) -> PositiveFiniteF64 {
        self.min_radius
    }

    fn calculate_radius(&self, number_of_points: NonZeroUsize) -> PositiveFiniteF64 {
        let number_of_points = tf64::PositiveFinite::from(number_of_points.get() as u64);
        let radius = *self.min_radius + number_of_points.ln() * *self.resolution;

        // the logarithm of at least one point is not negative, so the only invalid value is infinity
        radius.try_into().unwrap_or(PositiveFiniteF64::MAX)
    }

    fn delta(&self) -> NonNegativeFiniteF64 {
        self.delta
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_radius_calculation() {
        let radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(8.),
            NonNegativeFiniteF64::ONE,
        );

        assert_eq!(
            radius_model
                .calculate_radius(NonZeroUsize::new(1).unwrap())
                .get(),
            8.
        );
        assert_eq!(
            radius_model
                .calculate_radius(NonZeroUsize::new(2).unwrap())
                .get(),
            8. + 2.0_f64.ln()
        );
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_scaled_radius_calculation() {
        let radius_model = LogScaledRadius::new(
            PositiveFiniteF64::new_unchecked(8.),
            NonNegativeFiniteF64::ONE,
        )
        .with_scaled_radii(PositiveFiniteF64::new_unchecked(0.5))
        .unwrap();

        assert_eq!(
            radius_model
                .calculate_radius(NonZeroUsize::new(1).unwrap())
                .get(),
            (8. / 2.)
        );
        assert_eq!(
            radius_model
                .calculate_radius(NonZeroUsize::new(2).unwrap())
                .get(),
            (8. / 2.) + (2.0_f64.ln() / 2.)
        );
    }

    #[test]
    fn it_limits_radii_to_finite_values() {
        let radius_model = LogScaledRadius::new(PositiveFiniteF64::ONE, NonNegativeFiniteF64::ONE);

        // the radius of a single point is finite, but not the one of many points
        let radius_model = radius_model
            .with_scaled_radii(PositiveFiniteF64::new_unchecked(f64::MAX / 2.))
            .unwrap();

        assert_eq!(
            radius_model.calculate_radius(NonZeroUsize::MAX),
            PositiveFiniteF64::MAX
        );
    }
}
