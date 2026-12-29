use geo::Intersects;
use num_traits::abs;
use typed_floats::InvalidNumber;

use crate::{operations::Contains, util::NonNegativeFiniteF64};

use super::{AxisAlignedRectangle, BoundingBox2D, Coordinate2D, FiniteCoordinate2D};

/// A circle consisting of a center [`FiniteCoordinate2D`] and a radius
#[derive(Clone, Debug, PartialEq)]
pub struct Circle {
    center: FiniteCoordinate2D,
    radius: NonNegativeFiniteF64,
}

impl Circle {
    pub fn new(center: FiniteCoordinate2D, radius: NonNegativeFiniteF64) -> Self {
        Circle { center, radius }
    }

    fn distance_to_center(&self, coordinate: Coordinate2D) -> f64 {
        Coordinate2D::from(self.center).euclidean_distance(&coordinate)
    }

    pub fn intersects(&self, other: &Circle) -> bool {
        self.distance_to_center(other.center.into()) < *self.radius + *other.radius
    }

    pub fn intersects_with_epsilon(
        &self,
        other: &Circle,
        epsilon_distance: NonNegativeFiniteF64,
    ) -> bool {
        self.distance_to_center(other.center.into())
            < *self.radius + *other.radius + *epsilon_distance
    }

    pub fn contains_coordinate(&self, other: &Coordinate2D) -> bool {
        let distance_x = abs(self.x() - other.x);
        let distance_y = abs(self.y() - other.y);

        let radius = *self.radius;

        // outside bounding box
        if distance_x > radius {
            return false;
        }
        if distance_y > radius {
            return false;
        }

        // inside square diamond
        if (distance_x + distance_y) <= radius {
            return true;
        }

        // expensive test
        self.distance_to_center(*other) <= radius
    }

    /// Calculates if the rectangle is completely inside the circle
    pub fn contains_bbox(&self, bbox: &BoundingBox2D) -> bool {
        let corner_coordinates = [
            bbox.lower_left(),
            bbox.upper_right(),
            bbox.upper_left(),
            bbox.lower_right(),
        ];

        for coordinate in corner_coordinates {
            if !self.contains_coordinate(&coordinate) {
                return false;
            }
        }

        true
    }

    // calculates the distance between the circle center and a point
    pub fn center_distance(&self, other: &Coordinate2D) -> f64 {
        self.distance_to_center(*other) - self.radius.get()
    }

    pub fn x(&self) -> f64 {
        self.center.x.get()
    }

    pub fn y(&self) -> f64 {
        self.center.y.get()
    }

    pub fn center(&self) -> FiniteCoordinate2D {
        self.center
    }

    pub fn radius(&self) -> NonNegativeFiniteF64 {
        self.radius
    }

    pub fn diameter(&self) -> f64 {
        2.0 * self.radius.get()
    }

    pub fn area(&self) -> f64 {
        self.radius.get().powi(2) * std::f64::consts::PI
    }

    /// Enlarges the circle by the given delta. Fails if the radius overflows to infinity.
    pub fn buffer(&self, delta: NonNegativeFiniteF64) -> Result<Self, InvalidNumber> {
        Ok(Circle {
            center: self.center,
            radius: (*self.radius + *delta).try_into()?,
        })
    }
}

impl Contains<Circle> for BoundingBox2D {
    fn contains(&self, other: &Circle) -> bool {
        let half_width = self.size_x() / 2.;
        let x_center = self.lower_left().x + half_width;
        let x_center_dist = (x_center - other.x()).abs();

        if x_center_dist > (half_width - other.radius().get()) {
            return false;
        }

        let half_height = self.size_y() / 2.;
        let y_center = self.lower_left().y + half_height;
        let y_center_dist = (y_center - other.y()).abs();

        y_center_dist <= (half_height - other.radius().get())
    }
}

impl Intersects<Circle> for BoundingBox2D {
    fn intersects(&self, other: &Circle) -> bool {
        let half_width = self.size_x() / 2.;
        let x_center = self.lower_left().x + half_width;

        let circle_distance_x = (x_center - other.x()).abs();
        if circle_distance_x > half_width + other.radius().get() {
            return false;
        }

        let half_height = self.size_y() / 2.;
        let y_center = self.lower_left().y + half_height;

        let circle_distance_y = (y_center - other.y()).abs();
        if circle_distance_y > half_height + other.radius().get() {
            return false;
        }

        if circle_distance_x <= half_width {
            return true;
        }
        if circle_distance_y <= half_height {
            return true;
        }

        let squared_corner_distanz =
            (circle_distance_x - half_width).powi(2) + (circle_distance_y - half_height).powi(2);

        squared_corner_distanz <= other.radius().get().powi(2)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn radius(value: f64) -> NonNegativeFiniteF64 {
        NonNegativeFiniteF64::new_unchecked(value)
    }

    fn circle(x: f64, y: f64, radius: NonNegativeFiniteF64) -> Circle {
        Circle::new(FiniteCoordinate2D::new_unchecked(x, y), radius)
    }

    #[test]
    fn same_x() {
        let circle_zero = circle(0.0, 0.0, radius(5.0));
        let circle_five = circle(5.0, 0.0, radius(5.0));
        let circle_ten = circle(10.0, 0.0, radius(5.0));
        let circle_minus_five = circle(-5.0, 0.0, radius(5.0));
        let circle_minus_ten = circle(-10.0, 0.0, radius(5.0));

        assert!(circle_zero.intersects(&circle_zero));
        assert!(circle_zero.intersects(&circle_five));
        assert!(circle_zero.intersects(&circle_minus_five));
        assert!(!circle_zero.intersects(&circle_ten));
        assert!(!circle_zero.intersects(&circle_minus_ten));
    }

    #[test]
    fn same_y() {
        let circle_zero = circle(0.0, 0.0, radius(5.0));
        let circle_five = circle(0.0, 5.0, radius(5.0));
        let circle_ten = circle(0.0, 10.0, radius(5.0));
        let circle_minus_five = circle(0.0, -5.0, radius(5.0));
        let circle_minus_ten = circle(0.0, -10.0, radius(5.0));

        assert!(circle_zero.intersects(&circle_zero));
        assert!(circle_zero.intersects(&circle_five));
        assert!(circle_zero.intersects(&circle_minus_five));
        assert!(!circle_zero.intersects(&circle_ten));
        assert!(!circle_zero.intersects(&circle_minus_ten));
    }

    #[test]
    fn diagonal() {
        let circle_zero = circle(0.0, 0.0, radius(5.0));
        let circle_in = circle(7.0, 7.0, radius(5.0));
        let circle_out = circle(7.1, 7.1, radius(5.0));

        assert!(circle_zero.intersects(&circle_zero));
        assert!(circle_zero.intersects(&circle_in));
        assert!(!circle_zero.intersects(&circle_out));
    }

    #[test]
    fn epsilon() {
        let circle_zero = circle(0.0, 0.0, radius(5.0));
        let circle_in = circle(10.9, 0.0, radius(5.0));
        let circle_out = circle(11.0, 0.0, radius(5.0));

        assert!(circle_zero.intersects_with_epsilon(&circle_zero, radius(1.0)));
        assert!(circle_zero.intersects_with_epsilon(&circle_in, radius(1.0)));
        assert!(!circle_zero.intersects_with_epsilon(&circle_out, radius(1.0)));
    }

    #[test]
    fn contains_coordinate() {
        let circle = self::circle(0.0, 0.0, radius(1.0));

        assert!(circle.contains_coordinate(&Coordinate2D::new(0.0, 0.0)));

        assert!(circle.contains_coordinate(&Coordinate2D::new(0.0, 1.0)));
        assert!(circle.contains_coordinate(&Coordinate2D::new(-1.0, 0.0)));

        assert!(circle.contains_coordinate(&Coordinate2D::new(0.5, 0.5)));

        assert!(!circle.contains_coordinate(&Coordinate2D::new(1.0, 1.0)));
        assert!(!circle.contains_coordinate(&Coordinate2D::new(2_f64.sqrt() + 0.1, 2_f64.sqrt())));
    }

    #[test]
    fn contains_coordinate_nonuniform() {
        let circle = self::circle(0.0, 0.0, radius(2.0));
        let radius = 2.0;

        assert!(circle.contains_coordinate(&Coordinate2D::new(0.0, 0.0)));

        assert!(circle.contains_coordinate(&Coordinate2D::new(0.0, radius)));
        assert!(circle.contains_coordinate(&Coordinate2D::new(-radius, 0.0)));

        assert!(circle.contains_coordinate(&Coordinate2D::new(radius / 2.0, radius / 2.0)));

        assert!(!circle.contains_coordinate(&Coordinate2D::new(radius, radius)));
        assert!(!circle.contains_coordinate(&Coordinate2D::new(0.0, radius + 0.0001)));
        assert!(!circle.contains_coordinate(&Coordinate2D::new(-radius - 0.0001, 0.0)));
        assert!(!circle.contains_coordinate(&Coordinate2D::new(
            (2.0 * radius).sqrt() + 0.001,
            (2.0 * radius).sqrt()
        )));
    }

    #[test]
    fn test_bbox_contains_with_delta() {
        let bbox = BoundingBox2D::new((-50., -50.).into(), (50., 50.).into()).unwrap();

        assert!(bbox.contains(&circle(0.0, 0.0, radius(49.0)).buffer(radius(1.0)).unwrap()));
        assert!(!bbox.contains(&circle(0.0, 0.0, radius(49.1)).buffer(radius(1.0)).unwrap()));

        assert!(bbox.contains(&circle(44.0, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));
        assert!(!bbox.contains(&circle(44.1, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));
    }

    #[test]
    fn test_bbox_intersects_with_delta() {
        let bbox = BoundingBox2D::new((-50., -50.).into(), (50., 50.).into()).unwrap();

        assert!(bbox.intersects(&circle(0.0, 0.0, radius(49.0)).buffer(radius(1.0)).unwrap()));
        assert!(bbox.intersects(&circle(0.0, 0.0, radius(49.1)).buffer(radius(1.0)).unwrap()));

        assert!(bbox.intersects(&circle(44.0, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));
        assert!(bbox.intersects(&circle(44.1, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));

        assert!(bbox.intersects(&circle(56.0, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));
        assert!(!bbox.intersects(&circle(56.1, 0.0, radius(5.0)).buffer(radius(1.0)).unwrap()));
    }
}
