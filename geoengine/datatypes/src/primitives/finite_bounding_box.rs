use super::{AxisAlignedRectangle, BoundingBox2D, Coordinate2D, FiniteCoordinate2D};
use typed_floats::InvalidNumber;

/// A [`BoundingBox2D`] whose corners are neither NaN nor infinite
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiniteBoundingBox2D {
    lower_left: FiniteCoordinate2D,
    upper_right: FiniteCoordinate2D,
}

impl FiniteBoundingBox2D {
    pub fn lower_left(&self) -> FiniteCoordinate2D {
        self.lower_left
    }

    pub fn upper_right(&self) -> FiniteCoordinate2D {
        self.upper_right
    }

    pub fn center(&self) -> FiniteCoordinate2D {
        // the midpoint of two finite numbers is always finite
        FiniteCoordinate2D::new_unchecked(
            self.lower_left.x.get().midpoint(self.upper_right.x.get()),
            self.lower_left.y.get().midpoint(self.upper_right.y.get()),
        )
    }

    /// Returns the coordinate if it is inside of the box, which also means that it is finite.
    pub fn coordinate_inside(&self, coordinate: Coordinate2D) -> Option<FiniteCoordinate2D> {
        let coordinate = FiniteCoordinate2D::try_from(coordinate).ok()?;

        let is_inside = (self.lower_left.x..=self.upper_right.x).contains(&coordinate.x)
            && (self.lower_left.y..=self.upper_right.y).contains(&coordinate.y);

        is_inside.then_some(coordinate)
    }

    /// Splits the box at its center into the lower left, lower right, upper left and upper right quarter.
    pub fn split_into_quarters(&self) -> [Self; 4] {
        let (lower_left, center, upper_right) = (self.lower_left, self.center(), self.upper_right);

        [
            Self {
                lower_left,
                upper_right: center,
            },
            Self {
                lower_left: FiniteCoordinate2D {
                    x: center.x,
                    y: lower_left.y,
                },
                upper_right: FiniteCoordinate2D {
                    x: upper_right.x,
                    y: center.y,
                },
            },
            Self {
                lower_left: FiniteCoordinate2D {
                    x: lower_left.x,
                    y: center.y,
                },
                upper_right: FiniteCoordinate2D {
                    x: center.x,
                    y: upper_right.y,
                },
            },
            Self {
                lower_left: center,
                upper_right,
            },
        ]
    }
}

impl TryFrom<BoundingBox2D> for FiniteBoundingBox2D {
    type Error = InvalidNumber;

    fn try_from(bounding_box: BoundingBox2D) -> Result<Self, Self::Error> {
        Ok(Self {
            lower_left: bounding_box.lower_left().try_into()?,
            upper_right: bounding_box.upper_right().try_into()?,
        })
    }
}

impl From<FiniteBoundingBox2D> for BoundingBox2D {
    fn from(bounding_box: FiniteBoundingBox2D) -> Self {
        Self::new_unchecked(
            bounding_box.lower_left.into(),
            bounding_box.upper_right.into(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounding_box(
        lower_left: (f64, f64),
        upper_right: (f64, f64),
    ) -> Result<FiniteBoundingBox2D, InvalidNumber> {
        BoundingBox2D::new(lower_left.into(), upper_right.into())
            .unwrap()
            .try_into()
    }

    #[test]
    fn it_rejects_values_that_are_not_finite() {
        assert!(bounding_box((f64::NEG_INFINITY, 0.), (1., 1.)).is_err());
        assert!(bounding_box((0., 0.), (1., f64::INFINITY)).is_err());
    }

    #[test]
    fn it_only_returns_coordinates_inside() {
        let bounds = bounding_box((0., 0.), (10., 5.)).unwrap();

        for (x, y) in [(0., 0.), (10., 5.), (3., 4.)] {
            assert_eq!(
                bounds.coordinate_inside(Coordinate2D::new(x, y)),
                Some(FiniteCoordinate2D::new_unchecked(x, y))
            );
        }

        for (x, y) in [(-1., 0.), (0., 6.), (f64::NAN, 1.), (1., f64::INFINITY)] {
            assert_eq!(bounds.coordinate_inside(Coordinate2D::new(x, y)), None);
        }
    }

    #[test]
    fn it_splits_into_quarters() {
        let bounds = bounding_box((0., 0.), (10., 4.)).unwrap();

        assert_eq!(
            bounds.split_into_quarters(),
            [
                bounding_box((0., 0.), (5., 2.)).unwrap(),
                bounding_box((5., 0.), (10., 2.)).unwrap(),
                bounding_box((0., 2.), (5., 4.)).unwrap(),
                bounding_box((5., 2.), (10., 4.)).unwrap(),
            ]
        );
    }
}
