use super::Coordinate2D;
use crate::util::FiniteF64;
use typed_floats::InvalidNumber;

/// A [`Coordinate2D`] whose values are neither NaN nor infinite
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FiniteCoordinate2D {
    pub x: FiniteF64,
    pub y: FiniteF64,
}

impl FiniteCoordinate2D {
    /// Creates a new coordinate from known-valid values, e.g. constants.
    ///
    /// # Panics
    ///
    /// If one of the values is NaN or infinite.
    pub const fn new_unchecked(x: f64, y: f64) -> Self {
        Self {
            x: FiniteF64::new_unchecked(x),
            y: FiniteF64::new_unchecked(y),
        }
    }
}

impl TryFrom<Coordinate2D> for FiniteCoordinate2D {
    type Error = InvalidNumber;

    fn try_from(coordinate: Coordinate2D) -> Result<Self, Self::Error> {
        Ok(Self {
            x: coordinate.x.try_into()?,
            y: coordinate.y.try_into()?,
        })
    }
}

impl From<FiniteCoordinate2D> for Coordinate2D {
    fn from(coordinate: FiniteCoordinate2D) -> Self {
        Self::new(coordinate.x.get(), coordinate.y.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_rejects_values_that_are_not_finite() {
        assert!(FiniteCoordinate2D::try_from(Coordinate2D::new(1., f64::NAN)).is_err());
        assert!(FiniteCoordinate2D::try_from(Coordinate2D::new(f64::INFINITY, 1.)).is_err());
    }
}
