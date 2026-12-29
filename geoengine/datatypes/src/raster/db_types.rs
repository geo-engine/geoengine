use postgres_types::{FromSql, ToSql};

use crate::delegate_from_to_sql;

use super::{GridBoundingBox2D, TileSize};

#[derive(Debug, PartialEq, ToSql, FromSql)]
#[postgres(name = "GridBoundingBox2D")]
pub struct GridBoundingBox2DDbType {
    y_min: i64,
    y_max: i64,
    x_min: i64,
    x_max: i64,
}

impl From<&GridBoundingBox2D> for GridBoundingBox2DDbType {
    fn from(value: &GridBoundingBox2D) -> Self {
        Self {
            y_min: value.y_min() as i64,
            y_max: value.y_max() as i64,
            x_min: value.x_min() as i64,
            x_max: value.x_max() as i64,
        }
    }
}

impl From<GridBoundingBox2DDbType> for GridBoundingBox2D {
    fn from(value: GridBoundingBox2DDbType) -> Self {
        GridBoundingBox2D::new_min_max(
            value.y_min as isize,
            value.y_max as isize,
            value.x_min as isize,
            value.x_max as isize,
        )
        .expect("conversion must be correct")
    }
}

delegate_from_to_sql!(GridBoundingBox2D, GridBoundingBox2DDbType);

#[derive(Debug, PartialEq, ToSql, FromSql)]
#[postgres(name = "TileSize")]
pub struct TileSizeDbType {
    y: i64,
    x: i64,
}

impl From<&TileSize> for TileSizeDbType {
    fn from(value: &TileSize) -> Self {
        Self {
            y: value.axis_size_y() as i64,
            x: value.axis_size_x() as i64,
        }
    }
}

impl TryFrom<TileSizeDbType> for TileSize {
    type Error = crate::error::Error;

    fn try_from(value: TileSizeDbType) -> Result<Self, Self::Error> {
        // a negative axis is as invalid as zero
        let axis = |size: i64| usize::try_from(size).unwrap_or(0);
        TileSize::new(axis(value.y), axis(value.x))
    }
}

delegate_from_to_sql!(TileSize, TileSizeDbType);
