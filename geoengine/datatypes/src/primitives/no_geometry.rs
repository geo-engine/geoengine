use std::any::Any;
use std::convert::TryFrom;

use arrow::array::{Array, ArrayBuilder, ArrayData, ArrayRef, BooleanArray};
use arrow::datatypes::DataType;
use arrow::error::ArrowError;
use serde::{Deserialize, Serialize};
use wkt::{ToWkt, Wkt};

use crate::collections::VectorDataType;
use crate::error::Error;
use crate::primitives::{BoundingBox2D, Geometry, GeometryRef, PrimitivesError, TypedGeometry};
use crate::util::arrow::ArrowTyped;

/// A zero-sized placeholder struct for situations where a geometry is necessary.
/// Currently, this is only required for `FeatureCollection` implementations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoGeometry;

impl Geometry for NoGeometry {
    const IS_GEOMETRY: bool = false;
    const DATA_TYPE: VectorDataType = VectorDataType::Data;

    fn intersects_bbox(&self, _bbox: &BoundingBox2D) -> bool {
        true
    }
}

impl GeometryRef for NoGeometry {
    type GeometryType = NoGeometry;

    fn as_geometry(&self) -> Self::GeometryType {
        NoGeometry
    }

    fn bbox(&self) -> Option<BoundingBox2D> {
        None
    }
}

impl TryFrom<TypedGeometry> for NoGeometry {
    type Error = Error;

    fn try_from(value: TypedGeometry) -> Result<Self, Self::Error> {
        if let TypedGeometry::Data(geometry) = value {
            Ok(geometry)
        } else {
            Err(PrimitivesError::InvalidConversion.into())
        }
    }
}

impl ArrowTyped for NoGeometry {
    type ArrowArray = NoArrowArray;
    type ArrowBuilder = NoArrowArray;

    fn arrow_data_type() -> DataType {
        unreachable!("There is no data type since there is no geometry")
    }

    fn estimate_array_memory_size(_builder: &mut Self::ArrowBuilder) -> usize {
        0
    }

    fn arrow_builder(_capacity: usize) -> Self::ArrowBuilder {
        NoArrowArray
    }

    fn concat(
        _a: &Self::ArrowArray,
        _b: &Self::ArrowArray,
    ) -> Result<Self::ArrowArray, ArrowError> {
        unreachable!("There is no concat since there is no geometry")
    }

    fn filter(
        _data_array: &Self::ArrowArray,
        _filter_array: &BooleanArray,
    ) -> Result<Self::ArrowArray, ArrowError> {
        unreachable!("There is no filter since there is no geometry")
    }

    fn from_vec(_data: Vec<Self>) -> Result<Self::ArrowArray, ArrowError>
    where
        Self: Sized,
    {
        unreachable!("There is no from since there is no geometry")
    }
}

impl From<NoGeometry> for geojson::Geometry {
    fn from(_: NoGeometry) -> geojson::Geometry {
        unreachable!("There is no geometry since there is no geometry")
    }
}

impl ToWkt<f64> for NoGeometry {
    fn to_wkt(&self) -> Wkt<f64> {
        unreachable!("There is no WKT since there is no geometry")
    }
}

/// Zero-sized `arrow::array::Array` replacement
#[derive(Debug)]
pub struct NoArrowArray;

// SAFETY: no collection stores this array, and all methods that would give access to data panic
unsafe impl Array for NoArrowArray {
    fn as_any(&self) -> &dyn Any {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn get_buffer_memory_size(&self) -> usize {
        0
    }

    fn get_array_memory_size(&self) -> usize {
        0
    }

    fn into_data(self) -> ArrayData {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn to_data(&self) -> ArrayData {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn data_type(&self) -> &DataType {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn slice(&self, _offset: usize, _length: usize) -> ArrayRef {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn len(&self) -> usize {
        0
    }

    fn is_empty(&self) -> bool {
        true
    }

    fn offset(&self) -> usize {
        0
    }

    fn nulls(&self) -> Option<&arrow::buffer::NullBuffer> {
        unreachable!("There is no implementation since there is no geometry")
    }
}

impl ArrayBuilder for NoArrowArray {
    fn len(&self) -> usize {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn is_empty(&self) -> bool {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn finish(&mut self) -> ArrayRef {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn as_any(&self) -> &dyn Any {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn into_box_any(self: Box<Self>) -> Box<dyn Any> {
        unreachable!("There is no implementation since there is no geometry")
    }

    fn finish_cloned(&self) -> ArrayRef {
        unreachable!("There is no implementation since there is no geometry")
    }
}
