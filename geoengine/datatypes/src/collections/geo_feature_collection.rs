use crate::primitives::{BoundingBox2D, Coordinate2D, Geometry, GeometryRef};
use crate::util::Result;
use crate::util::arrow::ArrowTyped;
use arrow::{
    array::{Array, ArrayData},
    buffer::Buffer,
};
use rayon::prelude::IntoParallelIterator;
use std::sync::Arc;

use super::FeatureCollection;
use super::error;
use snafu::ResultExt;

/// This trait allows iterating over the geometries of a feature collection
pub trait IntoGeometryIterator<'a> {
    type GeometryIterator: Iterator<Item = Self::GeometryType>
        + IntoParallelIterator<Item = Self::GeometryType>
        + Send;
    type GeometryType: GeometryRef + Send;

    /// Return an iterator over geometries
    fn geometries(&'a self) -> Self::GeometryIterator;
}

/// This trait allows accessing the geometries of the collection by random access
pub trait GeometryRandomAccess<'a> {
    type GeometryType: GeometryRef + Send;

    /// Returns the geometry at index `feature_index`
    fn geometry_at(&'a self, feature_index: usize) -> Option<Self::GeometryType>;
}

/// This trait allows iterating over the geometries of a feature collection if the collection has geometries
pub trait IntoGeometryOptionsIterator<'i> {
    type GeometryOptionIterator: Iterator<Item = Option<Self::GeometryType>>
        + IntoParallelIterator<Item = Option<Self::GeometryType>>
        + Send;
    type GeometryType: GeometryRef + Send;

    /// Return an iterator over geometries
    fn geometry_options(&'i self) -> Self::GeometryOptionIterator;
}

/// Common geo functionality for `FeatureCollection`s
pub trait GeometryCollection {
    fn coordinates(&self) -> &[Coordinate2D];

    fn feature_offsets(&self) -> &[i32];

    fn bbox(&self) -> Option<BoundingBox2D> {
        BoundingBox2D::from_coord_ref_iter(self.coordinates())
    }
}

pub trait ReplaceRawArrayCoords {
    fn replace_raw_coords(
        array_ref: &Arc<dyn Array>,
        new_coord_buffer: Buffer,
    ) -> Result<ArrayData>;
}

/// A trait for common feature collection modifications that are specific to the geometry type
pub trait GeoFeatureCollectionModifications<G: Geometry> {
    /// Replaces the current geometries and returns an updated collection.
    fn replace_geometries(&self, geometries: Vec<G>) -> Result<FeatureCollection<G>>;
}

impl<GIn, GOut> GeoFeatureCollectionModifications<GOut> for FeatureCollection<GIn>
where
    GIn: Geometry + ArrowTyped,
    GOut: Geometry + ArrowTyped,
{
    fn replace_geometries(&self, geometries: Vec<GOut>) -> Result<FeatureCollection<GOut>> {
        let column = Self::GEOMETRY_COLUMN_NAME;
        let geometries = GOut::from_vec(geometries).context(error::CreateColumn { column })?;

        Ok(FeatureCollection::<GOut>::new_from_internals(
            self.table_with_column(
                Self::GEOMETRY_COLUMN_NAME,
                GOut::arrow_data_type(),
                Arc::new(geometries),
            )?,
            self.types.clone(),
            self.cache_hint,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        collections::{FeatureCollectionInfos, MultiLineStringCollection},
        primitives::{FeatureData, MultiLineString, TimeInterval},
        util::well_known_data::{COLOGNE_EPSG_4326, HAMBURG_EPSG_4326, MARBURG_EPSG_4326},
    };

    #[test]
    fn test_replace_lines() {
        let collection = MultiLineStringCollection::from_slices(
            &[
                MultiLineString::new(vec![vec![MARBURG_EPSG_4326, HAMBURG_EPSG_4326]]).unwrap(),
                MultiLineString::new(vec![
                    vec![COLOGNE_EPSG_4326, MARBURG_EPSG_4326, HAMBURG_EPSG_4326],
                    vec![HAMBURG_EPSG_4326, COLOGNE_EPSG_4326],
                ])
                .unwrap(),
            ],
            &[TimeInterval::default(), TimeInterval::default()],
            &[("A", FeatureData::Int(vec![1, 2]))],
        )
        .unwrap();

        let collection2 = collection
            .replace_geometries(vec![
                MultiLineString::new(vec![vec![HAMBURG_EPSG_4326, COLOGNE_EPSG_4326]]).unwrap(),
                MultiLineString::new(vec![
                    vec![COLOGNE_EPSG_4326, MARBURG_EPSG_4326, HAMBURG_EPSG_4326],
                    vec![HAMBURG_EPSG_4326, COLOGNE_EPSG_4326],
                ])
                .unwrap(),
            ])
            .unwrap();

        assert_eq!(collection2.len(), 2);

        assert_ne!(collection, collection2);
    }
}
