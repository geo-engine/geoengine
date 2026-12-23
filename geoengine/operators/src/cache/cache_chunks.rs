use super::cache_stream::CacheStream;
use super::error::CacheError;
use super::shared_cache::{
    CacheBackendElement, CacheBackendElementExt, CacheElement, CacheElementsContainer,
    CacheElementsContainerInfos, LandingZoneElementsContainer, VectorCacheQueryEntry,
    VectorLandingQueryEntry,
};
use crate::util::Result;
use arrow::array::{Array, ArrayRef, MutableArrayData, make_array};
use arrow::error::ArrowError;
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use arrow::record_batch::RecordBatch;
use geoengine_datatypes::collections::FeatureCollectionInternals;
use geoengine_datatypes::primitives::VectorQueryRectangle;
use geoengine_datatypes::{
    collections::{
        FeatureCollection, FeatureCollectionInfos, FeatureCollectionModifications,
        GeometryCollection, IntoGeometryIterator,
    },
    primitives::{Geometry, MultiLineString, MultiPoint, MultiPolygon, NoGeometry},
    util::{ByteSize, arrow::ArrowTyped},
};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

#[derive(Debug)]
pub enum CachedFeatures {
    NoGeometry(Arc<Vec<CompressedDataCollection>>),
    MultiPoint(Arc<Vec<CompressedMultiPointCollection>>),
    MultiLineString(Arc<Vec<CompressedMultiLineStringCollection>>),
    MultiPolygon(Arc<Vec<CompressedMultiPolygonCollection>>),
}

impl CachedFeatures {
    pub fn len(&self) -> usize {
        match self {
            CachedFeatures::NoGeometry(v) => v.len(),
            CachedFeatures::MultiPoint(v) => v.len(),
            CachedFeatures::MultiLineString(v) => v.len(),
            CachedFeatures::MultiPolygon(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_expired(&self) -> bool {
        match self {
            CachedFeatures::NoGeometry(v) => v.iter().any(|c| c.cache_hint.is_expired()),
            CachedFeatures::MultiPoint(v) => v.iter().any(|c| c.cache_hint.is_expired()),
            CachedFeatures::MultiLineString(v) => v.iter().any(|c| c.cache_hint.is_expired()),
            CachedFeatures::MultiPolygon(v) => v.iter().any(|c| c.cache_hint.is_expired()),
        }
    }
}

impl ByteSize for CachedFeatures {
    fn heap_byte_size(&self) -> usize {
        // we need to use `byte_size` instead of `heap_byte_size` here, because `Vec` stores its data on the heap
        match self {
            CachedFeatures::NoGeometry(v) => v.iter().map(ByteSize::byte_size).sum(),
            CachedFeatures::MultiPoint(v) => v.iter().map(ByteSize::byte_size).sum(),
            CachedFeatures::MultiLineString(v) => v.iter().map(ByteSize::byte_size).sum(),
            CachedFeatures::MultiPolygon(v) => v.iter().map(ByteSize::byte_size).sum(),
        }
    }
}

#[derive(Debug)]
pub enum LandingZoneQueryFeatures {
    NoGeometry(Vec<CompressedDataCollection>),
    MultiPoint(Vec<CompressedMultiPointCollection>),
    MultiLineString(Vec<CompressedMultiLineStringCollection>),
    MultiPolygon(Vec<CompressedMultiPolygonCollection>),
}

impl LandingZoneQueryFeatures {
    pub fn len(&self) -> usize {
        match self {
            LandingZoneQueryFeatures::NoGeometry(v) => v.len(),
            LandingZoneQueryFeatures::MultiPoint(v) => v.len(),
            LandingZoneQueryFeatures::MultiLineString(v) => v.len(),
            LandingZoneQueryFeatures::MultiPolygon(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ByteSize for LandingZoneQueryFeatures {
    fn heap_byte_size(&self) -> usize {
        // we need to use `byte_size` instead of `heap_byte_size` here, because `Vec` stores its data on the heap
        match self {
            LandingZoneQueryFeatures::NoGeometry(v) => v.iter().map(ByteSize::byte_size).sum(),
            LandingZoneQueryFeatures::MultiPoint(v) => v.iter().map(ByteSize::byte_size).sum(),
            LandingZoneQueryFeatures::MultiLineString(v) => v.iter().map(ByteSize::byte_size).sum(),
            LandingZoneQueryFeatures::MultiPolygon(v) => v.iter().map(ByteSize::byte_size).sum(),
        }
    }
}

impl From<LandingZoneQueryFeatures> for CachedFeatures {
    fn from(value: LandingZoneQueryFeatures) -> Self {
        match value {
            LandingZoneQueryFeatures::NoGeometry(v) => CachedFeatures::NoGeometry(Arc::new(v)),
            LandingZoneQueryFeatures::MultiPoint(v) => CachedFeatures::MultiPoint(Arc::new(v)),
            LandingZoneQueryFeatures::MultiLineString(v) => {
                CachedFeatures::MultiLineString(Arc::new(v))
            }
            LandingZoneQueryFeatures::MultiPolygon(v) => CachedFeatures::MultiPolygon(Arc::new(v)),
        }
    }
}

impl CacheElementsContainerInfos<VectorQueryRectangle> for CachedFeatures {
    fn is_expired(&self) -> bool {
        self.is_expired()
    }
}

impl<G> CacheElementsContainer<VectorQueryRectangle, CompressedFeatureCollection<G>>
    for CachedFeatures
where
    G: Geometry + ArrowTyped,
    CompressedFeatureCollection<G>: CacheBackendElementExt<CacheContainer = Self>,
{
    fn results_arc(&self) -> Option<Arc<Vec<CompressedFeatureCollection<G>>>> {
        CompressedFeatureCollection::<G>::results_arc(self)
    }
}

impl<G> LandingZoneElementsContainer<CompressedFeatureCollection<G>> for LandingZoneQueryFeatures
where
    G: Geometry + ArrowTyped,
    CompressedFeatureCollection<G>: CacheBackendElementExt<LandingZoneContainer = Self>,
{
    fn insert_element(
        &mut self,
        element: CompressedFeatureCollection<G>,
    ) -> Result<(), super::error::CacheError> {
        CompressedFeatureCollection::<G>::move_element_into_landing_zone(element, self)
    }

    fn create_empty() -> Self {
        CompressedFeatureCollection::<G>::create_empty_landing_zone()
    }
}

impl<G> CacheBackendElement for CompressedFeatureCollection<G>
where
    G: Geometry + ArrowTyped + ArrowTyped + Sized,
{
    type Query = VectorQueryRectangle;

    fn cache_hint(&self) -> geoengine_datatypes::primitives::CacheHint {
        self.cache_hint
    }

    fn typed_canonical_operator_name(
        key: crate::engine::CanonicOperatorName,
    ) -> super::shared_cache::TypedCanonicOperatorName {
        super::shared_cache::TypedCanonicOperatorName::Vector(key)
    }

    fn update_stored_query(&self, _query: &mut Self::Query) -> Result<(), CacheError> {
        // In this case, the elements of the cache are vector data chunks.
        // Unlike raster data, chunks have no guaranteed extent (spatial or temporal) other than the limits of the query itself.
        // If a vector element has a larger extent than the query, then the bbox computed for the collection is larger than the query bbox.
        // However, there may be a point that is outside the query bbox but inside the collection bbox. As it is not in the query bbox, it must not be returned as the result of the query.
        // So the query is not updated.
        Ok(())
    }

    fn intersects_query(&self, query: &Self::Query) -> bool {
        // If the chunk has no time bounds it must be empty so we can skip the temporal check and return true.
        let temporal_hit = self
            .time_interval
            .is_none_or(|tb| tb.intersects(&query.time_interval()));

        // If the chunk has no spatial bounds it is either an empty collection or a no geometry collection.
        let spatial_hit = self
            .spatial_bounds
            .is_none_or(|sb| sb.intersects_bbox(&query.spatial_bounds()));

        temporal_hit && spatial_hit
    }
}

macro_rules! impl_cache_element_subtype {
    ($g:ty, $variant:ident) => {
        impl CacheBackendElementExt for CompressedFeatureCollection<$g> {
            type LandingZoneContainer = LandingZoneQueryFeatures;
            type CacheContainer = CachedFeatures;

            fn move_element_into_landing_zone(
                self,
                landing_zone: &mut LandingZoneQueryFeatures,
            ) -> Result<(), super::error::CacheError> {
                match landing_zone {
                    LandingZoneQueryFeatures::$variant(v) => {
                        v.push(self);
                        Ok(())
                    }
                    _ => Err(super::error::CacheError::InvalidTypeForInsertion),
                }
            }

            fn create_empty_landing_zone() -> LandingZoneQueryFeatures {
                LandingZoneQueryFeatures::$variant(Vec::new())
            }

            fn results_arc(cache_elements_container: &CachedFeatures) -> Option<Arc<Vec<Self>>> {
                if let CachedFeatures::$variant(v) = cache_elements_container {
                    Some(v.clone())
                } else {
                    None
                }
            }

            fn landing_zone_to_cache_entry(
                landing_zone_entry: VectorLandingQueryEntry,
            ) -> VectorCacheQueryEntry {
                landing_zone_entry.into()
            }
        }
    };
}
impl_cache_element_subtype!(NoGeometry, NoGeometry);
impl_cache_element_subtype!(MultiPoint, MultiPoint);
impl_cache_element_subtype!(MultiLineString, MultiLineString);
impl_cache_element_subtype!(MultiPolygon, MultiPolygon);

/// Our own tile stream that "owns" the data (more precisely a reference to the data)
pub trait CacheElementSpatialBounds {
    fn filter_cache_element_entries(
        &self,
        query_rect: &VectorQueryRectangle,
    ) -> Result<Self, CacheError>
    where
        Self: Sized;

    fn cache_element_spatial_bounds(
        &self,
    ) -> Option<geoengine_datatypes::primitives::BoundingBox2D>
    where
        Self: Sized;
}

impl CacheElementSpatialBounds for FeatureCollection<NoGeometry> {
    fn filter_cache_element_entries(
        &self,
        query_rect: &VectorQueryRectangle,
    ) -> Result<Self, CacheError> {
        let time_filter_bools = self
            .time_intervals()
            .iter()
            .map(|t| t.intersects(&query_rect.time_interval()))
            .collect::<Vec<bool>>();
        self.filter(time_filter_bools)
            .map_err(|_err| CacheError::CouldNotFilterResults)
    }

    fn cache_element_spatial_bounds(
        &self,
    ) -> Option<geoengine_datatypes::primitives::BoundingBox2D> {
        None
    }
}

macro_rules! impl_cache_result_check {
    ($t:ty) => {
        impl<'a> CacheElementSpatialBounds for FeatureCollection<$t>
        where
            FeatureCollection<$t>: GeometryCollection,
        {
            fn filter_cache_element_entries(
                &self,
                query_rect: &VectorQueryRectangle,
            ) -> Result<Self, CacheError> {
                let geoms_filter_bools = self.geometries().map(|g| {
                    g.bbox()
                        .map(|bbox| bbox.intersects_bbox(&query_rect.spatial_bounds()))
                        .unwrap_or(false)
                });

                let time_filter_bools = self
                    .time_intervals()
                    .iter()
                    .map(|t| t.intersects(&query_rect.time_interval()));

                let filter_bools = geoms_filter_bools
                    .zip(time_filter_bools)
                    .map(|(g, t)| g && t)
                    .collect::<Vec<bool>>();

                self.filter(filter_bools)
                    .map_err(|_err| CacheError::CouldNotFilterResults)
            }

            fn cache_element_spatial_bounds(
                &self,
            ) -> Option<geoengine_datatypes::primitives::BoundingBox2D> {
                self.bbox()
            }
        }
    };
}

impl_cache_result_check!(MultiPoint);
impl_cache_result_check!(MultiLineString);
impl_cache_result_check!(MultiPolygon);

impl<G> CacheElement for FeatureCollection<G>
where
    G: Geometry + ArrowTyped + 'static,
    CompressedFeatureCollection<G>: CacheBackendElementExt<
            Query = VectorQueryRectangle,
            LandingZoneContainer = LandingZoneQueryFeatures,
            CacheContainer = CachedFeatures,
        >,
    FeatureCollection<G>: ByteSize + CacheElementSpatialBounds,
{
    type StoredCacheElement = CompressedFeatureCollection<G>;
    type Query = VectorQueryRectangle;
    type ResultStream =
        CacheStream<CompressedFeatureCollection<G>, FeatureCollection<G>, VectorQueryRectangle>;

    fn into_stored_element(self) -> Self::StoredCacheElement {
        CompressedFeatureCollection::<G>::from_collection(self)
            .expect("Compressing the feature collection should not fail")
    }

    fn from_stored_element_ref(stored: &Self::StoredCacheElement) -> Result<Self, CacheError> {
        stored.to_collection()
    }

    fn result_stream(
        stored_data: Arc<Vec<Self::StoredCacheElement>>,
        query: Self::Query,
    ) -> Self::ResultStream {
        CacheStream::new(stored_data, query)
    }
}

pub type CompressedFeatureCollection<G> = CompressedFeatureCollectionImpl<G, Lz4FlexCompression>;
pub type CompressedDataCollection = CompressedFeatureCollection<NoGeometry>;
pub type CompressedMultiPointCollection = CompressedFeatureCollection<MultiPoint>;
pub type CompressedMultiLineStringCollection = CompressedFeatureCollection<MultiLineString>;
pub type CompressedMultiPolygonCollection = CompressedFeatureCollection<MultiPolygon>;

#[derive(Debug)]
pub struct CompressedFeatureCollectionImpl<G, C> {
    data: Vec<u8>,
    spatial_bounds: Option<geoengine_datatypes::primitives::BoundingBox2D>,
    time_interval: Option<geoengine_datatypes::primitives::TimeInterval>,
    types: HashMap<String, geoengine_datatypes::primitives::FeatureDataType>,
    cache_hint: geoengine_datatypes::primitives::CacheHint,
    collection_type: std::marker::PhantomData<G>,
    compression_type: std::marker::PhantomData<C>,
}

impl<G, C> ByteSize for CompressedFeatureCollectionImpl<G, C> {
    fn heap_byte_size(&self) -> usize {
        self.data.heap_byte_size()
    }
}

impl<G, C> CompressedFeatureCollectionImpl<G, C>
where
    FeatureCollection<G>: FeatureCollectionInfos + CacheElementSpatialBounds,
    C: ChunkCompression,
{
    pub fn from_collection(collection: FeatureCollection<G>) -> Result<Self, CacheError> {
        let spatial_bounds = collection.cache_element_spatial_bounds();
        let time_interval = collection.time_bounds();

        let FeatureCollectionInternals {
            table,
            types,
            collection_type,
            cache_hint,
        } = collection.into();

        let data = C::compress_batch(&table)?;

        let compressed: CompressedFeatureCollectionImpl<G, C> = CompressedFeatureCollectionImpl {
            data,
            spatial_bounds,
            time_interval,
            types,
            cache_hint,
            collection_type,
            compression_type: Default::default(),
        };

        Ok(compressed)
    }

    pub fn to_collection(&self) -> Result<FeatureCollection<G>, CacheError> {
        let table = C::decompress_batch(&self.data)?;

        let collection_internals = FeatureCollectionInternals {
            table,
            types: self.types.clone(),
            collection_type: self.collection_type,
            cache_hint: self.cache_hint,
        };

        let collection = FeatureCollection::from(collection_internals);

        Ok(collection)
    }
}

pub trait ChunkCompression {
    fn compress_batch(table: &RecordBatch) -> Result<Vec<u8>, CacheError>
    where
        Self: Sized;

    fn decompress_batch(compressed: &[u8]) -> Result<RecordBatch, CacheError>
    where
        Self: Sized;

    fn batch_to_bytes(table: &RecordBatch) -> Result<Vec<u8>, CacheError> {
        let mut file_writer = FileWriter::try_new_with_options(
            Vec::new(),
            table.schema_ref(),
            // no IPC compression, since the implementations compress the file as a whole
            IpcWriteOptions::default(),
        )
        .map_err(|source| CacheError::CouldNotWriteElementToBytes { source })?;
        file_writer
            .write(table)
            .map_err(|source| CacheError::CouldNotWriteElementToBytes { source })?;
        file_writer
            .finish()
            .map_err(|source| CacheError::CouldNotWriteElementToBytes { source })?;

        file_writer
            .into_inner()
            .map_err(|source| CacheError::CouldNotWriteElementToBytes { source })
    }

    fn bytes_to_batch(bytes: &[u8]) -> Result<RecordBatch, CacheError> {
        let mut reader = FileReader::try_new(Cursor::new(bytes), None)
            .map_err(|source| CacheError::CouldNotReadElementFromBytes { source })?;
        reader
            .next()
            .expect("We only call next once so there must be a record batch")
            .and_then(|table| with_own_buffers(&table))
            .map_err(|source| CacheError::CouldNotReadElementFromBytes { source })
    }
}

/// Copies the data of each array into buffers of its own.
///
/// The arrays that are read from an IPC file share one buffer with the whole file, and each array counts it as its
/// own memory. The byte size of the collection, which determines the chunk sizes, would be a multiple of its data.
fn with_own_buffers(table: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let columns = table
        .columns()
        .iter()
        .map(|column| {
            let data = column.to_data();
            let mut copy = MutableArrayData::new(vec![&data], false, data.len());
            copy.try_extend(0, 0, data.len())?;

            let mut column: ArrayRef = make_array(copy.freeze());
            column.shrink_to_fit();
            Ok(column)
        })
        .collect::<Result<Vec<_>, ArrowError>>()?;

    RecordBatch::try_new(table.schema(), columns)
}

#[derive(Debug, Copy, Clone)]
pub struct Lz4FlexCompression;

impl ChunkCompression for Lz4FlexCompression {
    fn compress_batch(table: &RecordBatch) -> Result<Vec<u8>, CacheError>
    where
        Self: Sized,
    {
        let bytes = Self::batch_to_bytes(table)?;
        let compressed = lz4_flex::compress_prepend_size(&bytes);
        Ok(compressed)
    }

    fn decompress_batch(compressed: &[u8]) -> Result<RecordBatch, CacheError>
    where
        Self: Sized,
    {
        let bytes = lz4_flex::decompress_size_prepended(compressed)
            .map_err(|source| CacheError::CouldNotDecompressElement { source })?;
        Self::bytes_to_batch(&bytes)
    }
}

#[cfg(test)]
mod tests {
    use crate::cache::{
        cache_chunks::{CachedFeatures, LandingZoneQueryFeatures},
        shared_cache::{
            CacheBackendElement, CacheBackendElementExt, CacheQueryMatch, VectorCacheQueryEntry,
            VectorLandingQueryEntry,
        },
    };

    use super::{CacheElementSpatialBounds, CompressedFeatureCollection};
    use geoengine_datatypes::{
        collections::{
            ChunksEqualIgnoringCacheHint, FeatureCollection, FeatureCollectionInfos,
            FeatureCollectionModifications, MultiPointCollection, MultiPolygonCollection,
        },
        primitives::{
            BoundingBox2D, CacheHint, ColumnSelection, FeatureData, Geometry, MultiPoint,
            MultiPolygon, TimeInterval, VectorQueryRectangle,
        },
        util::arrow::ArrowTyped,
    };
    use std::{collections::HashMap, sync::Arc};

    fn create_test_collection() -> Vec<CompressedFeatureCollection<MultiPoint>> {
        let mut data = Vec::new();

        for x in 0..9 {
            let mut points = Vec::new();
            let mut strngs = Vec::new();
            for i in x..x + 2 {
                let p = MultiPoint::new(vec![(f64::from(i), f64::from(i)).into()]).unwrap();
                points.push(p);
                strngs.push(format!("test {i}"));
            }

            let collection = MultiPointCollection::from_data(
                points,
                vec![TimeInterval::default(); 2],
                HashMap::<String, FeatureData>::from([(
                    "strings".to_owned(),
                    FeatureData::Text(strngs),
                )]),
                CacheHint::no_cache(),
            )
            .unwrap();

            let compressed_collection =
                CompressedFeatureCollection::from_collection(collection).unwrap();
            data.push(compressed_collection);
        }
        data
    }

    fn assert_same_after_decompression<G: Geometry + ArrowTyped>(collection: &FeatureCollection<G>)
    where
        FeatureCollection<G>: FeatureCollectionInfos + CacheElementSpatialBounds,
    {
        let decompressed = CompressedFeatureCollection::from_collection(collection.clone())
            .unwrap()
            .to_collection()
            .unwrap();

        assert!(decompressed.chunks_equal_ignoring_cache_hint(collection));

        // buffers may be padded, but must not count the memory of the other buffers
        let (size, expected) = (decompressed.byte_size(), collection.byte_size());
        assert!(
            size.abs_diff(expected) <= expected / 10,
            "{size} instead of about {expected} bytes"
        );
    }

    #[test]
    fn it_keeps_the_byte_size_of_collections() {
        const LENGTH: usize = 1000;

        let time = vec![TimeInterval::default(); LENGTH];
        let data = || {
            HashMap::from([
                (
                    "strings".to_owned(),
                    FeatureData::Text((0..LENGTH).map(|i| format!("test {i}")).collect()),
                ),
                (
                    "nullable".to_owned(),
                    FeatureData::NullableInt(
                        (0..LENGTH as i64)
                            .map(|i| (i % 3 == 0).then_some(i))
                            .collect(),
                    ),
                ),
            ])
        };
        let ring = |i: usize| {
            let x = i as f64;
            vec![
                (x, 0.).into(),
                (x + 1., 0.).into(),
                (x, 1.).into(),
                (x, 0.).into(),
            ]
        };

        assert_same_after_decompression(
            &MultiPointCollection::from_data(
                (0..LENGTH)
                    .map(|i| MultiPoint::new(ring(i)).unwrap())
                    .collect(),
                time.clone(),
                data(),
                CacheHint::no_cache(),
            )
            .unwrap()
            .filter(vec![true; LENGTH]) // removes spare memory
            .unwrap(),
        );
        assert_same_after_decompression(
            &MultiPolygonCollection::from_data(
                (0..LENGTH)
                    .map(|i| MultiPolygon::new(vec![vec![ring(i), ring(i)]]).unwrap())
                    .collect(),
                time,
                data(),
                CacheHint::no_cache(),
            )
            .unwrap()
            .filter(vec![true; LENGTH])
            .unwrap(),
        );
    }

    #[test]
    fn it_decompresses_empty_collections() {
        let collection = MultiPolygonCollection::empty();

        let decompressed = CompressedFeatureCollection::from_collection(collection.clone())
            .unwrap()
            .to_collection()
            .unwrap();

        assert!(decompressed.chunks_equal_ignoring_cache_hint(&collection));
    }

    #[test]
    fn create_empty_landing_zone() {
        let landing_zone = CompressedFeatureCollection::<MultiPoint>::create_empty_landing_zone();
        assert!(landing_zone.is_empty());
        if let LandingZoneQueryFeatures::MultiPoint(v) = landing_zone {
            assert!(v.is_empty());
        } else {
            panic!("wrong type");
        }
    }

    #[test]
    fn move_element_to_landing_zone() {
        let mut landing_zone =
            CompressedFeatureCollection::<MultiPoint>::create_empty_landing_zone();
        let col = create_test_collection();
        for c in col {
            c.move_element_into_landing_zone(&mut landing_zone).unwrap();
        }
        if let LandingZoneQueryFeatures::MultiPoint(v) = landing_zone {
            assert_eq!(v.len(), 9);
        } else {
            panic!("wrong type");
        }
    }

    #[test]
    fn landing_zone_to_cache_entry() {
        let cols = create_test_collection();
        let query = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((0., 0.).into(), (1., 1.).into()),
            Default::default(),
            ColumnSelection::all(),
        );
        let mut lq = VectorLandingQueryEntry::create_empty::<CompressedFeatureCollection<MultiPoint>>(
            query.clone(),
        );
        for c in cols {
            c.move_element_into_landing_zone(lq.elements_mut()).unwrap();
        }
        let mut cache_entry =
            CompressedFeatureCollection::<MultiPoint>::landing_zone_to_cache_entry(lq);
        assert_eq!(cache_entry.query(), &query);
        assert!(cache_entry.elements_mut().is_expired());
    }

    #[test]
    fn cache_element_hit() {
        let cols = create_test_collection();

        // elemtes are all fully contained
        let query = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((0., 0.).into(), (12., 12.).into()),
            Default::default(),
            ColumnSelection::all(),
        );

        for c in &cols {
            assert!(c.intersects_query(&query));
        }

        // first element is not contained
        let query = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((2., 2.).into(), (10., 10.).into()),
            Default::default(),
            ColumnSelection::all(),
        );
        assert!(!cols[0].intersects_query(&query));
        for c in &cols[1..] {
            assert!(c.intersects_query(&query));
        }

        // all elements are not contained
        let query = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((13., 13.).into(), (26., 26.).into()),
            Default::default(),
            ColumnSelection::all(),
        );
        for col in &cols {
            assert!(!col.intersects_query(&query));
        }
    }

    #[test]
    fn cache_entry_matches() {
        let cols = create_test_collection();

        let cache_entry_bounds = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((1., 1.).into(), (11., 11.).into()),
            Default::default(),
            ColumnSelection::all(),
        );

        let cache_query_entry = VectorCacheQueryEntry {
            query: cache_entry_bounds.clone(),
            elements: CachedFeatures::MultiPoint(Arc::new(cols)),
        };

        // query is equal
        let query = cache_entry_bounds;
        assert!(cache_query_entry.query().is_match(&query));

        // query is fully contained
        let query2 = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((2., 2.).into(), (10., 10.).into()),
            Default::default(),
            ColumnSelection::all(),
        );
        assert!(cache_query_entry.query().is_match(&query2));

        // query is exceeds cached bounds
        let query3 = VectorQueryRectangle::new(
            BoundingBox2D::new_unchecked((0., 0.).into(), (8., 8.).into()),
            Default::default(),
            ColumnSelection::all(),
        );
        assert!(!cache_query_entry.query().is_match(&query3));
    }
}
