use super::{FeatureCollection, VectorDataType};
use crate::{
    primitives::Geometry,
    spatial_reference::SpatialReferenceOption,
    util::{
        Result,
        arrow::{IpcCompression, record_batch_to_arrow_ipc_file},
    },
};
use arrow::{
    datatypes::{Field, Schema},
    record_batch::RecordBatch,
};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use serde_json::json;
use std::{collections::HashMap, sync::Arc};

/// Exports feature collections with [`GeoArrow`](https://geoarrow.org) geometries.
///
/// The memory layout of our geometries already is the one of `GeoArrow` with interleaved coordinates.
/// The export only adds the metadata to the geometry field that tells clients how to read it.
pub trait FeatureCollectionIpc {
    /// Returns the columns of the collection with the `GeoArrow` metadata at the geometry field.
    ///
    /// A collection does not know its spatial reference, so the caller has to pass it.
    /// The metadata lacks the `crs` exactly if the `spatial_reference` is `Unreferenced`.
    fn to_arrow_record_batch(
        &self,
        spatial_reference: SpatialReferenceOption,
    ) -> Result<RecordBatch>;

    /// Returns an Arrow IPC file with [`Self::to_arrow_record_batch`] as its only record batch.
    fn to_arrow_ipc_file_bytes(
        &self,
        spatial_reference: SpatialReferenceOption,
        compression: IpcCompression,
    ) -> Result<Vec<u8>>;
}

impl<G: Geometry> FeatureCollectionIpc for FeatureCollection<G> {
    fn to_arrow_record_batch(
        &self,
        spatial_reference: SpatialReferenceOption,
    ) -> Result<RecordBatch> {
        let Some(extension_name) = geo_arrow_extension_name(G::DATA_TYPE) else {
            return Ok(self.table.clone());
        };

        let fields: Vec<Arc<Field>> = self
            .table
            .schema_ref()
            .fields()
            .iter()
            .map(|field| {
                if field.name() == Self::GEOMETRY_COLUMN_NAME {
                    let metadata = geo_arrow_metadata(extension_name, spatial_reference);
                    Arc::new(field.as_ref().clone().with_metadata(metadata))
                } else {
                    field.clone()
                }
            })
            .collect();

        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            self.table.columns().to_vec(),
        )?)
    }

    fn to_arrow_ipc_file_bytes(
        &self,
        spatial_reference: SpatialReferenceOption,
        compression: IpcCompression,
    ) -> Result<Vec<u8>> {
        let record_batch = self.to_arrow_record_batch(spatial_reference)?;

        Ok(record_batch_to_arrow_ipc_file(&record_batch, compression)?)
    }
}

fn geo_arrow_extension_name(data_type: VectorDataType) -> Option<&'static str> {
    match data_type {
        VectorDataType::Data => None,
        VectorDataType::MultiPoint => Some("geoarrow.multipoint"),
        VectorDataType::MultiLineString => Some("geoarrow.multilinestring"),
        VectorDataType::MultiPolygon => Some("geoarrow.multipolygon"),
    }
}

fn geo_arrow_metadata(
    extension_name: &str,
    spatial_reference: SpatialReferenceOption,
) -> HashMap<String, String> {
    let extension_metadata = match spatial_reference {
        SpatialReferenceOption::SpatialReference(spatial_reference) => json!({
            "crs": spatial_reference.to_string(),
            "crs_type": "authority_code",
        }),
        SpatialReferenceOption::Unreferenced => json!({}),
    };

    HashMap::from([
        (
            EXTENSION_TYPE_NAME_KEY.to_string(),
            extension_name.to_string(),
        ),
        (
            EXTENSION_TYPE_METADATA_KEY.to_string(),
            extension_metadata.to_string(),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::AsArray,
        datatypes::{DataType, Metadata, TimeUnit, TimestampMillisecondType},
        ipc::reader::FileReader,
    };

    use super::*;
    use crate::{
        collections::{
            DataCollection, MultiLineStringCollection, MultiPointCollection, MultiPolygonCollection,
        },
        primitives::{
            CacheHint, FeatureData, MultiLineString, MultiPoint, MultiPolygon, NoGeometry,
            TimeInstance, TimeInterval,
        },
        spatial_reference::SpatialReference,
        util::well_known_data::{COLOGNE_EPSG_4326, HAMBURG_EPSG_4326, MARBURG_EPSG_4326},
    };

    fn geometry_metadata(batch: &RecordBatch) -> &Metadata {
        batch
            .schema_ref()
            .field_with_name("__geometry")
            .unwrap()
            .metadata()
    }

    /// Exports one feature, checks the metadata, and returns the data type of the geometry column
    fn check_export<G: Geometry>(collection: &FeatureCollection<G>, extension_name: &str) -> String
    where
        FeatureCollection<G>: FeatureCollectionIpc,
    {
        let referenced = collection
            .to_arrow_record_batch(SpatialReference::epsg_4326().into())
            .unwrap();

        let metadata = geometry_metadata(&referenced);
        assert_eq!(metadata[EXTENSION_TYPE_NAME_KEY], extension_name);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&metadata[EXTENSION_TYPE_METADATA_KEY])
                .unwrap(),
            json!({"crs": "EPSG:4326", "crs_type": "authority_code"})
        );

        let unreferenced = collection
            .to_arrow_record_batch(SpatialReferenceOption::Unreferenced)
            .unwrap();

        let metadata = geometry_metadata(&unreferenced);
        assert_eq!(metadata[EXTENSION_TYPE_NAME_KEY], extension_name);
        assert_eq!(metadata[EXTENSION_TYPE_METADATA_KEY], "{}");

        // only the metadata changes
        assert_eq!(referenced.columns(), collection.table.columns());

        referenced
            .column_by_name("__geometry")
            .unwrap()
            .data_type()
            .to_string()
    }

    #[test]
    fn it_exports_geo_arrow_geometries() {
        let time = [TimeInterval::default()];
        let no_data: [(&str, FeatureData); 0] = [];
        let ring = vec![
            HAMBURG_EPSG_4326,
            MARBURG_EPSG_4326,
            COLOGNE_EPSG_4326,
            HAMBURG_EPSG_4326,
        ];

        let points = MultiPointCollection::from_slices(
            &[MultiPoint::new(ring.clone()).unwrap()],
            &time,
            &no_data,
        )
        .unwrap();
        assert_eq!(
            check_export(&points, "geoarrow.multipoint"),
            "List(non-null FixedSizeList(2 x non-null Float64, field: 'xy'), field: 'points')"
        );

        let lines = MultiLineStringCollection::from_slices(
            &[MultiLineString::new(vec![ring.clone()]).unwrap()],
            &time,
            &no_data,
        )
        .unwrap();
        assert_eq!(
            check_export(&lines, "geoarrow.multilinestring"),
            "List(non-null List(non-null FixedSizeList(2 x non-null Float64, field: 'xy'), field: 'vertices'), field: 'linestrings')"
        );

        let polygons = MultiPolygonCollection::from_slices(
            &[MultiPolygon::new(vec![vec![ring]]).unwrap()],
            &time,
            &no_data,
        )
        .unwrap();
        assert_eq!(
            check_export(&polygons, "geoarrow.multipolygon"),
            "List(non-null List(non-null List(non-null FixedSizeList(2 x non-null Float64, field: 'xy'), field: 'vertices'), field: 'rings'), field: 'polygons')"
        );
    }

    #[test]
    fn it_exports_data_without_geo_arrow_metadata() {
        let collection = DataCollection::from_data(
            vec![NoGeometry],
            vec![TimeInterval::default()],
            HashMap::from([("A".to_string(), FeatureData::Int(vec![1]))]),
            CacheHint::no_cache(),
        )
        .unwrap();

        let batch = collection
            .to_arrow_record_batch(SpatialReference::epsg_4326().into())
            .unwrap();

        assert_eq!(batch, collection.table);
    }

    #[test]
    fn it_exports_date_times_with_their_time_of_day() {
        let date_time = TimeInstance::from_millis(1_700_000_000_123).unwrap();
        let collection = DataCollection::from_data(
            vec![NoGeometry; 2],
            vec![TimeInterval::default(); 2],
            HashMap::from([(
                "A".to_string(),
                FeatureData::NullableDateTime(vec![Some(date_time), None]),
            )]),
            CacheHint::no_cache(),
        )
        .unwrap();

        let batch = collection
            .to_arrow_record_batch(SpatialReferenceOption::Unreferenced)
            .unwrap();
        let column = batch.column_by_name("A").unwrap();

        // `Date64` would be read as a date without a time of day
        assert_eq!(
            column.data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("+00:00".into()))
        );
        assert_eq!(
            column
                .as_primitive::<TimestampMillisecondType>()
                .iter()
                .collect::<Vec<_>>(),
            [Some(1_700_000_000_123), None]
        );
    }

    #[test]
    fn test_multi_polygon_to_ipc() {
        let collection = MultiPolygonCollection::from_slices(
            &[
                MultiPolygon::new(vec![
                    vec![vec![
                        HAMBURG_EPSG_4326,
                        MARBURG_EPSG_4326,
                        COLOGNE_EPSG_4326,
                        HAMBURG_EPSG_4326,
                    ]],
                    vec![vec![
                        COLOGNE_EPSG_4326,
                        HAMBURG_EPSG_4326,
                        MARBURG_EPSG_4326,
                        COLOGNE_EPSG_4326,
                    ]],
                ])
                .unwrap(),
                MultiPolygon::new(vec![vec![vec![
                    MARBURG_EPSG_4326,
                    COLOGNE_EPSG_4326,
                    HAMBURG_EPSG_4326,
                    MARBURG_EPSG_4326,
                ]]])
                .unwrap(),
            ],
            &[TimeInterval::default(), TimeInterval::default()],
            &[
                ("A", FeatureData::Int(vec![1, 2])),
                (
                    "B",
                    FeatureData::Text(vec!["One".to_string(), "Two".to_string()]),
                ),
            ],
        )
        .unwrap();

        for compression in [
            IpcCompression::None,
            IpcCompression::Lz4,
            IpcCompression::Zstd,
        ] {
            let bytes = collection
                .to_arrow_ipc_file_bytes(SpatialReference::epsg_4326().into(), compression)
                .unwrap();

            // read bytes

            let mut reader = FileReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
            let data = reader.next().unwrap().unwrap();

            assert_eq!(
                data,
                collection
                    .to_arrow_record_batch(SpatialReference::epsg_4326().into())
                    .unwrap()
            );

            assert_eq!(
                data.num_columns(),
                4 /* geo + time + A column + B column */
            );
            assert_eq!(data.num_rows(), 2);

            let values = data
                .column_by_name("A")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap()
                .values()
                .to_vec();

            assert_eq!(values, vec![1, 2]);

            let string_values = data
                .column_by_name("B")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();

            assert_eq!(
                [string_values.value(0), string_values.value(1)],
                ["One", "Two"]
            );

            assert!(reader.next().is_none()); // only one batch
        }
    }
}
