use crate::api::model::{
    datatypes::{Coordinate2D, NamedData},
    processing_graphs::{parameters::SpatialBoundsDerive, processing::StringOrNumberRange},
};
use geoengine_macros::{api_operator, type_tag};
use geoengine_operators::{
    mock::{
        MockPointSource as OperatorsMockPointSource,
        MockPointSourceParams as OperatorsMockPointSourceParameters,
    },
    source::{
        AttributeFilter as OperatorsAttributeFilter, GdalSource as OperatorsGdalSource,
        GdalSourceParameters as OperatorsGdalSourceParameters, ItemFilter as OperatorsItemFilter,
        MultiBandGdalSource as OperatorsMultiBandGdalSource,
        MultiBandGdalSourceParameters as OperatorsMultiBandGdalSourceParameters,
        OgrSource as OperatorsOgrSource, Percent as OperatorsPercent,
    },
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// The [`GdalSource`] is a source operator that reads raster data using GDAL.
/// The counterpart for vector data is the [`OgrSource`].
///
/// ## Errors
///
/// If the given dataset does not exist or is not readable, an error is thrown.
///
#[api_operator(
    title = "GDAL Source",
    examples(json!({
        "type": "GdalSource",
        "params": {
            "data": "ndvi"
        }
    }))
)]
pub struct GdalSource {
    pub params: GdalSourceParameters,
}

/// Parameters for the [`GdalSource`] operator.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GdalSourceParameters {
    /// Dataset name or identifier to be loaded.
    #[schema(value_type = String, examples("ndvi"))]
    pub data: NamedData,
}

impl TryFrom<GdalSource> for OperatorsGdalSource {
    type Error = anyhow::Error;
    fn try_from(value: GdalSource) -> Result<Self, Self::Error> {
        Ok(OperatorsGdalSource {
            params: OperatorsGdalSourceParameters {
                data: value.params.data.into(),
                overview_level: None,
            },
        })
    }
}

/// The [`MultiBandGdalSource`] is a source operator that reads multi-band raster data using GDAL.
///
/// ## Item filter
///
/// Data that consists of items, like the scenes of a STAC collection, can be restricted to the
/// items that pass `itemFilter`. With `maxCloudCover`, only items whose cloud cover in percent is
/// at most this value are read; items without a cloud cover are left out. A value of 100 reads all
/// items, as if no filter were given.
///
/// ## Errors
///
/// If the given dataset does not exist or is not readable, an error is thrown.
/// If an item filter that leaves out items is given for data that cannot filter its items, like
/// internal datasets or a STAC provider without a `cloudCoverProperty`, an error is thrown.
#[api_operator(
    title = "Multi Band GDAL Source",
    examples(
        json!({
            "type": "MultiBandGdalSource",
            "params": {
                "data": "sentinel-2-l2a_EPSG32632_U16_10"
            }
        }),
        json!({
            "type": "MultiBandGdalSource",
            "params": {
                "data": "sentinel-2-l2a_EPSG32632_U16_10",
                "itemFilter": {
                    "maxCloudCover": 20.0
                }
            }
        })
    )
)]
pub struct MultiBandGdalSource {
    pub params: MultiBandGdalSourceParameters,
}

/// Parameters for the [`MultiBandGdalSource`] operator.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MultiBandGdalSourceParameters {
    /// Dataset name or identifier to be loaded.
    #[schema(value_type = String, examples("sentinel-2-l2a_EPSG32632_U16_10"))]
    pub data: NamedData,

    /// Which items of the data to read. Omitted, all items are read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(examples(json!({ "maxCloudCover": 20.0 })))]
    pub item_filter: Option<ItemFilter>,
}

/// Which items, like the scenes of a STAC collection, the [`MultiBandGdalSource`] reads.
#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Default, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ItemFilter {
    /// The maximum cloud cover of an item in percent, from 0 to 100, which may have decimals.
    /// Items above it and items without a cloud cover are not read. 100 reads all items.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(minimum = 0, maximum = 100, examples(20.0))]
    pub max_cloud_cover: Option<f64>,
}

impl TryFrom<ItemFilter> for OperatorsItemFilter {
    type Error = anyhow::Error;

    fn try_from(value: ItemFilter) -> Result<Self, Self::Error> {
        Ok(OperatorsItemFilter {
            max_cloud_cover: value
                .max_cloud_cover
                .map(OperatorsPercent::new)
                .transpose()?,
        })
    }
}

impl From<OperatorsItemFilter> for ItemFilter {
    fn from(value: OperatorsItemFilter) -> Self {
        Self {
            max_cloud_cover: value.max_cloud_cover.map(OperatorsPercent::value),
        }
    }
}

impl TryFrom<MultiBandGdalSource> for OperatorsMultiBandGdalSource {
    type Error = anyhow::Error;

    fn try_from(value: MultiBandGdalSource) -> Result<Self, Self::Error> {
        Ok(OperatorsMultiBandGdalSource {
            params: OperatorsMultiBandGdalSourceParameters {
                data: value.params.data.into(),
                overview_level: None,
                // a filter that filters nothing is no filter, so that it gives the same graph id
                item_filter: OperatorsItemFilter::normalized(
                    value
                        .params
                        .item_filter
                        .map(TryInto::try_into)
                        .transpose()?,
                ),
            },
        })
    }
}

/// The [`MockPointSource`] is a source operator that provides mock vector point data for testing and development purposes.
///
#[api_operator(
    title = "Mock Point Source",
    examples(json!({
        "type": "MockPointSource",
        "params": {
            "points": [ { "x": 1.0, "y": 2.0 }, { "x": 3.0, "y": 4.0 } ],
            "spatialBounds": { "type": "derive" }
        }
    }))
)]
pub struct MockPointSource {
    pub params: MockPointSourceParameters,
}

/// Parameters for the [`MockPointSource`] operator.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MockPointSourceParameters {
    /// Points to be output by the mock point source.
    ///
    #[schema(examples(json!([
        { "x": 1.0, "y": 2.0 },
        { "x": 3.0, "y": 4.0 }
    ])))]
    pub points: Vec<Coordinate2D>,

    /// Defines how the spatial bounds of the source are derived.
    ///
    /// Defaults to `None`.
    #[schema(examples(json!({ "type": "derive" })))]
    #[serde(skip_serializing_if = "SpatialBoundsDerive::is_none", default)]
    pub spatial_bounds: SpatialBoundsDerive,
}

impl TryFrom<MockPointSource> for OperatorsMockPointSource {
    type Error = anyhow::Error;
    fn try_from(value: MockPointSource) -> Result<Self, Self::Error> {
        Ok(OperatorsMockPointSource {
            params: OperatorsMockPointSourceParameters {
                points: value.params.points.into_iter().map(Into::into).collect(),
                spatial_bounds: value.params.spatial_bounds.try_into()?,
            },
        })
    }
}

/// The [`OgrSource`] is a source operator that reads vector data using OGR (part of GDAL).
/// The counterpart for raster data is the [`GdalSource`].
///
/// ## Errors
///
/// If the given dataset does not exist or is not readable, an error is thrown.
///
#[api_operator(
    title = "OGR Source",
    examples(json!({
        "type": "OgrSource",
        "params": {
            "data": "ndvi"
        }
    }))
)]
pub struct OgrSource {
    pub params: OgrSourceParameters,
}

/// Parameters for the [`OgrSource`] operator.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OgrSourceParameters {
    /// Dataset name or identifier to be loaded.
    #[schema(value_type = String, examples("ndvi"))]
    pub data: NamedData,

    /// *Optional*: list of attributes to include. When `None`, all attributes are included.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribute_projection: Option<Vec<String>>,
    /// *Optional*: list of attribute filters to apply. When `None`, no filters are applied.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attribute_filters: Option<Vec<AttributeFilter>>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AttributeFilter {
    pub attribute: String,
    pub ranges: Vec<StringOrNumberRange>,
    pub keep_nulls: bool,
}

impl TryFrom<OgrSource> for OperatorsOgrSource {
    type Error = anyhow::Error;
    fn try_from(value: OgrSource) -> Result<Self, Self::Error> {
        Ok(OperatorsOgrSource {
            params: geoengine_operators::source::OgrSourceParameters {
                data: value.params.data.into(),
                attribute_projection: value.params.attribute_projection,
                attribute_filters: value.params.attribute_filters.map(|filters| {
                    filters
                        .into_iter()
                        .map(|filter| OperatorsAttributeFilter {
                            attribute: filter.attribute,
                            ranges: filter.ranges.into_iter().map(Into::into).collect(),
                            keep_nulls: filter.keep_nulls,
                        })
                        .collect()
                }),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::processing_graphs::{RasterOperator, TypedOperator, VectorOperator};
    use geoengine_datatypes::dataset::NamedData as OperatorsNamedData;
    use geoengine_operators::engine::TypedOperator as OperatorsTypedOperator;

    #[test]
    fn it_converts_into_gdal_source() {
        let api_operator = GdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: NamedData::with_system_name("example_dataset"),
            },
        };

        let operators_operator: OperatorsGdalSource =
            api_operator.try_into().expect("it should convert");

        assert_eq!(
            operators_operator.params.data,
            OperatorsNamedData::with_system_name("example_dataset")
        );

        let typed_operator = TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: NamedData::with_system_name("example_dataset"),
            },
        }));

        OperatorsTypedOperator::try_from(typed_operator).expect("it should convert");
    }

    #[test]
    fn it_converts_into_multi_band_gdal_source() {
        let api_operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: MultiBandGdalSourceParameters {
                data: NamedData::with_system_name("example_dataset"),
                item_filter: None,
            },
        };

        let operators_operator: OperatorsMultiBandGdalSource =
            api_operator.try_into().expect("it should convert");

        assert_eq!(
            operators_operator.params.data,
            OperatorsNamedData::with_system_name("example_dataset")
        );

        let typed_operator =
            TypedOperator::Raster(RasterOperator::MultiBandGdalSource(MultiBandGdalSource {
                r#type: Default::default(),
                params: MultiBandGdalSourceParameters {
                    data: NamedData::with_system_name("example_dataset"),
                    item_filter: None,
                },
            }));

        OperatorsTypedOperator::try_from(typed_operator).expect("it should convert");
    }

    #[test]
    fn it_converts_mock_point_source() {
        let api_operator = MockPointSource {
            r#type: Default::default(),
            params: MockPointSourceParameters {
                points: vec![
                    Coordinate2D { x: 1.0, y: 2.0 },
                    Coordinate2D { x: 3.0, y: 4.0 },
                ],
                spatial_bounds: SpatialBoundsDerive::Derive(Default::default()),
            },
        };

        let operators_operator: OperatorsMockPointSource =
            api_operator.try_into().expect("it should convert");

        assert_eq!(
            operators_operator.params.points,
            vec![
                geoengine_datatypes::primitives::Coordinate2D { x: 1.0, y: 2.0 },
                geoengine_datatypes::primitives::Coordinate2D { x: 3.0, y: 4.0 }
            ]
        );

        let typed_operator =
            TypedOperator::Vector(VectorOperator::MockPointSource(MockPointSource {
                r#type: Default::default(),
                params: MockPointSourceParameters {
                    points: vec![Coordinate2D { x: 1.0, y: 2.0 }],
                    spatial_bounds: SpatialBoundsDerive::Derive(Default::default()),
                },
            }));

        OperatorsTypedOperator::try_from(typed_operator).expect("it should convert");
    }

    #[test]
    fn it_parses_ogr_source_api_example() {
        let example = serde_json::json!({
            "type": "OgrSource",
            "params": {
                "data": "ndvi"
            }
        });

        let parsed: OgrSource = serde_json::from_value(example).expect("example must parse");

        assert_eq!(parsed.params.data, NamedData::with_system_name("ndvi"));
    }

    #[test]
    fn it_converts_ogr_source() {
        let api_operator = OgrSource {
            r#type: Default::default(),
            params: OgrSourceParameters {
                data: NamedData::with_system_name("ndvi"),
                attribute_projection: None,
                attribute_filters: None,
            },
        };

        let operators_operator: OperatorsOgrSource =
            api_operator.try_into().expect("it should convert");

        assert_eq!(
            operators_operator.params.data,
            OperatorsNamedData::with_system_name("ndvi")
        );

        let typed_operator = TypedOperator::Vector(VectorOperator::OgrSource(OgrSource {
            r#type: Default::default(),
            params: OgrSourceParameters {
                data: NamedData::with_system_name("ndvi"),
                attribute_projection: None,
                attribute_filters: None,
            },
        }));

        OperatorsTypedOperator::try_from(typed_operator).expect("it should convert");
    }

    #[test]
    fn it_keeps_the_json_of_a_multi_band_gdal_source_without_an_item_filter() {
        let json = serde_json::json!({
            "type": "MultiBandGdalSource",
            "params": { "data": "example_dataset" }
        });
        let operator: RasterOperator = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(serde_json::to_value(&operator).unwrap(), json);
    }

    #[test]
    fn it_converts_the_item_filter_of_a_multi_band_gdal_source_both_ways() {
        let api_operator: MultiBandGdalSource = serde_json::from_value(serde_json::json!({
            "type": "MultiBandGdalSource",
            "params": {
                "data": "example_dataset",
                "itemFilter": { "maxCloudCover": 20.5 }
            }
        }))
        .unwrap();

        let operators_operator: OperatorsMultiBandGdalSource =
            api_operator.clone().try_into().expect("it should convert");
        assert_eq!(
            operators_operator.params.item_filter,
            Some(OperatorsItemFilter {
                max_cloud_cover: Some(OperatorsPercent::new(20.5).unwrap()),
            })
        );

        let back = MultiBandGdalSource::try_from(&operators_operator).expect("it should convert");
        assert_eq!(back, api_operator);
    }

    #[test]
    fn it_rejects_a_max_cloud_cover_outside_0_to_100() {
        for max_cloud_cover in [-1., 100.5, f64::NAN] {
            let api_operator = MultiBandGdalSource {
                r#type: Default::default(),
                params: MultiBandGdalSourceParameters {
                    data: NamedData::with_system_name("example_dataset"),
                    item_filter: Some(ItemFilter {
                        max_cloud_cover: Some(max_cloud_cover),
                    }),
                },
            };
            assert!(
                OperatorsMultiBandGdalSource::try_from(api_operator).is_err(),
                "{max_cloud_cover}"
            );
        }
    }

    #[test]
    fn it_gives_a_filter_that_filters_nothing_the_graph_id_of_no_filter() {
        use crate::processing_graphs::processing_graph::{ProcessingGraph, ProcessingGraphId};

        let graph_id = |params: serde_json::Value| {
            let api_operator: TypedOperator = serde_json::from_value(serde_json::json!({
                "type": "Raster",
                "operator": { "type": "MultiBandGdalSource", "params": params }
            }))
            .unwrap();
            let operator = OperatorsTypedOperator::try_from(api_operator).unwrap();
            ProcessingGraphId::from_hash(&ProcessingGraph { operator })
        };

        let without = graph_id(serde_json::json!({ "data": "example_dataset" }));
        for item_filter in [
            serde_json::json!({}),
            serde_json::json!({ "maxCloudCover": 100 }),
        ] {
            assert_eq!(
                graph_id(serde_json::json!({
                    "data": "example_dataset",
                    "itemFilter": item_filter
                })),
                without,
                "{item_filter}"
            );
        }
        assert_ne!(
            graph_id(serde_json::json!({
                "data": "example_dataset",
                "itemFilter": { "maxCloudCover": 20 }
            })),
            without
        );
    }
}
