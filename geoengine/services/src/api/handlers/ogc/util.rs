use super::error;
use crate::{
    api::{
        handlers::{
            ogc::{OgcApiResult, error::OgcApiError},
            processing_graphs::processing_graph_metadata,
            spatial_references::{ProjJsonObject, SpatialReferenceCache},
        },
        model::datatypes::{DataProviderId, LayerId},
    },
    contexts::{ApplicationContext, SessionContext},
    layers::layer::Layer,
    processing_graphs::processing_graph::ProcessingGraph,
};
use geoengine_datatypes::{
    error::BoxedResultExt,
    primitives::{AxisAlignedRectangle, SpatialPartition2D},
    spatial_reference::{SpatialReference, SpatialReferenceAuthority, SpatialReferenceOption},
};
use geoengine_error::{ClassifiedError, ErrorKind};
use geoengine_operators::engine::{
    ExecutionContext, InitializedRasterOperator, ProcessingGraphOperatorPath,
    RasterResultDescriptor, TypedResultDescriptor,
};
use ogcapi_types::{
    common::{Authority, Bbox as OgcBbox, Crs, Datetime as OgcDatetime, Link},
    tiles::TilesCrs,
};
use serde::{Deserialize, de::Error as _};
use snafu::OptionExt;
use std::{
    num::{NonZeroU16, NonZeroU64},
    str::FromStr,
};
use url::Url;

pub type LinkCreator = dyn Fn(&str, &'static str, &'static str) -> OgcApiResult<Link> + Send + Sync;

pub fn link_creator(
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> impl Fn(&str, &'static str, &'static str) -> OgcApiResult<Link> {
    move |path: &str, rel: &'static str, mediatype: &'static str| -> OgcApiResult<Link> {
        let base_url = ogc_base_url(data_connector_id, &layer_id)?;

        let href = base_url.join(path).map_err(crate::error::Error::from)?;

        Ok(Link::new(href.to_string(), rel).mediatype(mediatype))
    }
}

fn ogc_base_url(data_connector_id: DataProviderId, layer_id: &LayerId) -> OgcApiResult<Url> {
    let web_config = crate::config::get_config_element::<crate::config::Web>()?;
    let base = web_config.api_url()?;

    Ok(base
        .join(&format!("ogc/{data_connector_id}/{layer_id}/"))
        .map_err(crate::error::Error::from)?)
}

pub fn parse_datetime_option<'de, D>(deserializer: D) -> Result<Option<OgcDatetime>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(s) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };

    OgcDatetime::from_str(&s)
        .map(Some)
        .map_err(D::Error::custom)
}

pub fn parse_bbox_option<'de, D>(deserializer: D) -> Result<Option<OgcBbox>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(s) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };

    OgcBbox::from_str(&s).map(Some).map_err(D::Error::custom)
}

pub async fn raster_processing_graph_metadata<C: SessionContext>(
    processing_graph: ProcessingGraph,
    execution_context: C::ExecutionContext,
) -> OgcApiResult<RasterResultDescriptor> {
    let result_descriptor =
        processing_graph_metadata::<C>(processing_graph, execution_context).await?;
    match result_descriptor.into() {
        TypedResultDescriptor::Raster(descriptor) => Ok(descriptor),
        TypedResultDescriptor::Vector(_) => Err(OgcApiError::ExpectedRaster {
            found: "vector".to_string(),
        })?,
        TypedResultDescriptor::Plot(_) => Err(OgcApiError::ExpectedRaster {
            found: "plot".to_string(),
        })?,
    }
}

pub fn crs_from_spatial_reference_option(
    spatial_reference_option: SpatialReferenceOption,
) -> OgcApiResult<Crs> {
    let spatial_reference = spatial_reference_option
        .as_option()
        .context(error::MissingSpatialReference)?;

    let authority = match spatial_reference.authority() {
        SpatialReferenceAuthority::Epsg => Authority::EPSG,
        SpatialReferenceAuthority::SrOrg
        | SpatialReferenceAuthority::Iau2000
        | SpatialReferenceAuthority::Esri => {
            return Err(OgcApiError::UnsupportedSpatialReferenceAuthority {
                from: (*spatial_reference.authority()).into(),
            });
        }
    };

    Ok(Crs::new(
        authority,
        0, // it is generally 0 by default, e.g., <https://www.opengis.net/def/crs/EPSG/0/4326>
        spatial_reference.code(),
    ))
}

/// The CRS of a tile matrix set and a tileset.
///
/// The OGC CRS register (<https://www.opengis.net/def/crs/>) knows `EPSG`, but not, e.g., `ESRI`, `SR-ORG`
/// or `IAU2000`, so only an EPSG code is a URI. Any other CRS, e.g., `ESRI:102033`, is a full definition
/// as PROJJSON, as the CRS schema of OGC Two Dimensional Tile Matrix Set 2.0 allows (`wkt`). Its `id`
/// names the authority and the code, so that clients can also look the CRS up.
pub fn tiles_crs_from_spatial_reference_option(
    spatial_reference_option: SpatialReferenceOption,
    spatial_reference_cache: &SpatialReferenceCache,
) -> OgcApiResult<TilesCrs> {
    let spatial_reference = spatial_reference_option
        .as_option()
        .context(error::MissingSpatialReference)?;

    if *spatial_reference.authority() == SpatialReferenceAuthority::Epsg {
        return crs_from_spatial_reference_option(spatial_reference_option).map(TilesCrs::Simple);
    }

    Ok(TilesCrs::Wkt {
        wkt: projjson(spatial_reference, spatial_reference_cache)?,
    })
}

/// The PROJJSON definition of a spatial reference, with its authority and code as `id`.
fn projjson(
    spatial_reference: SpatialReference,
    spatial_reference_cache: &SpatialReferenceCache,
) -> OgcApiResult<ProjJsonObject> {
    let mut projjson = spatial_reference_cache
        .projjson(spatial_reference.into())
        .map_err(|source| OgcApiError::UnknownSpatialReferenceInfo {
            source: Box::new(source),
            from: spatial_reference.into(),
            info: "PROJJSON".into(),
        })?;

    // a definition from a PROJ string has no `id`; PROJJSON allows either `id` or a list `ids`
    projjson.remove("ids");
    projjson.insert(
        "id".to_string(),
        serde_json::json!({
            "authority": spatial_reference.authority().to_string(),
            "code": spatial_reference.code(),
        }),
    );

    Ok(projjson)
}

pub fn to_ogc_bbox(spatial_bounds: SpatialPartition2D) -> OgcBbox {
    let lower_left = spatial_bounds.lower_left();
    let upper_right = spatial_bounds.upper_right();

    OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
}

pub async fn load_layer<C: ApplicationContext>(
    ctx: &C::SessionContext,
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> OgcApiResult<Layer> {
    crate::layers::dispatch::load_layer(
        &ctx.db(),
        data_connector_id.into(),
        &layer_id.clone().into(),
    )
    .await
    .map_err(|source| load_layer_error(data_connector_id, layer_id, source))
}

/// Reports a layer as not found only if its data connector did not find it, so that, e.g., a
/// database timeout is not answered with 404.
fn load_layer_error(
    data_connector_id: DataProviderId,
    layer_id: LayerId,
    source: crate::error::Error,
) -> OgcApiError {
    if source.kind() == ErrorKind::NotFound {
        OgcApiError::LayerNotFound {
            data_connector_id,
            layer_id,
            source,
        }
    } else {
        OgcApiError::LoadLayer {
            data_connector_id,
            layer_id,
            source,
        }
    }
}

/// Ensures that the layer exists in the given data connector. Returns an error if it does not exist.
pub async fn ensure_layer_exists<C: ApplicationContext>(
    app_ctx: &C,
    session: C::Session,
    data_connector_id: DataProviderId,
    layer_id: LayerId,
) -> OgcApiResult<()> {
    let ctx = app_ctx.session_context(session);
    let _layer = load_layer::<C>(&ctx, data_connector_id, layer_id).await?;

    Ok(())
}

pub async fn get_initialized_raster_operator<C: SessionContext>(
    layer: &Layer,
    execution_context: &C::ExecutionContext,
) -> OgcApiResult<Box<dyn InitializedRasterOperator>> {
    initialize_raster_graph(&layer.processing_graph, execution_context).await
}

/// Initializes the raster operator of `processing_graph`
pub async fn initialize_raster_graph(
    processing_graph: &ProcessingGraph,
    execution_context: &dyn ExecutionContext,
) -> OgcApiResult<Box<dyn InitializedRasterOperator>> {
    let operator = match &processing_graph.operator {
        geoengine_operators::engine::TypedOperator::Raster(operator) => operator.clone(),
        geoengine_operators::engine::TypedOperator::Vector(_) => {
            return Err(OgcApiError::ExpectedRaster {
                found: "vector".to_string(),
            });
        }
        geoengine_operators::engine::TypedOperator::Plot(_) => {
            return Err(OgcApiError::ExpectedRaster {
                found: "plot".to_string(),
            });
        }
    };

    operator
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            execution_context,
        )
        .await
        .boxed_context(error::InitializingProcessingGraph)
}

pub fn to_non_zero_u16(value: usize) -> NonZeroU16 {
    let value = u16::try_from(value).unwrap_or(u16::MAX);
    NonZeroU16::new(value.max(1)).unwrap_or(NonZeroU16::MIN)
}

pub fn to_non_zero_u64(value: usize) -> NonZeroU64 {
    NonZeroU64::try_from(value as u64).unwrap_or(NonZeroU64::MIN)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use geoengine_datatypes::{primitives::Coordinate2D, spatial_reference::SpatialReference};

    #[test]
    fn it_reports_a_layer_as_not_found_only_if_its_data_connector_did_not_find_it() {
        let data_connector_id = DataProviderId(uuid::Uuid::new_v4());
        let layer_id = LayerId("layer".to_string());

        let not_found = load_layer_error(
            data_connector_id,
            layer_id.clone(),
            crate::error::Error::UnknownLayerId {
                id: layer_id.clone().into(),
            },
        );
        assert!(
            matches!(not_found, OgcApiError::LayerNotFound { .. }),
            "{not_found:?}"
        );
        assert_eq!(
            not_found.into_response().status(),
            axum::http::StatusCode::NOT_FOUND
        );

        let unavailable = load_layer_error(
            data_connector_id,
            layer_id,
            crate::error::Error::Io {
                source: std::io::Error::other("connection timed out"),
            },
        );
        assert!(
            matches!(unavailable, OgcApiError::LoadLayer { .. }),
            "{unavailable:?}"
        );
        assert_eq!(unavailable.kind(), ErrorKind::Internal);
        assert_eq!(
            unavailable.into_response().status(),
            axum::http::StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn it_converts_values_to_non_zero_u64() {
        // Normal cases
        assert_eq!(to_non_zero_u64(1), 1u64.try_into().unwrap());
        assert_eq!(to_non_zero_u64(1024), 1024u64.try_into().unwrap());

        // Edge case: zero becomes 1
        let result = to_non_zero_u64(0);
        assert_eq!(result.get(), 1);

        // Large value
        assert_eq!(to_non_zero_u64(1_000_000), 1_000_000u64.try_into().unwrap());

        // Common grid dimensions
        assert_eq!(to_non_zero_u64(2048), 2048u64.try_into().unwrap());
    }

    #[test]
    fn it_converts_values_to_non_zero_u16() {
        // Normal cases
        assert_eq!(to_non_zero_u16(1), 1u16.try_into().unwrap());
        assert_eq!(to_non_zero_u16(512), 512u16.try_into().unwrap());
        assert_eq!(to_non_zero_u16(65535), 65535u16.try_into().unwrap());

        // Edge case: zero becomes 1
        assert_eq!(to_non_zero_u16(0), 1u16.try_into().unwrap());

        // Edge case: overflow wraps to u16::MAX
        let result = to_non_zero_u16(usize::MAX);
        assert!(result.get() > 0);

        // Common tile size
        assert_eq!(to_non_zero_u16(256), 256u16.try_into().unwrap());
    }

    #[test]
    fn it_converts_spatial_partition_to_ogc_bbox() {
        use geoengine_datatypes::primitives::SpatialPartition2D;

        // Normal case: positive coordinates
        // SpatialPartition2D stores coordinates and returns them via lower_left/upper_right
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(10.0, 40.0),
            Coordinate2D::new(30.0, 20.0),
        );
        let bbox = to_ogc_bbox(partition);
        // Verify the conversion maps lower_left and upper_right correctly
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );

        // Verify global extent (covering full world in WGS84-like coordinates)
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(-180.0, 90.0),
            Coordinate2D::new(180.0, -90.0),
        );
        let bbox = to_ogc_bbox(partition);
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );

        // Single point partition
        let partition = SpatialPartition2D::new_unchecked(
            Coordinate2D::new(5.0, 5.0),
            Coordinate2D::new(5.0, 5.0),
        );
        let bbox = to_ogc_bbox(partition);
        let lower_left = partition.lower_left();
        let upper_right = partition.upper_right();
        assert_eq!(
            bbox,
            OgcBbox::Bbox2D([lower_left.x, lower_left.y, upper_right.x, upper_right.y])
        );
    }

    #[test]
    fn it_converts_spatial_reference_option_to_crs() {
        // Valid EPSG spatial reference
        let srs = SpatialReference::epsg_4326();
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(result.is_ok());
        let crs = result.unwrap();
        assert_eq!(crs.authority, Authority::EPSG);
        assert_eq!(crs.code, "4326");

        // Missing spatial reference error
        let srs_option = SpatialReferenceOption::Unreferenced;
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(result, Err(OgcApiError::MissingSpatialReference)));

        // Unsupported SrOrg authority
        let srs = SpatialReference::new(SpatialReferenceAuthority::SrOrg, 1234);
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(
            result,
            Err(OgcApiError::UnsupportedSpatialReferenceAuthority { .. })
        ));

        // Unsupported Iau2000 authority
        let srs = SpatialReference::new(SpatialReferenceAuthority::Iau2000, 5678);
        let srs_option = SpatialReferenceOption::SpatialReference(srs);
        let result = crs_from_spatial_reference_option(srs_option);
        assert!(matches!(
            result,
            Err(OgcApiError::UnsupportedSpatialReferenceAuthority { .. })
        ));
    }

    #[test]
    fn it_converts_spatial_reference_option_to_tiles_crs() {
        let cache = SpatialReferenceCache::default();

        // EPSG as a simple CRS
        let crs = tiles_crs_from_spatial_reference_option(
            SpatialReferenceOption::SpatialReference(SpatialReference::epsg_4326()),
            &cache,
        )
        .unwrap();
        assert_eq!(crs, TilesCrs::Simple(Crs::from_epsg(4326)));
        assert_eq!(
            serde_json::to_value(&crs).unwrap(),
            serde_json::json!("http://www.opengis.net/def/crs/EPSG/0/4326")
        );

        // other authorities as PROJJSON with the authority and code as `id`
        for (authority, code, projjson_type) in [
            (SpatialReferenceAuthority::Esri, 102_033, "ProjectedCRS"),
            (SpatialReferenceAuthority::SrOrg, 81, "ProjectedCRS"),
        ] {
            let crs = tiles_crs_from_spatial_reference_option(
                SpatialReferenceOption::SpatialReference(SpatialReference::new(authority, code)),
                &cache,
            )
            .unwrap();
            let TilesCrs::Wkt { wkt } = &crs else {
                panic!("{authority}:{code} should be PROJJSON, but is {crs:?}");
            };
            assert_eq!(wkt["type"], projjson_type, "{authority}:{code}");
            assert_eq!(
                wkt["id"],
                serde_json::json!({ "authority": authority.to_string(), "code": code }),
            );
            assert_eq!(serde_json::to_value(&crs).unwrap()["wkt"]["id"], wkt["id"]);
            assert!(
                wkt.get("ids").is_none(),
                "{authority}:{code} has `id` and `ids`"
            );
        }

        // PROJ knows IAU codes only as `IAU_2015`, not as `IAU2000`
        assert!(matches!(
            tiles_crs_from_spatial_reference_option(
                SpatialReferenceOption::SpatialReference(SpatialReference::new(
                    SpatialReferenceAuthority::Iau2000,
                    49_900
                )),
                &cache,
            ),
            Err(OgcApiError::UnknownSpatialReferenceInfo { .. })
        ));

        // missing spatial reference
        assert!(matches!(
            tiles_crs_from_spatial_reference_option(SpatialReferenceOption::Unreferenced, &cache),
            Err(OgcApiError::MissingSpatialReference)
        ));
    }

    #[test]
    fn it_parses_datetime_and_bbox_options() {
        use serde_json::json;

        // Test parse_datetime_option with None
        #[derive(Deserialize)]
        struct DatetimeWrapper {
            #[serde(deserialize_with = "parse_datetime_option")]
            datetime: Option<OgcDatetime>,
        }

        let json = json!({ "datetime": null });
        let wrapper: DatetimeWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.datetime.is_none());

        // Test with valid datetime string
        let json = json!({ "datetime": "2024-01-15T10:30:00Z" });
        let wrapper: DatetimeWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.datetime.is_some());

        // Test parse_bbox_option with None
        #[allow(clippy::items_after_statements, reason = "Structural okay for test")]
        #[derive(Deserialize)]
        struct BboxWrapper {
            #[serde(deserialize_with = "parse_bbox_option")]
            bbox: Option<OgcBbox>,
        }

        let json = json!({ "bbox": null });
        let wrapper: BboxWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.bbox.is_none());

        // Test with valid bbox string
        let json = json!({ "bbox": "-180,-90,180,90" });
        let wrapper: BboxWrapper = serde_json::from_value(json).unwrap();
        assert!(wrapper.bbox.is_some());
    }
}
