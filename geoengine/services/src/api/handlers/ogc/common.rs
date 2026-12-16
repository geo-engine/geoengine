use crate::{
    api::{
        handlers::{
            ogc::{
                OgcApiResult,
                error::{self, OgcApiError},
                util::{
                    LinkCreator, crs_from_spatial_reference_option, ensure_layer_exists,
                    get_initialized_raster_operator, link_creator, load_layer, parse_bbox_option,
                    parse_datetime_option, raster_processing_graph_metadata, to_ogc_bbox,
                },
            },
            processing_graphs::{ProvenanceEntry, processing_graph_provenance},
        },
        model::datatypes::{DataProviderId, LayerId},
    },
    contexts::{ApplicationContext, SessionContext},
    layers::layer::Layer,
    processing_graphs::registry::ProcessingGraphRegistry,
    quota::ComputationId,
};
use actix_web::{HttpResponse, web};
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt, TryFutureExt, TryStreamExt, stream::BoxStream};
use geoengine_datatypes::{
    error::{BoxedResultExt, ErrorReport},
    operations::reproject::ReprojectClipped,
    primitives::{TimeInstance, TimeInterval},
    spatial_reference::{
        CoordinateProjection, DefaultCoordinateProjector, SpatialReference,
        SpatialReferenceAuthority, SpatialReferenceOption,
    },
    util::Identifier,
};
use geoengine_operators::{
    call_on_generic_raster_processor,
    engine::{RasterQueryProcessor, RasterResultDescriptor, TypedRasterQueryProcessor},
};
use itertools::Itertools;
use ogcapi_types::common::{
    Bbox as OgcBbox, Collection, Collections, Conformance, Crs, Datetime as OgcDatetime, Extent,
    LandingPage, SpatialExtent, TemporalExtent,
    link_rel::{CONFORMANCE, DATA, SELF, TILING_SCHEMES},
    media_type::JSON,
};
use std::collections::HashSet;
use tracing::warn;
use utoipa::{IntoParams, ToSchema};

// TODO: add to [`ogcapi_types::common::link_rel`] and use from there
const MAP_TILESETS_REL: &str = "http://www.opengis.net/def/rel/ogc/1.0/tilesets-map";
// TODO: add to [`ogcapi_types::common::link_rel`] and use from there
const COVERAGE_TILESETS_REL: &str = "http://www.opengis.net/def/rel/ogc/1.0/tilesets-coverage";

const MAX_NUMBER_OF_TIME_INTERVALS: usize = 256;

// TODO: add to [`ogcapi_types::common`] and use from there
#[derive(Debug, Clone, Copy)]
enum CollectionItemType {
    Tile,
}

impl std::fmt::Display for CollectionItemType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = match self {
            CollectionItemType::Tile => "tile",
        };
        write!(f, "{value}")
    }
}

/// OGC API Landing Page
///
/// Cf. [OGC API - Common - Part 1: Core](https://docs.ogc.org/is/19-072/19-072.html).
#[utoipa::path(
    tag = "OGC API",
    get,
    path = "/{dataConnectorId}/{layerId}/",
    responses(
        (status = 200, description = "OK", body = LandingPage,
            example = json!({
                "title": "Geo Engine OGC API",
                "description": "Processing System für Geospatial Data",
                "links": [
                    {
                        "href": "http://geoengine.example.com/",
                        "rel": SELF,
                        "type": JSON
                    },
                    {
                        "href": "http://geoengine.example.com/conformance",
                        "rel": CONFORMANCE,
                        "type": JSON
                    },
                    {
                        "href": "http://geoengine.example.com/collections",
                        "rel": DATA,
                        "type": JSON
                    },
                    {
                        "href": "http://geoengine.example.com/tileMatrixSets",
                        "rel": TILING_SCHEMES,
                        "type": JSON
                    }
                ]
            })
        )
    ),
    params(
        ("dataConnectorId" = DataProviderId, description = "ID of the data connector"),
        ("layerId" = LayerId, description = "ID of the layer, which is used as collection ID"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn landing_page<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    path: web::Path<(DataProviderId, LayerId)>,
) -> OgcApiResult<web::Json<LandingPage>> {
    let (data_connector_id, layer_id) = path.into_inner();

    ensure_layer_exists::<C>(&app_ctx, session, data_connector_id, layer_id.clone()).await?;

    let create_link = link_creator(data_connector_id, layer_id.clone());

    Ok(web::Json(LandingPage {
        title: Some(format!(
            "Geo Engine OGC API [{data_connector_id}/{layer_id}]"
        )),
        description: Some(format!(
            "OGC API Landing Page for Geo Engine and layer {layer_id} of data connector {data_connector_id}"
        )),
        links: vec![
            create_link("", SELF, JSON)?,
            create_link("conformance", CONFORMANCE, JSON)?,
            create_link("collections", DATA, JSON)?,
            create_link("tileMatrixSets", TILING_SCHEMES, JSON)?,
        ],
        ..LandingPage::default()
    }))
}

/// Response to a `HEAD` request to the OGC API Landing Page endpoint.
pub async fn landing_page_head<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    path: web::Path<(DataProviderId, LayerId)>,
) -> OgcApiResult<HttpResponse> {
    let (data_connector_id, layer_id) = path.into_inner();
    ensure_layer_exists::<C>(&app_ctx, session, data_connector_id, layer_id).await?;

    Ok(HttpResponse::Ok().content_type(JSON).finish()) // return 200 OK with no body
}

/// OGC API Conformance Classes
///
/// Cf. [OGC API - Common - Part 1: Core](https://docs.ogc.org/is/19-072/19-072.html).
#[utoipa::path(
    tag = "OGC API",
    get,
    path = "/{dataConnectorId}/{layerId}/conformance",
    responses(
        (status = 200, description = "OK", body = Conformance,
            example = json!({
                "conformsTo": [
                    "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/core",
                    "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/landing-page",
                    "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/oas30",
                    "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/json",
                    "http://www.opengis.net/spec/ogcapi-common-2/1.0/conf/collections",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/core",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tileset",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tilesets-list",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/geodata-tilesets",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/png",
                    "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tiff",
                    "http://www.opengis.net/spec/tms/2.0/conf/tilematrixset",
                    "http://www.opengis.net/spec/tms/2.0/conf/json-tilematrixset",
                ]
            })
        )
    ),
    params(
        ("dataConnectorId" = DataProviderId, description = "ID of the data connector"),
        ("layerId" = LayerId, description = "ID of the layer, which is used as collection ID"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn conformance<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    path: web::Path<(DataProviderId, LayerId)>,
) -> OgcApiResult<web::Json<Conformance>> {
    let (data_connector_id, layer_id) = path.into_inner();
    ensure_layer_exists::<C>(&app_ctx, session, data_connector_id, layer_id).await?;

    Ok(web::Json(Conformance::new(&[
        "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/core",
        "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/landing-page",
        "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/oas30",
        "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/json",
        "http://www.opengis.net/spec/ogcapi-common-2/1.0/conf/collections",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/core",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tileset",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tilesets-list",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/geodata-tilesets",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/png",
        "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tiff",
        "http://www.opengis.net/spec/tms/2.0/conf/tilematrixset",
        "http://www.opengis.net/spec/tms/2.0/conf/json-tilematrixset",
    ])))
}

#[derive(Debug, serde::Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct CollectionsQueryParams {
    /// Either a date-time or an interval, half-bounded or bounded. Date and time expressions adhere to RFC 3339. Half-bounded intervals use double dots (`..`).
    #[param(
        value_type = String,
        example = "2018-02-12T23:20:50Z"
    )]
    #[serde(default)]
    #[serde(deserialize_with = "parse_datetime_option")]
    #[allow(unused, reason = "TODO: incorporate if it makes sense")]
    pub datetime: Option<OgcDatetime>,

    /// Only features with geometries intersecting the bounding box are selected. Provide four or six comma-separated numbers in CRS84 order: minLon,minLat,maxLon,maxLat (optionally with vertical min/max).
    #[param(
        value_type = String,
        example = "-180,-90,180,90"
    )]
    #[serde(default)]
    #[serde(deserialize_with = "parse_bbox_option")]
    #[allow(unused, reason = "TODO: incorporate if it makes sense")]
    pub bbox: Option<OgcBbox>,

    /// Optional limit for the number of first-level collections returned (minimum: 1, maximum: 10000, default: 10).
    #[param(example = 10)]
    #[allow(unused, reason = "TODO: incorporate if it makes sense")]
    pub limit: Option<u32>,

    /// Response format. If omitted, the `Accept` header is used.
    #[param(example = "json")]
    #[allow(unused, reason = "TODO: incorporate if it makes sense")]
    pub f: Option<CollectionsResponseFormat>,
}

#[derive(Debug, Clone, Copy, serde::Deserialize, serde::Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum CollectionsResponseFormat {
    Json,
    // Html, // TODO: support HTML response format
}

/// OGC API Collections List
///
/// Cf. [OGC API - Common - Part 2: Collections](https://docs.ogc.org/DRAFTS/20-024.html).
///
/// Inside Geo Engine, every [`Layer`] gets its own OGC API endpoint.
/// Inside this endpoint, this [`Layer`] is represented as a single [`Collection`](ogcapi_types::common::Collection).
/// Therefore, the list of collections for a given layer will always contain exactly one collection,
/// and the `collectionId` will always be the same as the [`LayerId`].
///
#[utoipa::path(
    tag = "OGC API",
    get,
    path = "/{dataConnectorId}/{layerId}/collections",
    responses(
        (status = 200, description = "OK", body = Collections)
    ),
    params(
        ("dataConnectorId" = DataProviderId, description = "ID of the data connector"),
        ("layerId" = LayerId, description = "ID of the layer, which is used as collection ID"),
        CollectionsQueryParams,
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn collections<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    path: web::Path<(DataProviderId, LayerId)>,
    _query: web::Query<CollectionsQueryParams>,
) -> OgcApiResult<web::Json<Collections>> {
    let (data_connector_id, layer_id) = path.into_inner();

    let ctx = app_ctx.session_context(session);
    let layer = load_layer::<C>(&ctx, data_connector_id, layer_id.clone()).await?;

    let create_link = link_creator(data_connector_id, layer_id.clone());

    let collections = vec![
        build_collection(
            layer_id,
            &create_link,
            raster_processing_graph_metadata::<C::SessionContext>(
                layer.processing_graph.clone(),
                ctx.execution_context()?,
            ),
            processing_graph_provenance(&layer.processing_graph, &ctx).map_err(Into::into),
            no_timestamps(),
        )
        .await?,
    ];

    let collections = Collections {
        links: vec![create_link("collections", SELF, JSON)?],
        time_stamp: None,
        number_matched: None,
        number_returned: Some(collections.len() as u64),
        crs: {
            let mut seen_crs = HashSet::<&Crs>::new();
            collections
                .iter()
                .flat_map(|c| c.crs.as_slice())
                .filter(|crs| seen_crs.insert(crs))
                .cloned()
                .collect()
        },
        collections,
    };

    Ok(web::Json(collections))
}

#[derive(Debug, serde::Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct CollectionQueryParams {
    /// Response format. If omitted, the `Accept` header is used.
    #[param(example = "json")]
    #[allow(unused, reason = "TODO: incorporate if it makes sense")]
    pub f: Option<CollectionsResponseFormat>,
}

/// OGC API Collection Metadata
///
/// Cf. [OGC API - Common - Part 2: Collections](https://docs.ogc.org/DRAFTS/20-024.html).
#[utoipa::path(
    tag = "OGC API",
    get,
    path = "/{dataConnectorId}/{layerId}/collections/{layerId}",
    responses(
        (status = 200, description = "OK", body = Collection)
    ),
    params(
        ("dataConnectorId" = DataProviderId, description = "ID of the data connector"),
        ("layerId" = LayerId, description = "ID of the layer, which is used as collection ID"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn collection<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    path: web::Path<(DataProviderId, LayerId, LayerId)>,
    _query: web::Query<CollectionQueryParams>,
) -> OgcApiResult<web::Json<Collection>> {
    let (data_connector_id, layer_id, collection_id) = path.into_inner();

    if layer_id != collection_id {
        Err(OgcApiError::CollectionNotFound { collection_id })?;
    }

    let ctx = app_ctx.session_context(session);
    let layer = load_layer::<C>(&ctx, data_connector_id, layer_id.clone()).await?;

    let processing_graph_id = ctx
        .db()
        .register_processing_graph(layer.processing_graph.clone())
        .await?;

    let query_context = ctx.query_context(processing_graph_id, ComputationId::new())?;

    let descriptor = raster_processing_graph_metadata::<C::SessionContext>(
        layer.processing_graph.clone(),
        ctx.execution_context()?,
    )
    .await?;

    let raster_query_processor =
        raster_query_processor::<C::SessionContext>(&layer, ctx.execution_context()?).await?;

    let create_link = link_creator(data_connector_id, layer_id.clone());

    let collection = build_collection(
        layer_id,
        &create_link,
        futures::future::ready(Ok(descriptor.clone())),
        processing_graph_provenance(&layer.processing_graph, &ctx).map_err(Into::into),
        Some(
            time_stream::<C::SessionContext>(
                &query_context,
                &raster_query_processor,
                descriptor.time.bounds.unwrap_or_default(),
            )
            .await?,
        ),
    )
    .await?;

    Ok(web::Json(collection))
}

async fn raster_query_processor<C: SessionContext>(
    layer: &Layer,
    execution_context: C::ExecutionContext,
) -> OgcApiResult<TypedRasterQueryProcessor> {
    let initialized_operator =
        get_initialized_raster_operator::<C>(layer, &execution_context).await?;

    initialized_operator
        .query_processor()
        .boxed_context(error::InitializingProcessingGraph)
}

async fn time_stream<'a, C: SessionContext>(
    query_context: &'a C::QueryContext,
    processor: &'a TypedRasterQueryProcessor,
    query_interval: TimeInterval,
) -> OgcApiResult<BoxStream<'a, OgcApiResult<TimeInterval>>> {
    let time_stream = call_on_generic_raster_processor!(
        processor, p => p.time_query(query_interval, query_context).await
    )
    .map_err(|source| OgcApiError::Internal {
        source: source.into(),
    })?
    .map_err(|source| OgcApiError::Internal {
        source: source.into(),
    });

    Ok(time_stream.boxed())
}

async fn time_intervals_from_stream(
    mut stream: impl Stream<Item = OgcApiResult<TimeInterval>> + Unpin,
) -> OgcApiResult<Option<Vec<[Option<DateTime<Utc>>; 2]>>> {
    let mut intervals = Vec::new();

    while let Some(interval) = stream.next().await {
        intervals.push(ogc_interval(interval?));

        if intervals.len() >= MAX_NUMBER_OF_TIME_INTERVALS {
            warn!(
                "Stopped at returning {MAX_NUMBER_OF_TIME_INTERVALS} time intervals for OGC API Collection"
            );
            break;
        }
    }

    Ok(Some(intervals))
}

fn no_timestamps() -> Option<impl Stream<Item = OgcApiResult<TimeInterval>>> {
    None::<futures::stream::Empty<OgcApiResult<TimeInterval>>>
}

async fn build_collection(
    collection_id: LayerId,
    create_link: &LinkCreator,
    descriptor: impl Future<Output = OgcApiResult<RasterResultDescriptor>>,
    provenance: impl Future<Output = OgcApiResult<Vec<ProvenanceEntry>>>,
    timestamps: Option<impl Stream<Item = OgcApiResult<TimeInterval>> + Unpin>,
) -> OgcApiResult<Collection> {
    let (descriptor, provenance, timestamps) = if let Some(stream) = timestamps {
        futures::try_join!(descriptor, provenance, time_intervals_from_stream(stream))?
    } else {
        futures::try_join!(descriptor, provenance, futures::future::ok(None))?
    };

    let collection_crs = CollectionCrs::new(&descriptor)?;

    Ok(Collection {
        title: Some(format!("Raster Layer [{collection_id}]")),
        description: Some(format!(
            "Raster collection generated from layer `{collection_id}`"
        )),
        item_type: CollectionItemType::Tile.to_string(),
        links: vec![
            create_link(&format!("collections/{collection_id}"), SELF, JSON)?,
            create_link(
                &format!("collections/{collection_id}/map/tiles"),
                MAP_TILESETS_REL,
                JSON,
            )?,
            create_link(
                &format!("collections/{collection_id}/coverage/tiles"),
                COVERAGE_TILESETS_REL,
                JSON,
            )?,
        ],
        extent: Some(Extent {
            spatial: collection_crs.spatial_extent,
            temporal: timestamps.map(|timestamps| TemporalExtent {
                interval: timestamps,
                ..TemporalExtent::default()
            }),
        }),
        crs: collection_crs.crs,
        attribution: attribution_from_provenance(&provenance),
        ..Collection::new(collection_id.to_string())
    })
}

/// The CRS of a collection and the spatial extent of its data
struct CollectionCrs {
    /// The CRS of the collection, empty if it has none that a URI of the OGC CRS register names
    crs: Vec<Crs>,
    /// The spatial extent, unless it cannot be given in a CRS that the collection can name
    spatial_extent: Option<SpatialExtent>,
}

impl CollectionCrs {
    /// For an EPSG code, the CRS and the extent are in the CRS of the data, and without a spatial
    /// reference, the extent has no CRS, as before. The OGC CRS register has no URI for other
    /// authorities, e.g., `ESRI:102033`, so such a collection lists no CRS and gives its extent in
    /// WGS 84 longitude/latitude (CRS84), the default of OGC API Common. Its tilesets and tile matrix
    /// sets define the CRS of the data as PROJJSON, see `tiles_crs_from_spatial_reference_option`.
    /// If the extent cannot be reprojected to CRS84, e.g., because it lies outside the area of use of
    /// its CRS, the collection has no spatial extent, since clients would read one in the CRS of the
    /// data as longitude/latitude.
    fn new(descriptor: &RasterResultDescriptor) -> OgcApiResult<Self> {
        let spatial_reference = match descriptor.spatial_reference {
            SpatialReferenceOption::Unreferenced => {
                return Ok(Self {
                    crs: Vec::new(),
                    spatial_extent: Some(SpatialExtent {
                        bbox: vec![to_ogc_bbox(descriptor.spatial_bounds())],
                        crs: None,
                    }),
                });
            }
            SpatialReferenceOption::SpatialReference(spatial_reference)
                if *spatial_reference.authority() == SpatialReferenceAuthority::Epsg =>
            {
                let crs = crs_from_spatial_reference_option(descriptor.spatial_reference)?;
                return Ok(Self {
                    crs: vec![crs.clone()],
                    spatial_extent: Some(SpatialExtent {
                        bbox: vec![to_ogc_bbox(descriptor.spatial_bounds())],
                        crs: Some(crs),
                    }),
                });
            }
            SpatialReferenceOption::SpatialReference(spatial_reference) => spatial_reference,
        };

        let bounds = DefaultCoordinateProjector::from_known_srs(
            spatial_reference,
            SpatialReference::epsg_4326(),
        )
        .and_then(|projector| descriptor.spatial_bounds().reproject_clipped(&projector));
        let spatial_extent = match bounds {
            Ok(Some(bounds)) => Some(SpatialExtent {
                bbox: vec![to_ogc_bbox(bounds)],
                crs: Some(Crs::default2d()),
            }),
            Ok(None) => {
                warn!(
                    spatial_reference = %spatial_reference,
                    "The extent of a collection lies outside the area of use of its CRS"
                );
                None
            }
            Err(error) => {
                warn!(
                    spatial_reference = %spatial_reference,
                    error = %ErrorReport::new(&error),
                    "Cannot reproject the extent of a collection to CRS84"
                );
                None
            }
        };

        Ok(Self {
            crs: Vec::new(),
            spatial_extent,
        })
    }
}

fn attribution_from_provenance(provenance: &[ProvenanceEntry]) -> Option<String> {
    if provenance.is_empty() {
        return None;
    }

    provenance
        .iter()
        .filter_map(ProvenanceEntry::attribution)
        .join(", ")
        .into()
}

fn ogc_interval(interval: TimeInterval) -> [Option<DateTime<Utc>>; 2] {
    [
        time_instance_to_ogc_datetime(interval.start()),
        time_instance_to_ogc_datetime(interval.end()),
    ]
}

fn time_instance_to_ogc_datetime(time_instance: TimeInstance) -> Option<DateTime<Utc>> {
    if time_instance.is_min() || time_instance.is_max() {
        return None;
    }

    time_instance
        .as_date_time()
        .map(chrono::DateTime::<chrono::Utc>::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::handlers::ogc::test_util::{
            session_and_4326_layer_id, session_and_esri_102033_layer_id,
        },
        contexts::PostgresContext,
        ge_context,
        util::tests::{read_body_json, send_test_request},
    };
    use actix_web::{http::header, test};
    use actix_web_httpauth::headers::authorization::Bearer;
    use pretty_assertions::assert_eq;
    use tokio_postgres::NoTls;

    #[test]
    async fn it_derives_the_crs_and_spatial_extent_of_a_collection() {
        use geoengine_datatypes::raster::{GeoTransform, GridBoundingBox2D, RasterDataType};
        use geoengine_operators::engine::TimeDescriptor;

        // a 10 x 10 km raster, around the origin unless the upper left corner is given
        let descriptor_at = |spatial_reference: SpatialReferenceOption, upper_left: (f64, f64)| {
            RasterResultDescriptor {
                spatial_reference,
                ..RasterResultDescriptor::with_datatype_and_num_bands(
                    RasterDataType::U8,
                    1,
                    GridBoundingBox2D::new([0, 0], [9, 9]).unwrap(),
                    GeoTransform::new_unchecked(upper_left.into(), 1_000., -1_000.),
                    TimeDescriptor::new_irregular(None),
                )
            }
        };
        let descriptor = |spatial_reference: SpatialReferenceOption| {
            descriptor_at(spatial_reference, (-5_000., 5_000.))
        };
        let esri_102033: SpatialReferenceOption =
            SpatialReference::new(SpatialReferenceAuthority::Esri, 102_033).into();
        let native_bbox = OgcBbox::Bbox2D([-5_000., -5_000., 5_000., 5_000.]);

        // without a spatial reference, as before: no CRS
        let unreferenced =
            CollectionCrs::new(&descriptor(SpatialReferenceOption::Unreferenced)).unwrap();
        assert_eq!(unreferenced.crs, Vec::<Crs>::new());
        let unreferenced_extent = unreferenced.spatial_extent.unwrap();
        assert_eq!(unreferenced_extent.bbox, vec![native_bbox.clone()]);
        assert_eq!(unreferenced_extent.crs, None);

        // an EPSG code, as before: the CRS of the data
        let epsg = CollectionCrs::new(&descriptor(
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857).into(),
        ))
        .unwrap();
        assert_eq!(epsg.crs, vec![Crs::from_epsg(3857)]);
        let epsg_extent = epsg.spatial_extent.unwrap();
        assert_eq!(epsg_extent.bbox, vec![native_bbox]);
        assert_eq!(epsg_extent.crs, Some(Crs::from_epsg(3857)));

        // no URI in the OGC CRS register: no CRS, the extent in CRS84
        let esri = CollectionCrs::new(&descriptor(esri_102033)).unwrap();
        assert_eq!(esri.crs, Vec::<Crs>::new());
        let esri_extent = esri.spatial_extent.unwrap();
        assert_eq!(esri_extent.crs, Some(Crs::default2d()));
        // the origin of ESRI:102033 is at 60° W, 32° S
        let [OgcBbox::Bbox2D([west, south, east, north])] = esri_extent.bbox[..] else {
            panic!("extent should be one 2D bbox: {:?}", esri_extent.bbox);
        };
        assert!(
            west < -60. && -60. < east && south < -32. && -32. < north,
            "{:?}",
            esri_extent.bbox
        );
        assert!(
            east - west < 0.5 && north - south < 0.5,
            "{:?}",
            esri_extent.bbox
        );

        // outside the area of use of ESRI:102033 (South America), there is no extent in CRS84,
        // and one in meters would be read as longitude/latitude
        let outside =
            CollectionCrs::new(&descriptor_at(esri_102033, (15_000_000., 15_000_000.))).unwrap();
        assert_eq!(outside.crs, Vec::<Crs>::new());
        assert!(
            outside.spatial_extent.is_none(),
            "{:?}",
            outside.spatial_extent
        );
    }

    #[ge_context::test]
    async fn it_returns_ogc_landing_page(app_ctx: PostgresContext<NoTls>) {
        let server_url = "http://127.0.0.1:3030";
        let (session_id, data_connector_id, layer_id) = session_and_4326_layer_id(&app_ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!("/ogc/{data_connector_id}/{layer_id}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;
        let status = res.status();
        let body = read_body_json(res).await;

        assert_eq!(status, 200, "{body}");

        assert_eq!(
            body,
            serde_json::json!({
              "title": format!("Geo Engine OGC API [{data_connector_id}/{layer_id}]"),
              "description": format!("OGC API Landing Page for Geo Engine and layer {layer_id} of data connector {data_connector_id}"),
              "links": [
                {
                  "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/"),
                  "rel": "self",
                  "type": "application/json"
                },
                {
                  "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/conformance"),
                  "rel": "conformance",
                  "type": "application/json"
                },
                {
                  "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections"),
                  "rel": "data",
                  "type": "application/json"
                },
                {
                  "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/tileMatrixSets"),
                  "rel": "http://www.opengis.net/def/rel/ogc/1.0/tiling-schemes",
                  "type": "application/json"
                }
              ]
            })
        );
    }

    #[ge_context::test]
    async fn it_returns_ogc_conformance_classes(app_ctx: PostgresContext<NoTls>) {
        let (session_id, data_connector_id, layer_id) = session_and_4326_layer_id(&app_ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!("/ogc/{data_connector_id}/{layer_id}/conformance"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;
        let status = res.status();
        let body = read_body_json(res).await;

        assert_eq!(status, 200, "{body}");

        assert_eq!(
            body,
            serde_json::json!({
              "conformsTo": [
                "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/core",
                "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/landing-page",
                "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/oas30",
                "http://www.opengis.net/spec/ogcapi-common-1/1.0/conf/json",
                "http://www.opengis.net/spec/ogcapi-common-2/1.0/conf/collections",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/core",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tileset",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tilesets-list",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/geodata-tilesets",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/png",
                "http://www.opengis.net/spec/ogcapi-tiles-1/1.0/conf/tiff",
                "http://www.opengis.net/spec/tms/2.0/conf/tilematrixset",
                "http://www.opengis.net/spec/tms/2.0/conf/json-tilematrixset",
              ]
            })
        );
    }

    #[ge_context::test]
    async fn it_returns_ogc_collections(app_ctx: PostgresContext<NoTls>) {
        let server_url = "http://127.0.0.1:3030";
        let (session_id, data_connector_id, layer_id) = session_and_4326_layer_id(&app_ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!("/ogc/{data_connector_id}/{layer_id}/collections"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;
        let status = res.status();
        let body = read_body_json(res).await;

        assert_eq!(status, 200, "{body}");

        assert_eq!(
            body,
            serde_json::json!({
                "links": [{
                    "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections"),
                    "rel": "self",
                    "type": "application/json"
                }],
                "numberReturned": 1,
                "collections": [{
                    "id": layer_id,
                    "title": format!("Raster Layer [{layer_id}]"),
                    "description": format!("Raster collection generated from layer `{layer_id}`"),
                    "attribution": "Sample Citation",
                    "extent": {
                        "spatial": {
                            "bbox": [[-180.0, -90.0, 180.0, 90.0]],
                            "crs": "http://www.opengis.net/def/crs/EPSG/0/4326"
                        }
                    },
                    "itemType": "tile",
                    "crs": ["http://www.opengis.net/def/crs/EPSG/0/4326"],
                    "links": [
                        {
                            "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}"),
                            "rel": "self",
                            "type": "application/json"
                        },
                        {
                            "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}/map/tiles"),
                            "rel": MAP_TILESETS_REL,
                            "type": "application/json"
                        },
                        {
                            "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}/coverage/tiles"),
                            "rel": COVERAGE_TILESETS_REL,
                            "type": "application/json"
                        }
                    ]
                }],
                "crs": ["http://www.opengis.net/def/crs/EPSG/0/4326"]
            })
        );
    }

    #[ge_context::test]
    async fn it_returns_ogc_collection_metadata_in_a_non_epsg_crs(app_ctx: PostgresContext<NoTls>) {
        let (session_id, data_connector_id, layer_id) =
            session_and_esri_102033_layer_id(&app_ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;
        let status = res.status();
        let body = read_body_json(res).await;

        assert_eq!(status, 200, "{body}");

        // the OGC CRS register has no URI for ESRI:102033, the tilesets define it as PROJJSON
        assert_eq!(body["id"], serde_json::json!(layer_id));
        assert_eq!(body["crs"], serde_json::json!([]));

        // the extent is in WGS 84 longitude/latitude, and covers South America
        let spatial = &body["extent"]["spatial"];
        assert_eq!(
            spatial["crs"], "http://www.opengis.net/def/crs/OGC/1.3/CRS84",
            "{body}"
        );
        let bbox: Vec<f64> = serde_json::from_value(spatial["bbox"][0].clone()).unwrap();
        let [west, south, east, north] = bbox[..] else {
            panic!("bbox should have four values: {bbox:?}");
        };
        assert!(
            (-180. ..=180.).contains(&west) && (-180. ..=180.).contains(&east),
            "{bbox:?}"
        );
        assert!(
            (-90. ..=90.).contains(&south) && (-90. ..=90.).contains(&north),
            "{bbox:?}"
        );
        assert!(
            west < -60. && east > -60. && south < -15. && north > -15.,
            "{bbox:?}"
        );
    }

    #[ge_context::test]
    async fn it_returns_ogc_collection_metadata(app_ctx: PostgresContext<NoTls>) {
        let server_url = "http://127.0.0.1:3030";
        let (session_id, data_connector_id, layer_id) = session_and_4326_layer_id(&app_ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;
        let status = res.status();
        let body = read_body_json(res).await;

        assert_eq!(status, 200, "{body}");

        assert_eq!(
            body,
            serde_json::json!({
                "id": layer_id,
                "title": format!("Raster Layer [{layer_id}]"),
                "description": format!("Raster collection generated from layer `{layer_id}`"),
                "attribution": "Sample Citation",
                "extent": {
                    "spatial": {
                        "bbox": [[-180.0, -90.0, 180.0, 90.0]],
                        "crs": "http://www.opengis.net/def/crs/EPSG/0/4326"
                    },
                    "temporal": {
                        "interval": [
                            ["2014-01-01T00:00:00Z", "2014-02-01T00:00:00Z"],
                            ["2014-02-01T00:00:00Z", "2014-03-01T00:00:00Z"],
                            ["2014-03-01T00:00:00Z", "2014-04-01T00:00:00Z"],
                            ["2014-04-01T00:00:00Z", "2014-05-01T00:00:00Z"],
                            ["2014-05-01T00:00:00Z", "2014-06-01T00:00:00Z"],
                            ["2014-06-01T00:00:00Z", "2014-07-01T00:00:00Z"]
                        ],
                        "trs": "http://www.opengis.net/def/uom/ISO-8601/0/Gregorian"
                    }
                },
                "crs": ["http://www.opengis.net/def/crs/EPSG/0/4326"],
                "itemType": "tile",
                "links": [
                    {
                        "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}"),
                        "rel": "self",
                        "type": "application/json"
                    },
                    {
                        "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}/map/tiles"),
                        "rel": MAP_TILESETS_REL,
                        "type": "application/json"
                    },
                    {
                        "href": format!("{server_url}/api/ogc/{data_connector_id}/{layer_id}/collections/{layer_id}/coverage/tiles"),
                        "rel": COVERAGE_TILESETS_REL,
                        "type": "application/json"
                    }
                ]
            })
        );
    }
}
