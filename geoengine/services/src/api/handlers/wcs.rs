use crate::api::model::processing_graphs::ProcessingGraphId;
use crate::util::extractors::Path;
use crate::util::server::AppState;
use crate::util::server::routes;
use crate::{
    api::ogc::{
        util::{OgcProtocol, OgcQueryExtractor, ogc_endpoint_url, typed_response},
        wcs::request::{DescribeCoverage, GetCapabilities, GetCoverage, WcsVersion},
    },
    config::{self},
    contexts::{ApplicationContext, SessionContext},
    error::{self, Error, Result},
    processing_graphs::{
        processing_graph::ProcessingGraphId as ServicesProcessingGraphId,
        registry::ProcessingGraphRegistry,
    },
    queries::{
        raster_grid::{RasterEncoding, RasterGridQuery, raster_grid},
        run_query,
    },
    util::server::{CacheControlHeader, request_timeout},
};
use axum::Router;
use axum::extract::{FromRequestParts, State};
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};
use geoengine_datatypes::{
    primitives::{AxisAlignedRectangle, BandSelection},
    raster::GridShape2D,
    spatial_reference::SpatialReference,
};
use geoengine_operators::engine::{InitializedRasterOperator, ProcessingGraphOperatorPath};
use serde::Deserialize;
use snafu::ensure;
use std::{str::FromStr, time::Duration};
use tracing::info;
use url::Url;
use utoipa::{
    IntoParams,
    openapi::{Ref, Required},
};

pub(crate) fn init_wcs_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(Router::new(),
        GET "/wcs/{processingGraph}" -> wcs_handler::<C>,
    )
}

#[derive(Debug, Deserialize)]
#[serde(tag = "request", rename_all = "PascalCase")]
pub enum WcsQueryParams {
    GetCapabilities(GetCapabilities),
    DescribeCoverage(DescribeCoverage),
    GetCoverage(GetCoverage),
}

/// manual implementation because derive macro does not support enums
/// Note, that WCS is not really OpenAPI compatible, so this is just an approximation to enable client generation
impl IntoParams for WcsQueryParams {
    fn into_params(
        _parameter_in_provider: impl Fn() -> Option<utoipa::openapi::path::ParameterIn>,
    ) -> Vec<utoipa::openapi::path::Parameter> {
        let pip = || Some(utoipa::openapi::path::ParameterIn::Query);

        let mut params = Vec::new();

        params.push(
            utoipa::openapi::path::ParameterBuilder::new()
                .name("request")
                .required(utoipa::openapi::Required::True)
                .parameter_in(pip().unwrap_or_default())
                .description(Some("type of WCS request"))
                .schema(Some(Ref::from_schema_name("WcsRequest")))
                .build(),
        );

        for mut p in GetCapabilities::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in DescribeCoverage::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in GetCoverage::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }

        // remove duplicate parameters
        params.sort_by(|a, b| a.name.cmp(&b.name));
        params.dedup_by(|a, b| a.name == b.name);

        params
    }
}

fn wcs_url(processing_graph: ServicesProcessingGraphId) -> Result<Url> {
    let web_config = crate::config::get_config_element::<crate::config::Web>()?;
    let base = web_config.api_url()?;

    ogc_endpoint_url(&base, OgcProtocol::Wcs, processing_graph)
}

/// OGC WCS endpoint
#[utoipa::path(
    tag = "OGC WCS",
    get,
    path = "/wcs/{processingGraph}",
    responses(
        (status = 200, description = "OK", content_type = "text/xml", body = String,
            // TODO: add example when utoipa supports more than just json examples
        )
    ),
    params(
        ("processingGraph" = ProcessingGraphId, description = "Processing graph id"),
        WcsQueryParams
    ),
    security(
        ("session_token" = [])
    )
)]

async fn wcs_handler<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    Path(processing_graph): Path<ProcessingGraphId>,
    OgcQueryExtractor(request): OgcQueryExtractor<WcsQueryParams>,
    session: C::Session,
) -> Result<Response> {
    let processing_graph: ServicesProcessingGraphId = processing_graph.into();
    let app_ctx = state.app_ctx;

    match request {
        WcsQueryParams::GetCapabilities(r) => {
            wcs_get_capabilities::<C>(processing_graph, r, session).await
        }
        WcsQueryParams::DescribeCoverage(r) => {
            wcs_describe_coverage::<C>(processing_graph, r, app_ctx, session).await
        }
        WcsQueryParams::GetCoverage(r) => {
            wcs_get_coverage::<C>(processing_graph, r, app_ctx, session).await
        }
    }
}

#[allow(
    clippy::unused_async, // the function signature of request handlers requires it
    clippy::no_effect_underscore_binding // need `_session` to quire authentication
)]
async fn wcs_get_capabilities<C: ApplicationContext>(
    processing_graph: ServicesProcessingGraphId,
    request: GetCapabilities,
    _session: C::Session,
) -> Result<Response> {
    info!("{request:?}");

    // TODO: processing graph bounding box
    // TODO: host schema file(?)
    // TODO: load ServiceIdentification and ServiceProvider from config

    let wcs_url = wcs_url(processing_graph)?;
    let mock = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
    <wcs:Capabilities version="1.1.1"
            xmlns:wcs="http://www.opengis.net/wcs/1.1.1"
            xmlns:xlink="http://www.w3.org/1999/xlink"
            xmlns:ogc="http://www.opengis.net/ogc"
            xmlns:ows="http://www.opengis.net/ows/1.1"
            xmlns:gml="http://www.opengis.net/gml"
            xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/wcs/1.1.1 {wcs_url}/schemas/wcs/1.1.1/wcsGetCapabilities.xsd" updateSequence="152">
            <ows:ServiceIdentification>
                <ows:Title>Web Coverage Service</ows:Title>
                <ows:ServiceType>WCS</ows:ServiceType>
                <ows:ServiceTypeVersion>1.1.1</ows:ServiceTypeVersion>
                <ows:Fees>NONE</ows:Fees>
                <ows:AccessConstraints>NONE</ows:AccessConstraints>
            </ows:ServiceIdentification>
            <ows:ServiceProvider>
                <ows:ProviderName>Provider Name</ows:ProviderName>
            </ows:ServiceProvider>
            <ows:OperationsMetadata>
                <ows:Operation name="GetCapabilities">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="{wcs_url}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
                <ows:Operation name="DescribeCoverage">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="{wcs_url}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
                <ows:Operation name="GetCoverage">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="{wcs_url}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
            </ows:OperationsMetadata>
            <wcs:Contents>
                <wcs:CoverageSummary>
                    <ows:Title>Processing Graph {processing_graph}</ows:Title>
                    <ows:WGS84BoundingBox>
                        <ows:LowerCorner>-180.0 -90.0</ows:LowerCorner>
                        <ows:UpperCorner>180.0 90.0</ows:UpperCorner>
                    </ows:WGS84BoundingBox>
                    <wcs:Identifier>{processing_graph}</wcs:Identifier>
                </wcs:CoverageSummary>
            </wcs:Contents>
    </wcs:Capabilities>"#
    );

    Ok(typed_response(&mime::TEXT_XML, mock))
}

#[allow(clippy::too_many_lines)]
async fn wcs_describe_coverage<C: ApplicationContext>(
    processing_graph: ServicesProcessingGraphId,
    request: DescribeCoverage,
    app_ctx: C,
    session: C::Session,
) -> Result<Response> {
    let endpoint = processing_graph;

    info!("{request:?}");

    let identifiers = ServicesProcessingGraphId::from_str(&request.identifiers)?;

    ensure!(
        endpoint == identifiers,
        error::WCSEndpointIdentifiersMissmatch {
            endpoint,
            identifiers
        }
    );

    // TODO: validate request (version)?

    let wcs_url = wcs_url(identifiers)?;

    let ctx = app_ctx.session_context(session);

    let processing_graph = ctx.db().load_processing_graph(&identifiers).await?;

    let exe_ctx = ctx.execution_context()?;

    let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

    let operator = processing_graph
        .operator
        .get_raster()?
        .initialize(processing_graph_operator_path_root, &exe_ctx)
        .await?;

    let result_descriptor = operator.result_descriptor();

    let spatial_grid_descriptor = result_descriptor.spatial_grid_descriptor();

    let spatial_reference: Option<SpatialReference> = result_descriptor.spatial_reference.into();
    let spatial_reference = spatial_reference.ok_or(error::Error::MissingSpatialReference)?;
    let spatial_reference_spec = app_ctx
        .spatial_reference_cache()
        .specification(spatial_reference.into())?;
    let spatial_ref_axis_order =
        spatial_reference_spec
            .axis_order
            .ok_or(Error::AxisOrderingNotKnownForSrs {
                srs_string: spatial_reference.srs_string(),
            })?;
    let bounds = spatial_grid_descriptor.spatial_partition();

    let [bbox_ll_0, bbox_ll_1] =
        spatial_ref_axis_order.xy_to_native_order([bounds.lower_left().x, bounds.lower_left().y]);
    let [bbox_ur_0, bbox_ur_1] =
        spatial_ref_axis_order.xy_to_native_order([bounds.upper_right().x, bounds.upper_right().y]);

    let GridShape2D { shape_array } = spatial_grid_descriptor.grid_shape();

    let [raster_size_0, raster_size_1] = spatial_ref_axis_order.xy_to_native_order(shape_array);

    let spatial_resolution = spatial_grid_descriptor.spatial_resolution();
    let pixel_size_x = spatial_resolution.x();
    let pixel_size_y = spatial_resolution.y();

    let band_0 = &result_descriptor.bands[0];

    let mock = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
    <wcs:CoverageDescriptions xmlns:wcs="http://www.opengis.net/wcs/1.1.1"
        xmlns:xlink="http://www.w3.org/1999/xlink"
        xmlns:ogc="http://www.opengis.net/ogc"
        xmlns:ows="http://www.opengis.net/ows/1.1"
        xmlns:gml="http://www.opengis.net/gml"
        xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/wcs/1.1.1 {wcs_url}/schemas/wcs/1.1.1/wcsDescribeCoverage.xsd">
        <wcs:CoverageDescription>
            <ows:Title>Processing Graph {processing_graph_id}</ows:Title>
            <wcs:Identifier>{processing_graph_id}</wcs:Identifier>
            <wcs:Domain>
                <wcs:SpatialDomain>
                    <ows:BoundingBox crs="urn:ogc:def:crs:{srs_authority}::{srs_code}" dimensions="2">
                        <ows:LowerCorner>{bbox_ll_0} {bbox_ll_1}</ows:LowerCorner>
                        <ows:UpperCorner>{bbox_ur_0} {bbox_ur_1}</ows:UpperCorner>
                    </ows:BoundingBox>
                    <ows:BoundingBox crs="urn:ogc:def:crs:OGC:1.3:CRS:imageCRS" dimensions="2">
                        <ows:LowerCorner>0 0</ows:LowerCorner>
                        <ows:UpperCorner>{raster_size_0} {raster_size_1}</ows:UpperCorner>
                    </ows:BoundingBox>
                    <wcs:GridCRS>
                        <wcs:GridBaseCRS>urn:ogc:def:crs:{srs_authority}::{srs_code}</wcs:GridBaseCRS>
                        <wcs:GridType>urn:ogc:def:method:WCS:1.1:2dGridIn2dCrs</wcs:GridType>
                        <wcs:GridOrigin>{origin_x} {origin_y}</wcs:GridOrigin>
                        <wcs:GridOffsets>{pixel_size_x} 0.0 0.0 {pixel_size_y}</wcs:GridOffsets>
                        <wcs:GridCS>urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS</wcs:GridCS>
                    </wcs:GridCRS>
                </wcs:SpatialDomain>
            </wcs:Domain>
            <wcs:Range>
                <wcs:Field>
                    <wcs:Identifier>contents</wcs:Identifier>
                    <wcs:Axis identifier="Bands">
                        <wcs:AvailableKeys>
                            <wcs:Key>{band_name}</wcs:Key>
                        </wcs:AvailableKeys>
                    </wcs:Axis>
                </wcs:Field>
            </wcs:Range>
            <wcs:SupportedCRS>{srs_authority}:{srs_code}</wcs:SupportedCRS>
            <wcs:SupportedFormat>image/tiff</wcs:SupportedFormat>
        </wcs:CoverageDescription>
    </wcs:CoverageDescriptions>"#,
        wcs_url = wcs_url,
        processing_graph_id = identifiers,
        srs_authority = spatial_reference.authority(),
        srs_code = spatial_reference.code(),
        origin_x = bounds.upper_left().x,
        origin_y = bounds.upper_left().y,
        bbox_ll_0 = bbox_ll_0,
        bbox_ll_1 = bbox_ll_1,
        bbox_ur_0 = bbox_ur_0,
        bbox_ur_1 = bbox_ur_1,
        band_name = band_0.name,
        pixel_size_y = -pixel_size_y, // TODO: use the "real" sign in the resolution?
        pixel_size_x = pixel_size_x
    );

    Ok(typed_response(&mime::TEXT_XML, mock))
}

#[allow(clippy::too_many_lines)]
async fn wcs_get_coverage<C: ApplicationContext>(
    processing_graph: ServicesProcessingGraphId,
    request: GetCoverage,
    app_ctx: C,
    session: C::Session,
) -> Result<Response> {
    let endpoint = processing_graph;

    info!("{request:?}");

    let identifier = ServicesProcessingGraphId::from_str(&request.identifier)?;

    ensure!(
        endpoint == identifier,
        error::WCSEndpointIdentifierMissmatch {
            endpoint,
            identifier
        }
    );

    ensure!(
        request.version == WcsVersion::V1_1_0 || request.version == WcsVersion::V1_1_1,
        error::WcsVersionNotSupported
    );

    let timeout = request_timeout(
        config::get_config_element::<config::Wcs>()?
            .request_timeout_seconds
            .map(Duration::from_secs),
    );

    // `spatial_ref` below ensures that the grid base CRS is the bbox CRS, so one axis order serves both
    let axis_order = app_ctx
        .spatial_reference_cache()
        .axis_order(request.bbox_spatial_reference())?;
    let bounds = request.spatial_partition(axis_order)?;
    let query = RasterGridQuery {
        processing_graph: identifier,
        crs: request.spatial_ref().map(Into::into)?,
        bounds,
        resolution: request.spatial_resolution(axis_order).transpose()?,
        origin: Some(bounds.upper_left()), // TODO: set none if not changed? But how to handle mapping to grid?
        time: request
            .time
            .map_or_else(config::default_time_from_config::<config::Wcs>, Into::into),
        bands: BandSelection::first(), // TODO: support multi bands in API and set the selection here
    };
    let no_data_value = request.nodatavalue;
    let encoding =
        move |_: &geoengine_operators::engine::RasterResultDescriptor| RasterEncoding::GeoTiff {
            no_data_value,
            band_order: None,
        };

    let ctx = app_ctx.session_context(session);
    let (bytes, cache_hint, computation_id) =
        run_query(&ctx, timeout, raster_grid(ctx.clone(), query, encoding)).await?;

    Ok((
        [
            cache_hint.cache_control(),
            (header::CONTENT_TYPE, HeaderValue::from_static("image/tiff")),
        ],
        computation_id,
        bytes,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use crate::util::tests::{Bearer, TestRequest, read_body};

    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::ge_context;
    use crate::users::UserAuth;
    use crate::util::tests::register_ndvi_processing_graph_helper;
    use crate::util::tests::{read_body_string, send_test_request};
    use axum::http::header;
    use geoengine_datatypes::raster::{TileSize, TilingSpecification};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::ImageFormat;
    use geoengine_datatypes::util::assert_image_equals_with_format;
    use tokio_postgres::NoTls;

    fn tiling_spec() -> TilingSpecification {
        TilingSpecification::new(TileSize::new_unchecked(600, 600))
    }

    #[ge_context::test]
    async fn get_capabilities(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, processing_graph_id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let params = &[
            ("service", "WCS"),
            ("request", "GetCapabilities"),
            ("version", "1.1.1"),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wcs/{}?{}",
                processing_graph_id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");
        let body = read_body_string(res).await;
        assert_eq!(
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
    <wcs:Capabilities version="1.1.1"
            xmlns:wcs="http://www.opengis.net/wcs/1.1.1"
            xmlns:xlink="http://www.w3.org/1999/xlink"
            xmlns:ogc="http://www.opengis.net/ogc"
            xmlns:ows="http://www.opengis.net/ows/1.1"
            xmlns:gml="http://www.opengis.net/gml"
            xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/wcs/1.1.1 http://127.0.0.1:3030/api/wcs/{processing_graph_id}/schemas/wcs/1.1.1/wcsGetCapabilities.xsd" updateSequence="152">
            <ows:ServiceIdentification>
                <ows:Title>Web Coverage Service</ows:Title>
                <ows:ServiceType>WCS</ows:ServiceType>
                <ows:ServiceTypeVersion>1.1.1</ows:ServiceTypeVersion>
                <ows:Fees>NONE</ows:Fees>
                <ows:AccessConstraints>NONE</ows:AccessConstraints>
            </ows:ServiceIdentification>
            <ows:ServiceProvider>
                <ows:ProviderName>Provider Name</ows:ProviderName>
            </ows:ServiceProvider>
            <ows:OperationsMetadata>
                <ows:Operation name="GetCapabilities">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="http://127.0.0.1:3030/api/wcs/{processing_graph_id}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
                <ows:Operation name="DescribeCoverage">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="http://127.0.0.1:3030/api/wcs/{processing_graph_id}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
                <ows:Operation name="GetCoverage">
                    <ows:DCP>
                        <ows:HTTP>
                                <ows:Get xlink:href="http://127.0.0.1:3030/api/wcs/{processing_graph_id}?"/>
                        </ows:HTTP>
                    </ows:DCP>
                </ows:Operation>
            </ows:OperationsMetadata>
            <wcs:Contents>
                <wcs:CoverageSummary>
                    <ows:Title>Processing Graph {processing_graph_id}</ows:Title>
                    <ows:WGS84BoundingBox>
                        <ows:LowerCorner>-180.0 -90.0</ows:LowerCorner>
                        <ows:UpperCorner>180.0 90.0</ows:UpperCorner>
                    </ows:WGS84BoundingBox>
                    <wcs:Identifier>{processing_graph_id}</wcs:Identifier>
                </wcs:CoverageSummary>
            </wcs:Contents>
    </wcs:Capabilities>"#
            ),
            body
        );
    }

    #[ge_context::test]
    async fn describe_coverage(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, processing_graph_id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let params = &[
            ("service", "WCS"),
            ("request", "DescribeCoverage"),
            ("version", "1.1.1"),
            ("identifiers", &processing_graph_id.to_string()),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wcs/{}?{}",
                processing_graph_id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");
        let body = read_body_string(res).await;
        assert_eq!(
            format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
    <wcs:CoverageDescriptions xmlns:wcs="http://www.opengis.net/wcs/1.1.1"
        xmlns:xlink="http://www.w3.org/1999/xlink"
        xmlns:ogc="http://www.opengis.net/ogc"
        xmlns:ows="http://www.opengis.net/ows/1.1"
        xmlns:gml="http://www.opengis.net/gml"
        xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/wcs/1.1.1 http://127.0.0.1:3030/api/wcs/{processing_graph_id}/schemas/wcs/1.1.1/wcsDescribeCoverage.xsd">
        <wcs:CoverageDescription>
            <ows:Title>Processing Graph {processing_graph_id}</ows:Title>
            <wcs:Identifier>{processing_graph_id}</wcs:Identifier>
            <wcs:Domain>
                <wcs:SpatialDomain>
                    <ows:BoundingBox crs="urn:ogc:def:crs:EPSG::4326" dimensions="2">
                        <ows:LowerCorner>-90 -180</ows:LowerCorner>
                        <ows:UpperCorner>90 180</ows:UpperCorner>
                    </ows:BoundingBox>
                    <ows:BoundingBox crs="urn:ogc:def:crs:OGC:1.3:CRS:imageCRS" dimensions="2">
                        <ows:LowerCorner>0 0</ows:LowerCorner>
                        <ows:UpperCorner>3600 1800</ows:UpperCorner>
                    </ows:BoundingBox>
                    <wcs:GridCRS>
                        <wcs:GridBaseCRS>urn:ogc:def:crs:EPSG::4326</wcs:GridBaseCRS>
                        <wcs:GridType>urn:ogc:def:method:WCS:1.1:2dGridIn2dCrs</wcs:GridType>
                        <wcs:GridOrigin>-180 90</wcs:GridOrigin>
                        <wcs:GridOffsets>0.1 0.0 0.0 -0.1</wcs:GridOffsets>
                        <wcs:GridCS>urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS</wcs:GridCS>
                    </wcs:GridCRS>
                </wcs:SpatialDomain>
            </wcs:Domain>
            <wcs:Range>
                <wcs:Field>
                    <wcs:Identifier>contents</wcs:Identifier>
                    <wcs:Axis identifier="Bands">
                        <wcs:AvailableKeys>
                            <wcs:Key>ndvi</wcs:Key>
                        </wcs:AvailableKeys>
                    </wcs:Axis>
                </wcs:Field>
            </wcs:Range>
            <wcs:SupportedCRS>EPSG:4326</wcs:SupportedCRS>
            <wcs:SupportedFormat>image/tiff</wcs:SupportedFormat>
        </wcs:CoverageDescription>
    </wcs:CoverageDescriptions>"#
            ),
            body
        );
    }

    // TODO: add get_coverage with masked band

    #[ge_context::test(tiling_spec = "tiling_spec")]
    async fn get_coverage_with_nodatavalue(app_ctx: PostgresContext<NoTls>) {
        // override the pixel size since this test was designed for 600 x 600 pixel tiles

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let params = &[
            ("service", "WCS"),
            ("request", "GetCoverage"),
            ("version", "1.1.1"),
            ("identifier", &id.to_string()),
            ("boundingbox", "20,-10,80,50,urn:ogc:def:crs:EPSG::4326"),
            ("format", "image/tiff"),
            ("gridbasecrs", "urn:ogc:def:crs:EPSG::4326"),
            ("gridcs", "urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS"),
            ("gridtype", "urn:ogc:def:method:WCS:1.1:2dSimpleGrid"),
            ("gridorigin", "80,-10"),
            ("gridoffsets", "0.1,0.1"),
            ("time", "2014-01-01T00:00:00.0Z"),
            ("nodatavalue", "0.0"),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wcs/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");
        assert_image_equals_with_format(
            test_data!("raster/geotiff_from_stream_compressed.tiff"),
            read_body(res).await.as_ref(),
            ImageFormat::Tiff,
        );
    }

    /// The NDVI read in tiles of 2048 gives the coverage of the NDVI in tiles of 512, at its own
    /// resolution, where no `Warp` re-tiles it.
    #[ge_context::test]
    async fn it_gets_the_coverage_of_a_dataset_of_another_tile_size_like_of_the_service_tile_size(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::processing_graphs::processing_graph::ProcessingGraph;
        use crate::processing_graphs::registry::ProcessingGraphRegistry;
        use crate::util::tests::{add_ndvi_to_datasets_with_tile_size, admin_login};
        use geoengine_operators::engine::{RasterOperator, TypedOperator};
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};
        use std::io::Write;

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let mut coverages = vec![];
        for size in [512, 2048] {
            let (_, data) =
                add_ndvi_to_datasets_with_tile_size(&app_ctx, TileSize::new_unchecked(size, size))
                    .await;
            let id = ctx
                .db()
                .register_processing_graph(ProcessingGraph {
                    operator: TypedOperator::Raster(
                        GdalSource {
                            params: GdalSourceParameters::new(data),
                        }
                        .typed(),
                    ),
                })
                .await
                .unwrap();
            let params = &[
                ("service", "WCS"),
                ("request", "GetCoverage"),
                ("version", "1.1.1"),
                ("identifier", &id.to_string()),
                ("boundingbox", "20,-10,80,50,urn:ogc:def:crs:EPSG::4326"),
                ("format", "image/tiff"),
                ("gridbasecrs", "urn:ogc:def:crs:EPSG::4326"),
                ("gridcs", "urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS"),
                ("gridtype", "urn:ogc:def:method:WCS:1.1:2dSimpleGrid"),
                ("gridorigin", "80,-10"),
                ("gridoffsets", "0.1,0.1"),
                ("time", "2014-04-01T00:00:00.0Z"),
                ("nodatavalue", "0.0"),
            ];
            let req = test::TestRequest::get()
                .uri(&format!(
                    "/wcs/{id}?{}",
                    serde_urlencoded::to_string(params).unwrap()
                ))
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
            let res = send_test_request(req, app_ctx.clone()).await;
            assert_eq!(res.status(), 200, "{:?}", res.response());
            coverages.push(test::read_body(res).await);
        }

        assert!(
            geoengine_datatypes::util::image_has_data(&coverages[0], ImageFormat::Tiff),
            "the coverage of 512 has no data"
        );
        let mut expected = tempfile::NamedTempFile::new().unwrap();
        expected.write_all(&coverages[0]).unwrap();
        assert_image_equals_with_format(expected.path(), &coverages[1], ImageFormat::Tiff);
    }

    /// The NDVI with tiles starting at its corner, or 6 pixels off it, gives the coverage of the
    /// NDVI without, at its own resolution and on the overview level 2× coarser.
    #[ge_context::test]
    async fn it_gets_the_coverage_of_a_dataset_with_a_tile_origin_like_without(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::processing_graphs::processing_graph::ProcessingGraph;
        use crate::processing_graphs::registry::ProcessingGraphRegistry;
        use crate::util::tests::{add_ndvi_meta_data_to_datasets, admin_login};
        use geoengine_datatypes::primitives::Coordinate2D;
        use geoengine_operators::engine::{RasterOperator, TypedOperator};
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};
        use geoengine_operators::util::gdal::create_ndvi_meta_data;
        use std::io::Write;

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let mut ids = vec![];
        for (name, tile_origin) in [
            ("NDVI_plain", None),
            ("NDVI_anchored", Some(Coordinate2D::new(-180., 90.))),
            ("NDVI_off", Some(Coordinate2D::new(-179.4, 89.4))),
        ] {
            let mut meta_data = create_ndvi_meta_data();
            meta_data.tile_origin = tile_origin;
            let (_, data) = add_ndvi_meta_data_to_datasets(&app_ctx, name, meta_data).await;
            ids.push(
                ctx.db()
                    .register_processing_graph(ProcessingGraph {
                        operator: TypedOperator::Raster(
                            GdalSource {
                                params: GdalSourceParameters::new(data),
                            }
                            .typed(),
                        ),
                    })
                    .await
                    .unwrap(),
            );
        }

        for offsets in ["0.1,0.1", "0.2,0.2"] {
            let mut coverages = vec![];
            for id in &ids {
                let params = &[
                    ("service", "WCS"),
                    ("request", "GetCoverage"),
                    ("version", "1.1.1"),
                    ("identifier", &id.to_string()),
                    ("boundingbox", "20,-10,80,50,urn:ogc:def:crs:EPSG::4326"),
                    ("format", "image/tiff"),
                    ("gridbasecrs", "urn:ogc:def:crs:EPSG::4326"),
                    ("gridcs", "urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS"),
                    ("gridtype", "urn:ogc:def:method:WCS:1.1:2dSimpleGrid"),
                    ("gridorigin", "80,-10"),
                    ("gridoffsets", offsets),
                    ("time", "2014-04-01T00:00:00.0Z"),
                    ("nodatavalue", "0.0"),
                ];
                let req = test::TestRequest::get()
                    .uri(&format!(
                        "/wcs/{id}?{}",
                        serde_urlencoded::to_string(params).unwrap()
                    ))
                    .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
                let res = send_test_request(req, app_ctx.clone()).await;
                assert_eq!(res.status(), 200, "{offsets}");
                coverages.push(test::read_body(res).await);
            }

            assert!(
                geoengine_datatypes::util::image_has_data(&coverages[0], ImageFormat::Tiff),
                "{offsets}"
            );
            let mut expected = tempfile::NamedTempFile::new().unwrap();
            expected.write_all(&coverages[0]).unwrap();
            for coverage in &coverages[1..] {
                assert_image_equals_with_format(expected.path(), coverage, ImageFormat::Tiff);
            }
        }
    }

    /// The limit counts the pixels inside the query over all time steps, not the tiles, so tiles
    /// of 4096 do not get 64 times the pixels of tiles of 512.
    #[ge_context::test]
    async fn it_limits_the_pixels_of_a_coverage_over_time_steps(app_ctx: PostgresContext<NoTls>) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::processing_graphs::processing_graph::ProcessingGraph;
        use crate::processing_graphs::registry::ProcessingGraphRegistry;
        use crate::util::tests::{add_ndvi_to_datasets_with_tile_size, admin_login};
        use geoengine_operators::engine::{RasterOperator, TypedOperator};
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());
        let (_, data) =
            add_ndvi_to_datasets_with_tile_size(&app_ctx, TileSize::new_unchecked(4096, 4096))
                .await;
        let id = ctx
            .db()
            .register_processing_graph(ProcessingGraph {
                operator: TypedOperator::Raster(
                    GdalSource {
                        params: GdalSourceParameters::new(data),
                    }
                    .typed(),
                ),
            })
            .await
            .unwrap();

        // 800 × 800 pixels are within the limit of four tiles of 512 × 512, two time steps are not
        for (time, within_limit) in [
            ("2014-04-01T00:00:00.0Z", true),
            ("2014-04-01T00:00:00.0Z/2014-06-01T00:00:00.0Z", false),
        ] {
            let params = &[
                ("service", "WCS"),
                ("request", "GetCoverage"),
                ("version", "1.1.1"),
                ("identifier", &id.to_string()),
                ("boundingbox", "10,-10,90,70,urn:ogc:def:crs:EPSG::4326"),
                ("format", "image/tiff"),
                ("gridbasecrs", "urn:ogc:def:crs:EPSG::4326"),
                ("gridcs", "urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS"),
                ("gridtype", "urn:ogc:def:method:WCS:1.1:2dSimpleGrid"),
                ("gridorigin", "90,-10"),
                ("gridoffsets", "0.1,0.1"),
                ("time", time),
                ("nodatavalue", "0.0"),
            ];
            let req = test::TestRequest::get()
                .uri(&format!(
                    "/wcs/{id}?{}",
                    serde_urlencoded::to_string(params).unwrap()
                ))
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
            let res = send_test_request(req, app_ctx.clone()).await;
            assert_eq!(
                res.status().is_success(),
                within_limit,
                "{time}: {:?}",
                res.response()
            );
            if !within_limit {
                let body = read_body_string(res).await;
                assert!(body.contains("limit of"), "{time}: {body}");
            }
        }
    }

    #[ge_context::test(tiling_spec = "tiling_spec")]
    async fn it_sets_cache_control_header(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let params = &[
            ("service", "WCS"),
            ("request", "GetCoverage"),
            ("version", "1.1.1"),
            ("identifier", &id.to_string()),
            ("boundingbox", "20,-10,80,50,urn:ogc:def:crs:EPSG::4326"),
            ("format", "image/tiff"),
            ("gridbasecrs", "urn:ogc:def:crs:EPSG::4326"),
            ("gridcs", "urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS"),
            ("gridtype", "urn:ogc:def:method:WCS:1.1:2dSimpleGrid"),
            ("gridorigin", "80,-10"),
            ("gridoffsets", "0.1,0.1"),
            ("time", "2014-01-01T00:00:00.0Z"),
            ("nodatavalue", "0.0"),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wcs/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");
        assert_eq!(
            res.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-cache"
        );
    }
}
