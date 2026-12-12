use crate::api::model::processing_graphs::ProcessingGraphId;
use crate::{
    api::{
        model::{
            datatypes::{RasterColorizer, SpatialReference, SpatialReferenceOption},
            responses::ErrorResponse,
        },
        ogc::{
            util::{OgcProtocol, OgcQueryExtractor, ogc_endpoint_url},
            wms::request::{
                GetCapabilities, GetFeatureInfo, GetLegendGraphic, GetMap, GetMapExceptionFormat,
                GetStyles,
            },
        },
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
    quota::ComputationId,
    util::server::{CacheControlHeader, connection_closed, not_implemented_handler},
};
use actix_web::{FromRequest, HttpRequest, HttpResponse, web};
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, BandSelection, CacheHint, SpatialPartition2D, SpatialResolution,
};
use geoengine_operators::engine::ProcessingGraphOperatorPath;
use reqwest::Url;
use serde::Deserialize;
use snafu::ensure;
use std::{str::FromStr, time::Duration};
use utoipa::{
    IntoParams,
    openapi::{Ref, Required},
};

pub(crate) fn init_wms_routes<C>(cfg: &mut web::ServiceConfig)
where
    C: ApplicationContext,
    C::Session: FromRequest,
{
    cfg.service(web::resource("/wms/{processingGraph}").route(web::get().to(wms_handler::<C>)));
}

#[derive(Debug, Deserialize)]
#[serde(tag = "request", rename_all = "PascalCase")]
#[allow(clippy::large_enum_variant, clippy::enum_variant_names)]
pub enum WmsQueryParams {
    GetCapabilities(GetCapabilities),
    GetMap(GetMap),
    GetFeatureInfo(GetFeatureInfo),
    GetStyles(GetStyles),
    GetLegendGraphic(GetLegendGraphic),
}

/// manual implementation because derive macro does not support enums
/// Note, that WMS is not really OpenAPI compatible, so this is just an approximation to enable client generation
impl IntoParams for WmsQueryParams {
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
                .description(Some("type of WMS request"))
                .schema(Some(Ref::from_schema_name("WmsRequest")))
                .build(),
        );

        for mut p in GetCapabilities::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in GetMap::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in GetFeatureInfo::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in GetStyles::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }
        for mut p in GetLegendGraphic::into_params(pip) {
            p.required = Required::False;
            params.push(p);
        }

        // remove duplicate parameters
        params.sort_by(|a, b| a.name.cmp(&b.name));
        params.dedup_by(|a, b| a.name == b.name);

        params
    }
}

/// OGC WMS endpoint
#[utoipa::path(
    tag = "OGC WMS",
    get,
    path = "/wms/{processingGraph}",
    responses(
        (status = 200, description = "OK", content_type = "text/xml", body = String,
            // TODO: add example when utoipa supports more than just json examples
            // example = r#"<WMS_Capabilities 
            // xmlns="http://www.opengis.net/wms" 
            // xmlns:sld="http://www.opengis.net/sld" 
            // xmlns:xlink="http://www.w3.org/1999/xlink" 
            // xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" version="1.3.0" xsi:schemaLocation="http://www.opengis.net/wms http://schemas.opengis.net/wms/1.3.0/capabilities_1_3_0.xsd http://www.opengis.net/sld http://schemas.opengis.net/sld/1.1.0/sld_capabilities.xsd">
            // <Service>
            //   <Name>WMS</Name>
            //   <Title>Geo Engine WMS</Title>
            //   <OnlineResource 
            //     xmlns:xlink="http://www.w3.org/1999/xlink" xlink:href="http://127.0.0.1:3030/api/wms/b709b27b-dea5-5a27-a074-ae3366c49498"/>
            //   </Service>
            //   <Capability>
            //     <Request>
            //       <GetCapabilities>
            //         <Format>text/xml</Format>
            //         <DCPType>
            //           <HTTP>
            //             <Get>
            //               <OnlineResource xlink:href="http://127.0.0.1:3030/api/wms/b709b27b-dea5-5a27-a074-ae3366c49498"/>
            //             </Get>
            //           </HTTP>
            //         </DCPType>
            //       </GetCapabilities>
            //       <GetMap>
            //         <Format>image/png</Format>
            //         <DCPType>
            //           <HTTP>
            //             <Get>
            //               <OnlineResource xlink:href="http://127.0.0.1:3030/api/wms/b709b27b-dea5-5a27-a074-ae3366c49498"/>
            //             </Get>
            //           </HTTP>
            //         </DCPType>
            //       </GetMap>
            //     </Request>
            //     <Exception>
            //       <Format>XML</Format>
            //     </Exception>
            //     <Layer queryable="1">
            //       <Name>b709b27b-dea5-5a27-a074-ae3366c49498</Name>
            //       <Title>Processing Graph b709b27b-dea5-5a27-a074-ae3366c49498</Title>
            //       <CRS>EPSG:3857</CRS>
            //       <EX_GeographicBoundingBox>
            //         <westBoundLongitude>-180</westBoundLongitude>
            //         <eastBoundLongitude>180</eastBoundLongitude>
            //         <southBoundLatitude>-90</southBoundLatitude>
            //         <northBoundLatitude>90</northBoundLatitude>
            //       </EX_GeographicBoundingBox>
            //       <BoundingBox CRS="EPSG:4326" minx="-90.0" miny="-180.0" maxx="90.0" maxy="180.0"/>
            //     </Layer>
            //   </Capability>
            // </WMS_Capabilities>"#
        ),
        (status = 200, response = crate::api::model::responses::PngResponse),
    ),
    params(
        ("processingGraph" = ProcessingGraphId, description = "Processing graph id"),
        WmsQueryParams
    ),
    security(
        ("session_token" = [])
    )
)]
async fn wms_handler<C>(
    req: HttpRequest,
    processing_graph: web::Path<ProcessingGraphId>,
    request: OgcQueryExtractor<WmsQueryParams>,
    app_ctx: web::Data<C>,
    session: C::Session,
) -> Result<HttpResponse>
where
    C: ApplicationContext,
{
    match request.into_inner() {
        WmsQueryParams::GetCapabilities(_) => {
            wms_get_capabilities(processing_graph.into_inner().into(), app_ctx, session).await
        }
        WmsQueryParams::GetMap(get_map) => {
            wms_get_map(
                req,
                processing_graph.into_inner().into(),
                get_map,
                app_ctx,
                session,
            )
            .await
        }
        WmsQueryParams::GetFeatureInfo(_)
        | WmsQueryParams::GetStyles(_)
        | WmsQueryParams::GetLegendGraphic(_) => Ok(not_implemented_handler().await),
    }
}

async fn wms_get_capabilities<C>(
    processing_graph_id: ServicesProcessingGraphId,
    app_ctx: web::Data<C>,
    session: C::Session,
) -> Result<HttpResponse>
where
    C: ApplicationContext,
{
    let wms_url = wms_url(processing_graph_id)?;

    let ctx = app_ctx.session_context(session);

    let processing_graph = ctx.db().load_processing_graph(&processing_graph_id).await?;

    let exe_ctx = ctx.execution_context()?;
    let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

    let operator = processing_graph
        .operator
        .get_raster()?
        .initialize(processing_graph_operator_path_root, &exe_ctx)
        .await?;

    let result_descriptor = operator.result_descriptor();

    let spatial_reference: SpatialReferenceOption = result_descriptor.spatial_reference.into();
    let spatial_reference: Option<SpatialReference> = spatial_reference.into();
    let spatial_reference = spatial_reference.ok_or(error::Error::MissingSpatialReference)?;

    let response = format!(
        r#"<WMS_Capabilities xmlns="http://www.opengis.net/wms" xmlns:sld="http://www.opengis.net/sld" xmlns:xlink="http://www.w3.org/1999/xlink" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" version="1.3.0" xsi:schemaLocation="http://www.opengis.net/wms http://schemas.opengis.net/wms/1.3.0/capabilities_1_3_0.xsd http://www.opengis.net/sld http://schemas.opengis.net/sld/1.1.0/sld_capabilities.xsd">
    <Service>
        <Name>WMS</Name>
        <Title>Geo Engine WMS</Title>
        <OnlineResource xmlns:xlink="http://www.w3.org/1999/xlink" xlink:href="{wms_url}"/>
    </Service>
    <Capability>
        <Request>
            <GetCapabilities>
                <Format>text/xml</Format>
                <DCPType>
                    <HTTP>
                        <Get>
                            <OnlineResource xlink:href="{wms_url}"/>
                        </Get>
                    </HTTP>
                </DCPType>
            </GetCapabilities>
            <GetMap>
                <Format>image/png</Format>
                <DCPType>
                    <HTTP>
                        <Get>
                            <OnlineResource xlink:href="{wms_url}"/>
                        </Get>
                    </HTTP>
                </DCPType>
            </GetMap>
        </Request>
        <Exception>
            <Format>XML</Format>
            <Format>JSON</Format>
        </Exception>
        <Layer queryable="1">
            <Name>{processing_graph}</Name>
            <Title>Processing Graph {processing_graph}</Title>
            <CRS>{srs_authority}:{srs_code}</CRS>
            <EX_GeographicBoundingBox>
                <westBoundLongitude>-180</westBoundLongitude>
                <eastBoundLongitude>180</eastBoundLongitude>
                <southBoundLatitude>-90</southBoundLatitude>
                <northBoundLatitude>90</northBoundLatitude>
            </EX_GeographicBoundingBox>
            <BoundingBox CRS="EPSG:4326" minx="-90.0" miny="-180.0" maxx="90.0" maxy="180.0"/>
        </Layer>
    </Capability>
</WMS_Capabilities>"#,
        wms_url = wms_url,
        processing_graph = processing_graph_id,
        srs_authority = spatial_reference.authority(),
        srs_code = spatial_reference.code()
    );

    Ok(HttpResponse::Ok()
        .content_type(mime::TEXT_XML)
        .body(response))
}

fn wms_url(processing_graph: ServicesProcessingGraphId) -> Result<Url> {
    let web_config = crate::config::get_config_element::<crate::config::Web>()?;
    let base = web_config.api_url()?;

    ogc_endpoint_url(&base, OgcProtocol::Wms, processing_graph)
}

#[allow(clippy::too_many_lines)]
async fn wms_get_map<C: ApplicationContext>(
    req: HttpRequest,
    processing_graph: ServicesProcessingGraphId,
    request: GetMap,
    app_ctx: web::Data<C>,
    session: C::Session,
) -> Result<HttpResponse> {
    async fn compute_result<C: ApplicationContext>(
        req: HttpRequest,
        processing_graph: ServicesProcessingGraphId,
        request: &GetMap,
        app_ctx: web::Data<C>,
        session: C::Session,
    ) -> Result<(Vec<u8>, CacheHint, ComputationId)> {
        let endpoint = processing_graph;
        let layer = ServicesProcessingGraphId::from_str(&request.layers)?;

        ensure!(
            endpoint == layer,
            error::WMSEndpointLayerMissmatch { endpoint, layer }
        );

        let config::Wms {
            max_image_width,
            max_image_height,
            request_timeout_seconds,
            ..
        } = config::get_config_element::<config::Wms>()?;
        ensure!(
            request.width > 0
                && request.height > 0
                && request.width <= max_image_width
                && request.height <= max_image_height,
            error::WMSInvalidImageSize {
                width: request.width,
                height: request.height,
                max_width: max_image_width,
                max_height: max_image_height,
            }
        );

        let conn_closed = connection_closed(&req, request_timeout_seconds.map(Duration::from_secs));

        let crs = request.crs.ok_or(error::Error::MissingSpatialReference)?;
        let bounds: SpatialPartition2D = request
            .bbox
            .bounds(crs, app_ctx.spatial_reference_cache())?;
        let resolution = SpatialResolution::new(
            (bounds.size_x() / f64::from(request.width)).abs(),
            (bounds.size_y() / f64::from(request.height)).abs(),
        )?;

        let colorizer = raster_colorizer_from_style(&request.styles)?;
        let bands = colorizer.as_ref().map_or_else(
            // TODO: move this to a method of RasterColorizer
            || Ok(BandSelection::new_single(0)),
            |colorizer| RasterColorizer::band_selection(colorizer).try_into(),
        )?;
        let ctx = app_ctx.session_context(session);
        let colorizer: Option<geoengine_datatypes::operations::image::RasterColorizer> =
            colorizer.map(Into::into);

        let query = RasterGridQuery {
            processing_graph: layer,
            crs: crs.into(),
            bounds,
            resolution: Some(resolution),
            origin: None, // this needs to be `None`` to avoid moving the data origin to a png pixel origin. Since the WMS requests are not consistent with their origins using them distortes the results more then it helps.
            time: request
                .time
                .map_or_else(config::default_time_from_config::<config::Wms>, Into::into),
            bands,
        };
        // without a style, the default colorizer for the data of band 0, from the same
        // initialization of the processing graph as the map
        let (width, height) = (request.width, request.height);
        let encoding =
            move |result_descriptor: &geoengine_operators::engine::RasterResultDescriptor| {
                RasterEncoding::Png {
                    width,
                    height,
                    colorizer: colorizer.unwrap_or_else(|| {
                        geoengine_operators::util::raster_stream_to_png::default_raster_colorizer(
                            result_descriptor,
                        )
                    }),
                }
            };

        run_query(&ctx, conn_closed, raster_grid(ctx.clone(), query, encoding)).await
    }

    match compute_result(req, processing_graph, &request, app_ctx, session).await {
        Ok((image_bytes, cache_hint, computation_id)) => Ok(HttpResponse::Ok()
            .content_type(mime::IMAGE_PNG)
            .append_header(cache_hint.cache_control_header())
            .append_header(computation_id)
            .body(image_bytes)),
        Err(error) => Ok(handle_wms_error(request.exceptions, &error)),
    }
}

fn handle_wms_error(
    exception_format: Option<GetMapExceptionFormat>,
    error: &Error,
) -> HttpResponse {
    let exception_format = exception_format.unwrap_or(GetMapExceptionFormat::Xml);

    match exception_format {
        GetMapExceptionFormat::Xml => {
            let body = format!(
                r#"
<?xml version="1.0" encoding="UTF-8"?>
    <ServiceExceptionReport version="1.3.0" xmlns="http://www.opengis.net/ogc" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/ogc https://cdc.dwd.de/geoserver/schemas/wms/1.3.0/exceptions_1_3_0.xsd">
    <ServiceException>
        {error}
    </ServiceException>
</ServiceExceptionReport>"#
            );

            HttpResponse::Ok().content_type(mime::TEXT_XML).body(body)
        }
        GetMapExceptionFormat::Json => {
            HttpResponse::Ok().json(ErrorResponse::from_service_error(error))
        }
    }
}

fn raster_colorizer_from_style(styles: &str) -> Result<Option<RasterColorizer>> {
    match styles.strip_prefix("custom:") {
        None => Ok(None),
        Some(suffix) => serde_json::from_str(suffix).map_err(error::Error::from),
    }
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::{
        primitives::{BandSelection, RasterQueryRectangle},
        util::Identifier,
    };
    use geoengine_operators::util::raster_stream_to_png::raster_stream_to_png_bytes;

    use super::*;
    use crate::api::model::datatypes::MultiBandRasterColorizer;
    use crate::api::model::datatypes::SingleBandRasterColorizer;
    use crate::api::model::responses::ErrorResponse;
    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::datasets::DatasetName;
    use crate::datasets::listing::DatasetProvider;
    use crate::datasets::storage::DatasetStore;
    use crate::ge_context;
    use crate::processing_graphs::processing_graph::ProcessingGraph;
    use crate::processing_graphs::registry::ProcessingGraphRegistry;
    use crate::users::UserAuth;
    use crate::util::tests::{
        add_land_cover_to_datasets, admin_login, check_allowed_http_methods, read_body_string,
        register_ndvi_processing_graph_helper,
        register_ndvi_processing_graph_helper_with_cache_ttl,
        register_ne2_multiband_processing_graph, send_test_request,
    };
    use actix_http::header::{self, CONTENT_TYPE};
    use actix_web::dev::ServiceResponse;
    use actix_web::http::Method;
    use actix_web_httpauth::headers::authorization::Bearer;
    use geoengine_datatypes::operations::image::{Colorizer, RgbaColor};
    use geoengine_datatypes::primitives::CacheTtlSeconds;
    use geoengine_datatypes::raster::{GridBoundingBox2D, TileSize, TilingSpecification};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::assert_image_equals;
    use geoengine_operators::engine::RasterOperator;
    use geoengine_operators::engine::{ExecutionContext, RasterQueryProcessor};
    use geoengine_operators::source::GdalSourceProcessor;
    use geoengine_operators::util::gdal::create_ndvi_meta_data;
    use std::convert::TryInto;
    use tokio_postgres::NoTls;
    use xml::ParserConfig;

    async fn test_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
        path: Option<&str>,
    ) -> ServiceResponse {
        let path = path.map(ToString::to_string);

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();

        let req = actix_web::test::TestRequest::default()
            .method(method)
            .uri(&path.unwrap_or("/wms/df756642-c5a3-4d72-8ad7-629d312ae993?request=GetMap&service=WMS&version=1.3.0&layers=df756642-c5a3-4d72-8ad7-629d312ae993&bbox=1,2,3,4&width=100&height=100&crs=EPSG:4326&styles=ssss&format=image/png".to_string()))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn test_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| test_test_helper(app_ctx.clone(), method, None),
            &[Method::GET],
        )
        .await;
    }

    #[ge_context::test]
    async fn test_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let res = test_test_helper(
            app_ctx,
            Method::GET,
            Some("/wms/df756642-c5a3-4d72-8ad7-629d312ae993?service=WMS&request=GetMap&version=1.3.0&bbox=1,2,3,4&width=100&height=100&crs=EPSG:4326&styles=ssss&format=image/png"),
        ).await;

        ErrorResponse::assert(
            res,
            400,
            "UnableToParseQueryString",
            "Unable to parse query string: missing field `layers`",
        )
        .await;
    }

    #[ge_context::test]
    async fn test_invalid_fields(app_ctx: PostgresContext<NoTls>) {
        let res = test_test_helper(
            app_ctx,
            Method::GET,
            Some("/wms/df756642-c5a3-4d72-8ad7-629d312ae993?request=GetMap&service=WMS&version=1.3.0&layers=df756642-c5a3-4d72-8ad7-629d312ae993&bbox=1,2,3,4&width=XYZ&height=100&crs=EPSG:4326&styles=ssss&format=image/png"),
        ).await;

        ErrorResponse::assert(
            res,
            400,
            "UnableToParseQueryString",
            "Unable to parse query string: could not parse string",
        )
        .await;
    }

    async fn get_capabilities_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
    ) -> ServiceResponse {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::with_uri(&format!(
            "/wms/{id}?request=GetCapabilities&service=WMS"
        ))
        .method(method)
        .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let response = send_test_request(req, app_ctx).await;

        // remove NDVI to allow calling this method again
        ctx.db()
            .delete_dataset(
                ctx.db()
                    .resolve_dataset_name_to_id(&DatasetName::new(None, "NDVI"))
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .await
            .unwrap();

        response
    }

    #[ge_context::test]
    async fn test_get_capabilities(app_ctx: PostgresContext<NoTls>) {
        let res = get_capabilities_test_helper(app_ctx, Method::GET).await;

        assert_eq!(res.status(), 200);

        // TODO: validate against schema
        let body = actix_web::test::read_body(res).await;
        let reader = ParserConfig::default().create_reader(body.as_ref());

        for event in reader {
            assert!(event.is_ok());
        }
    }

    #[ge_context::test]
    async fn get_capabilities_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| get_capabilities_test_helper(app_ctx.clone(), method),
            &[Method::GET],
        )
        .await;
    }

    // The result should be similar to the GDAL output of this command: gdalwarp -tr 1 1 -r near -srcnodata 0 -dstnodata 0  MOD13A2_M_NDVI_2014-01-01.TIFF MOD13A2_M_NDVI_2014-01-01_360_180_near_0.TIFF
    #[ge_context::test]
    async fn png_from_stream_non_full(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let exe_ctx = ctx.execution_context().unwrap();

        let meta_data = create_ndvi_meta_data();

        let gdal_source = GdalSourceProcessor::<u8>::new_no_overview(
            meta_data.result_descriptor.clone(),
            exe_ctx.tiling_specification(),
            Box::new(meta_data),
        );

        let (image_bytes, _) = raster_stream_to_png_bytes(
            gdal_source.boxed(),
            RasterQueryRectangle::new(
                GridBoundingBox2D::new_min_max(-900, 899, -1800, 1799).unwrap(),
                geoengine_datatypes::primitives::TimeInterval::new(
                    1_388_534_400_000,
                    1_388_534_400_000 + 1000,
                )
                .unwrap(),
                BandSelection::first(),
            ),
            ctx.query_context(ServicesProcessingGraphId::new(), ComputationId::new())
                .unwrap(),
            360,
            180,
            None,
            None,
            Box::pin(futures::future::pending()),
        )
        .await
        .unwrap();

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "raster_small_22.png");

        assert_image_equals(test_data!("wms/raster_small.png"), &image_bytes);
    }

    /// override the pixel size since this test was designed for 600 x 600 pixel tiles
    fn get_map_test_helper_tiling_spec() -> TilingSpecification {
        TilingSpecification {
            tile_size: TileSize::new_unchecked(600, 600),
        }
    }

    async fn get_map_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
        path: Option<&str>,
    ) -> ServiceResponse {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let session_id = ctx.session().id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::with_uri(path.unwrap_or(&format!("/wms/{id}?request=GetMap&service=WMS&version=1.3.0&layers={id}&bbox=20,-10,80,50&width=600&height=600&crs=EPSG:4326&styles=ssss&format=image/png&time=2014-01-01T00:00:00.0Z", id = id.to_string())))
                .method(method)
                .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let response = send_test_request(req, app_ctx).await;

        // remove NDVI to allow calling this method again
        ctx.db()
            .delete_dataset(
                ctx.db()
                    .resolve_dataset_name_to_id(&DatasetName::new(None, "NDVI"))
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .await
            .unwrap();

        response
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map(app_ctx: PostgresContext<NoTls>) {
        let res = get_map_test_helper(app_ctx, Method::GET, None).await;

        assert_eq!(res.status(), 200);

        let image_bytes = actix_web::test::read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map.png");

        assert_image_equals(test_data!("wms/get_map.png"), &image_bytes);
    }

    #[ge_context::test]
    async fn get_map_ndvi(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::get().uri(&format!("/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=335&height=168&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&exceptions=application/json&time=2014-04-01T12%3A00%3A00.000%2B00%3A00", id = id.to_string())).append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let response = send_test_request(req, app_ctx).await;

        assert_eq!(
            response.status(),
            200,
            "{:?}",
            actix_web::test::read_body(response).await
        );

        let image_bytes = actix_web::test::read_body(response).await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map_ndvi_2.png");

        assert_image_equals(test_data!("wms/get_map_ndvi.png"), &image_bytes);
    }

    ///Actix uses `serde_urlencoded` inside `web::Query` which does not support this
    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map_uppercase(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = ctx.session().id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::get().uri(&format!("/wms/{id}?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetMap&FORMAT=image%2Fpng&TRANSPARENT=true&LAYERS={id}&CRS=EPSG:4326&STYLES=&WIDTH=600&HEIGHT=600&BBOX=20,-10,80,50&time=2014-01-01T00:00:00.0Z", id = id.to_string())).append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = actix_web::test::read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map.png");

        assert_image_equals(test_data!("wms/get_map.png"), &image_bytes);
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| get_map_test_helper(app_ctx.clone(), method, None),
            &[Method::GET],
        )
        .await;
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let res = get_map_test_helper(
            app_ctx,
            Method::GET,
            Some("/wms/df756642-c5a3-4d72-8ad7-629d312ae993?request=GetMap&service=WMS&version=1.3.0&bbox=20,-10,80,50&width=600&height=600&crs=EPSG:4326&styles=ssss&format=image/png&time=2014-01-01T00:00:00.0Z"),
        ).await;

        ErrorResponse::assert(
            res,
            400,
            "UnableToParseQueryString",
            "Unable to parse query string: missing field `layers`",
        )
        .await;
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map_missing_crs(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::get().uri(&format!("/wms/{id}?request=GetMap&service=WMS&version=1.3.0&layers={id}&bbox=20,-10,80,50&width=600&height=600&styles=ssss&format=image/png&time=2014-01-01T00:00:00.0Z", id = id.to_string())).append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        // WMS errors are XML with status 200
        assert_eq!(res.status(), 200);
        let body = read_body_string(res).await;
        assert!(body.contains("<ServiceException>"), "{body}");
        assert!(body.contains("MissingSpatialReference"), "{body}");
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn get_map_colorizer(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = ctx.session().id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let colorizer = Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (1.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: colorizer.into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "20,-10,80,50"),
            ("width", "600"),
            ("height", "600"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-01-01T00:00:00.0Z"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = actix_web::test::read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map_colorizer.png");

        assert_image_equals(test_data!("wms/get_map_colorizer.png"), &image_bytes);
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn it_supports_multiband_colorizer(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = ctx.session().id();

        let (_, id) = register_ne2_multiband_processing_graph(&app_ctx).await;

        let raster_colorizer = RasterColorizer::MultiBand(MultiBandRasterColorizer {
            r#type: Default::default(),
            red_band: 2,
            red_min: 0.,
            red_max: 255.,
            red_scale: 1.0,
            green_band: 1,
            green_min: 0.,
            green_max: 255.,
            green_scale: 1.0,
            blue_band: 0,
            blue_min: 0.,
            blue_max: 255.,
            blue_scale: 1.0,
            no_data_color: RgbaColor::transparent().into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "-90,-180,90,180"),
            ("width", "600"),
            ("height", "300"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2022-01-01T00:00:00.0Z"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = actix_web::test::read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(
        //     &image_bytes,
        //     test_data!("wms/ne2_rgb_colorizer.png").to_str().unwrap(),
        // );

        assert_image_equals(test_data!("wms/ne2_rgb_colorizer.png"), &image_bytes);
    }

    /// Registers the land cover test dataset as a processing graph and requests it as `GetMap` of
    /// North America with pixels of 0.4°, four times the 0.1° of the data (the test dataset ends
    /// at 20° W), with `styles`.
    async fn get_map_land_cover(app_ctx: PostgresContext<NoTls>, styles: &str) -> Vec<u8> {
        let admin_session = admin_login(&app_ctx).await;
        let admin_ctx = app_ctx.session_context(admin_session.clone());
        let land_cover = add_land_cover_to_datasets(&admin_ctx.db()).await;
        let id = admin_ctx
            .db()
            .register_processing_graph(ProcessingGraph {
                operator: geoengine_operators::engine::TypedOperator::Raster(
                    geoengine_operators::source::GdalSource {
                        params: geoengine_operators::source::GdalSourceParameters::new(
                            land_cover.into(),
                        ),
                    }
                    .typed(),
                ),
            })
            .await
            .unwrap();

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "25,-125,50.2,-85"),
            ("width", "100"),
            ("height", "63"),
            ("crs", "EPSG:4326"),
            ("styles", styles),
            ("format", "image/png"),
        ];
        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id().to_string()),
            ));
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200);
        actix_web::test::read_body(res).await.to_vec()
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn it_renders_classes_with_their_most_common_class(app_ctx: PostgresContext<NoTls>) {
        // a palette, so the raster is resampled with the most common class (`mode`)
        let palette = Colorizer::palette(
            [
                (0, [134, 201, 227]),
                (1, [30, 129, 62]),
                (2, [59, 194, 212]),
                (3, [157, 194, 63]),
                (4, [159, 225, 127]),
                (5, [125, 194, 127]),
                (6, [195, 127, 126]),
                (7, [188, 221, 190]),
                (8, [224, 223, 133]),
                (9, [226, 221, 7]),
                (10, [223, 192, 125]),
                (11, [66, 128, 189]),
                (12, [225, 222, 127]),
                (13, [253, 2, 0]),
                (14, [162, 159, 66]),
                (15, [255, 255, 255]),
                (16, [192, 192, 192]),
            ]
            .into_iter()
            .map(|(class, [red, green, blue])| {
                (
                    f64::from(class).try_into().unwrap(),
                    RgbaColor::new(red, green, blue, 255),
                )
            })
            .collect(),
            RgbaColor::transparent(),
            RgbaColor::black(),
        )
        .unwrap();
        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: palette.into(),
        });

        let image_bytes = get_map_land_cover(
            app_ctx,
            &format!(
                "custom:{}",
                serde_json::to_string(&raster_colorizer).unwrap()
            ),
        )
        .await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map_land_cover_mode.png");

        assert_image_equals(test_data!("wms/get_map_land_cover_mode.png"), &image_bytes);
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn it_renders_classes_without_a_style_with_a_palette(app_ctx: PostgresContext<NoTls>) {
        // a palette of the classes of the classification, so also with the most common class
        let image_bytes = get_map_land_cover(app_ctx, "").await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "get_map_land_cover_default.png");

        assert_image_equals(
            test_data!("wms/get_map_land_cover_default.png"),
            &image_bytes,
        );
    }

    #[ge_context::test(tiling_spec = "get_map_test_helper_tiling_spec")]
    async fn it_supports_multiband_colorizer_with_less_then_3_bands(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = ctx.session().id();

        let (_, id) = register_ne2_multiband_processing_graph(&app_ctx).await;

        let raster_colorizer = RasterColorizer::MultiBand(MultiBandRasterColorizer {
            r#type: Default::default(),
            red_band: 1,
            red_min: 0.,
            red_max: 255.,
            red_scale: 1.0,
            green_band: 1,
            green_min: 0.,
            green_max: 255.,
            green_scale: 1.0,
            blue_band: 1,
            blue_min: 0.,
            blue_max: 255.,
            blue_scale: 1.0,
            no_data_color: RgbaColor::transparent().into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "-90,-180,90,180"),
            ("width", "600"),
            ("height", "300"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2022-01-01T00:00:00.0Z"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = actix_web::test::read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(
        //     &image_bytes,
        //     geoengine_datatypes::test_data!("wms/ne2_rgb_colorizer_gray.png")
        //         .to_str()
        //         .unwrap(),
        // );

        assert_image_equals(test_data!("wms/ne2_rgb_colorizer_gray.png"), &image_bytes);
    }

    /// The NDVI read in tiles of 1024 and 2048 renders as in tiles of 512: at its own resolution,
    /// 2× coarser and 2× finer, on its pixel grid and half a pixel off.
    #[ge_context::test]
    async fn it_renders_a_dataset_of_another_tile_size_like_one_of_the_service_tile_size(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::util::tests::add_ndvi_to_datasets_with_tile_size;
        use geoengine_operators::engine::TypedOperator;
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let mut ids = vec![];
        for size in [512, 1024, 2048] {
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
            ids.push((size, id));
        }

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: Colorizer::linear_gradient(
                vec![
                    (0.0, RgbaColor::white()).try_into().unwrap(),
                    (255.0, RgbaColor::black()).try_into().unwrap(),
                ],
                RgbaColor::transparent(),
                RgbaColor::white(),
                RgbaColor::black(),
            )
            .unwrap()
            .into(),
        });
        let style = format!(
            "custom:{}",
            serde_json::to_string(&raster_colorizer).unwrap()
        );

        // 512 × 512 pixels from (10°, 60°), or half a pixel of the NDVI (0.1°) to the south-east
        for resolution in [0.1, 0.2, 0.05] {
            for offset in [0., 0.05] {
                let (west, north) = (10. + offset, 60. - offset);
                let bbox = format!(
                    "{},{west},{north},{}",
                    north - 512. * resolution,
                    west + 512. * resolution
                );
                let mut images = vec![];
                for (size, id) in &ids {
                    let params = &[
                        ("request", "GetMap"),
                        ("service", "WMS"),
                        ("version", "1.3.0"),
                        ("layers", &id.to_string()),
                        ("bbox", &bbox),
                        ("width", "512"),
                        ("height", "512"),
                        ("crs", "EPSG:4326"),
                        ("styles", &style),
                        ("format", "image/png"),
                        ("time", "2014-04-01T12:00:00.0Z"),
                    ];
                    let req = actix_web::test::TestRequest::get()
                        .uri(&format!(
                            "/wms/{id}?{}",
                            serde_urlencoded::to_string(params).unwrap()
                        ))
                        .append_header((
                            header::AUTHORIZATION,
                            Bearer::new(session.id().to_string()),
                        ));
                    let res = send_test_request(req, app_ctx.clone()).await;
                    assert_eq!(res.status(), 200);
                    assert_eq!(res.headers().get(CONTENT_TYPE).unwrap(), "image/png");
                    images.push((size, actix_web::test::read_body(res).await));
                }
                assert!(
                    geoengine_datatypes::util::image_has_data(
                        &images[0].1,
                        geoengine_datatypes::util::ImageFormat::Png
                    ),
                    "resolution {resolution}, offset {offset}: the image of 512 has no data"
                );
                for (size, image) in &images[1..] {
                    assert!(
                        image == &images[0].1,
                        "tiles of {size}, resolution {resolution}, offset {offset}"
                    );
                }
            }
        }
    }

    /// A per-pixel model with output tiles of 256 over the NDVI read in tiles of 1024 renders as
    /// with output tiles of 512 over the NDVI in tiles of 512, and a model with a halo over the NDVI
    /// in tiles of 1024 as over the NDVI in tiles of 512: at the NDVI's resolution, on its pixel
    /// grid and half a pixel off.
    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_renders_a_model_of_another_tile_size_over_a_dataset_of_another_tile_size(
        app_ctx: PostgresContext<NoTls>,
    ) {
        use crate::api::model::responses::IdResponse;
        use crate::datasets::upload::UploadId;
        use crate::machine_learning::{MlModel, MlModelDb};
        use crate::util::tests::{
            SetMultipartBody, TestDataUploads, add_ndvi_to_datasets_with_tile_size,
        };
        use geoengine_datatypes::machine_learning::{MlModelName, MlTensorShape3D};
        use geoengine_datatypes::raster::{RasterDataType, RenameBands};
        use geoengine_operators::engine::{
            MultipleRasterSources, SingleRasterSource, TypedOperator,
        };
        use geoengine_operators::machine_learning::onnx::{Onnx, OnnxParams};
        use geoengine_operators::machine_learning::{
            MlModelInputNoDataHandling, MlModelMetadata, MlModelOutputNoDataHandling,
        };
        use geoengine_operators::processing::{
            RasterStacker, RasterStackerParams, RasterTypeConversion, RasterTypeConversionParams,
        };
        use geoengine_operators::source::{GdalSource, GdalSourceParameters};

        let mut uploads = TestDataUploads::default();
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let mut add_model = async |file: &'static [u8], name: &str, metadata: MlModelMetadata| {
            let req = actix_web::test::TestRequest::post()
                .uri("/upload")
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
                .set_multipart(vec![("model.onnx", file)]);
            let res = send_test_request(req, app_ctx.clone()).await;
            assert_eq!(res.status(), 200);
            let upload: IdResponse<UploadId> = actix_web::test::read_body_json(res).await;
            uploads.uploads.push(upload.id);
            ctx.db()
                .add_model(MlModel {
                    name: MlModelName::new_unchecked(None, name),
                    display_name: name.to_string(),
                    description: String::new(),
                    upload: upload.id,
                    file_name: "model.onnx".to_string(),
                    metadata,
                })
                .await
                .unwrap()
                .name
        };
        // `test_regression.onnx`: three f32 bands per pixel to one, their sum, up to 765
        let regression = add_model(
            include_bytes!("../../../../test_data/ml/onnx/test_regression.onnx"),
            "test_regression",
            MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_single_pixel_bands(3),
                output_shape: MlTensorShape3D::new_single_pixel_single_band(),
                input_no_data_handling: MlModelInputNoDataHandling::SkipIfNoData,
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        )
        .await;
        // `test_conv_overlap.onnx`: a 4×4 window (a 2×2 tile and a halo of 1) to 2×2, the sums of
        // the window's rows, up to 1020; its fixed input allows only tiles of 2×2
        let conv = add_model(
            include_bytes!("../../../../test_data/ml/onnx/test_conv_overlap.onnx"),
            "test_conv_overlap",
            MlModelMetadata {
                input_type: RasterDataType::F32,
                output_type: RasterDataType::F32,
                input_shape: MlTensorShape3D::new_y_x_bands(4, 4, 1),
                output_shape: MlTensorShape3D::new_y_x_bands(2, 2, 1),
                input_no_data_handling: MlModelInputNoDataHandling::EncodedNoData {
                    no_data_value: 0.,
                },
                output_no_data_handling: MlModelOutputNoDataHandling::NanIsNoData,
                resolution_independent: false,
            },
        )
        .await;

        let mut regression_ids = vec![];
        let mut conv_ids = vec![];
        for (source_size, model_size) in [(512, 512), (1024, 256)] {
            let (_, data) = add_ndvi_to_datasets_with_tile_size(
                &app_ctx,
                TileSize::new_unchecked(source_size, source_size),
            )
            .await;
            let ndvi = RasterTypeConversion {
                params: RasterTypeConversionParams {
                    output_data_type: RasterDataType::F32,
                },
                sources: SingleRasterSource {
                    raster: GdalSource {
                        params: GdalSourceParameters::new(data),
                    }
                    .typed(),
                },
            }
            .typed();
            let regression = Onnx {
                params: OnnxParams {
                    model: regression.clone(),
                    tile_size: Some(TileSize::new_unchecked(model_size, model_size)),
                },
                sources: SingleRasterSource {
                    raster: RasterStacker {
                        params: RasterStackerParams {
                            rename_bands: RenameBands::Default,
                        },
                        sources: MultipleRasterSources {
                            rasters: vec![ndvi.clone(), ndvi.clone(), ndvi.clone()],
                        },
                    }
                    .typed(),
                },
            };
            let conv = Onnx {
                params: OnnxParams {
                    model: conv.clone(),
                    tile_size: None,
                },
                sources: SingleRasterSource { raster: ndvi },
            };
            for (onnx, ids) in [(regression, &mut regression_ids), (conv, &mut conv_ids)] {
                let id = ctx
                    .db()
                    .register_processing_graph(ProcessingGraph {
                        operator: TypedOperator::Raster(onnx.typed()),
                    })
                    .await
                    .unwrap();
                ids.push((source_size, id));
            }
        }

        let style = |max: f64| {
            let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
                r#type: Default::default(),
                band: 0,
                band_colorizer: Colorizer::linear_gradient(
                    vec![
                        (0.0, RgbaColor::white()).try_into().unwrap(),
                        (max, RgbaColor::black()).try_into().unwrap(),
                    ],
                    RgbaColor::transparent(),
                    RgbaColor::white(),
                    RgbaColor::black(),
                )
                .unwrap()
                .into(),
            });
            format!(
                "custom:{}",
                serde_json::to_string(&raster_colorizer).unwrap()
            )
        };

        // the regression on 512 × 512 pixels of the NDVI (0.1°) from (10°, 60°), the model with a
        // halo, which runs once per 2×2 pixels, on 32 × 32 from (10°, 52.8°), across the border
        // of the tiles of 512 at 51.2°, which is no border of the tiles of 1024; on the pixel grid
        // and half a pixel to the south-east
        for (ids, max, pixels, (west, north)) in [
            (&regression_ids, 765., 512, (10., 60.)),
            (&conv_ids, 1020., 32, (10., 52.8)),
        ] {
            let style = style(max);
            let size = pixels.to_string();
            for offset in [0., 0.05] {
                let (west, north) = (west + offset, north - offset);
                let extent = f64::from(pixels) * 0.1;
                let bbox = format!("{},{west},{north},{}", north - extent, west + extent);
                let mut images = vec![];
                for (source_size, id) in ids {
                    let params = &[
                        ("request", "GetMap"),
                        ("service", "WMS"),
                        ("version", "1.3.0"),
                        ("layers", &id.to_string()),
                        ("bbox", &bbox),
                        ("width", &size),
                        ("height", &size),
                        ("crs", "EPSG:4326"),
                        ("styles", &style),
                        ("format", "image/png"),
                        ("time", "2014-04-01T12:00:00.0Z"),
                    ];
                    let req = actix_web::test::TestRequest::get()
                        .uri(&format!(
                            "/wms/{id}?{}",
                            serde_urlencoded::to_string(params).unwrap()
                        ))
                        .append_header((
                            header::AUTHORIZATION,
                            Bearer::new(session.id().to_string()),
                        ));
                    let res = send_test_request(req, app_ctx.clone()).await;
                    assert_eq!(res.status(), 200, "{source_size}, max {max}");
                    assert_eq!(res.headers().get(CONTENT_TYPE).unwrap(), "image/png");
                    images.push((source_size, actix_web::test::read_body(res).await));
                }
                assert!(
                    geoengine_datatypes::util::image_has_data(
                        &images[0].1,
                        geoengine_datatypes::util::ImageFormat::Png
                    ),
                    "max {max}, offset {offset}: the image over 512 has no data"
                );
                assert!(
                    images[1].1 == images[0].1,
                    "max {max}, offset {offset}: the image over {} differs",
                    images[1].0
                );
            }
        }
    }

    #[ge_context::test]
    async fn it_zoomes_very_far(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let colorizer = Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: colorizer.into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            (
                "bbox",
                "1.95556640625,0.90087890625,1.9775390625,0.9228515625",
            ),
            ("width", "256"),
            ("height", "256"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-04-01T12:00:00.0Z"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
        assert_eq!(res.headers().get(CONTENT_TYPE).unwrap(), "image/png");
    }

    #[ge_context::test]
    async fn default_error(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let colorizer = Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: colorizer.into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            (
                "bbox",
                "1.95556640625,0.90087890625,1.9775390625,0.9228515625",
            ),
            ("width", "256"),
            ("height", "256"),
            ("crs", "EPSG:432"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-04-01T12:00:00.0Z"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
        let body = read_body_string(res).await;

        assert_eq!(
            body,
            r#"
<?xml version="1.0" encoding="UTF-8"?>
    <ServiceExceptionReport version="1.3.0" xmlns="http://www.opengis.net/ogc" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://www.opengis.net/ogc https://cdc.dwd.de/geoserver/schemas/wms/1.3.0/exceptions_1_3_0.xsd">
    <ServiceException>
        Spatial reference system 'EPSG:432' is unknown
    </ServiceException>
</ServiceExceptionReport>"#
        );
    }

    #[ge_context::test]
    async fn json_error(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let colorizer = Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer = RasterColorizer::SingleBand(SingleBandRasterColorizer {
            r#type: Default::default(),
            band: 0,
            band_colorizer: colorizer.into(),
        });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            (
                "bbox",
                "1.95556640625,0.90087890625,1.9775390625,0.9228515625",
            ),
            ("width", "256"),
            ("height", "256"),
            ("crs", "EPSG:432"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-04-01T12:00:00.0Z"),
            ("EXCEPTIONS", "application/json"),
        ];

        let req = actix_web::test::TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            200,
            "UnknownSrsString",
            "Spatial reference system 'EPSG:432' is unknown",
        )
        .await;
    }

    #[ge_context::test]
    async fn it_sets_cache_control_header_no_cache(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = actix_web::test::TestRequest::get().uri(&format!("/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=500&height=500&crs=EPSG:4326&bbox=-10.0,0.0,40.0,50.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&exceptions=application/json&time=2014-04-01T12%3A00%3A00.000%2B00%3A00", id = id.to_string())).append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let response = send_test_request(req, app_ctx).await;

        assert_eq!(
            response.status(),
            200,
            "{:?}",
            actix_web::test::read_body(response).await
        );

        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-cache"
        );
    }

    #[ge_context::test]
    async fn it_sets_cache_control_header_with_cache(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let (_, id) = register_ndvi_processing_graph_helper_with_cache_ttl(
            &app_ctx,
            CacheTtlSeconds::new(60),
        )
        .await;

        let req = actix_web::test::TestRequest::get().uri(&format!("/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=360&height=180&crs=EPSG:4326&bbox=-9.0,-18.0,9.0,18.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&exceptions=application/json&time=2014-04-01T12%3A00%3A00.000%2B00%3A00", id = id.to_string())).append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let response = send_test_request(req, app_ctx).await;

        assert_eq!(
            response.status(),
            200,
            "{:?}",
            actix_web::test::read_body(response).await
        );

        let cache_header = response.headers().get(header::CACHE_CONTROL).unwrap();

        // defensive check here. Between creation of the tiles and the response of the handler might be some time, so the ttl of the output may be a bit lower than the defined ttl for the dataset
        assert!(
            cache_header == "private, max-age=60"
                || cache_header == "private, max-age=59"
                || cache_header == "private, max-age=58"
                || cache_header == "private, max-age=57"
                || cache_header == "private, max-age=56"
                || cache_header == "private, max-age=55"
                || cache_header == "private, max-age=54"
                || cache_header == "private, max-age=53"
                || cache_header == "private, max-age=52"
                || cache_header == "private, max-age=51" // TODO: find out what takes so long. Keep in mind we use a lot of tiles here...
                || cache_header == "private, max-age=50",
            "Cache header is {cache_header:?} and not one of the exprected 60, 59, 58"
        );
    }
}
