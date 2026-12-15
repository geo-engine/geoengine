//! Tests of `param.*` bindings on every endpoint that takes a processing graph id, and a contract
//! test that every such endpoint declares them.

use crate::{
    api::handlers::ogc::test_util::{number_of_processing_graphs, quota_log_processing_graphs},
    api::handlers::tasks::TaskResponse,
    api::{
        apidoc::ApiDoc,
        handlers::processing_graphs::{
            RasterStreamWebsocketQuery, RasterStreamWebsocketResultType,
            VectorStreamWebsocketQuery, raster_stream_websocket, vector_stream_websocket,
        },
        model::{processing_graphs::ProcessingGraphId, responses::IdResponse},
    },
    contexts::{ApplicationContext, PostgresContext, SessionContext, SessionId},
    datasets::{RasterDatasetFromProcessingGraphResult, upload::UploadId},
    ge_context,
    processing_graphs::{
        bind::{Bindings, ResolveFor, resolve},
        processing_graph::ProcessingGraphId as ServicesProcessingGraphId,
        registry::ProcessingGraphRegistry,
    },
    tasks::{TaskManager, TaskStatus, util::test::wait_for_task_to_finish},
    util::{
        extractors::QueryBindings,
        tests::{
            TestDataUploads, add_land_cover_to_datasets, add_ndvi_to_datasets2, admin_login,
            read_body_string, send_test_request,
        },
        websocket_tests,
    },
};
use actix_web::{
    ResponseError,
    http::{StatusCode, header},
    test, web,
};
use actix_web_httpauth::headers::authorization::Bearer;
use futures::StreamExt;
use geoengine_datatypes::primitives::{
    BandSelection, BoundingBox2D, DateTime, SpatialPartition2D, TimeInterval,
};
use geoengine_datatypes::util::Identifier;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_postgres::NoTls;
use utoipa::OpenApi;

/// The NDVI test dataset, shifted in time by `shift` months. The parameter `data` selects the
/// NDVI or the land cover dataset.
fn shifted_raster(data: &str) -> Value {
    json!({
        "type": "TimeShift",
        "params": { "type": "relative", "granularity": "months", "value": 0 },
        "sources": {
            "source": { "type": "GdalSource", "params": { "data": data } }
        }
    })
}

fn raster_parameters(shift_target: &str, data_target: &str, land_cover: &str) -> Value {
    json!([{
        "name": "shift",
        "type": "integer",
        "title": "Shift",
        "description": "Months to shift the data in time",
        "targets": [shift_target],
        "minimum": -2,
        "maximum": 2
    }, {
        "name": "data",
        "type": "string",
        "title": "Data",
        "description": "The dataset",
        "targets": [data_target],
        "enum": ["NDVI", land_cover]
    }])
}

struct TestGraphs {
    session_id: SessionId,
    /// The name of the land cover dataset, a value of the parameter `data`
    land_cover: String,
    /// The shifted NDVI with the parameters `shift` and `data`
    raster: ServicesProcessingGraphId,
    /// The NDVI without parameters
    plain_raster: ServicesProcessingGraphId,
    /// Two points, the first one at `x`
    points: ServicesProcessingGraphId,
    /// Statistics of the shifted NDVI with the parameter `shift`
    plot: ServicesProcessingGraphId,
}

async fn register(app_ctx: &PostgresContext<NoTls>, session_id: SessionId, graph: Value) -> Value {
    let req = test::TestRequest::post()
        .uri("/processingGraphs")
        .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
        .set_json(&graph);
    let res = send_test_request(req, app_ctx.clone()).await;
    let status = res.status();
    let body = read_body_string(res).await;
    assert_eq!(status, 200, "{body}");
    let IdResponse { id } = serde_json::from_str::<IdResponse<ProcessingGraphId>>(&body).unwrap();
    json!(id)
}

async fn register_test_graphs(app_ctx: &PostgresContext<NoTls>) -> TestGraphs {
    let session = admin_login(app_ctx).await;
    let session_id = session.id;
    add_ndvi_to_datasets2(app_ctx, true, true).await;
    let land_cover = add_land_cover_to_datasets(&app_ctx.session_context(session).db())
        .await
        .to_string();

    let raster = register(
        app_ctx,
        session_id,
        json!({
            "type": "Raster",
            "operator": shifted_raster("NDVI"),
            "parameters": raster_parameters(
                "/operator/params/value",
                "/operator/sources/source/params/data",
                &land_cover,
            ),
        }),
    )
    .await;
    let plain_raster = register(
        app_ctx,
        session_id,
        json!({ "type": "Raster", "operator": shifted_raster("NDVI") }),
    )
    .await;
    let points = register(
        app_ctx,
        session_id,
        json!({
            "type": "Vector",
            "operator": {
                "type": "MockPointSource",
                "params": { "points": [{ "x": 0.0, "y": 0.1 }, { "x": 1.0, "y": 1.1 }] }
            },
            "parameters": [{
                "name": "x",
                "type": "number",
                "title": "First x",
                "description": "The x coordinate of the first point",
                "targets": ["/operator/params/points/0/x"],
                "minimum": -10.0,
                "maximum": 10.0
            }]
        }),
    )
    .await;
    let plot = register(
        app_ctx,
        session_id,
        json!({
            "type": "Plot",
            "operator": {
                "type": "Statistics",
                "params": {},
                "sources": { "source": shifted_raster("NDVI") }
            },
            "parameters": [raster_parameters(
                "/operator/sources/source/params/value",
                "/operator/sources/source/sources/source/params/data",
                &land_cover,
            )[0]]
        }),
    )
    .await;

    let id = |v: Value| {
        serde_json::from_value::<ProcessingGraphId>(v)
            .unwrap()
            .into()
    };
    TestGraphs {
        session_id,
        land_cover,
        raster: id(raster),
        plain_raster: id(plain_raster),
        points: id(points),
        plot: id(plot),
    }
}

/// Sends a GET request and returns its status, content type and body.
async fn get(
    app_ctx: &PostgresContext<NoTls>,
    session_id: SessionId,
    uri: &str,
) -> (StatusCode, String, Vec<u8>) {
    let req = test::TestRequest::get()
        .uri(uri)
        .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
    let res = send_test_request(req, app_ctx.clone()).await;
    let status = res.status();
    let content_type = res
        .headers()
        .get(header::CONTENT_TYPE)
        .map_or_else(String::new, |v| v.to_str().unwrap().to_string());
    let body = test::read_body(res).await.to_vec();
    (status, content_type, body)
}

fn json_body(body: &[u8]) -> Value {
    serde_json::from_slice(body).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(body)))
}

/// Asserts that `uri` (with `?` or `&` at its end) answers 200 without bindings and with
/// `bound`, that the binding changes the body, and that an undeclared name is a 400.
/// Returns the bodies without and with the binding.
async fn assert_binding_changes_result(
    app_ctx: &PostgresContext<NoTls>,
    session_id: SessionId,
    uri: &str,
    bound: &str,
) -> (Vec<u8>, Vec<u8>) {
    let (status, _, unbound_body) = get(app_ctx, session_id, uri).await;
    assert_eq!(
        status,
        200,
        "{uri}: {}",
        String::from_utf8_lossy(&unbound_body)
    );
    let (status, _, bound_body) = get(app_ctx, session_id, &format!("{uri}{bound}")).await;
    assert_eq!(
        status,
        200,
        "{uri}{bound}: {}",
        String::from_utf8_lossy(&bound_body)
    );
    assert!(
        unbound_body != bound_body,
        "{uri}{bound} should change the result: {}",
        String::from_utf8_lossy(&bound_body)
    );

    assert_undeclared_is_rejected(app_ctx, session_id, uri).await;

    (unbound_body, bound_body)
}

async fn assert_undeclared_is_rejected(
    app_ctx: &PostgresContext<NoTls>,
    session_id: SessionId,
    uri: &str,
) {
    let (status, _, body) = get(app_ctx, session_id, &format!("{uri}param.nope=1")).await;
    assert_eq!(
        status,
        400,
        "{uri}param.nope=1: {}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        String::from_utf8_lossy(&body).contains("nope"),
        "{uri}param.nope=1 should name the parameter: {}",
        String::from_utf8_lossy(&body)
    );
}

#[ge_context::test]
async fn it_loads_the_bound_graph(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let uri = format!("/processingGraphs/{}?", graphs.raster);

    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &uri, "param.shift=1").await;

    // without bindings, the stored graph with its declarations
    let unbound = json_body(&unbound);
    assert_eq!(unbound["parameters"].as_array().unwrap().len(), 2);
    assert_eq!(unbound["operator"]["params"]["value"], 0);

    // with bindings, the bound graph without declarations, ready to be embedded
    let bound = json_body(&bound);
    assert!(bound.get("parameters").is_none(), "{bound}");
    assert_eq!(bound["operator"]["params"]["value"], 1);

    // a graph without parameters rejects any binding
    assert_undeclared_is_rejected(
        &app_ctx,
        graphs.session_id,
        &format!("/processingGraphs/{}?", graphs.plain_raster),
    )
    .await;
}

#[ge_context::test]
async fn it_binds_the_metadata(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let uri = format!("/processingGraphs/{}/metadata?", graphs.raster);

    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &uri, "param.shift=1").await;

    let (unbound, bound) = (json_body(&unbound), json_body(&bound));
    assert_ne!(unbound["time"], bound["time"]);
    assert_eq!(unbound["bands"], bound["bands"]);

    assert_undeclared_is_rejected(
        &app_ctx,
        graphs.session_id,
        &format!("/processingGraphs/{}/metadata?", graphs.plain_raster),
    )
    .await;
}

#[ge_context::test]
async fn it_binds_the_provenance(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let land_cover = &graphs.land_cover;
    let uri = format!("/processingGraphs/{}/provenance?", graphs.raster);

    let (unbound, bound) = assert_binding_changes_result(
        &app_ctx,
        graphs.session_id,
        &uri,
        &format!("param.data={land_cover}"),
    )
    .await;

    // the provenance is the one of the bound dataset
    assert_ne!(json_body(&unbound), json_body(&bound));
}

#[ge_context::test]
async fn it_binds_the_metadata_zip(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let uri = format!("/processingGraphs/{}/allMetadata/zip?", graphs.raster);

    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &uri, "param.shift=1").await;

    let graph_in_zip = |bytes: Vec<u8>| {
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        let file = zip.by_name("processing_graph.json").unwrap();
        serde_json::from_reader::<_, Value>(file).unwrap()
    };
    let (unbound, bound) = (graph_in_zip(unbound), graph_in_zip(bound));
    assert_eq!(unbound["parameters"].as_array().unwrap().len(), 2);
    assert!(bound.get("parameters").is_none(), "{bound}");
    assert_eq!(bound["operator"]["params"]["value"], 1);
}

#[ge_context::test]
async fn it_binds_the_footprints(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let uri = format!(
        "/processingGraphs/{}/footprints?spatialBounds=-180,-90,180,90&timeInterval=2014-04-01T00:00:00.000Z/2014-05-01T00:00:00.000Z&attributes=0&",
        graphs.raster
    );

    let (unbound, bound) = assert_binding_changes_result(
        &app_ctx,
        graphs.session_id,
        &uri,
        &format!("param.data={}", graphs.land_cover),
    )
    .await;

    let steps = |body: &[u8]| json_body(body)["steps"].clone();
    assert_ne!(steps(&unbound), steps(&bound));
}

#[ge_context::test]
async fn it_binds_plots(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let uri = format!(
        "/plot/{}?bbox=-180,-90,180,90&crs=EPSG:4326&time=2014-04-01T00:00:00.000Z&spatialResolution=0.1,0.1&",
        graphs.plot
    );

    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &uri, "param.shift=1").await;
    assert_ne!(json_body(&unbound)["data"], json_body(&bound)["data"]);
}

#[ge_context::test]
async fn it_binds_wms(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let id = graphs.raster;
    let get_map = format!(
        "/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=100&height=100&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&time=2014-04-01T12%3A00%3A00.000%2B00%3A00&"
    );
    assert_binding_changes_result(&app_ctx, graphs.session_id, &get_map, "param.shift=1").await;

    // bindings that do not fit are reported with their status, not as a 200 exception
    assert_undeclared_is_rejected(
        &app_ctx,
        graphs.session_id,
        &format!("{get_map}exceptions=application/json&"),
    )
    .await;
    let (status, content_type, _) = get(
        &app_ctx,
        graphs.session_id,
        &format!("{get_map}param.shift=9"),
    )
    .await;
    assert_eq!(status, 400);
    assert!(content_type.contains("xml"), "{content_type}");

    // the capabilities keep the bindings in their links
    let capabilities = format!("/wms/{id}?service=WMS&version=1.3.0&request=GetCapabilities&");
    let (unbound, bound) = assert_binding_changes_result(
        &app_ctx,
        graphs.session_id,
        &capabilities,
        "param.shift=1&param.data=NDVI",
    )
    .await;
    let (unbound, bound) = (
        String::from_utf8(unbound).unwrap(),
        String::from_utf8(bound).unwrap(),
    );
    assert!(unbound.contains(&format!("/wms/{id}\"")), "{unbound}");
    assert!(
        bound.contains(&format!(
            "/wms/{id}?param.data=NDVI&amp;param.shift=1&amp;\""
        )),
        "{bound}"
    );
}

/// WMS exceptions repeat the names of bindings, so they are escaped.
#[ge_context::test]
async fn it_escapes_bindings_in_wms_exceptions(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let id = graphs.raster;
    // the name `<x>&"'`
    let get_map = format!(
        "/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=100&height=100&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&time=2014-04-01T12%3A00%3A00.000%2B00%3A00&param.%3Cx%3E%26%22%27=1"
    );
    let (status, content_type, body) = get(&app_ctx, graphs.session_id, &get_map).await;
    let body = String::from_utf8(body).unwrap();
    assert_eq!(status, 400, "{body}");
    assert!(content_type.contains("xml"), "{content_type}");
    assert!(body.contains("`&lt;x&gt;&amp;&quot;&apos;`"), "{body}");
    assert!(!body.contains("<x>"), "{body}");

    // it is well-formed, and the message is the name as it was sent
    let mut text = String::new();
    for event in xml::ParserConfig::default().create_reader(body.trim_start().as_bytes()) {
        match event.unwrap_or_else(|e| panic!("{e}: {body}")) {
            xml::reader::XmlEvent::Characters(c) => text.push_str(&c),
            xml::reader::XmlEvent::StartElement { name, .. } => {
                assert_ne!(name.local_name, "x", "{body}");
            }
            _ => {}
        }
    }
    assert!(text.contains("`<x>&\"'`"), "{text}");
}

/// The keys of WMS, WFS and WCS are case-insensitive, so the prefix `param.` is as well.
/// The name of the parameter keeps its case. A parameter that is bound twice is a 400.
#[ge_context::test]
async fn it_reads_wms_bindings_with_any_case_of_the_prefix(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let id = graphs.raster;
    let get_map = format!(
        "/wms/{id}?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetMap&LAYERS={id}&STYLES=&WIDTH=100&HEIGHT=100&CRS=EPSG:4326&BBOX=-90.0,-180.0,90.0,180.0&FORMAT=image/png&TRANSPARENT=FALSE&BGCOLOR=0xFFFFFF&TIME=2014-04-01T12%3A00%3A00.000%2B00%3A00&EXCEPTIONS=application/json&"
    );
    let (status, _, lower) = get(
        &app_ctx,
        graphs.session_id,
        &format!("{get_map}param.shift=1"),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&lower));
    let (status, _, upper) = get(
        &app_ctx,
        graphs.session_id,
        &format!("{get_map}PARAM.shift=1"),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&upper));
    assert_eq!(lower, upper);
    let (_, _, unbound) = get(&app_ctx, graphs.session_id, &get_map).await;
    assert_ne!(unbound, upper);

    // the name is case-sensitive
    let (status, _, body) = get(
        &app_ctx,
        graphs.session_id,
        &format!("{get_map}PARAM.SHIFT=1"),
    )
    .await;
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("SHIFT"), "{body}");

    for duplicate in ["param.shift=1&param.shift=2", "param.shift=1&PARAM.shift=1"] {
        let (status, _, body) = get(
            &app_ctx,
            graphs.session_id,
            &format!("{get_map}{duplicate}"),
        )
        .await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, 400, "{duplicate}: {body}");
        assert!(body.contains("more than once"), "{duplicate}: {body}");
    }
}

/// The quota of a query of a bound graph is logged under the stored graph, which a client can load.
#[ge_context::test]
async fn it_logs_the_quota_of_bound_queries_under_the_stored_graph(
    app_ctx: PostgresContext<NoTls>,
) {
    let graphs = register_test_graphs(&app_ctx).await;
    let rows = number_of_processing_graphs(&app_ctx).await;
    let get_map = format!(
        "/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=100&height=100&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&time=2014-04-01T12%3A00%3A00.000%2B00%3A00&param.shift=1",
        id = graphs.raster
    );
    let plot = format!(
        "/plot/{}?bbox=-180,-90,180,90&crs=EPSG:4326&time=2014-04-01T00:00:00.000Z&spatialResolution=0.1,0.1&param.shift=1",
        graphs.plot
    );
    for (uri, stored) in [(get_map, graphs.raster), (plot, graphs.plot)] {
        let req = test::TestRequest::get().uri(&uri).append_header((
            header::AUTHORIZATION,
            Bearer::new(graphs.session_id.to_string()),
        ));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200, "{uri}");
        let computation_id = res
            .headers()
            .get("x-computation-id")
            .unwrap_or_else(|| panic!("{uri} has no computation id"))
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(
            quota_log_processing_graphs(&app_ctx, &computation_id).await,
            [stored.0],
            "{uri}"
        );
    }
    // queries never register the bound graph
    assert_eq!(number_of_processing_graphs(&app_ctx).await, rows);
}

/// The websocket routes read the bindings from the query string of the request.
#[ge_context::test]
async fn it_extracts_bindings_on_the_stream_routes(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    for uri in [
        format!(
            "/processingGraphs/{}/rasterStream?spatialBounds=-180,-90,180,90&timeInterval=2014-04-01T00:00:00.000Z&attributes=0&resultType=arrow&",
            graphs.raster
        ),
        format!(
            "/processingGraphs/{}/vectorStream?spatialBounds=-180,-90,180,90&timeInterval=2014-04-01T00:00:00.000Z&resultType=arrow&",
            graphs.points
        ),
    ] {
        // the route takes the query, so the binding is the only error
        assert_undeclared_is_rejected(&app_ctx, graphs.session_id, &uri).await;

        let (status, _, body) = get(
            &app_ctx,
            graphs.session_id,
            &format!("{uri}param.x=1&param.x=2"),
        )
        .await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, 400, "{uri}: {body}");
        assert!(body.contains("more than once"), "{uri}: {body}");
    }
}

#[ge_context::test]
async fn it_binds_wfs(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let id = graphs.points;
    let get_feature = format!(
        "/wfs/{id}?request=GetFeature&service=WFS&version=2.0.0&typeNames={id}&bbox=-90,-180,90,180&srsName=EPSG:4326&"
    );
    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &get_feature, "param.x=5").await;
    let first_point =
        |body: &[u8]| json_body(body)["features"][0]["geometry"]["coordinates"].clone();
    assert_eq!(first_point(&unbound), json!([0.0, 0.1]));
    assert_eq!(first_point(&bound), json!([5.0, 0.1]));

    let capabilities = format!("/wfs/{id}?service=WFS&version=2.0.0&request=GetCapabilities&");
    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &capabilities, "param.x=5")
            .await;
    let (unbound, bound) = (
        String::from_utf8(unbound).unwrap(),
        String::from_utf8(bound).unwrap(),
    );
    assert!(unbound.contains(&format!("/wfs/{id}\"")), "{unbound}");
    assert!(
        bound.contains(&format!("/wfs/{id}?param.x=5&amp;\"")),
        "{bound}"
    );
}

#[ge_context::test]
async fn it_binds_wcs(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let id = graphs.raster;

    let get_coverage = format!(
        "/wcs/{id}?service=WCS&request=GetCoverage&version=1.1.1&identifier={id}&boundingbox=20,-10,80,50,urn:ogc:def:crs:EPSG::4326&format=image/tiff&gridbasecrs=urn:ogc:def:crs:EPSG::4326&gridcs=urn:ogc:def:cs:OGC:0.0:Grid2dSquareCS&gridtype=urn:ogc:def:method:WCS:1.1:2dSimpleGrid&gridorigin=80,-10&gridoffsets=0.1,0.1&time=2014-04-01T00:00:00.0Z&"
    );
    assert_binding_changes_result(&app_ctx, graphs.session_id, &get_coverage, "param.shift=1")
        .await;

    let describe =
        format!("/wcs/{id}?service=WCS&request=DescribeCoverage&version=1.1.1&identifiers={id}&");
    // the bound graph describes the coverage
    assert_binding_changes_result(
        &app_ctx,
        graphs.session_id,
        &describe,
        &format!("param.data={}", graphs.land_cover),
    )
    .await;

    // the capabilities do not depend on the graph, but keep the bindings in their links
    let capabilities = format!("/wcs/{id}?service=WCS&request=GetCapabilities&version=1.1.1&");
    let (unbound, bound) =
        assert_binding_changes_result(&app_ctx, graphs.session_id, &capabilities, "param.shift=1")
            .await;
    let (unbound, bound) = (
        String::from_utf8(unbound).unwrap(),
        String::from_utf8(bound).unwrap(),
    );
    assert!(unbound.contains(&format!("/wcs/{id}?\"")), "{unbound}");
    assert!(
        bound.contains(&format!("/wcs/{id}?param.shift=1&amp;\"")),
        "{bound}"
    );

    // an unknown graph is an error, with and without bindings
    let unknown = ServicesProcessingGraphId::new();
    for bindings in ["", "param.shift=1"] {
        let uri =
            format!("/wcs/{unknown}?service=WCS&request=GetCapabilities&version=1.1.1&{bindings}");
        let (status, _, body) = get(&app_ctx, graphs.session_id, &uri).await;
        assert_ne!(status, 200, "{uri}: {}", String::from_utf8_lossy(&body));
    }
}

#[ge_context::test]
#[allow(clippy::too_many_lines)]
async fn it_binds_streams(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let session = app_ctx.session_by_id(graphs.session_id).await.unwrap();

    let raster_stream = |bindings: Bindings| {
        let app_ctx = app_ctx.clone();
        let session = session.clone();
        async move {
            let (req, payload, mut input_tx, send_next_msg_trigger) =
                websocket_tests::test_client().await;
            tokio::task::spawn(async move {
                websocket_tests::send_text(&mut input_tx, "NEXT").await;
                websocket_tests::send_close(&mut input_tx).await;
            });
            tokio::task::LocalSet::new()
                .run_until(async move {
                    let response = raster_stream_websocket(
                        web::Data::new(app_ctx),
                        session,
                        web::Path::from(ProcessingGraphId::from(graphs.raster)),
                        web::Query(RasterStreamWebsocketQuery {
                            spatial_bounds: SpatialPartition2D::new(
                                (-180., 90.).into(),
                                (180., -90.).into(),
                            )
                            .unwrap(),
                            time_interval: TimeInterval::new_instant(DateTime::new_utc(
                                2014, 4, 1, 0, 0, 0,
                            ))
                            .unwrap()
                            .into(),
                            attributes: BandSelection::first().into(),
                            result_type: RasterStreamWebsocketResultType::Arrow,
                        }),
                        QueryBindings::from(bindings),
                        req,
                        payload,
                    )
                    .await?;
                    let mut messages =
                        websocket_tests::response_messages(response, send_next_msg_trigger)
                            .boxed_local();
                    Ok::<_, crate::error::Error>(messages.next().await.unwrap())
                })
                .await
        }
    };

    let unbound = raster_stream(Bindings::new()).await.unwrap();
    let bound = raster_stream(Bindings::from_query_string("param.shift=1").unwrap())
        .await
        .unwrap();
    assert_ne!(unbound, bound);
    let error = raster_stream(Bindings::from_query_string("param.nope=1").unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), 400);

    let vector_stream = |bindings: Bindings| {
        let app_ctx = app_ctx.clone();
        let session = session.clone();
        async move {
            let (req, payload, mut input_tx, send_next_msg_trigger) =
                websocket_tests::test_client().await;
            tokio::task::spawn(async move {
                websocket_tests::send_text(&mut input_tx, "NEXT").await;
                websocket_tests::send_close(&mut input_tx).await;
            });
            tokio::task::LocalSet::new()
                .run_until(async move {
                    let response = vector_stream_websocket(
                        web::Data::new(app_ctx),
                        session,
                        web::Path::from(ProcessingGraphId::from(graphs.points)),
                        web::Query(VectorStreamWebsocketQuery {
                            spatial_bounds: BoundingBox2D::new(
                                (-180., -90.).into(),
                                (180., 90.).into(),
                            )
                            .unwrap(),
                            time_interval: TimeInterval::default().into(),
                            result_type: RasterStreamWebsocketResultType::Arrow,
                        }),
                        QueryBindings::from(bindings),
                        req,
                        payload,
                    )
                    .await?;
                    let mut messages =
                        websocket_tests::response_messages(response, send_next_msg_trigger)
                            .boxed_local();
                    Ok::<_, crate::error::Error>(messages.next().await.unwrap())
                })
                .await
        }
    };

    let unbound = vector_stream(Bindings::new()).await.unwrap();
    let bound = vector_stream(Bindings::from_query_string("param.x=5").unwrap())
        .await
        .unwrap();
    assert_ne!(unbound, bound);
    let error = vector_stream(Bindings::from_query_string("param.nope=1").unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.status_code(), 400);
}

#[ge_context::test]
#[allow(clippy::too_many_lines)]
async fn it_creates_datasets_from_bound_graphs(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let session = app_ctx.session_by_id(graphs.session_id).await.unwrap();
    let ctx = app_ctx.session_context(session);

    let post = |bindings: Option<Value>| {
        let mut body = json!({
            "displayName": "shifted",
            "description": null,
            "query": {
                "spatialBounds": {
                    "upperLeftCoordinate": { "x": 0.0, "y": 52.0 },
                    "lowerRightCoordinate": { "x": 52.0, "y": 0.0 }
                },
                "timeInterval": { "start": 1_396_310_400_000_i64, "end": 1_396_310_401_000_i64 }
            }
        });
        if let Some(bindings) = bindings {
            body["bindings"] = bindings;
        }
        let req = test::TestRequest::post()
            .uri(&format!("/datasetFromProcessingGraph/{}", graphs.raster))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(graphs.session_id.to_string()),
            ))
            .set_json(body);
        send_test_request(req, app_ctx.clone())
    };

    let bound = resolve(
        &ctx.db(),
        &graphs.raster,
        &Bindings::from_query_string("param.shift=1").unwrap(),
        ResolveFor::Query,
    )
    .await
    .unwrap();
    assert!(ctx.db().load_processing_graph(&bound.id).await.is_err());

    for (bindings, error) in [
        (json!({ "nope": 1 }), "UnknownParameter"),
        (json!({ "shift": 9 }), "InvalidParameterValue"),
    ] {
        let res = post(Some(bindings)).await;
        let status = res.status();
        let body = read_body_string(res).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(json_body(body.as_bytes())["error"], error, "{body}");
    }
    assert!(ctx.db().load_processing_graph(&bound.id).await.is_err());

    // the dataset refers to the bound graph, so it is registered
    let res = post(Some(json!({ "shift": 1 }))).await;
    let status = res.status();
    let body = read_body_string(res).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        ctx.db().load_processing_graph(&bound.id).await.unwrap(),
        bound.graph
    );

    let task_id = serde_json::from_str::<TaskResponse>(&body).unwrap().task_id;
    let tasks = Arc::new(ctx.tasks());
    wait_for_task_to_finish(tasks.clone(), task_id).await;
    let TaskStatus::Completed { info, .. } = tasks.get_task_status(task_id).await.unwrap() else {
        panic!("the task should be completed");
    };
    let result = info
        .as_any_arc()
        .downcast::<RasterDatasetFromProcessingGraphResult>()
        .unwrap();
    let _uploads = TestDataUploads {
        uploads: vec![result.upload],
    };

    // without bindings, the graph is bound with its defaults, which is the same graph as the
    // one with the defaults bound explicitly: here, the graph without parameters
    let defaults = resolve(
        &ctx.db(),
        &graphs.raster,
        &Bindings::from_query_string("param.shift=0&param.data=NDVI").unwrap(),
        ResolveFor::Query,
    )
    .await
    .unwrap();
    let unbound = resolve(
        &ctx.db(),
        &graphs.raster,
        &Bindings::new(),
        ResolveFor::Query,
    )
    .await
    .unwrap();
    assert_eq!(unbound.id, defaults.id);
    assert_eq!(defaults.id, graphs.plain_raster);

    let before = number_of_processing_graphs(&app_ctx).await;
    let res = post(None).await;
    let body = read_body_string(res).await;
    let mut uploads = vec![wait_for_dataset(&ctx, &body).await];
    let res = post(Some(json!({ "shift": 0, "data": "NDVI" }))).await;
    let body = read_body_string(res).await;
    uploads.push(wait_for_dataset(&ctx, &body).await);
    assert_eq!(number_of_processing_graphs(&app_ctx).await, before);

    // a graph without parameters binds to itself
    let req = test::TestRequest::post()
        .uri(&format!(
            "/datasetFromProcessingGraph/{}",
            graphs.plain_raster
        ))
        .append_header((
            header::AUTHORIZATION,
            Bearer::new(graphs.session_id.to_string()),
        ))
        .set_json(json!({
            "displayName": "plain",
            "description": null,
            "query": {
                "spatialBounds": {
                    "upperLeftCoordinate": { "x": 0.0, "y": 52.0 },
                    "lowerRightCoordinate": { "x": 52.0, "y": 0.0 }
                },
                "timeInterval": { "start": 1_396_310_400_000_i64, "end": 1_396_310_401_000_i64 }
            }
        }));
    let res = send_test_request(req, app_ctx.clone()).await;
    let body = read_body_string(res).await;
    uploads.push(wait_for_dataset(&ctx, &body).await);
    assert_eq!(number_of_processing_graphs(&app_ctx).await, before);
    let _uploads = TestDataUploads { uploads };
}

/// Waits for the task in the `TaskResponse` `body` to complete and returns the upload of its dataset.
async fn wait_for_dataset<C: SessionContext>(ctx: &C, body: &str) -> UploadId {
    let task_id = serde_json::from_str::<TaskResponse>(body)
        .unwrap_or_else(|_| panic!("{body}"))
        .task_id;
    let tasks = Arc::new(ctx.tasks());
    wait_for_task_to_finish(tasks.clone(), task_id).await;
    let status = tasks.get_task_status(task_id).await.unwrap();
    let TaskStatus::Completed { info, .. } = status else {
        panic!("the task should be completed: {status:?}");
    };
    info.as_any_arc()
        .downcast::<RasterDatasetFromProcessingGraphResult>()
        .unwrap()
        .upload
}

/// A graph with a `required` parameter: metadata use its default, data needs a binding.
#[ge_context::test]
async fn it_requires_required_parameters_for_data(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let mut parameters = raster_parameters(
        "/operator/params/value",
        "/operator/sources/source/params/data",
        &graphs.land_cover,
    );
    parameters[0]["required"] = json!(true);
    let id = register(
        &app_ctx,
        graphs.session_id,
        json!({ "type": "Raster", "operator": shifted_raster("NDVI"), "parameters": parameters }),
    )
    .await;
    let id = id.as_str().unwrap();

    // descriptions use the default
    for uri in [
        format!("/processingGraphs/{id}/metadata?param.data=NDVI"),
        format!("/processingGraphs/{id}/provenance?param.data=NDVI"),
        format!("/wms/{id}?service=WMS&version=1.3.0&request=GetCapabilities&param.data=NDVI"),
        format!(
            "/wcs/{id}?service=WCS&request=DescribeCoverage&version=1.1.1&identifiers={id}&param.data=NDVI"
        ),
        // the stored graph, with its declarations
        format!("/processingGraphs/{id}"),
        format!("/processingGraphs/{id}/allMetadata/zip"),
    ] {
        let (status, _, body) = get(&app_ctx, graphs.session_id, &uri).await;
        assert_eq!(status, 200, "{uri}: {}", String::from_utf8_lossy(&body));
    }

    let get_map = format!(
        "/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=100&height=100&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&time=2014-04-01T12%3A00%3A00.000%2B00%3A00&exceptions=application/json"
    );
    let footprints = format!(
        "/processingGraphs/{id}/footprints?spatialBounds=-180,-90,180,90&timeInterval=2014-04-01T00:00:00.000Z/2014-05-01T00:00:00.000Z&attributes=0"
    );
    // data and bound graphs need a binding
    for uri in [
        get_map,
        footprints,
        format!("/processingGraphs/{id}?param.data=NDVI"),
        format!("/processingGraphs/{id}/allMetadata/zip?param.data=NDVI"),
    ] {
        let (status, _, body) = get(&app_ctx, graphs.session_id, &uri).await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, 400, "{uri}: {body}");
        assert!(body.contains("shift"), "{uri}: {body}");
        let (status, _, body) =
            get(&app_ctx, graphs.session_id, &format!("{uri}&param.shift=0")).await;
        assert_eq!(status, 200, "{uri}: {}", String::from_utf8_lossy(&body));
    }

    // a dataset is data, also without any bindings
    let before = number_of_processing_graphs(&app_ctx).await;
    let req = test::TestRequest::post()
        .uri(&format!("/datasetFromProcessingGraph/{id}"))
        .append_header((
            header::AUTHORIZATION,
            Bearer::new(graphs.session_id.to_string()),
        ))
        .set_json(json!({
            "displayName": "required",
            "description": null,
            "query": {
                "spatialBounds": {
                    "upperLeftCoordinate": { "x": 0.0, "y": 52.0 },
                    "lowerRightCoordinate": { "x": 52.0, "y": 0.0 }
                },
                "timeInterval": { "start": 1_396_310_400_000_i64, "end": 1_396_310_401_000_i64 }
            }
        }));
    let res = send_test_request(req, app_ctx.clone()).await;
    let status = res.status();
    let body = read_body_string(res).await;
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("shift"), "{body}");
    assert_eq!(number_of_processing_graphs(&app_ctx).await, before);
}

/// Error messages repeat at most the first 128 bytes of the name of a binding, in the query string
/// and in a body.
#[ge_context::test]
async fn it_cuts_long_names_of_bindings_in_errors(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    let long = "a".repeat(10_000);
    let cut = format!("`{}…`", "a".repeat(128));

    let uri = format!(
        "/processingGraphs/{}/metadata?param.{long}=1",
        graphs.raster
    );
    let (status, _, body) = get(&app_ctx, graphs.session_id, &uri).await;
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, 400, "{body}");
    assert!(body.contains(&cut), "{body}");
    assert!(body.len() < 1000, "{body}");

    let req = test::TestRequest::post()
        .uri(&format!("/datasetFromProcessingGraph/{}", graphs.raster))
        .append_header((
            header::AUTHORIZATION,
            Bearer::new(graphs.session_id.to_string()),
        ))
        .set_json(json!({
            "displayName": "long",
            "description": null,
            "query": {
                "spatialBounds": {
                    "upperLeftCoordinate": { "x": 0.0, "y": 52.0 },
                    "lowerRightCoordinate": { "x": 52.0, "y": 0.0 }
                },
                "timeInterval": { "start": 1_396_310_400_000_i64, "end": 1_396_310_401_000_i64 }
            },
            "bindings": { long.clone(): 1 }
        }));
    let res = send_test_request(req, app_ctx.clone()).await;
    let status = res.status();
    let body = read_body_string(res).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        json_body(body.as_bytes())["error"],
        "UnknownParameter",
        "{body}"
    );
    assert!(body.contains(&cut), "{body}");
    assert!(body.len() < 1000, "{body}");
}

/// A number that does not fit an integer parameter (64 bits) or the integer field of the operator
/// that it targets (e.g. 32 bits) is a 400.
#[ge_context::test]
async fn it_rejects_numbers_that_do_not_fit_integer_fields(app_ctx: PostgresContext<NoTls>) {
    let graphs = register_test_graphs(&app_ctx).await;
    // `shift` without `minimum` and `maximum`, targeting the 32-bit `value` of `TimeShift`
    let id = register(
        &app_ctx,
        graphs.session_id,
        json!({
            "type": "Raster",
            "operator": shifted_raster("NDVI"),
            "parameters": [{
                "name": "shift",
                "type": "integer",
                "targets": ["/operator/params/value"]
            }]
        }),
    )
    .await;
    let id = id.as_str().unwrap();

    for (value, error) in [
        ("99999999999999999999999", "expected an integer"),
        ("-9223372036854775809", "expected an integer"),
        ("1e300", "expected an integer"),
        (
            "9223372036854775807",
            "The processing graph with bound parameters is invalid",
        ),
        (
            "2147483648",
            "The processing graph with bound parameters is invalid",
        ),
    ] {
        let uri = format!("/processingGraphs/{id}/metadata?param.shift={value}");
        let (status, _, body) = get(&app_ctx, graphs.session_id, &uri).await;
        let body = String::from_utf8_lossy(&body);
        assert_eq!(status, 400, "{value}: {body}");
        assert!(body.contains(error), "{value}: {body}");
    }

    let (status, _, body) = get(
        &app_ctx,
        graphs.session_id,
        &format!("/processingGraphs/{id}/metadata?param.shift=2147483647"),
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
}

/// A string parameter that targets the data id of a source binds a dataset by its name. The bound
/// dataset is loaded with the permissions of the requester: a user who can read the graph (or the
/// layer) and its default dataset gets no data of a dataset that only another user can read, also
/// right after that user requested the same binding.
#[ge_context::test]
#[allow(clippy::too_many_lines)]
async fn it_loads_bound_datasets_with_the_permissions_of_the_requester(
    app_ctx: PostgresContext<NoTls>,
) {
    use crate::api::handlers::ogc::tms_spec::CustomNativeTMS;
    use crate::layers::{
        layer::AddLayer,
        listing::LayerCollectionProvider,
        storage::{INTERNAL_PROVIDER_ID, LayerDb},
    };
    use crate::permissions::{Permission, PermissionDb, Role};
    use crate::util::tests::create_session_helper;

    // the admin owns the graph, the layer and both datasets: NDVI is readable by all registered
    // users, the land cover only by the admin
    let graphs = register_test_graphs(&app_ctx).await;
    let admin = app_ctx.session_by_id(graphs.session_id).await.unwrap();
    let db = app_ctx.session_context(admin).db();
    let layer_id = db
        .add_layer(
            AddLayer {
                name: "Parametrized NDVI".to_string(),
                description: "NDVI with a parameter that selects the dataset".to_string(),
                processing_graph: db.load_processing_graph(&graphs.raster).await.unwrap(),
                symbology: None,
                properties: vec![],
                metadata: Default::default(),
            },
            &db.get_root_layer_collection_id().await.unwrap(),
        )
        .await
        .unwrap();
    db.add_permission(
        Role::registered_user_role_id(),
        layer_id.clone(),
        Permission::Read,
    )
    .await
    .unwrap();

    let user = create_session_helper(&app_ctx).await.id;
    let land_cover = &graphs.land_cover;
    let id = graphs.raster;
    let tile = format!(
        "/ogc/{provider}/{layer_id}/collections/{layer_id}/map/tiles/{tms}/0/0/0?datetime=2014-04-01T00:00:00Z",
        provider = INTERNAL_PROVIDER_ID,
        tms = CustomNativeTMS::TILE_MATRIX_SET_ID,
    );
    let coverage_tile = tile.replace("/map/tiles/", "/coverage/tiles/");
    let get_map = format!(
        "/wms/{id}?service=WMS&version=1.3.0&request=GetMap&layers={id}&styles=&width=100&height=100&crs=EPSG:4326&bbox=-90.0,-180.0,90.0,180.0&format=image/png&transparent=FALSE&bgcolor=0xFFFFFF&time=2014-04-01T12%3A00%3A00.000%2B00%3A00&exceptions=application/json"
    );
    let metadata = format!("/processingGraphs/{id}/metadata?");
    let footprints = format!(
        "/processingGraphs/{id}/footprints?spatialBounds=-180,-90,180,90&timeInterval=2014-04-01T00:00:00.000Z/2014-05-01T00:00:00.000Z&attributes=0"
    );
    let uris = [tile, coverage_tile, get_map, metadata, footprints];
    let with_land_cover = |uri: &str| format!("{uri}&param.data={land_cover}");

    // the user reads the default dataset, so the binding is the only difference
    for uri in &uris {
        let (status, _, body) = get(&app_ctx, user, uri).await;
        assert_eq!(status, 200, "{uri}: {}", String::from_utf8_lossy(&body));
    }

    // first the admin, then the user, so that every cache has the bound graph and its data
    for uri in &uris {
        let uri = with_land_cover(uri);
        let (status, _, admin_body) = get(&app_ctx, graphs.session_id, &uri).await;
        assert_eq!(
            status,
            200,
            "{uri}: {}",
            String::from_utf8_lossy(&admin_body)
        );

        let (status, content_type, body) = get(&app_ctx, user, &uri).await;
        let text = String::from_utf8_lossy(&body);
        // the status is the one of any graph with a source that the user cannot read, e.g. a
        // WMS exception in JSON is a 200
        assert!(
            !status.is_success() || uri.starts_with("/wms/"),
            "{uri} should be rejected for the user, but is {status}: {text}"
        );
        assert!(
            content_type.contains("json"),
            "{uri} should answer with an error, not with data: {content_type}"
        );
        assert_ne!(body, admin_body, "{uri}");
        assert!(
            text.contains("PermissionDenied") || text.contains("UnknownDatasetName"),
            "{uri} should report a missing permission or an unknown dataset: {text}"
        );
    }

    // the binding cache still serves the admin
    let (status, _, body) = get(&app_ctx, graphs.session_id, &with_land_cover(&uris[0])).await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
}

/// Every operation that takes a processing graph id or a layer, i.e. that loads a graph to query
/// it or to describe its result, declares the `bindings` query parameter (or, for a POST, a
/// `bindings` property in its body).
///
/// It walks the OpenAPI document, so a new route of that kind without bindings fails it.
#[tokio::test]
async fn every_graph_endpoint_declares_bindings() {
    // operations that take a graph or a layer, but do not query or describe it
    let exempt = [
        // the definition of the layer, with its declarations
        "GET /layers/{provider}/{layer}",
        // registers the stored graph of the layer and returns its id
        "POST /layers/{provider}/{layer}/processingGraphId",
    ];

    let openapi = serde_json::to_value(ApiDoc::openapi()).unwrap();
    let schemas = &openapi["components"]["schemas"];
    let mut checked = Vec::new();
    for (path, item) in openapi["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
            let endpoint = format!("{} {path}", method.to_uppercase());
            if exempt.contains(&endpoint.as_str()) {
                continue;
            }
            let parameters = operation["parameters"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let path_parameter = |name: &str, schema: &str| {
                parameters.iter().any(|p| {
                    p["in"] == "path"
                        && (name.is_empty() || p["name"] == name)
                        && (schema.is_empty()
                            || p["schema"]["$ref"] == format!("#/components/schemas/{schema}"))
                })
            };
            let takes_graph = path_parameter("", "ProcessingGraphId");
            let takes_layer = path_parameter("", "DataProviderId")
                && (path_parameter("layer", "") || path_parameter("layerId", ""));
            // also by the path, so that a graph id or a layer whose path parameter is not typed
            // (e.g. a plain `{id}` string) is not skipped
            let graph_path = [
                "/processingGraphs/{",
                "/datasetFromProcessingGraph/{",
                "/plot/{",
                "/wms/{",
                "/wfs/{",
                "/wcs/{",
                "/ogc/",
            ]
            .iter()
            .any(|prefix| path.starts_with(prefix));
            // a layer of a provider: `/layers/{provider}/{layer}` and everything below it
            let layer_path = path.starts_with("/layers/{")
                && path
                    .trim_start_matches("/layers/")
                    .split('/')
                    .take(2)
                    .all(|segment| segment.starts_with('{'));
            if !(takes_graph || takes_layer || graph_path || layer_path) {
                continue;
            }

            let in_query = parameters
                .iter()
                .any(|p| p["in"] == "query" && p["name"] == "bindings");
            // the body schema, also if it is optional (`oneOf` with `null`)
            let body = &operation["requestBody"]["content"]["application/json"]["schema"];
            let body_refs = std::iter::once(body)
                .chain(body["oneOf"].as_array().into_iter().flatten())
                .filter_map(|schema| schema["$ref"].as_str());
            let in_body = body_refs
                .map(|r| &schemas[r.trim_start_matches("#/components/schemas/")])
                .any(|schema| schema["properties"].get("bindings").is_some());
            assert!(
                in_query || in_body,
                "{endpoint} takes a processing graph or a layer, but declares no bindings"
            );
            checked.push(endpoint);
        }
    }

    // the walk finds the endpoints (and fails if they vanish from the document)
    for expected in [
        "GET /processingGraphs/{id}",
        "GET /processingGraphs/{id}/metadata",
        "GET /processingGraphs/{id}/provenance",
        "GET /processingGraphs/{id}/allMetadata/zip",
        "GET /processingGraphs/{id}/footprints",
        "GET /processingGraphs/{id}/rasterStream",
        "GET /processingGraphs/{id}/vectorStream",
        "POST /datasetFromProcessingGraph/{id}",
        "GET /plot/{id}",
        "GET /plot/{provider}/{layer}",
        "POST /layers/{provider}/{layer}/dataset",
        "GET /wms/{processingGraph}",
        "GET /wfs/{processingGraph}",
        "GET /wcs/{processingGraph}",
        "GET /ogc/{dataConnectorId}/{layerId}/collections/{layerId}/map/tiles/{tileMatrixSetId}/{tileMatrix}/{tileRow}/{tileCol}",
    ] {
        assert!(
            checked.contains(&expected.to_string()),
            "{expected} is missing from {checked:#?}"
        );
    }
}
