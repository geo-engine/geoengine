#![allow(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    reason = "exceptions outside of the production code need no explanation"
)]
#![allow(clippy::unwrap_used, clippy::print_stdout, clippy::print_stderr)] // okay in benchmarks

use axum::http::header::{self, CONTENT_TYPE};
use geoengine_datatypes::{
    operations::image::{Colorizer, RgbaColor},
    primitives::{TimeGranularity, TimeStep},
};
use geoengine_services::{
    api::model::processing_graphs::{
        Aggregation, AggregationMin, GdalSource, GdalSourceParameters, RasterOperator,
        SingleRasterSource, TemporalRasterAggregation, TemporalRasterAggregationParameters,
        TypedOperator,
    },
    config::{Quota, QuotaTrackingMode, get_config_element},
    contexts::{ApplicationContext, SessionContext},
    processing_graphs::{processing_graph::ProcessingGraph, registry::ProcessingGraphRegistry},
    users::{UserAuth, UserDb},
    util::tests::{
        Bearer, TestRequest, add_ndvi_to_datasets2, send_test_request, with_temp_context,
    },
};
use std::time::Instant;

#[tokio::main]
async fn main() {
    eprintln!(
        "Starting benchmark, quota check enabled: {}",
        get_config_element::<Quota>().unwrap().mode == QuotaTrackingMode::Check
    );
    for i in 0..4 {
        let start = Instant::now();
        bench().await;
        println!("Run {i} time {:?}", start.elapsed());
    }
}

async fn bench() {
    with_temp_context(|app_ctx, _| async move {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let (_, dataset) = add_ndvi_to_datasets2(&app_ctx, true, true).await;

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::TemporalRasterAggregation(
                TemporalRasterAggregation {
                    r#type: Default::default(),
                    params: TemporalRasterAggregationParameters {
                        aggregation: Aggregation::Min(AggregationMin {
                            r#type: Default::default(),
                            ignore_no_data: false,
                        }),
                        window: TimeStep {
                            granularity: TimeGranularity::Days,
                            step: 1,
                        }
                        .into(),
                        window_reference: None,
                        output_type: None,
                    },
                    sources: Box::new(SingleRasterSource {
                        raster: RasterOperator::GdalSource(GdalSource {
                            r#type: Default::default(),
                            params: GdalSourceParameters {
                                data: dataset.into(),
                            },
                        }),
                    }),
                },
            ))
            .try_into()
            .unwrap(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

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

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "-90,-180,90,180"),
            ("width", "2000"),
            ("height", "2000"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!("custom:{}", serde_json::to_string(&colorizer).unwrap()),
            ),
            ("format", "image/png"),
            ("time", "2014-04-01T12:00:00.0Z"),
            ("exceptions", "JSON"),
        ];
        ctx.db()
            .update_quota_available_by_user(&session.user.id, 9999)
            .await
            .unwrap();

        let req = TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);
        assert_eq!(
            res.headers().get(&CONTENT_TYPE),
            Some(&header::HeaderValue::from_static("image/png"))
        );
    })
    .await;
}
