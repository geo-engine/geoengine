#![allow(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    reason = "exceptions outside of the production code need no explanation"
)]
#![allow(clippy::unwrap_used, clippy::print_stdout, clippy::print_stderr)] // okay in benchmarks

use futures::{Future, StreamExt};
use geoengine_datatypes::{
    primitives::{BandSelection, RasterQueryRectangle, TimeInterval},
    raster::RenameBands,
    raster::{GridBoundingBox2D, RasterDataType, RasterTile2D},
    util::test::TestDefault,
};
use geoengine_operators::{
    engine::{
        MockExecutionContext, MultipleRasterSources, ProcessingGraphOperatorPath, RasterOperator,
        SingleRasterSource, TypedRasterOperator,
    },
    processing::{Expression, ExpressionParams, RasterStacker, RasterStackerParams},
    source::{GdalSource, GdalSourceParameters},
    util::{Result, gdal::add_ndvi_dataset, number_statistics::NumberStatistics},
};
use serde::Serialize;

#[derive(Serialize)]
struct OutputRow {
    expression_mean: f64,
    expression_std_dev: f64,
}

fn expression_on_sources(a: TypedRasterOperator, b: TypedRasterOperator) -> TypedRasterOperator {
    Expression {
        params: ExpressionParams {
            expression: "(A - B) / (A + B)".to_string(),
            output_type: RasterDataType::F64,
            output_band: None,
            map_no_data: false,
        },
        sources: SingleRasterSource {
            raster: RasterStacker {
                params: RasterStackerParams {
                    rename_bands: RenameBands::Default,
                },
                sources: MultipleRasterSources {
                    rasters: vec![a, b],
                },
            }
            .typed(),
        },
    }
    .typed()
}

fn ndvi_source(execution_context: &mut MockExecutionContext) -> TypedRasterOperator {
    let ndvi_id = add_ndvi_dataset(execution_context);

    let gdal_operator = GdalSource {
        params: GdalSourceParameters::new(ndvi_id),
    };

    gdal_operator.typed()
}

#[tokio::main]
async fn main() {
    const RUNS: usize = 5;

    let mut execution_context = MockExecutionContext::test_default();
    let query_context = execution_context.mock_query_context_test_default();

    let ndvi_source = ndvi_source(&mut execution_context);

    let expression = expression_on_sources(ndvi_source.clone(), ndvi_source);

    let expression_processor = expression
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &execution_context,
        )
        .await
        .unwrap()
        .query_processor()
        .unwrap()
        .get_f64()
        .unwrap();

    // World in 36000x18000 pixels",
    let qrect = RasterQueryRectangle::new(
        GridBoundingBox2D::new([-9000, -18000], [8999, 17999]).unwrap(),
        TimeInterval::new(1_388_534_400_000, 1_388_534_400_000 + 1000).unwrap(),
        BandSelection::first(),
    );

    let mut times = NumberStatistics::default();

    for _ in 0..RUNS {
        let (time, result) = time_it(|| async {
            let native_query = expression_processor
                .raster_query(qrect.clone(), &query_context)
                .await
                .unwrap();

            native_query.map(Result::unwrap).collect().await
        })
        .await;

        times.add(time);

        std::hint::black_box(result);
    }

    let mut csv = csv::WriterBuilder::new()
        .delimiter(b';')
        .has_headers(true)
        .from_writer(std::io::stdout());

    csv.serialize(OutputRow {
        expression_mean: times.mean(),
        expression_std_dev: times.std_dev(),
    })
    .unwrap();
}

async fn time_it<F, Fut>(f: F) -> (f64, Vec<RasterTile2D<f64>>)
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Vec<RasterTile2D<f64>>>,
{
    let start = std::time::Instant::now();
    let result = f().await;
    let end = start.elapsed();
    let secs = end.as_secs() as f64 + f64::from(end.subsec_nanos()) / 1_000_000_000.0;

    // println!("{} took {} seconds", name, secs);

    (secs, result)
}
