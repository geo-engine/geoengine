//! The visual point clustering of a viewport, from the source chunks to the output collection.
//!
//! The dense cases have many points per grid cell, so nearly all of the time is spent on merging
//! points into cells. The difference between them is the aggregation of the attributes.
//! In the sparse case, most points keep their own cell, so it measures the quadtree.
//!
//! It is not part of the CI benchmarks, because its cases take too long.
//!
//! `cargo bench -p geoengine-operators --bench visual_point_clustering`
#![allow(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    reason = "exceptions outside of the production code need no explanation"
)]
#![allow(clippy::unwrap_used, reason = "okay in benchmarks")]

mod common;

use criterion::{Criterion, criterion_group, criterion_main};
use futures::StreamExt;
use geoengine_datatypes::{
    collections::{FeatureCollectionInfos, MultiPointCollection},
    primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, FeatureData, MultiPoint, TimeInterval,
        VectorQueryRectangle,
    },
    raster::TilingSpecification,
    util::{NonNegativeFiniteF64, PositiveFiniteF64, test::TestDefault},
};
use geoengine_operators::{
    engine::{
        MockExecutionContext, ProcessingGraphOperatorPath, QueryProcessor, SingleVectorSource,
        VectorOperator,
    },
    mock::MockFeatureCollectionSource,
    processing::{
        AttributeAggregateDef, AttributeAggregateType, CircleTime, ClusteringTime,
        VisualPointClustering, VisualPointClusteringParams,
    },
};
use rand::{RngExt, SeedableRng, rngs::SmallRng};
use std::{
    collections::{BTreeMap, HashMap},
    hint::black_box,
};

const CHUNKS: usize = 16;
const FULL_HD: (f64, f64) = (1920., 1080.);
const LARGE: (f64, f64) = (8192., 4608.);

const FLOAT_COLUMNS: [&str; 3] = ["temperature", "elevation", "precipitation"];
const TEXT_COLUMNS: [&str; 2] = ["scientific_name", "country"];

struct Case {
    name: &'static str,
    points: usize,
    /// width and height of the viewport in pixels, one unit is one pixel
    size: (f64, f64),
    /// all points are in this many small squares, or evenly distributed if there are none
    hot_spots: usize,
    with_attributes: bool,
}

fn chunks(case: &Case) -> Vec<MultiPointCollection> {
    let mut rng = SmallRng::seed_from_u64(42);
    let (width, height) = case.size;
    let hot_spots: Vec<(f64, f64)> = (0..case.hot_spots)
        .map(|_| {
            (
                rng.random_range(0.0..width - 100.),
                rng.random_range(0.0..height - 100.),
            )
        })
        .collect();

    let size = case.points / CHUNKS;

    (0..CHUNKS)
        .map(|_| {
            let points: Vec<(f64, f64)> = (0..size)
                .map(|_| {
                    if hot_spots.is_empty() {
                        return (rng.random_range(0.0..width), rng.random_range(0.0..height));
                    }
                    let (x, y) = hot_spots[rng.random_range(0..hot_spots.len())];
                    (
                        x + rng.random_range(0.0..100.),
                        y + rng.random_range(0.0..100.),
                    )
                })
                .collect();

            let mut data = HashMap::new();
            if case.with_attributes {
                for column in FLOAT_COLUMNS {
                    let values = (0..size).map(|_| rng.random_range(0.0..100.)).collect();
                    data.insert(column.to_string(), FeatureData::Float(values));
                }
                for column in TEXT_COLUMNS {
                    let values = (0..size)
                        .map(|_| format!("{column} {}", rng.random_range(0..1000)))
                        .collect();
                    data.insert(column.to_string(), FeatureData::Text(values));
                }
            }

            MultiPointCollection::from_data(
                MultiPoint::many(points).unwrap(),
                vec![TimeInterval::default(); size],
                data,
                CacheHint::max_duration(),
            )
            .unwrap()
        })
        .collect()
}

fn clustering(case: &Case) -> VisualPointClustering {
    let aggregates = |columns: &[&str], aggregate_type| {
        columns
            .iter()
            .map(|column| {
                (
                    (*column).to_string(),
                    AttributeAggregateDef {
                        column_name: (*column).to_string(),
                        aggregate_type,
                        measurement: None,
                    },
                )
            })
            .collect::<Vec<_>>()
    };

    let column_aggregates = if case.with_attributes {
        aggregates(&FLOAT_COLUMNS, AttributeAggregateType::MeanNumber)
            .into_iter()
            .chain(aggregates(
                &TEXT_COLUMNS,
                AttributeAggregateType::StringSample,
            ))
            .collect()
    } else {
        BTreeMap::new()
    };

    // radius and delta are the values of the UI
    VisualPointClustering {
        params: VisualPointClusteringParams {
            min_radius_px: PositiveFiniteF64::new(10.).unwrap(),
            delta_px: NonNegativeFiniteF64::new(1.).unwrap(),
            resolution: PositiveFiniteF64::new(1.).unwrap(),
            radius_column: "radius".to_string(),
            count_column: "count".to_string(),
            time: ClusteringTime::default(),
            circle_time: CircleTime::default(),
            column_aggregates,
        },
        sources: SingleVectorSource {
            vector: MockFeatureCollectionSource::multiple(chunks(case)).typed(),
        },
    }
}

fn clustering_bench(c: &mut Criterion) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let exe_ctx = MockExecutionContext::new_with_tiling_spec_and_tokio_handle(
        TilingSpecification::test_default(),
        runtime.handle(),
    );
    // the query context takes the processing runtime from the current one
    let query_ctx = {
        let _guard = runtime.enter();
        exe_ctx.mock_query_context_test_default()
    };

    let mut group = common::group(c, "visual_point_clustering");
    for case in [
        Case {
            name: "dense_500k",
            points: 500_000,
            size: FULL_HD,
            hot_spots: 100,
            with_attributes: false,
        },
        Case {
            name: "dense_500k_attributes",
            points: 500_000,
            size: FULL_HD,
            hot_spots: 100,
            with_attributes: true,
        },
        Case {
            name: "sparse_200k",
            points: 200_000,
            size: LARGE,
            hot_spots: 0,
            with_attributes: false,
        },
    ] {
        let processor = runtime
            .block_on(
                clustering(&case)
                    .typed()
                    .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx),
            )
            .unwrap()
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();
        let query = VectorQueryRectangle::new(
            BoundingBox2D::new((0., 0.).into(), case.size.into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        group.bench_function(case.name, |b| {
            b.to_async(&runtime).iter(|| async {
                let mut stream = processor.query(query.clone(), &query_ctx).await.unwrap();
                let mut circles = 0;
                while let Some(chunk) = stream.next().await {
                    circles += chunk.unwrap().len();
                }
                black_box(circles)
            });
        });
    }
    group.finish();
}

criterion_group!(name = benches; config = common::criterion(); targets = clustering_bench);
criterion_main!(benches);
