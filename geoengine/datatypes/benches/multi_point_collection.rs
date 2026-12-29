#![allow(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    reason = "exceptions outside of the production code need no explanation"
)]
#![allow(clippy::unwrap_used)] // okay in benchmarks

use criterion::{Criterion, criterion_group, criterion_main};
use geoengine_datatypes::collections::{
    BuilderProvider, FeatureCollectionInfos, FeatureCollectionModifications,
    GeoFeatureCollectionRowBuilder, MultiPointCollection, MultiPolygonCollection,
};
use geoengine_datatypes::primitives::{
    CacheHint, Coordinate2D, FeatureData, FeatureDataType, FeatureDataValue, MultiPolygon,
    TimeInterval,
};
use std::collections::HashMap;
use std::hint::black_box;

fn multi_point_collection_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("MultiPointCollection");

    group.bench_function("Builder Plain 100", |b| {
        b.iter(|| {
            let mut builder = MultiPointCollection::builder().finish_header();
            for i in 0..100 {
                builder.push_geometry(Coordinate2D::new(i as f64, i as f64).into());
                builder.push_time_interval(TimeInterval::new_unchecked(i, i + 1));
                builder.finish_row();
            }
            black_box(builder.build())
        });
    });

    group.bench_function("Builder with Number 100", |b| {
        b.iter(|| {
            let mut builder = MultiPointCollection::builder();
            builder
                .add_column("number".into(), FeatureDataType::Float)
                .unwrap();
            let mut builder = builder.finish_header();
            for i in 0..100 {
                builder.push_geometry(Coordinate2D::new(i as f64, i as f64).into());
                builder.push_time_interval(TimeInterval::new_unchecked(i, i + 1));
                builder
                    .push_data("number", FeatureDataValue::Float(i as f64))
                    .unwrap();
                builder.finish_row();
            }
            black_box(builder.build())
        });
    });

    group.bench_function("Filter multi point chunk", |b| {
        b.iter_batched(
            || {
                let mut builder = MultiPointCollection::builder();
                builder
                    .add_column("float".into(), FeatureDataType::Float)
                    .unwrap();
                builder
                    .add_column("int".into(), FeatureDataType::Int)
                    .unwrap();
                builder
                    .add_column("text".into(), FeatureDataType::Text)
                    .unwrap();
                let mut builder = builder.finish_header();
                for i in 0.. {
                    builder.push_geometry(Coordinate2D::new(i as f64, i as f64).into());
                    builder.push_time_interval(TimeInterval::new_unchecked(i, i + 1));

                    // add some nulls
                    if i % 10 == 0 {
                        builder.push_null("float").unwrap();
                        builder.push_null("int").unwrap();
                        builder.push_null("text").unwrap();
                    } else {
                        builder
                            .push_data("float", FeatureDataValue::Float(i as f64))
                            .unwrap();
                        builder.push_data("int", FeatureDataValue::Int(i)).unwrap();
                        builder
                            .push_data("text", FeatureDataValue::Text(i.to_string()))
                            .unwrap();
                    }

                    builder.finish_row();

                    // from settings-default.toml
                    if builder.estimate_memory_size() >= 1_048_576 {
                        break;
                    }
                }
                builder.build().unwrap()
            },
            |data| {
                let third = data.len() / 3;

                data.column_range_filter(
                    "float",
                    &[
                        FeatureDataValue::Float(0.)..=FeatureDataValue::Float(third as f64),
                        FeatureDataValue::Float(2. * third as f64)
                            ..=FeatureDataValue::Float(3. * third as f64),
                    ],
                    true,
                )
                .unwrap();

                black_box(data)
            },
            criterion::BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn size_estimation_benchmarks(c: &mut Criterion) {
    let mut group = c.benchmark_group("MultiPointCollection");

    // sources and joins estimate the size after each feature to decide whether the chunk is full
    for number_of_columns in [1, 10, 50] {
        group.bench_function(
            format!("Builder estimating size per row, {number_of_columns} columns"),
            |b| {
                let columns: Vec<String> = (0..number_of_columns)
                    .map(|i| format!("column_{i}"))
                    .collect();
                b.iter(|| {
                    let mut builder = MultiPointCollection::builder();
                    for column in &columns {
                        builder
                            .add_column(column.clone(), FeatureDataType::Float)
                            .unwrap();
                    }
                    let mut builder = builder.finish_header();
                    for i in 0..100 {
                        builder.push_geometry(Coordinate2D::new(i as f64, i as f64).into());
                        builder.push_time_interval(TimeInterval::new_unchecked(i, i + 1));
                        for column in &columns {
                            builder
                                .push_data(column, FeatureDataValue::Float(i as f64))
                                .unwrap();
                        }
                        builder.finish_row();
                        black_box(builder.estimate_memory_size());
                    }
                    black_box(builder.build())
                });
            },
        );
    }

    group.finish();
}

fn time_intervals(length: usize) -> Vec<TimeInterval> {
    (0..length as i64)
        .map(|i| TimeInterval::new_unchecked(i, i + 1))
        .collect()
}

fn attributes(length: usize) -> HashMap<String, FeatureData> {
    [(
        "number".to_string(),
        FeatureData::Float((0..length).map(|i| i as f64).collect()),
    )]
    .into()
}

fn points(length: usize) -> MultiPointCollection {
    MultiPointCollection::from_data(
        (0..length)
            .map(|i| Coordinate2D::new(i as f64, i as f64).into())
            .collect(),
        time_intervals(length),
        attributes(length),
        CacheHint::no_cache(),
    )
    .unwrap()
}

fn polygons(length: usize, vertices: usize) -> MultiPolygonCollection {
    let ring = |offset: f64| {
        let mut ring: Vec<Coordinate2D> = (0..vertices - 1)
            .map(|i| {
                let angle = i as f64 / (vertices - 1) as f64 * std::f64::consts::TAU;
                Coordinate2D::new(offset + angle.cos(), offset + angle.sin())
            })
            .collect();
        ring.push(ring[0]);
        ring
    };

    MultiPolygonCollection::from_data(
        (0..length)
            .map(|i| MultiPolygon::new(vec![vec![ring(i as f64)]]).unwrap())
            .collect(),
        time_intervals(length),
        attributes(length),
        CacheHint::no_cache(),
    )
    .unwrap()
}

fn filter_and_append_benchmarks<C>(c: &mut Criterion, name: &str, collection: &C)
where
    C: FeatureCollectionInfos + FeatureCollectionModifications,
{
    let mut group = c.benchmark_group(name);

    let mut bench_filter = |mask_name: &str, is_kept: fn(usize) -> bool| {
        let mask: Vec<bool> = (0..collection.len()).map(is_kept).collect();
        group.bench_function(format!("Filter keeping {mask_name}"), |b| {
            b.iter(|| black_box(collection.filter(mask.clone()).unwrap()));
        });
    };
    bench_filter("every 10th", |i| i % 10 == 0);
    bench_filter("all but every 10th", |i| i % 10 != 0);
    bench_filter("first half", |i| i < 5_000);
    bench_filter("all", |_| true);

    group.bench_function("Append", |b| {
        b.iter(|| black_box(collection.append(collection).unwrap()));
    });

    group.finish();
}

fn modification_benchmarks(c: &mut Criterion) {
    filter_and_append_benchmarks(c, "10,000 points", &points(10_000));
    filter_and_append_benchmarks(c, "10,000 polygons with 20 vertices", &polygons(10_000, 20));
}

criterion_group!(
    benches,
    multi_point_collection_benchmarks,
    size_estimation_benchmarks,
    modification_benchmarks
);
criterion_main!(benches);
