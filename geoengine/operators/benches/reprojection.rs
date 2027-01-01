//! Raster reprojection of the bench raster (see `common`; NDVI in EPSG:4326) to EPSG:3857: the whole extent, a
//! chain of two reprojections, a downsampled overview, a WMS tile and the cases where sub-queries of a tile share work:
//! several bands of a tile, and several time steps of a single tile, like a time slider.
//!
//! The group `resampling` queries the raster at another resolution, as the server wraps it for a
//! WMS `GetMap` request (`AdaptToGrid`). The resolutions come from the request
//! with non-square pixels of #1436 (0.176° × 0.088° on the 0.1° NDVI): `mixed` is coarser in x and
//! finer in y, `coarser` and `finer` are the square resolutions of its two axes. The `_tile` cases
//! query the one output tile that contains 10°E 50°N, so all three return the same number of
//! pixels and their times compare directly.
//!
//! The group `vector_reprojection` reprojects synthetic point and polygon chunks over Europe from
//! EPSG:4326, so that the time is the reprojection of the chunks and not reading them: to
//! EPSG:3857 and EPSG:32632, which Geodesy projects, and to ESRI:102013 (Europe Albers), which only
//! PROJ knows.
//!
//! `cargo bench -p geoengine-operators --bench reprojection`
#![allow(
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    reason = "exceptions outside of the production code need no explanation"
)]
#![allow(
    clippy::unwrap_used,
    clippy::print_stderr,
    reason = "okay in benchmarks"
)]

mod common;

use common::{Area, Case, Env, downsample, mercator, reproject, stack};
use criterion::{Criterion, criterion_group, criterion_main};
use futures::StreamExt;
use geoengine_datatypes::{
    collections::{FeatureCollectionInfos, MultiPointCollection, MultiPolygonCollection},
    primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, Coordinate2D, MultiPoint, MultiPolygon,
        SpatialPartition2D, SpatialResolution, TimeInterval, VectorQueryRectangle,
    },
    spatial_reference::{SpatialReference, SpatialReferenceAuthority},
};
use geoengine_operators::{
    engine::{
        InitializedVectorOperator, ProcessingGraphOperatorPath, QueryProcessor,
        SingleRasterOrVectorSource, TypedVectorOperator, TypedVectorQueryProcessor, VectorOperator,
    },
    mock::MockFeatureCollectionSource,
    processing::{
        DeriveOutRasterSpecsSource, Reprojection, ReprojectionParams, WarpDownsampling,
        WarpUpsampling,
    },
};
use std::collections::HashMap;
fn reprojection(c: &mut Criterion) {
    let env = Env::new();
    let mut cases = vec![
        // a WMS GetMap tile at zoom 4 over Europe; the EPSG:3857 coordinates assume global data
        (
            "wms_tile",
            env.case(
                mercator(env.raster()),
                Area::Part(SpatialPartition2D::new_unchecked(
                    Coordinate2D::new(0., 7_514_065.6),
                    Coordinate2D::new(2_504_688.5, 5_009_377.1),
                )),
                env.one_step(),
            ),
        ),
        // a time slider on the single output tile that contains 10°E 50°N: a 2 m square, so the
        // query selects exactly that tile
        (
            "tile_time6",
            env.case(
                mercator(env.raster()),
                Area::Part(SpatialPartition2D::new_unchecked(
                    Coordinate2D::new(1_113_194., 6_446_277.),
                    Coordinate2D::new(1_113_196., 6_446_275.),
                )),
                env.six_steps(),
            ),
        ),
    ];
    // Local only (`just backend bench`), skipped in CI (`GEOENGINE_BENCH_CI`): the whole-extent
    // cases take up to a second per iteration, beyond the ~60 ms budget of a CI case. The tile
    // cases above cover the reprojection in CI.
    if !common::ci() {
        cases.extend([
            (
                "extent",
                env.case(mercator(env.raster()), Area::Extent, env.one_step()),
            ),
            // the inner reprojection runs once per sub-query of the outer one
            (
                "chained",
                env.case(
                    reproject(mercator(env.raster()), SpatialReference::epsg_4326()),
                    Area::Extent,
                    env.one_step(),
                ),
            ),
            // a zoomed-out map of the whole world: downsampling nested over the reprojection
            (
                "overview",
                env.case(
                    downsample(mercator(env.raster()), 4.),
                    Area::Extent,
                    env.one_step(),
                ),
            ),
            // sub-queries of one tile that differ only by band
            (
                "bands3",
                env.case(
                    mercator(stack(vec![env.raster(), env.raster(), env.raster()])),
                    Area::Extent,
                    env.one_step(),
                ),
            ),
        ]);
    }

    let mut group = common::group(c, "reprojection");
    for (name, case) in &cases {
        env.bench(&mut group, name, case);
    }
    group.finish();
}

/// A tiny area around 10°E 50°N, so the query selects exactly the output tile that contains it.
fn tile_at_10e_50n() -> Area {
    Area::Part(SpatialPartition2D::new_unchecked(
        Coordinate2D::new(10., 50.000_001),
        Coordinate2D::new(10.000_001, 50.),
    ))
}

/// The resampling methods besides nearest neighbour for the `resolutions` of `resampling` in `area`,
/// named `<resolution>_<area_name>_<method>`. The tile has all of them, the extent only the
/// cheaper ones for coarser and finer outputs.
fn method_cases(
    env: &Env,
    resolutions: &[(&str, SpatialResolution)],
    area: impl Fn() -> Area,
    area_name: &str,
) -> Vec<(String, Case)> {
    let methods = [
        (
            "mixed",
            "average",
            WarpDownsampling::Average,
            WarpUpsampling::Nearest,
        ),
        (
            "coarser",
            "average",
            WarpDownsampling::Average,
            WarpUpsampling::Nearest,
        ),
        (
            "coarser",
            "mode",
            WarpDownsampling::Mode,
            WarpUpsampling::Nearest,
        ),
        (
            "finer",
            "bilinear",
            WarpDownsampling::Nearest,
            WarpUpsampling::Bilinear,
        ),
    ];
    let on_extent = [("coarser", "average"), ("finer", "bilinear")];
    methods
        .into_iter()
        .filter(|(name, method, _, _)| area_name == "tile" || on_extent.contains(&(*name, *method)))
        .map(|(name, method, downsampling, upsampling)| {
            let (_, resolution) = resolutions
                .iter()
                .find(|(resolution_name, _)| *resolution_name == name)
                .unwrap();
            (
                format!("{name}_{area_name}_{method}"),
                env.case(
                    env.resample_with_methods(
                        env.raster(),
                        SpatialReference::epsg_4326(),
                        *resolution,
                        (downsampling, upsampling),
                    ),
                    area(),
                    env.one_step(),
                ),
            )
        })
        .collect()
}

/// The `wms_tile` of `reprojection` with pixels that are coarser in x and finer in y than the
/// ~11 km of the reprojected raster, and with pixels that are finer in both axes: reprojection and
/// resampling in one wrapper, with nearest neighbour and with the other methods.
fn wms_3857_cases(env: &Env) -> Vec<(String, Case)> {
    let tile = || {
        Area::Part(SpatialPartition2D::new_unchecked(
            Coordinate2D::new(0., 7_514_065.6),
            Coordinate2D::new(2_504_688.5, 5_009_377.1),
        ))
    };
    let cases = [
        (
            "mixed_wms_3857",
            (19_568., 4_892.),
            WarpDownsampling::Nearest,
            WarpUpsampling::Nearest,
        ),
        (
            "mixed_wms_3857_average",
            (19_568., 4_892.),
            WarpDownsampling::Average,
            WarpUpsampling::Nearest,
        ),
        (
            "finer_wms_3857",
            (4_892., 4_892.),
            WarpDownsampling::Nearest,
            WarpUpsampling::Nearest,
        ),
        (
            "finer_wms_3857_bilinear",
            (4_892., 4_892.),
            WarpDownsampling::Nearest,
            WarpUpsampling::Bilinear,
        ),
    ];
    cases
        .into_iter()
        .map(|(name, (x, y), downsampling, upsampling)| {
            (
                name.to_string(),
                env.case(
                    env.resample_with_methods(
                        env.raster(),
                        SpatialReference::web_mercator(),
                        SpatialResolution::new_unchecked(x, y),
                        (downsampling, upsampling),
                    ),
                    tile(),
                    env.one_step(),
                ),
            )
        })
        .collect()
}

fn resampling(c: &mut Criterion) {
    let env = Env::new();
    let wgs84 = SpatialReference::epsg_4326();
    let resolutions = [
        ("mixed", SpatialResolution::new_unchecked(0.176, 0.088)),
        ("coarser", SpatialResolution::new_unchecked(0.176, 0.176)),
        ("finer", SpatialResolution::new_unchecked(0.088, 0.088)),
    ];
    let mut cases = Vec::new();
    for (name, resolution) in resolutions {
        cases.push((
            format!("{name}_tile"),
            env.case(
                env.resample(env.raster(), wgs84, resolution),
                tile_at_10e_50n(),
                env.one_step(),
            ),
        ));
    }
    cases.extend(method_cases(&env, &resolutions, tile_at_10e_50n, "tile"));
    cases.extend(wms_3857_cases(&env));
    // local only, see `reprojection`
    if !common::ci() {
        for (name, resolution) in resolutions {
            cases.push((
                format!("{name}_extent"),
                env.case(
                    env.resample(env.raster(), wgs84, resolution),
                    Area::Extent,
                    env.one_step(),
                ),
            ));
        }
    }

    if !common::ci() {
        cases.extend(method_cases(&env, &resolutions, || Area::Extent, "extent"));
    }

    let mut group = common::group(c, "resampling");
    for (name, case) in &cases {
        env.bench(&mut group, name, case);
    }
    group.finish();
}

/// The area of the synthetic features: Europe, inside the area of use of every target.
const VECTOR_AREA: ([f64; 2], [f64; 2]) = ([-5., 40.], [25., 60.]);

fn vector_reprojection(c: &mut Criterion) {
    // 1,000 features per chunk; CI only the smaller size, which keeps the PROJ polygons at ~60 ms
    let chunk_counts: &[usize] = if common::ci() { &[5] } else { &[5, 50] };
    let targets = [
        (
            "3857",
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
        ),
        (
            "32632",
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
        ),
        (
            "esri102013",
            SpatialReference::new(SpatialReferenceAuthority::Esri, 102_013),
        ),
    ];
    let env = Env::new();
    let mut group = common::group(c, "vector_reprojection");
    for &chunks in chunk_counts {
        for (target_name, target) in targets {
            for (kind, source) in [
                ("points", point_source(chunks)),
                ("polygons", polygon_source(chunks)),
            ] {
                let name = format!("{kind}{chunks}_{target_name}");
                let processor = env.runtime.block_on(vector_processor(&env, source, target));
                let query = VectorQueryRectangle::new(
                    BoundingBox2D::new_unchecked((-1e8, -1e8).into(), (1e8, 1e8).into()),
                    TimeInterval::default(),
                    ColumnSelection::all(),
                );
                let features = env
                    .runtime
                    .block_on(count_features(&processor, &query, &env));
                eprintln!("{name}: {chunks} chunks, {features} features");
                group.bench_function(&name, |b| {
                    b.to_async(&env.runtime)
                        .iter(|| count_features(&processor, &query, &env));
                });
            }
        }
    }
    group.finish();
}

/// `chunks` chunks of 1,000 points on a grid over [`VECTOR_AREA`]
fn point_source(chunks: usize) -> TypedVectorOperator {
    let collections = (0..chunks)
        .map(|chunk| {
            let points = (0..1000)
                .map(|i| {
                    MultiPoint::new(vec![vector_coordinate(chunk * 1000 + i, chunks * 1000)])
                        .unwrap()
                })
                .collect::<Vec<_>>();
            MultiPointCollection::from_data(
                points,
                vec![TimeInterval::default(); 1000],
                HashMap::new(),
                CacheHint::no_cache(),
            )
            .unwrap()
        })
        .collect();
    MockFeatureCollectionSource::multiple(collections).typed()
}

/// `chunks` chunks of 1,000 squares with 20 vertices each over [`VECTOR_AREA`]
fn polygon_source(chunks: usize) -> TypedVectorOperator {
    const SIZE: f64 = 0.05;
    let collections = (0..chunks)
        .map(|chunk| {
            let polygons = (0..1000)
                .map(|i| {
                    let c = vector_coordinate(chunk * 1000 + i, chunks * 1000);
                    let edge = |from: Coordinate2D, to: Coordinate2D| {
                        (0..5).map(move |step| {
                            let t = f64::from(step) / 5.;
                            Coordinate2D::new(
                                from.x + (to.x - from.x) * t,
                                from.y + (to.y - from.y) * t,
                            )
                        })
                    };
                    let corners = [
                        c,
                        Coordinate2D::new(c.x + SIZE, c.y),
                        Coordinate2D::new(c.x + SIZE, c.y + SIZE),
                        Coordinate2D::new(c.x, c.y + SIZE),
                    ];
                    let mut ring = (0..4)
                        .flat_map(|k| edge(corners[k], corners[(k + 1) % 4]))
                        .collect::<Vec<_>>();
                    ring.push(c);
                    MultiPolygon::new(vec![vec![ring]]).unwrap()
                })
                .collect::<Vec<_>>();
            MultiPolygonCollection::from_data(
                polygons,
                vec![TimeInterval::default(); 1000],
                HashMap::new(),
                CacheHint::no_cache(),
            )
            .unwrap()
        })
        .collect();
    MockFeatureCollectionSource::multiple(collections).typed()
}

/// The `index`th of `count` coordinates on a grid over [`VECTOR_AREA`]
fn vector_coordinate(index: usize, count: usize) -> Coordinate2D {
    let ([x0, y0], [x1, y1]) = VECTOR_AREA;
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "small grid"
    )]
    let columns = (count as f64).sqrt().ceil() as usize;
    #[allow(clippy::cast_precision_loss, reason = "small grid")]
    let (column, row, columns) = (
        (index % columns) as f64,
        (index / columns) as f64,
        columns as f64,
    );
    Coordinate2D::new(
        x0 + (x1 - x0) * column / columns,
        y0 + (y1 - y0) * row / columns,
    )
}

async fn vector_processor(
    env: &Env,
    source: TypedVectorOperator,
    target: SpatialReference,
) -> TypedVectorQueryProcessor {
    VectorOperator::typed(Reprojection {
        params: ReprojectionParams {
            target_spatial_reference: target,
            derive_out_spec: DeriveOutRasterSpecsSource::ProjectionBounds,
        },
        sources: SingleRasterOrVectorSource {
            source: source.into(),
        },
    })
    .initialize(ProcessingGraphOperatorPath::initialize_root(), &env.exe_ctx)
    .await
    .unwrap()
    .query_processor()
    .unwrap()
}

/// Runs the query and returns the number of features, which must not be 0.
async fn count_features(
    processor: &TypedVectorQueryProcessor,
    query: &VectorQueryRectangle,
    env: &Env,
) -> usize {
    let ctx = env.query_ctx.as_ref();
    let features = match processor {
        TypedVectorQueryProcessor::MultiPoint(p) => {
            p.query(query.clone(), ctx)
                .await
                .unwrap()
                .fold(0, |n, c| async move { n + c.unwrap().len() })
                .await
        }
        TypedVectorQueryProcessor::MultiPolygon(p) => {
            p.query(query.clone(), ctx)
                .await
                .unwrap()
                .fold(0, |n, c| async move { n + c.unwrap().len() })
                .await
        }
        _ => unreachable!("the bench has only points and polygons"),
    };
    assert_ne!(features, 0);
    features
}

criterion_group!(name = benches; config = common::criterion(); targets = reprojection, resampling, vector_reprojection);
criterion_main!(benches);
