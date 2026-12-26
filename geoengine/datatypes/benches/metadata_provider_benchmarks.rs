use criterion::{Criterion, criterion_group, criterion_main};

use geoengine_datatypes::{
    primitives::BoundingBox2D,
    spatial_reference::{
        CrsMetadataLookup, ProjCrsMetadataProvider, SpatialReference, SpatialReferenceAuthority,
        StaticCrsMetadataProvider,
    },
};

fn get_test_cases() -> Vec<(&'static str, SpatialReference)> {
    vec![
        (
            "EPSG:4326 (Global WGS84)",
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 4326),
        ),
        (
            "EPSG:25832 (UTM Zone 32N / Regional)",
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 25832),
        ),
        (
            "ESRI:102033 (South America Albers)",
            SpatialReference::new(SpatialReferenceAuthority::Esri, 102_033),
        ),
    ]
}

/// Looking up the metadata, as every caller does, e.g., the reprojection
fn bench_lookup(c: &mut Criterion) {
    for (srs_label, spatial_reference) in get_test_cases() {
        let mut group = c.benchmark_group(format!("Metadata Lookup/{srs_label}"));

        group.bench_function("ProjProvider", |b| {
            b.iter(|| criterion::black_box(ProjCrsMetadataProvider.lookup(spatial_reference)));
        });

        group.bench_function("StaticProvider", |b| {
            b.iter(|| criterion::black_box(StaticCrsMetadataProvider.lookup(spatial_reference)));
        });

        group.finish();
    }
}

/// Reading the area of use from metadata that was looked up before
fn bench_area_of_use(c: &mut Criterion) {
    for (srs_label, spatial_reference) in get_test_cases() {
        let metadata = StaticCrsMetadataProvider
            .lookup(spatial_reference)
            .expect("the test cases should be in the static registry");

        let mut group = c.benchmark_group(format!("Area of Use/{srs_label}"));

        group.bench_function("area_of_use", |b| {
            b.iter(|| criterion::black_box(metadata.area_of_use::<BoundingBox2D>()));
        });

        group.bench_function("area_of_use_projected", |b| {
            b.iter(|| criterion::black_box(metadata.area_of_use_projected::<BoundingBox2D>()));
        });

        group.finish();
    }
}

criterion_group!(lookup_benches, bench_lookup);
criterion_group!(area_of_use_benches, bench_area_of_use);

criterion_main!(lookup_benches, area_of_use_benches);
