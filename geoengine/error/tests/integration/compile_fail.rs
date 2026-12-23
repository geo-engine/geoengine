/// Compile errors of `#[derive(ClassifiedError)]`, with their spans, in `tests/compile-fail/`.
///
/// Regenerate the expected `.stderr` files with `TRYBUILD=overwrite`.
#[test]
fn it_rejects_unclassified_variants_and_malformed_attributes() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile-fail/*.rs");
}
