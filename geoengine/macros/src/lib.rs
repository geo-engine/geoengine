#![cfg_attr(
    test,
    allow(
        clippy::allow_attributes,
        clippy::allow_attributes_without_reason,
        reason = "exceptions in tests need no explanation"
    )
)]
use proc_macro2::TokenStream;

mod api_operator;
mod classified_error;
mod testing;
mod typetag;
mod util;

type Result<T, E = syn::Error> = std::result::Result<T, E>;

/// A macro to generate tests for Geo Engine services.
/// It automatically spins up a database context.
///
/// # Parameters
///
/// - `tiling_spec` - a function that returns a [`geoengine_datatypes::raster::TilingSpecification`] to use for the test
/// - `query_ctx_chunk_size` - a function that returns a [`geoengine_operators::engine::ChunkByteSize`] to use for the test
/// - `test_execution` - `parallel` (default) or `serial`, which isolates this test from other tests
/// - `before` - a function that is called before the context is created and the test is executed
/// - `expect_panic` - if the test is expected to panic
/// - `user` - `"admin"` if created session should be admin session
/// - `quota_config` - a function that returns a [`crate::config::Quota`] to use for the test
/// - `oidc_db` - a tuple `(handle, f)` with
///     - `handle` being a handle of an OpenID-Connect endpoint, preventing it from dropping too early, and
///     - `f` begin function that returns a [`crate::users::OidcManager`] to use for the test
/// - `gdal_process_pool_config`- the config for the gdal process pool
///
#[proc_macro_attribute]
pub fn test(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    match testing::test(attr.into(), &item.clone().into()) {
        Ok(ts) => ts.into(),
        Err(e) => token_stream_with_error(item.into(), e).into(),
    }
}

/// This macro generates a type tag for a struct as part of the OpenAPI schema.
/// It creates a new enum with a single variant that is used as a type tag.
/// The type tag is used for serialization and deserialization as well as for schema generation.
///
/// # Parameters
/// - `value` - the value of the type tag
/// - `tag` - (optional) the name of the field that is used as a tag (default: `"type"`)
///
#[proc_macro_attribute]
pub fn type_tag(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    match typetag::type_tag(attr.into(), &item.clone().into()) {
        Ok(ts) => ts.into(),
        Err(e) => token_stream_with_error(item.into(), e).into(),
    }
}

/// Macro to generate an OpenAPI-described operator for our API.
/// The following topics are covered:
/// - Serialization and deserialization of the operator
/// - Generation of a type tag for the operator, which is used for serialization and deserialization as well as for schema generation
/// - OpenAPI Schema generation by deriving [`ToSchema`] for the operator
/// - Specification of an OpenAPI title and examples for the operator, which is used for schema generation and documentation
/// - Validation of the operator's fields, where `params` is necessary and `sources` is optional
///
/// # Parameters
/// - `examples` - JSON examples of the operator, which are used for schema generation and documentation
/// - `title` - (optional) the title of the operator, which is used for schema generation and documentation. Default: the name of the struct
///
#[proc_macro_attribute]
pub fn api_operator(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    match api_operator::api_operator(attr.into(), &item.clone().into()) {
        Ok(ts) => ts.into(),
        Err(e) => token_stream_with_error(item.into(), e).into(),
    }
}

/// Derives `geoengine_error::ClassifiedError` from a `#[classify(...)]` attribute on every
/// variant of an enum, or on a struct.
///
/// Use it through `geoengine-error`, which re-exports it next to the trait.
/// See the documentation of `geoengine_error` for the forms of the attribute.
#[proc_macro_derive(ClassifiedError, attributes(classify))]
pub fn derive_classified_error(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    classified_error::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Declares an error type: derives `Debug`, `snafu::Snafu` and `ClassifiedError`, and
/// translates `#[error(...)]` on the variants (or the struct) and `#[source]` on fields.
///
/// Use it through `geoengine-error`, which re-exports it.
/// See the documentation of `geoengine_error` for its arguments and attributes.
#[proc_macro_attribute]
pub fn classified_error(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    match classified_error::classified_error(attr.into(), item.clone().into()) {
        Ok(ts) => ts.into(),
        Err(e) => {
            token_stream_with_error(classified_error::without_attributes(item.into()), e).into()
        }
    }
}

fn token_stream_with_error(mut tokens: TokenStream, error: syn::Error) -> TokenStream {
    tokens.extend(error.into_compile_error());
    tokens
}
