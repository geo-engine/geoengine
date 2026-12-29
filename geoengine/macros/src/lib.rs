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
mod db_action;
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

/// Names the action of a db function of `geoengine-services` once, for every failure of the
/// database in its body.
///
/// The body runs as a block of type `DbResult<T, E>` (from `crate::util::postgres`), with `T` and
/// `E` taken from the return type `Result<T, E>`. In it, a bare `?` converts errors of Postgres
/// and of the connection pool, and passes the errors of the module on unchanged (any error that
/// is marked as `DbDomainError` and converts into `E`). A failure of the database is then wrapped
/// in the context selector given as the argument, so the function returns `Result<T, E>`:
///
/// ```ignore
/// #[db_action(project_error::DeleteProject { project })]
/// async fn delete_project(&self, project: ProjectId) -> Result<(), ProjectDbError> {
///     let mut conn = self.conn_pool.get().await?;
///     // …
///     Ok(())
/// }
/// ```
///
/// expands to
///
/// ```ignore
/// async fn delete_project(&self, project: ProjectId) -> Result<(), ProjectDbError> {
///     let db_action_context = project_error::DeleteProject { project };
///     DbResultExt::db_context(
///         db_action_body::<Result<(), ProjectDbError>, _, _, _>(async {
///             let mut conn = self.conn_pool.get().await?;
///             // …
///             Ok(())
///         })
///         .await,
///         db_action_context,
///     )
/// }
/// ```
///
/// # Arguments
///
/// - `module_error::Action { … }`: the selector is built **before** the body runs, so the body may
///   move or consume the parameters that the selector copied. Use it for `Copy` ids.
/// - `with = || module_error::Action { … }`: the closure is called **after** the body, and only if
///   the database failed, like `DbResultExt::with_db_context`. Use it only when a field must be
///   cloned (`name: name.clone()`), so that the clone happens only on a failure; the body must not
///   consume what the closure uses.
///
/// The selector may use the parameters and `self`, but not the locals of the body.
///
/// # Selectors
///
/// The variant of an action is named after the action, without a suffix, and its selector is
/// reached through the selector module of the module's error enum, named `<module>_error`
/// (`#[classified_error(module = project_error)]`), e.g.
/// `#[db_action(layer_error::LoadLayer { layer: id.clone() })]`. An error enum in an `error.rs`
/// whose selectors are already used as `error::…` is imported under that name instead
/// (`use super::error as netcdf_error;`).
///
/// # Supported functions
///
/// - an `async fn` (free, inherent, or in an impl of a trait with native `async fn` or
///   `fn … -> impl Future + Send`),
/// - an `async fn` in an `#[async_trait]` impl: `#[async_trait]` expands first, and the macro
///   wraps the body inside the boxed future that it generated.
///
/// The return type is `Result<T, E>` or an alias of it, like `Result<T>` with a default error type.
///
/// # In the body
///
/// - A `return Err(e)` needs `e.into()`, since the body returns `DbResult`.
/// - A call of another db function, or of a permission check, passes its error on with `?`. A
///   helper that takes a connection or transaction returns `DbResult<T, E>` (or the foreign
///   `Result` of Postgres), so that its database failures get the context of the calling action;
///   `DbResultExt::domain_context` and `DbResultExt::map_domain` wrap only its domain errors.
/// - An async block does not coerce its result: a `Box<dyn Trait>` in the result must be cast
///   (`Ok(Box::new(meta_data) as Box<dyn MetaData<_, _, _>>)`).
#[proc_macro_attribute]
pub fn db_action(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    match db_action::db_action(attr.into(), &item.clone().into()) {
        Ok(ts) => ts.into(),
        Err(e) => token_stream_with_error(item.into(), e).into(),
    }
}

fn token_stream_with_error(mut tokens: TokenStream, error: syn::Error) -> TokenStream {
    tokens.extend(error.into_compile_error());
    tokens
}
