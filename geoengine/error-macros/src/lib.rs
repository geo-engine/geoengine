//! The derive macro of `ClassifiedError`.
//!
//! Use it through `geoengine-error`, which re-exports it next to the trait:
//! `use geoengine_error::ClassifiedError;` imports both.
//! The attribute grammar is documented there.

mod attribute;
mod expand;
mod rules;

use proc_macro::TokenStream;

/// Derives `geoengine_error::ClassifiedError` from a `#[classify(...)]` attribute on every
/// variant of an enum, or on a struct.
///
/// See the documentation of `geoengine_error` for the forms of the attribute.
#[proc_macro_derive(ClassifiedError, attributes(classify))]
pub fn derive_classified_error(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as syn::DeriveInput);
    expand::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
