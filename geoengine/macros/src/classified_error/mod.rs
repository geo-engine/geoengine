//! The derive macro of `ClassifiedError`.
//!
//! Use it through `geoengine-error`, which re-exports it next to the trait:
//! `use geoengine_error::ClassifiedError;` imports both.
//! The attribute grammar is documented there.

mod attribute;
mod expand;
mod rules;

pub use expand::derive;
