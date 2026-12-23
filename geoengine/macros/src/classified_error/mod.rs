//! The derive macro of `ClassifiedError` and the attribute `#[classified_error]`, which
//! declares an error type and translates its attributes for `snafu` and the derive.
//!
//! Use them through `geoengine-error`, which re-exports them next to the trait.
//! The attribute grammar is documented there.

mod attribute;
mod declaration;
mod expand;
mod rules;

pub use declaration::{classified_error, without_attributes};
pub use expand::derive;
