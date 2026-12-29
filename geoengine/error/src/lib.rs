//! The errors of Geo Engine: their classification, independent of how they are reported (HTTP,
//! logs, tasks), and their reports for logs and humans.
//!
//! This crate is the lowest crate of the workspace, so that every crate can classify its errors.
//! It depends on no other Geo Engine crate but `geoengine-macros`, which holds the derive of
//! [`ClassifiedError`].
//!
//! # Classification
//!
//! Every error type of the backend implements [`ClassifiedError`] and answers three questions
//! for each level of its cause chain:
//!
//! - **What kind of error is it?** ([`ErrorKind`]), seen from whoever caused the operation.
//! - **May retrying help?** ([`Transience`])
//! - **May its own display text be shown to API users?** ([`Visibility`])
//!
//! Declare an error type with the attribute [`classified_error`] (see
//! [Declaring an error type](#declaring-an-error-type)).
//! Every variant of an enum, or the struct, has an `#[error(...)]` attribute with its
//! classification and its display text; a variant without one does not compile, so that a new
//! variant is classified when it is added.
//! The classification decides both the kind of the variant and its classified source.
//!
//! # Rules
//!
//! - **Leaf variants** have a [`Classification`]: a kind (`invalid_input`, `not_found`,
//!   `unauthenticated`, `permission_denied`, `conflict`, `external`, `internal`, `cancelled`) and
//!   modifiers that adjust its defaults (`transient`, `internal_message`, `public_message`).
//! - **Wrapping variants** that add no information of their own (`#[error(transparent)]`
//!   variants and variants that only bundle the error of another module) are `wrapping`
//!   ([`ErrorLevel::wrapping`]): their classification is the one of their source, and the source
//!   is the next level of the classified chain.
//!   A wrapping variant whose display text only names the category of its source
//!   (`Expression error`, `A permission error occurred`) is a `label`
//!   ([`ErrorLevel::label`]): API responses leave out its message, so that they start with
//!   the level that says what happened, while the log keeps it.
//!   A wrapping variant whose text says what failed (`Could not create project`) stays
//!   `wrapping`.
//!   A level that decides the classification itself but whose text is a category label all the
//!   same marks it with [`ErrorLevel::as_label`].
//! - **Variants with a meaning of their own** decide their kind themselves, even if they have a
//!   classified source, e.g. "could not resolve the dataset name" over a database error, and
//!   keep the source in the chain with `caused_by` ([`Classification::caused_by`]).
//!   Two answers come from the source nevertheless:
//!   - **Transience is inherited**: the level is transient if it or its source is.
//!     Whether a retry can help is decided by the root cause, not by the level that describes
//!     it: a "not found" over a timed out database query may well succeed on a retry.
//!   - **Cancellation is inherited**: a level over an [`ErrorKind::Cancelled`] source is
//!     cancelled, too. A cancelled query below "could not produce the tile" is still the
//!     caller's cancellation, not a fault of the server.
//! - A variant whose display text **embeds the text of its source** (`"…: {source}"`) must not be
//!   more public than that source: use `embedding` ([`Classification::embedding`]) for a
//!   classified source and `internal_message` for a foreign one.
//! - Sources of foreign crates are never public and end the classified chain: the variant is a
//!   leaf.
//! - **Boxed sources** (`Box<dyn ErrorSource>`, `Box<dyn Error + Send + Sync>`) are recovered
//!   with `recover(...)` ([`recover_classified`]) if they are one of our own error types, and
//!   the variant falls back to its own conservative classification otherwise.
//!   A boxed field that can hold an error of a higher crate, which the defining crate cannot
//!   name, has the type `Box<dyn ClassifiedErrorSource>` instead.
//!   If the field must also hold foreign errors, the higher crate boxes its classified errors
//!   with [`ClassifiedBox::boxed`], and the lower crate recovers the [`ClassifiedBox`].
//!   [`recover_classified`] looks through a [`ClassifiedBox`], so `recover(T)` also recovers an
//!   error of type `T` that was boxed into one, e.g. by [`BoxedResultExt::boxed_context`].
//!
//! # Declaring an error type
//!
//! `#[classified_error]` on an enum or a struct derives `Debug`, `snafu::Snafu` and
//! [`ClassifiedError`], and translates the attributes below into those of `snafu` and of the
//! derive. Error types use only these attributes, never `#[snafu(...)]` or `#[classify(...)]`.
//! The crate that declares the type needs `snafu` as a dependency, since the generated code and
//! the context selectors use it.
//! Other derives (`Clone`, `PartialEq`, …), doc comments and other attributes stay as they are.
//!
//! | On the type | Meaning |
//! | --- | --- |
//! | `#[classified_error]` | context selectors are `pub(crate)` and named like their variant, without suffix; the one of a struct has the suffix `Context` (`ParseError` has `ParseContext`) |
//! | `#[classified_error(visibility = pub)]` | another visibility of the context selectors |
//! | `#[classified_error(module)]`, `#[classified_error(module = name)]` | the context selectors of an enum are in a module of their own, named after the enum (`snafu`'s default) or `name` |
//! | `#[classified_error(debug = false)]` | no derive of `Debug`, for a type with a hand-written `Debug` |
//! | `#[classified_error(strict)]` | checks the rules of `geoengine/AGENTS.md` at compile time, see below |
//!
//! | On a variant or the struct | Meaning |
//! | --- | --- |
//! | `#[error(not_found, "Dataset '{name}' does not exist")]` | the classification, then the display text and its format arguments |
//! | `#[error(internal, "Timed out after {s} s", s = millis / 1000)]` | format arguments after the text |
//! | `#[error(internal)]` | no text: the display text is the name of the variant |
//! | `#[error(transparent)]` | `display` and `source` of the source, classified as `wrapping` |
//! | `#[error(label, transparent)]` | transparent with another classification |
//! | `#[error(wrapping, no_context, "Database error")]` | the variant is created from its source with `From`, without a context selector |
//!
//! Everything before the first string literal is the classification, in the forms below; the
//! literal and everything after it is the display text with its format arguments.
//!
//! | On a field | Meaning |
//! | --- | --- |
//! | `#[source]` | the field is the source, whatever its name |
//! | `#[source(false)]` | a field named `source` is not the source |
//! | `#[source(from(OrtError, Box::new))]` | the context selector takes an `OrtError` and stores it with `Box::new` |
//!
//! `#[classified_error]` translates `#[error(...)]` into `#[snafu(display(...))]` (or
//! `#[snafu(transparent)]`, `#[snafu(context(false))]`) and `#[classify(...)]`, and
//! `#[source...]` into `#[snafu(source...)]`.
//! `#[derive(ClassifiedError)]` with `#[classify(...)]` is the derive underneath; it is
//! re-exported for the macros and tests of this crate, not for error types.
//!
//! # Forms of the classification
//!
//! `source` is the source field of the variant by the convention of `snafu`: the field named
//! `source`, or the one marked with `#[source]`.
//!
//! | Classification in `#[error(...)]` | Generated classification |
//! | --- | --- |
//! | `not_found` | `Classification::not_found()` |
//! | `external, transient, internal_message` | `Classification::external().transient().internal_message()` |
//! | `external, transience = path` | `Classification::external().with_transience(path(source))` |
//! | `wrapping` | `ErrorLevel::wrapping(source)` |
//! | `label` | `ErrorLevel::label(source)` |
//! | `wrapping, recover(A, B), fallback(internal)` | `ErrorLevel::wrapping_recovered(recover_classified::<A>(source).or_else(…B…), Classification::internal())` |
//! | `wrapping, recover_with = path, fallback(internal)` | `ErrorLevel::wrapping_recovered(path(source), Classification::internal())` |
//! | `label, recover(A), fallback(internal)` | `ErrorLevel::label_recovered(recover_classified::<A>(source), Classification::internal())` |
//! | `internal, caused_by` | `Classification::internal().caused_by(source)` |
//! | `invalid_input, embedding` | `Classification::invalid_input().embedding(source)` |
//! | `internal, caused_by, recover(A)` | `Classification::internal().caused_by_recovered(recover_classified::<A>(source))` |
//! | `internal, embedding, recover_with = path` | `Classification::internal().embedding_recovered(path(source))` |
//! | `with = path` | `path(source)`, a function that returns the [`ErrorLevel`] |
//! | `with = path(kind)` | `path(kind)`, with the named fields of the variant |
//!
//! Modifiers are applied in the order in which they are written.
//! `with = ...` is the escape hatch for a classification that depends on the value of the
//! source at run time, e.g. whether a database pool timed out; prefer the other forms.
//!
//! `#[classified_error(strict)]` additionally checks the rules of `geoengine/AGENTS.md` at
//! compile time: every variant has a display text (or is `#[error(transparent)]`), the text does
//! not embed `{source}`, and there is no `no_context`.
//!
//! ```
//! use geoengine_error::{ClassifiedError, ErrorKind, classified_error};
//! use snafu::ResultExt;
//!
//! #[classified_error]
//! enum InnerError {
//!     #[error(invalid_input, "Band {band} does not exist")]
//!     UnknownBand { band: u32 },
//! }
//!
//! #[classified_error(strict)]
//! enum OuterError {
//!     #[error(transparent)]
//!     Inner { source: InnerError },
//!     #[error(not_found, caused_by, "Dataset '{name}' does not exist")]
//!     UnknownDataset { name: String, source: InnerError },
//!     #[error(internal, transient, "Database pool timed out")]
//!     PoolTimeout,
//! }
//!
//! let error = OuterError::Inner { source: InnerError::UnknownBand { band: 3 } };
//! assert_eq!(error.kind(), ErrorKind::InvalidInput);
//! assert!(error.classified_source().is_some());
//! assert!(OuterError::PoolTimeout.is_transient());
//!
//! let resolved: Result<(), _> = UnknownBand { band: 3_u32 }
//!     .fail()
//!     .context(UnknownDataset { name: "ndvi" });
//! assert_eq!(resolved.unwrap_err().kind(), ErrorKind::NotFound);
//! ```
//!
//! # Reports
//!
//! [`ErrorReport`] renders an error and its cause chain for logs and humans, and
//! [`ErrorReport::public`] keeps the levels whose messages may be shown to API users.
//!
//! [`ClassifiedError::error_name`] names a level after its variant, and `classifying_level` of
//! `dyn ClassifiedError` finds the level that decides the classification, below the wrapping
//! levels: together they give the most specific name of an error, e.g. for the type of an API
//! error response.
#![cfg_attr(
    test,
    allow(
        clippy::allow_attributes,
        clippy::allow_attributes_without_reason,
        reason = "exceptions in tests need no explanation"
    )
)]

mod kind;
mod report;
mod source;

pub use geoengine_macros::{ClassifiedError, classified_error};
pub use kind::{
    AsClassifiedError, BoxedResultExt, Classification, ClassifiedBox, ClassifiedError,
    ClassifiedErrorSource, ErrorKind, ErrorLevel, Transience, Visibility, recover_classified,
};
pub use report::{ErrorReport, SingleLineErrorReport};
pub use source::ErrorSource;
