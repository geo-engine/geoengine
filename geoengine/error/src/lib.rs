//! The errors of Geo Engine: their classification, independent of how they are reported (HTTP,
//! logs, tasks), and their reports for logs and humans.
//!
//! This crate is the lowest crate of the workspace and depends on no other Geo Engine crate, so
//! that every crate can classify its errors.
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
//! Derive it with `#[derive(ClassifiedError)]`: `use geoengine_error::ClassifiedError;` imports
//! the trait and the derive.
//! Every variant of an enum, or the struct, has a `#[classify(...)]` attribute next to its
//! `#[snafu(display(...))]`; a variant without one does not compile, so that a new variant is
//! classified when it is added.
//! The attribute decides both the classification and the classified source of the variant.
//!
//! # Rules
//!
//! - **Leaf variants** have a [`Classification`]: a kind (`invalid_input`, `not_found`,
//!   `unauthenticated`, `permission_denied`, `conflict`, `external`, `internal`, `cancelled`) and
//!   modifiers that adjust its defaults (`transient`, `internal_message`, `public_message`).
//! - **Wrapping variants** that add no information of their own (`#[snafu(transparent)]`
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
//! # Forms of `#[classify(...)]`
//!
//! `source` is the source field of the variant by the convention of `snafu`: the field named
//! `source`, or the one marked with `#[snafu(source)]`.
//!
//! | Attribute | Generated classification |
//! | --- | --- |
//! | `#[classify(not_found)]` | `Classification::not_found()` |
//! | `#[classify(external, transient, internal_message)]` | `Classification::external().transient().internal_message()` |
//! | `#[classify(external, transience = path)]` | `Classification::external().with_transience(path(source))` |
//! | `#[classify(wrapping)]` | `ErrorLevel::wrapping(source)` |
//! | `#[classify(label)]` | `ErrorLevel::label(source)` |
//! | `#[classify(wrapping, recover(A, B), fallback(internal))]` | `ErrorLevel::wrapping_recovered(recover_classified::<A>(source).or_else(…B…), Classification::internal())` |
//! | `#[classify(wrapping, recover_with = path, fallback(internal))]` | `ErrorLevel::wrapping_recovered(path(source), Classification::internal())` |
//! | `#[classify(label, recover(A), fallback(internal))]` | `ErrorLevel::label_recovered(recover_classified::<A>(source), Classification::internal())` |
//! | `#[classify(internal, caused_by)]` | `Classification::internal().caused_by(source)` |
//! | `#[classify(invalid_input, embedding)]` | `Classification::invalid_input().embedding(source)` |
//! | `#[classify(internal, caused_by, recover(A))]` | `Classification::internal().caused_by_recovered(recover_classified::<A>(source))` |
//! | `#[classify(internal, embedding, recover_with = path)]` | `Classification::internal().embedding_recovered(path(source))` |
//! | `#[classify(with = path)]` | `path(source)`, a function that returns the [`ErrorLevel`] |
//! | `#[classify(with = path(kind))]` | `path(kind)`, with the named fields of the variant |
//!
//! Modifiers are applied in the order in which they are written.
//! `with = ...` is the escape hatch for a classification that depends on the value of the
//! source at run time, e.g. whether a database pool timed out; prefer the other forms.
//!
//! `#[classify(strict)]` on the enum or struct additionally checks the rules of
//! `geoengine/AGENTS.md` at compile time: every variant has a `display` text (or is
//! `#[snafu(transparent)]`), the text does not embed `{source}`, and there is no
//! `#[snafu(context(false))]`.
//!
//! ```
//! use geoengine_error::{ClassifiedError, ErrorKind};
//! use snafu::Snafu;
//!
//! #[derive(Debug, Snafu, ClassifiedError)]
//! enum InnerError {
//!     #[snafu(display("Band {band} does not exist"))]
//!     #[classify(invalid_input)]
//!     UnknownBand { band: u32 },
//! }
//!
//! #[derive(Debug, Snafu, ClassifiedError)]
//! enum OuterError {
//!     #[snafu(transparent)]
//!     #[classify(wrapping)]
//!     Inner { source: InnerError },
//!     #[snafu(display("Database pool timed out"))]
//!     #[classify(internal, transient)]
//!     PoolTimeout,
//! }
//!
//! let error = OuterError::Inner { source: InnerError::UnknownBand { band: 3 } };
//! assert_eq!(error.kind(), ErrorKind::InvalidInput);
//! assert!(error.classified_source().is_some());
//! assert!(OuterError::PoolTimeout.is_transient());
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

mod kind;
mod report;
mod source;

pub use geoengine_error_macros::ClassifiedError;
pub use kind::{
    AsClassifiedError, BoxedResultExt, Classification, ClassifiedBox, ClassifiedError,
    ClassifiedErrorSource, ErrorKind, ErrorLevel, Transience, Visibility, recover_classified,
};
pub use report::{ErrorReport, SingleLineErrorReport};
pub use source::ErrorSource;
