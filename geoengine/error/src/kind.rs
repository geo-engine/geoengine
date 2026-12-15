/// What went wrong, from the perspective of whoever caused the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// The caller sent something wrong and can fix it, e.g. an invalid parameter, a malformed
    /// processing graph or an unparsable expression.
    InvalidInput,
    /// A referenced thing does not exist, e.g. an unknown dataset, layer or processing graph.
    NotFound,
    /// The caller is not authenticated: the session, token or credentials are missing, invalid
    /// or expired.
    /// Logging in again may help, in contrast to [`ErrorKind::PermissionDenied`].
    Unauthenticated,
    /// The caller is authenticated, but not allowed to perform the operation.
    PermissionDenied,
    /// The operation conflicts with the current state, e.g. a duplicate name or id.
    Conflict,
    /// An external data source or service failed or is unreachable.
    External,
    /// A fault of the server: bugs, IO, database, task panics or misconfiguration.
    Internal,
    /// The caller cancelled the operation themselves: they closed the connection, or aborted
    /// the query or the task.
    /// It is neither a fault of the server nor of the request, so consumers do not log it as
    /// an error and do not answer with a server error.
    /// It is never [`Transience::Transient`]: a retry loop must not undo a cancellation.
    Cancelled,
}

/// May the display text of one error level be shown to API users?
///
/// Server paths, SQL and database messages, credentials and the internals of foreign crates are
/// [`Visibility::Internal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Visibility {
    /// The text may be shown to API users.
    Public,
    /// The text is only for logs.
    Internal,
}

/// Whether retrying the same operation may succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Transience {
    /// Retrying the same operation fails again.
    Permanent,
    /// Retrying the same operation may succeed, e.g. after a timeout, rate limiting or a
    /// connection failure.
    Transient,
}

/// The classification of one error level: its [`ErrorKind`], [`Transience`] and [`Visibility`].
///
/// Start with the constructor of the kind and adjust the defaults with the builder methods, so
/// that a `match` arm stays short:
///
/// ```
/// use geoengine_error::{Classification, ErrorKind, Transience, Visibility};
///
/// // the defaults: permanent, and public unless the kind is `Internal`
/// let unknown_dataset = Classification::not_found();
/// assert_eq!(unknown_dataset.visibility(), Visibility::Public);
///
/// // a connection failure to a remote service whose message contains its URL
/// let unreachable = Classification::external().transient().internal_message();
/// assert_eq!(unreachable.kind(), ErrorKind::External);
/// assert_eq!(unreachable.transience(), Transience::Transient);
/// assert_eq!(unreachable.visibility(), Visibility::Internal);
///
/// // a database pool timeout
/// let pool_timeout = Classification::internal().transient();
/// assert!(pool_timeout.is_transient());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Classification {
    kind: ErrorKind,
    transience: Transience,
    visibility: Visibility,
}

impl Classification {
    /// A permanent error of `kind`.
    /// Its message is [`Visibility::Internal`] for [`ErrorKind::Internal`] and
    /// [`Visibility::Public`] for all other kinds.
    pub const fn new(kind: ErrorKind) -> Self {
        let visibility = match kind {
            ErrorKind::Internal => Visibility::Internal,
            ErrorKind::InvalidInput
            | ErrorKind::NotFound
            | ErrorKind::Unauthenticated
            | ErrorKind::PermissionDenied
            | ErrorKind::Conflict
            | ErrorKind::External
            | ErrorKind::Cancelled => Visibility::Public,
        };
        Self {
            kind,
            transience: Transience::Permanent,
            visibility,
        }
    }

    /// A permanent [`ErrorKind::InvalidInput`] with a public message.
    pub const fn invalid_input() -> Self {
        Self::new(ErrorKind::InvalidInput)
    }

    /// A permanent [`ErrorKind::NotFound`] with a public message.
    pub const fn not_found() -> Self {
        Self::new(ErrorKind::NotFound)
    }

    /// A permanent [`ErrorKind::Unauthenticated`] with a public message.
    pub const fn unauthenticated() -> Self {
        Self::new(ErrorKind::Unauthenticated)
    }

    /// A permanent [`ErrorKind::PermissionDenied`] with a public message.
    pub const fn permission_denied() -> Self {
        Self::new(ErrorKind::PermissionDenied)
    }

    /// A permanent [`ErrorKind::Conflict`] with a public message.
    pub const fn conflict() -> Self {
        Self::new(ErrorKind::Conflict)
    }

    /// A permanent [`ErrorKind::External`] with a public message.
    /// Use [`Classification::internal_message`] if the message contains URLs, credentials or
    /// the text of a foreign error.
    pub const fn external() -> Self {
        Self::new(ErrorKind::External)
    }

    /// A permanent [`ErrorKind::Internal`] with an internal message.
    pub const fn internal() -> Self {
        Self::new(ErrorKind::Internal)
    }

    /// An [`ErrorKind::Cancelled`] with a public message.
    /// It is always permanent: [`Classification::transient`] does not change it, and no
    /// implementation calls it on a cancellation.
    pub const fn cancelled() -> Self {
        Self::new(ErrorKind::Cancelled)
    }

    /// Marks the error as [`Transience::Transient`]: retrying may succeed.
    /// Has no effect on [`ErrorKind::Cancelled`], which is never transient.
    #[must_use]
    pub const fn transient(self) -> Self {
        self.with_transience(Transience::Transient)
    }

    /// Sets the [`Transience`].
    /// [`ErrorKind::Cancelled`] stays [`Transience::Permanent`].
    #[must_use]
    pub const fn with_transience(self, transience: Transience) -> Self {
        let transience = match self.kind {
            ErrorKind::Cancelled => Transience::Permanent,
            ErrorKind::InvalidInput
            | ErrorKind::NotFound
            | ErrorKind::Unauthenticated
            | ErrorKind::PermissionDenied
            | ErrorKind::Conflict
            | ErrorKind::External
            | ErrorKind::Internal => transience,
        };
        Self { transience, ..self }
    }

    /// Marks the message of this level as [`Visibility::Internal`].
    #[must_use]
    pub const fn internal_message(self) -> Self {
        Self {
            visibility: Visibility::Internal,
            ..self
        }
    }

    /// Marks the message of this level as [`Visibility::Public`], e.g. for an
    /// [`ErrorKind::Internal`] error with a message that reveals nothing internal.
    #[must_use]
    pub const fn public_message(self) -> Self {
        Self {
            visibility: Visibility::Public,
            ..self
        }
    }

    /// Keeps `source` as the next level of the classified chain, below a level with a meaning
    /// of its own.
    ///
    /// The level keeps its kind and visibility, but inherits from `source`:
    /// - its transience: the level is transient if it or `source` is.
    ///   Override it with [`ErrorLevel::permanent`] if retrying cannot help.
    /// - a cancellation: over an [`ErrorKind::Cancelled`] source, the level is cancelled, too.
    pub fn caused_by(self, source: &dyn ClassifiedError) -> ErrorLevel<'_> {
        let source_classification = source.classification();
        let classification = match source_classification.kind() {
            ErrorKind::Cancelled => Self {
                kind: ErrorKind::Cancelled,
                transience: Transience::Permanent,
                ..self
            },
            ErrorKind::InvalidInput
            | ErrorKind::NotFound
            | ErrorKind::Unauthenticated
            | ErrorKind::PermissionDenied
            | ErrorKind::Conflict
            | ErrorKind::External
            | ErrorKind::Internal => match source_classification.transience() {
                Transience::Transient => self.transient(),
                Transience::Permanent => self,
            },
        };
        ErrorLevel {
            classification,
            source: Some(source),
            wrapping: false,
            label: false,
        }
    }

    /// Like [`Classification::caused_by`], for a level whose display text embeds the text of
    /// `source`: the message is only public if the message of `source` is.
    pub fn embedding(self, source: &dyn ClassifiedError) -> ErrorLevel<'_> {
        let classification = match source.visibility() {
            Visibility::Public => self,
            Visibility::Internal => self.internal_message(),
        };
        classification.caused_by(source)
    }

    /// [`Classification::caused_by`] for a boxed source recovered with [`recover_classified`];
    /// a leaf of this classification if it could not be recovered.
    pub fn caused_by_recovered(self, source: Option<&dyn ClassifiedError>) -> ErrorLevel<'_> {
        match source {
            Some(source) => self.caused_by(source),
            None => self.into(),
        }
    }

    /// [`Classification::embedding`] for a boxed source recovered with [`recover_classified`];
    /// a leaf with an internal message if it could not be recovered, since the display text then
    /// embeds a foreign error.
    pub fn embedding_recovered(self, source: Option<&dyn ClassifiedError>) -> ErrorLevel<'_> {
        match source {
            Some(source) => self.embedding(source),
            None => self.internal_message().into(),
        }
    }

    /// What kind of error it is.
    pub const fn kind(self) -> ErrorKind {
        self.kind
    }

    /// Whether retrying may succeed.
    pub const fn transience(self) -> Transience {
        self.transience
    }

    /// Whether retrying may succeed, as a `bool`.
    pub const fn is_transient(self) -> bool {
        matches!(self.transience, Transience::Transient)
    }

    /// Whether the message of this level may be shown to API users.
    pub const fn visibility(self) -> Visibility {
        self.visibility
    }
}

/// The classification of one level of an error chain, together with the next classified level.
///
/// Created from a [`Classification`] for a leaf (`.into()`), with [`ErrorLevel::wrapping`] or
/// [`ErrorLevel::label`] for a variant that delegates to its source, and with
/// [`Classification::caused_by`] or [`Classification::embedding`] for a variant with a meaning of
/// its own.
#[derive(Clone, Copy)]
pub struct ErrorLevel<'e> {
    classification: Classification,
    source: Option<&'e dyn ClassifiedError>,
    wrapping: bool,
    label: bool,
}

impl<'e> ErrorLevel<'e> {
    /// A level that adds no information of its own: it has the classification of `source`,
    /// and `source` is the next level of the classified chain.
    pub fn wrapping(source: &'e dyn ClassifiedError) -> Self {
        Self {
            classification: source.classification(),
            source: Some(source),
            wrapping: true,
            label: false,
        }
    }

    /// A [wrapping](ErrorLevel::wrapping) level whose display text is only a
    /// [label](ErrorLevel::as_label) of the category of its source, e.g. `Expression error`.
    pub fn label(source: &'e dyn ClassifiedError) -> Self {
        Self::wrapping(source).as_label()
    }

    /// [`ErrorLevel::wrapping`] for a boxed source recovered with [`recover_classified`];
    /// a leaf of `fallback` if it could not be recovered.
    pub fn wrapping_recovered(
        source: Option<&'e dyn ClassifiedError>,
        fallback: Classification,
    ) -> Self {
        match source {
            Some(source) => Self::wrapping(source),
            None => fallback.into(),
        }
    }

    /// [`ErrorLevel::label`] for a boxed source recovered with [`recover_classified`];
    /// a leaf of `fallback` with a [label](ErrorLevel::as_label) as its display text if it
    /// could not be recovered.
    pub fn label_recovered(
        source: Option<&'e dyn ClassifiedError>,
        fallback: Classification,
    ) -> Self {
        Self::wrapping_recovered(source, fallback).as_label()
    }

    /// Marks the display text of this level as a label of the category of its source, e.g.
    /// `Authorization error` or `Expression error`, which says nothing about what happened.
    ///
    /// The classification and the source stay as they are, so the level can still decide the
    /// kind, e.g. an authentication failure over an invalid input.
    /// [`ErrorLevel::label`] is the shorthand for a [wrapping](ErrorLevel::wrapping) level.
    /// [`ErrorReport::public`](crate::ErrorReport::public) leaves the message out, so that an
    /// API response starts with the first level that says what happened.
    /// The log keeps it.
    #[must_use]
    pub fn as_label(self) -> Self {
        Self {
            label: true,
            ..self
        }
    }

    /// Marks this level as [`Transience::Permanent`], for a level that knows that retrying
    /// cannot help, although its source is transient.
    #[must_use]
    pub fn permanent(self) -> Self {
        Self {
            classification: self.classification.with_transience(Transience::Permanent),
            ..self
        }
    }

    /// The classification of this level.
    pub fn classification(&self) -> Classification {
        self.classification
    }

    /// The next classified level, if any.
    pub fn source(&self) -> Option<&'e dyn ClassifiedError> {
        self.source
    }

    /// Whether this level only delegates to its source ([`ErrorLevel::wrapping`]), so that the
    /// classification is decided by a level below it.
    pub fn is_wrapping(&self) -> bool {
        self.wrapping
    }

    /// Whether the display text of this level is only a [label](ErrorLevel::as_label) of the
    /// category of its source.
    pub fn is_label(&self) -> bool {
        self.label
    }
}

impl From<Classification> for ErrorLevel<'_> {
    fn from(classification: Classification) -> Self {
        Self {
            classification,
            source: None,
            wrapping: false,
            label: false,
        }
    }
}

impl std::fmt::Debug for ErrorLevel<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ErrorLevel")
            .field("classification", &self.classification)
            .field("source", &self.source.map(ToString::to_string))
            .field("wrapping", &self.wrapping)
            .field("label", &self.label)
            .finish()
    }
}

/// Recovers the classified error behind a boxed source (`Box<dyn ErrorSource>`,
/// `Box<dyn Error + Send + Sync>`) if it is of type `T`, `None` otherwise.
///
/// It looks through a [`ClassifiedBox`], e.g. of [`BoxedResultExt::boxed_context`]: a boxed
/// error of type `T` is recovered whether it was boxed directly or into a [`ClassifiedBox`].
///
/// Combine several candidate types with [`Option::or_else`] and pass the result to
/// [`ErrorLevel::wrapping_recovered`], [`Classification::caused_by_recovered`] or
/// [`Classification::embedding_recovered`]:
///
/// ```
/// use geoengine_error::{
///     Classification, ClassifiedError, ErrorKind, ErrorLevel, ErrorSource, recover_classified,
/// };
/// use snafu::Snafu;
///
/// #[derive(Debug, Snafu, ClassifiedError)]
/// #[snafu(display("Invalid UUID"))]
/// #[classify(invalid_input)]
/// struct InvalidUuid;
///
/// let boxed: Box<dyn ErrorSource> = Box::new(InvalidUuid);
/// let level = ErrorLevel::wrapping_recovered(
///     recover_classified::<InvalidUuid>(boxed.as_ref()),
///     Classification::internal(),
/// );
/// assert_eq!(level.classification().kind(), ErrorKind::InvalidInput);
///
/// let foreign: Box<dyn ErrorSource> = Box::new(std::io::Error::other("disk full"));
/// let level = ErrorLevel::wrapping_recovered(
///     recover_classified::<InvalidUuid>(foreign.as_ref()),
///     Classification::internal(),
/// );
/// assert_eq!(level.classification().kind(), ErrorKind::Internal);
/// assert!(level.source().is_none());
/// ```
pub fn recover_classified<'e, T>(
    source: &'e (dyn std::error::Error + 'static),
) -> Option<&'e dyn ClassifiedError>
where
    T: ClassifiedError + 'static,
{
    if let Some(source) = source.downcast_ref::<T>() {
        return Some(source);
    }

    source
        .downcast_ref::<ClassifiedBox>()
        .and_then(ClassifiedBox::downcast_ref::<T>)
        .map(|source| source as &dyn ClassifiedError)
}

/// A boxable error source that is one of our own classified error types.
///
/// For a boxed field that can hold errors of a higher crate, which the crate of the field cannot
/// name for [`recover_classified`], e.g. a database error of `services` in an error of
/// `operators`: `source: Box<dyn ClassifiedErrorSource>` keeps it classified.
pub trait ClassifiedErrorSource: ClassifiedError + crate::ErrorSource {
    /// Boxes the error for a `Box<dyn ClassifiedErrorSource>`, e.g. in `map_err`.
    fn boxed_classified(self) -> Box<dyn ClassifiedErrorSource>
    where
        Self: Sized + 'static,
    {
        Box::new(self)
    }
}

impl<T> ClassifiedErrorSource for T where T: ClassifiedError + crate::ErrorSource {}

/// A classified error of a higher crate, boxed into a field of a lower crate that must also hold
/// foreign errors (`Box<dyn Error + Send + Sync>`), so that the field cannot be a
/// `Box<dyn ClassifiedErrorSource>`.
///
/// The lower crate cannot name the higher crate's error type for [`recover_classified`], but it
/// can recover this wrapper, which delegates to the wrapped error.
/// The wrapper is invisible otherwise: it has the display text, the `Debug` output and the
/// sources of the wrapped error, so that reports and logs do not change.
///
/// ```
/// use geoengine_error::{
///     Classification, ClassifiedBox, ClassifiedError, ErrorKind, ErrorLevel, recover_classified,
/// };
/// use snafu::Snafu;
///
/// #[derive(Debug, Snafu, ClassifiedError)]
/// #[snafu(display("Invalid UUID"))]
/// #[classify(invalid_input)]
/// struct InvalidUuid;
///
/// // e.g. an error of `services` boxed into an error of `operators`
/// let boxed: Box<dyn std::error::Error + Send + Sync> = ClassifiedBox::boxed(InvalidUuid);
/// assert_eq!(boxed.to_string(), InvalidUuid.to_string());
///
/// let level = ErrorLevel::wrapping_recovered(
///     recover_classified::<ClassifiedBox>(boxed.as_ref()),
///     Classification::internal(),
/// );
/// assert_eq!(level.classification().kind(), ErrorKind::InvalidInput);
/// ```
pub struct ClassifiedBox(Box<dyn ClassifiedErrorSource>);

impl ClassifiedBox {
    /// Boxes `error` for a boxed source field (`Box<dyn Error + Send + Sync>`).
    pub fn boxed<E: ClassifiedErrorSource>(error: E) -> Box<Self> {
        Box::new(Self(Box::new(error)))
    }

    /// The wrapped error as `T`, if it is one, e.g. to inspect a boxed error in a test.
    pub fn downcast_ref<T>(&self) -> Option<&T>
    where
        T: std::error::Error + 'static,
    {
        let wrapped: &(dyn std::error::Error + 'static) = self.0.as_ref();
        wrapped.downcast_ref::<T>()
    }
}

impl std::fmt::Debug for ClassifiedBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for ClassifiedBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for ClassifiedBox {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl ClassifiedError for ClassifiedBox {
    fn classify(&self) -> ErrorLevel<'_> {
        ErrorLevel::wrapping(self.0.as_ref())
    }

    fn error_name(&self) -> &'static str {
        self.0.error_name()
    }
}

/// Wraps an error into a context whose source is a `Box<dyn ErrorSource>`: for a variant that
/// wraps errors of different types by design.
///
/// The error is boxed into a [`ClassifiedBox`], so that the classification is not lost: the variant
/// can recover it with `recover(geoengine_error::ClassifiedBox)`, or with `recover(T)` for the
/// type `T` of the boxed error, since [`recover_classified`] looks through the [`ClassifiedBox`].
pub trait BoxedResultExt<T>: Sized {
    /// Boxes the error into a [`ClassifiedBox`] and wraps it into `context`.
    ///
    /// # Errors
    ///
    /// Returns the error of `self`, wrapped into `context`.
    fn boxed_context<C, E2>(self, context: C) -> Result<T, E2>
    where
        C: snafu::IntoError<E2, Source = Box<dyn crate::ErrorSource>>,
        E2: std::error::Error + snafu::ErrorCompat;
}

impl<T, E> BoxedResultExt<T> for Result<T, E>
where
    E: ClassifiedErrorSource,
{
    fn boxed_context<C, E2>(self, context: C) -> Result<T, E2>
    where
        C: snafu::IntoError<E2, Source = Box<dyn crate::ErrorSource>>,
        E2: std::error::Error + snafu::ErrorCompat,
    {
        snafu::ResultExt::context(
            self.map_err(|error| ClassifiedBox::boxed(error) as Box<dyn crate::ErrorSource>),
            context,
        )
    }
}

/// A source field that can be viewed as `&dyn ClassifiedError`: one of our own error types, also
/// behind a `Box`, or a `Box<dyn ClassifiedErrorSource>`.
///
/// The derive calls [`AsClassifiedError::as_classified_error`] with method syntax, so that
/// auto-deref finds the classified error behind a `Box` without knowing the field type.
pub trait AsClassifiedError {
    /// The source as the next level of the classified chain.
    fn as_classified_error(&self) -> &dyn ClassifiedError;
}

impl<T> AsClassifiedError for T
where
    T: ClassifiedError,
{
    fn as_classified_error(&self) -> &dyn ClassifiedError {
        self
    }
}

impl AsClassifiedError for dyn ClassifiedErrorSource {
    fn as_classified_error(&self) -> &dyn ClassifiedError {
        self
    }
}

/// An error that knows its [`Classification`], without any knowledge of HTTP.
///
/// The classification of the top level is the one of the whole error: wrapping variants
/// delegate to their source, so a consumer needs only the top level for the kind and the
/// transience.
/// The [`Visibility`] is per level: [`ErrorReport::public`](crate::ErrorReport::public) walks
/// the chain via [`ClassifiedError::classified_source`] and keeps the public messages.
///
/// Derive it with `#[derive(ClassifiedError)]` and a `#[classify(...)]` attribute on every
/// variant, which decides the classification and the classified source of the variant together.
/// See the [crate documentation](crate) for the rules and the forms of the attribute.
pub trait ClassifiedError: std::error::Error {
    /// The classification of this level and the next classified level of the chain.
    fn classify(&self) -> ErrorLevel<'_>;

    /// The name of this level: the name of the variant for an enum, the name of the type for a
    /// struct, e.g. `UnknownDatasetName`.
    /// It identifies the error independent of its message, e.g. as the type of an API error
    /// response, together with `classifying_level` of `dyn ClassifiedError`.
    fn error_name(&self) -> &'static str;

    /// The classification of this error. Wrapping variants delegate to their classified source.
    fn classification(&self) -> Classification {
        self.classify().classification()
    }

    /// The next classified level of the cause chain, if the source is one of our own error types.
    /// `None` if there is no source or it is an error of a foreign crate.
    fn classified_source(&self) -> Option<&dyn ClassifiedError> {
        self.classify().source()
    }

    /// What kind of error it is.
    fn kind(&self) -> ErrorKind {
        self.classification().kind()
    }

    /// Whether retrying may succeed.
    fn is_transient(&self) -> bool {
        self.classification().is_transient()
    }

    /// Whether the message of this level may be shown to API users.
    fn visibility(&self) -> Visibility {
        self.classification().visibility()
    }

    /// This level as [`Any`](std::any::Any), so that a consumer that knows its type can read
    /// what the classification does not carry, e.g. the operator of a processing graph in which
    /// the error occurred (see `levels_of_type` of `dyn ClassifiedError`).
    ///
    /// The derive implements it for types without generic parameters; it is `None` otherwise.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

impl dyn ClassifiedError + '_ {
    /// The levels of the classified chain of this error, this level first, via
    /// [`ClassifiedError::classified_source`].
    pub fn levels(&self) -> impl Iterator<Item = &dyn ClassifiedError> {
        let first: &dyn ClassifiedError = self;
        std::iter::successors(Some(first), |level| level.classified_source())
    }

    /// The levels of the classified chain of this error that are of type `T`, the outermost
    /// first, e.g. to find the innermost level that carries a context of its own.
    /// It finds the levels of the types that implement [`ClassifiedError::as_any`].
    pub fn levels_of_type<T: 'static>(&self) -> impl Iterator<Item = &T> {
        self.levels()
            .filter_map(|level| level.as_any().and_then(<dyn std::any::Any>::downcast_ref))
    }

    /// The level that decides the classification of this error: the first level of the
    /// classified chain that is not [wrapping](ErrorLevel::wrapping), i.e. this level itself
    /// unless it only delegates to its source.
    ///
    /// Its [`ClassifiedError::error_name`] is the most specific name of the error, e.g. the
    /// variant of the database error below a variant that only bundles the errors of a module.
    pub fn classifying_level(&self) -> &dyn ClassifiedError {
        let mut level: &dyn ClassifiedError = self;
        loop {
            let classified = level.classify();
            match classified.source() {
                Some(source) if classified.is_wrapping() => level = source,
                Some(_) | None => return level,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;

    #[derive(Debug)]
    struct TestError {
        message: &'static str,
        classification: Classification,
        source: Option<Box<TestError>>,
    }

    impl fmt::Display for TestError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.message)
        }
    }

    impl std::error::Error for TestError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.source
                .as_deref()
                .map(|source| source as &(dyn std::error::Error + 'static))
        }
    }

    impl ClassifiedError for TestError {
        fn classify(&self) -> ErrorLevel<'_> {
            match self.source.as_deref() {
                Some(source) => self.classification.caused_by(source),
                None => self.classification.into(),
            }
        }

        fn error_name(&self) -> &'static str {
            self.message
        }
    }

    #[test]
    fn it_has_defaults_per_kind() {
        let public_kinds = [
            Classification::invalid_input(),
            Classification::not_found(),
            Classification::unauthenticated(),
            Classification::permission_denied(),
            Classification::conflict(),
            Classification::external(),
            Classification::cancelled(),
        ];
        for classification in public_kinds {
            assert_eq!(classification.visibility(), Visibility::Public);
            assert_eq!(classification.transience(), Transience::Permanent);
        }

        let internal = Classification::internal();
        assert_eq!(internal.kind(), ErrorKind::Internal);
        assert_eq!(internal.visibility(), Visibility::Internal);
        assert!(!internal.is_transient());
    }

    #[test]
    fn it_adjusts_the_defaults() {
        let classification = Classification::external().transient().internal_message();

        assert_eq!(classification.kind(), ErrorKind::External);
        assert!(classification.is_transient());
        assert_eq!(classification.visibility(), Visibility::Internal);

        assert_eq!(
            Classification::internal().public_message().visibility(),
            Visibility::Public
        );
        assert_eq!(
            Classification::not_found()
                .with_transience(Transience::Transient)
                .transience(),
            Transience::Transient
        );
    }

    #[test]
    fn it_is_not_more_public_than_an_embedded_source() {
        let public_source = TestError {
            message: "unknown band",
            classification: Classification::invalid_input(),
            source: None,
        };
        let internal_source = TestError {
            message: "connection refused",
            classification: Classification::internal(),
            source: None,
        };

        let embedding_public = Classification::invalid_input().embedding(&public_source);
        assert_eq!(
            embedding_public.classification().visibility(),
            Visibility::Public
        );
        assert!(embedding_public.source().is_some());

        let embedding_internal = Classification::invalid_input().embedding(&internal_source);
        assert_eq!(
            embedding_internal.classification().visibility(),
            Visibility::Internal
        );
        assert_eq!(
            embedding_internal.classification().kind(),
            ErrorKind::InvalidInput
        );
    }

    #[test]
    fn it_delegates_wrapping_levels_to_their_source() {
        let source = TestError {
            message: "Pool timed out",
            classification: Classification::internal().transient(),
            source: None,
        };

        let level = ErrorLevel::wrapping(&source);

        assert_eq!(level.classification(), source.classification());
        assert!(level.source().is_some());
    }

    #[test]
    fn it_keeps_an_own_classification_over_a_classified_source() {
        let error = TestError {
            message: "Could not resolve dataset name",
            classification: Classification::not_found(),
            source: Some(Box::new(TestError {
                message: "Database error",
                classification: Classification::internal(),
                source: None,
            })),
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(
            error.classified_source().map(ClassifiedError::kind),
            Some(ErrorKind::Internal)
        );
    }

    fn leaf(message: &'static str, classification: Classification) -> TestError {
        TestError {
            message,
            classification,
            source: None,
        }
    }

    #[test]
    fn it_inherits_the_transience_of_the_source() {
        let pool_timeout = leaf("Pool timed out", Classification::internal().transient());

        let level = Classification::not_found().caused_by(&pool_timeout);
        assert_eq!(level.classification().kind(), ErrorKind::NotFound);
        assert!(level.classification().is_transient());

        let embedding = Classification::invalid_input().embedding(&pool_timeout);
        assert!(embedding.classification().is_transient());

        let permanent = Classification::not_found()
            .caused_by(&pool_timeout)
            .permanent();
        assert!(!permanent.classification().is_transient());
    }

    #[test]
    fn it_stays_transient_over_a_permanent_source() {
        let source = leaf("Unknown band", Classification::invalid_input());

        let level = Classification::external().transient().caused_by(&source);

        assert!(level.classification().is_transient());
    }

    #[test]
    fn it_keeps_a_cancellation_below_a_level_with_an_own_kind() {
        let cancelled = leaf("Query canceled", Classification::cancelled());

        let level = Classification::internal().caused_by(&cancelled);

        assert_eq!(level.classification().kind(), ErrorKind::Cancelled);
        assert!(!level.classification().is_transient());
        assert_eq!(
            ErrorLevel::wrapping(&cancelled).classification().kind(),
            ErrorKind::Cancelled
        );
    }

    #[test]
    fn it_never_makes_a_cancellation_transient() {
        let cancelled = Classification::cancelled();

        assert_eq!(cancelled.visibility(), Visibility::Public);
        assert!(!cancelled.transient().is_transient());
        assert!(
            !cancelled
                .with_transience(Transience::Transient)
                .is_transient()
        );
    }

    #[test]
    fn it_recovers_boxed_classified_sources() {
        let boxed: Box<dyn std::error::Error + Send + Sync> = Box::new(leaf(
            "Pool timed out",
            Classification::internal().transient(),
        ));
        let foreign: Box<dyn std::error::Error + Send + Sync> =
            Box::new(std::io::Error::other("disk full"));

        let recovered = recover_classified::<TestError>(boxed.as_ref());
        let level = ErrorLevel::wrapping_recovered(recovered, Classification::external());
        assert_eq!(level.classification().kind(), ErrorKind::Internal);
        assert!(level.classification().is_transient());
        assert!(level.source().is_some());

        let not_recovered = recover_classified::<TestError>(foreign.as_ref());
        assert!(not_recovered.is_none());
        let fallback = ErrorLevel::wrapping_recovered(not_recovered, Classification::external());
        assert_eq!(fallback.classification().kind(), ErrorKind::External);
        assert!(fallback.source().is_none());

        let embedding = Classification::invalid_input().embedding_recovered(not_recovered);
        assert_eq!(
            embedding.classification().visibility(),
            Visibility::Internal
        );
        let caused = Classification::invalid_input().caused_by_recovered(recovered);
        assert!(caused.classification().is_transient());
    }

    #[test]
    fn it_recovers_classified_errors_of_higher_crates_in_a_classified_box() {
        let error = TestError {
            message: "STAC server is unavailable",
            classification: Classification::external().transient(),
            source: Some(Box::new(leaf("HTTP 503", Classification::external()))),
        };
        let display = error.to_string();
        let debug = format!("{error:?}");
        let boxed: Box<dyn std::error::Error + Send + Sync> = ClassifiedBox::boxed(error);

        assert_eq!(boxed.to_string(), display);
        assert_eq!(format!("{boxed:?}"), debug);
        assert_eq!(
            boxed.source().map(ToString::to_string),
            Some("HTTP 503".to_string())
        );

        let level = ErrorLevel::wrapping_recovered(
            recover_classified::<ClassifiedBox>(boxed.as_ref()),
            Classification::internal(),
        );
        assert_eq!(level.classification().kind(), ErrorKind::External);
        assert!(level.classification().is_transient());
    }

    #[test]
    fn it_recovers_the_type_of_the_error_in_a_classified_box() {
        let error = leaf("Time overflow", Classification::invalid_input());
        let boxed: Box<dyn std::error::Error + Send + Sync> = ClassifiedBox::boxed(error);

        let recovered = recover_classified::<TestError>(boxed.as_ref());
        assert_eq!(
            recovered.map(ToString::to_string),
            Some("Time overflow".to_string())
        );

        let level = Classification::internal().caused_by_recovered(recovered);
        assert_eq!(level.classification().kind(), ErrorKind::Internal);
        assert_eq!(
            level.source().map(ToString::to_string),
            Some("Time overflow".to_string())
        );

        assert!(recover_classified::<ClassifiedBox>(boxed.as_ref()).is_some());
        let io: Box<dyn std::error::Error + Send + Sync> =
            Box::new(std::io::Error::other("disk full"));
        assert!(recover_classified::<TestError>(io.as_ref()).is_none());
    }

    #[test]
    fn it_downcasts_the_error_in_a_classified_box() {
        let boxed = ClassifiedBox::boxed(leaf("Pool timed out", Classification::internal()));

        assert_eq!(
            boxed.downcast_ref::<TestError>().map(|error| error.message),
            Some("Pool timed out")
        );
        assert!(boxed.downcast_ref::<std::io::Error>().is_none());
    }

    #[test]
    fn it_provides_the_answers_of_the_trait() {
        let error = TestError {
            message: "Database pool timed out",
            classification: Classification::internal().transient(),
            source: None,
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
        assert_eq!(error.visibility(), Visibility::Internal);
        assert!(error.classified_source().is_none());
    }
}
