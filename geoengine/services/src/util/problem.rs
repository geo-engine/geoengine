//! The error responses of the REST API as problem details of
//! [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457).
//!
//! Every error response is built here, from the classification of the error:
//!
//! - [`Problem::from_error`] turns any [`ClassifiedError`] into a [`Problem`]: its status comes
//!   from the [`ErrorKind`] ([`status_of_kind`]), its type from the name of the level that
//!   decides the classification, and its `detail` and `causes` from the public levels of the
//!   cause chain ([`ErrorReport::public`]).
//! - Every [`IntoResponse`](axum::response::IntoResponse) of an error type delegates to it, via
//!   [`problem_response_error!`](crate::util::problem::problem_response_error):
//!   [`Problem::into_response`] stores the problem in the extensions of the response.
//! - The middleware [`error_boundary`](crate::util::middleware::error_boundary) renders the body
//!   with the request id, sets the `x-request-id` header and logs the error with its full cause
//!   chain ([`log_request_error`]).
//!   It also turns error responses that no classified error produced (unknown routes, disallowed
//!   methods, errors of the middleware) into problems ([`Problem::unclassified`]).

use crate::api::model::responses::ProblemDetails;
use axum::http::{StatusCode, header};
use convert_case::{Case, Casing, Converter, Pattern};
use geoengine_error::{
    Classification, ClassifiedError, ErrorKind, ErrorLevel, ErrorReport, classified_error,
};
use snafu::Snafu;
use uuid::Uuid;

/// The base URI of the problem types: the type of a problem is this URI followed by its name in
/// kebab case as the fragment, e.g. `https://geoengine.io/errors/#unknown-dataset-name`.
/// The URI resolves to the page of the website that documents the errors; the website is static,
/// so all types share one page with an anchor each.
pub const PROBLEM_TYPE_BASE_URI: &str = "https://geoengine.io/errors/#";

/// The content type of a problem details response.
pub const PROBLEM_JSON: &str = "application/problem+json";

/// The non-standard status `499 Client Closed Request` for a cancelled operation.
const CLIENT_CLOSED_REQUEST: u16 = 499;

/// The name of the problem type of an [`ErrorKind::Internal`] error, which reveals nothing of
/// the error itself.
const INTERNAL_PROBLEM_NAME: &str = "Internal";

/// The title of the problem type of an [`ErrorKind::Internal`] error.
const INTERNAL_PROBLEM_TITLE: &str = "Internal server error";

/// The HTTP status of an error of `kind`.
///
/// This is the only mapping from error kinds to statuses.
pub fn status_of_kind(kind: ErrorKind) -> StatusCode {
    match kind {
        ErrorKind::InvalidInput => StatusCode::BAD_REQUEST,
        ErrorKind::Unauthenticated => StatusCode::UNAUTHORIZED,
        ErrorKind::PermissionDenied => StatusCode::FORBIDDEN,
        ErrorKind::NotFound => StatusCode::NOT_FOUND,
        ErrorKind::Conflict => StatusCode::CONFLICT,
        // 499 is a valid status code, so the fallback is never used
        ErrorKind::Cancelled => {
            StatusCode::from_u16(CLIENT_CLOSED_REQUEST).unwrap_or(StatusCode::BAD_REQUEST)
        }
        ErrorKind::External => StatusCode::BAD_GATEWAY,
        ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// The error kind of an error response that no classified error produced, e.g. a `404` of an
/// unknown route or an error of a middleware, to log it like a classified error.
fn kind_of_status(status: StatusCode) -> ErrorKind {
    match status.as_u16() {
        401 => ErrorKind::Unauthenticated,
        403 => ErrorKind::PermissionDenied,
        404 => ErrorKind::NotFound,
        409 => ErrorKind::Conflict,
        CLIENT_CLOSED_REQUEST => ErrorKind::Cancelled,
        502..=504 => ErrorKind::External,
        status if status >= 500 => ErrorKind::Internal,
        _ => ErrorKind::InvalidInput,
    }
}

/// Whether the user is asked to report the request id of an error of `kind` to the administrator:
/// of faults of the server and of external services, which the user cannot fix, e.g. with the
/// [`neutral_detail`] of an [`ErrorKind::Internal`] error.
///
/// These are the errors that the boundary logs as errors, and the only ones whose request id is
/// shown where the response has no header for it, e.g. in a `ServiceExceptionReport` of WMS.
pub fn asks_to_report_request_id(kind: ErrorKind) -> bool {
    match kind {
        ErrorKind::Internal | ErrorKind::External => true,
        ErrorKind::InvalidInput
        | ErrorKind::NotFound
        | ErrorKind::Unauthenticated
        | ErrorKind::PermissionDenied
        | ErrorKind::Conflict
        | ErrorKind::Cancelled => false,
    }
}

/// The `detail` of a problem whose own message must not be shown to API users: of every
/// [`ErrorKind::Internal`] error, and of errors of other kinds whose top-level message is
/// internal.
///
/// These are the only generic texts of the error responses.
pub fn neutral_detail(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::InvalidInput => "The request is invalid.",
        ErrorKind::NotFound => "The requested resource does not exist.",
        ErrorKind::Unauthenticated => "The request is not authenticated.",
        ErrorKind::PermissionDenied => "The permission to perform this operation is missing.",
        ErrorKind::Conflict => "The operation conflicts with the current state.",
        ErrorKind::External => "An external data source or service failed.",
        ErrorKind::Internal => {
            "An internal error occurred. Please report the request id to the administrator."
        }
        ErrorKind::Cancelled => "The operation was cancelled.",
    }
}

/// How the body of a problem is rendered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProblemFormat {
    /// As [`ProblemDetails`], the format of the REST API.
    ProblemDetails,
    /// As the `Exception` of OGC API, which has the same JSON representation.
    OgcApiException,
}

/// An error response before the boundary adds the request id: the problem details of
/// [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) without the request id, together with what
/// the boundary needs to log the error.
///
/// The boundary renders it as [`ProblemDetails`], the type that has the members of the RFC.
#[derive(Debug, Clone)]
pub struct Problem {
    kind: ErrorKind,
    status: StatusCode,
    name: String,
    title: String,
    detail: String,
    causes: Vec<String>,
    retryable: bool,
    report: ErrorReport,
    format: ProblemFormat,
}

impl Problem {
    /// The problem of `error`.
    ///
    /// - `status` from the kind of the error ([`status_of_kind`]),
    /// - `type` and `title` from the name of the level that decides the classification of the
    ///   error, i.e. the first level below the levels that only wrap their source,
    /// - `detail` and `causes` from the levels whose messages may be shown to API users
    ///   ([`ErrorReport::public`]), without a last cause that only repeats the title,
    /// - `retryable` from the transience of the error.
    ///
    /// An [`ErrorKind::Internal`] error is neutral: a fixed type, title and detail, without
    /// causes, so that nothing of the error leaks.
    /// An error of another kind whose top-level message is internal gets the [`neutral_detail`]
    /// of its kind and no causes.
    pub fn from_error(error: &dyn ClassifiedError) -> Self {
        let kind = error.kind();
        let report = ErrorReport::new(error);
        let retryable = error.is_transient();

        if kind == ErrorKind::Internal {
            return Self {
                kind,
                status: status_of_kind(kind),
                name: INTERNAL_PROBLEM_NAME.to_string(),
                title: INTERNAL_PROBLEM_TITLE.to_string(),
                detail: neutral_detail(kind).to_string(),
                causes: Vec::new(),
                retryable,
                report,
                format: ProblemFormat::ProblemDetails,
            };
        }

        let name = error.classifying_level().error_name();
        let public = ErrorReport::public(error);
        let mut messages = public
            .messages()
            .iter()
            .map(|message| readable_message(message));
        let (detail, mut causes): (String, Vec<String>) = match messages.next() {
            Some(detail) => (detail, messages.collect()),
            None => (neutral_detail(kind).to_string(), Vec::new()),
        };
        let title = sentence(name);
        // a deciding level without a display text of its own reads like the title
        if causes.last() == Some(&title) {
            causes.pop();
        }

        Self {
            kind,
            status: status_of_kind(kind),
            name: name.to_string(),
            title,
            detail,
            causes,
            retryable,
            report,
            format: ProblemFormat::ProblemDetails,
        }
    }

    /// The problem of an error response that no classified error produced: an unknown route,
    /// a method that a route does not allow, or an empty error response of a middleware, e.g.
    /// of the decompression layer for an unsupported `Content-Encoding`.
    ///
    /// It keeps the `status` of the response, takes its type and title from the reason phrase
    /// of the status and its detail from [`neutral_detail`].
    pub fn unclassified(status: StatusCode) -> Self {
        match status {
            StatusCode::NOT_FOUND => Self::from_error(&RequestError::RouteNotFound),
            StatusCode::METHOD_NOT_ALLOWED => RequestError::MethodNotAllowed.problem(),
            _ => {
                let kind = kind_of_status(status);
                let reason = status.canonical_reason().unwrap_or("Error");
                let name = reason.to_case(Case::Pascal);
                Self {
                    kind,
                    status,
                    title: sentence(&name),
                    name,
                    detail: neutral_detail(kind).to_string(),
                    causes: Vec::new(),
                    retryable: false,
                    report: ErrorReport::new(&UnclassifiedResponse { status }),
                    format: ProblemFormat::ProblemDetails,
                }
            }
        }
    }

    /// Replaces the status, for errors at the level of the HTTP protocol, for which HTTP has a
    /// status of its own that is more specific than the one of the kind, e.g.
    /// `415 Unsupported Media Type` for an [`ErrorKind::InvalidInput`].
    #[must_use]
    pub fn with_status(self, status: StatusCode) -> Self {
        Self { status, ..self }
    }

    /// Sets the format in which the boundary renders the body.
    #[must_use]
    pub fn with_format(self, format: ProblemFormat) -> Self {
        Self { format, ..self }
    }

    /// The kind of the error.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The HTTP status of the response.
    pub fn status(&self) -> StatusCode {
        self.status
    }

    /// Whether the user is asked to report the request id ([`asks_to_report_request_id`]).
    pub fn asks_to_report_request_id(&self) -> bool {
        asks_to_report_request_id(self.kind)
    }

    /// The full report of the error, with all levels of its cause chain, for the log.
    pub fn report(&self) -> &ErrorReport {
        &self.report
    }

    /// The format in which the body is rendered.
    pub fn format(&self) -> ProblemFormat {
        self.format
    }

    /// The problem details of the response to the request with `request_id`.
    pub fn details(&self, request_id: Uuid) -> ProblemDetails {
        ProblemDetails {
            r#type: format!("{PROBLEM_TYPE_BASE_URI}{}", self.name.to_case(Case::Kebab)),
            title: self.title.clone(),
            status: self.status.as_u16(),
            detail: self.detail.clone(),
            causes: self.causes.clone(),
            retryable: self.retryable,
            request_id,
            operator_path: None,
        }
    }

    /// The error response of this problem.
    ///
    /// It has the status and the content type of the problem, and the problem itself in its
    /// extensions.
    /// Its body is rendered by the [`error_boundary`](crate::util::middleware::error_boundary),
    /// which knows the request id.
    pub fn into_response(self) -> axum::response::Response {
        let mut response = axum::response::IntoResponse::into_response((
            self.status,
            [(header::CONTENT_TYPE, PROBLEM_JSON)],
        ));
        response.extensions_mut().insert(self);
        response
    }
}

/// Implements [`IntoResponse`](axum::response::IntoResponse) for error types that implement
/// [`ClassifiedError`], so that their responses are problem details: the status from the kind,
/// the body from [`Problem::from_error`].
///
/// `problem_response_error!(OgcApiError => OgcApiException)` renders the body in another
/// [`ProblemFormat`].
macro_rules! problem_response_error {
    ($error:ty) => {
        $crate::util::problem::problem_response_error!($error => ProblemDetails);
    };
    ($error:ty => $format:ident) => {
        impl axum::response::IntoResponse for $error {
            fn into_response(self) -> axum::response::Response {
                $crate::util::problem::Problem::from_error(&self)
                    .with_format($crate::util::problem::ProblemFormat::$format)
                    .into_response()
            }
        }
    };
}

pub(crate) use problem_response_error;

/// Errors of a request that occur before a handler runs: the extractors could not read its
/// path, query or body, or no route matches it.
#[classified_error(module = request_error, strict)]
pub enum RequestError {
    /// The body could not be deserialized; the reason is its source.
    #[error(invalid_input, caused_by, "The request body is invalid")]
    InvalidBody { source: InputRejection },

    /// The query string could not be deserialized; the reason is its source.
    #[error(invalid_input, caused_by, "The query string is invalid")]
    InvalidQuery { source: InputRejection },

    /// The path parameters could not be deserialized; the reason is its source.
    #[error(invalid_input, caused_by, "The path is invalid")]
    InvalidPath { source: InputRejection },

    /// The deserialized body or query does not pass its validation.
    #[error(invalid_input, "The request is invalid: {details}")]
    ValidationFailed { details: String },

    #[error(
        invalid_input,
        "The content type of the request body must be `application/json`"
    )]
    UnsupportedMediaType,

    /// The body is larger than allowed: by its `Content-Length` or while it is read.
    #[error(
        invalid_input,
        "The request body is larger than allowed{}",
        limit.map_or_default(|limit| format!(" (limit: {limit} bytes)"))
    )]
    PayloadTooLarge { limit: Option<usize> },

    #[error(invalid_input, "Could not read the request body")]
    UnreadablePayload { source: axum::Error },

    #[error(not_found, "The requested route does not exist")]
    RouteNotFound,

    #[error(invalid_input, "The HTTP method is not allowed for this route")]
    MethodNotAllowed,
}

impl RequestError {
    /// The problem of the error, with the status of HTTP for errors at the level of the protocol,
    /// which is more specific than the one of their kind.
    pub fn problem(&self) -> Problem {
        let problem = Problem::from_error(self);
        match self {
            Self::UnsupportedMediaType => problem.with_status(StatusCode::UNSUPPORTED_MEDIA_TYPE),
            Self::PayloadTooLarge { .. } => problem.with_status(StatusCode::PAYLOAD_TOO_LARGE),
            Self::MethodNotAllowed => problem.with_status(StatusCode::METHOD_NOT_ALLOWED),
            Self::InvalidBody { .. }
            | Self::InvalidQuery { .. }
            | Self::InvalidPath { .. }
            | Self::ValidationFailed { .. }
            | Self::UnreadablePayload { .. }
            | Self::RouteNotFound => problem,
        }
    }
}

impl axum::response::IntoResponse for RequestError {
    fn into_response(self) -> axum::response::Response {
        self.problem().into_response()
    }
}

/// Why a deserializer rejected the client's own input, e.g. ``missing field `layers` ``: the
/// error of the deserializer, as a public cause of a [`RequestError`].
///
/// It is the only information that tells the client what to fix.
/// It describes the client's own input in terms of the public API types (field names,
/// variants, the values that were sent and their position), never data of the server, so it is
/// public although it is the error of a foreign crate.
/// The same holds for a stored processing graph, which was the input of a client when it was
/// registered
/// ([`InvalidStoredProcessingGraph`](crate::processing_graphs::processing_graph::InvalidStoredProcessingGraph)).
///
/// It is invisible in reports: it has the display text and the sources of the wrapped error.
#[derive(Debug)]
pub struct InputRejection(Box<dyn std::error::Error + Send + Sync>);

impl InputRejection {
    /// The rejection of the client's input by the deserializer that failed with `error`.
    pub fn new(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Box::new(error))
    }
}

impl std::fmt::Display for InputRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for InputRejection {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl ClassifiedError for InputRejection {
    fn classify(&self) -> ErrorLevel<'_> {
        Classification::invalid_input().into()
    }

    fn error_name(&self) -> &'static str {
        "InputRejection"
    }
}

/// An error response without an error, e.g. a handler that answers `501 Not Implemented`, for
/// the log.
#[derive(Debug, Snafu)]
#[snafu(display("The response has the status {status}"))]
struct UnclassifiedResponse {
    status: StatusCode,
}

/// Logs a failed request with its status, its request id and the full cause chain of its error,
/// also the levels that are not shown to API users:
/// the errors whose request id the user is asked to report ([`asks_to_report_request_id`]:
/// [`ErrorKind::Internal`] and [`ErrorKind::External`]) at `ERROR` level, a cancellation as such
/// at `DEBUG` level, and all other errors, which the client caused, at `DEBUG` level.
///
/// The `request_id` is a field of the event itself, since the request span may be disabled at
/// the event's level.
pub fn log_request_error(problem: &Problem, request_id: Uuid) {
    let status = problem.status().as_u16();
    let report = problem.report();
    if problem.asks_to_report_request_id() {
        tracing::error!(status, %request_id, "Request failed: {report}");
    } else if problem.kind() == ErrorKind::Cancelled {
        tracing::debug!(status, %request_id, "Request cancelled: {report}");
    } else {
        tracing::debug!(status, %request_id, "Request failed: {report}");
    }
}

/// `name` as a short sentence, e.g. `Unknown dataset name` for `UnknownDatasetName`.
fn sentence(name: &str) -> String {
    Converter::new()
        .set_pattern(Pattern::Sentence)
        .set_delimiter(" ")
        .convert(name)
}

/// The message of a level whose variant has no display text, which `snafu` displays as the name
/// of the variant (`InvalidUuid`), as a sentence (`Invalid uuid`); all other messages as they
/// are.
fn readable_message(message: &str) -> String {
    let is_variant_name = message.len() > 1
        && message.starts_with(|c: char| c.is_ascii_uppercase())
        && message.chars().all(|c| c.is_ascii_alphanumeric())
        && message.chars().skip(1).any(|c| c.is_ascii_uppercase());
    if is_variant_name {
        sentence(message)
    } else {
        message.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_error::classified_error;

    #[classified_error]
    enum InnerError {
        #[error(invalid_input, "Band {band} does not exist")]
        UnknownBand { band: u32 },

        #[error(internal, "relation \"secrets\" does not exist at /srv/geoengine/db")]
        Database,

        #[error(
            permission_denied,
            internal_message,
            "Permission check failed at /srv/geoengine/permissions"
        )]
        HiddenPermission,

        #[error(internal, transient, "Pool timed out")]
        PoolTimeout,

        #[error(not_found)]
        UnnamedVariant,
    }

    #[classified_error]
    enum OuterError {
        #[error(transparent)]
        Inner { source: InnerError },

        #[error(invalid_input, caused_by, "Could not initialize the operator")]
        Initialize { source: InnerError },

        #[error(wrapping, "Could not load the band")]
        LoadBand { source: InnerError },
    }

    fn of_kind(kind: ErrorKind) -> u16 {
        status_of_kind(kind).as_u16()
    }

    #[test]
    fn it_maps_kinds_to_statuses() {
        assert_eq!(of_kind(ErrorKind::InvalidInput), 400);
        assert_eq!(of_kind(ErrorKind::Unauthenticated), 401);
        assert_eq!(of_kind(ErrorKind::PermissionDenied), 403);
        assert_eq!(of_kind(ErrorKind::NotFound), 404);
        assert_eq!(of_kind(ErrorKind::Conflict), 409);
        assert_eq!(of_kind(ErrorKind::Cancelled), 499);
        assert_eq!(of_kind(ErrorKind::Internal), 500);
        assert_eq!(of_kind(ErrorKind::External), 502);
    }

    #[test]
    fn it_names_the_type_after_the_level_that_decides_the_classification() {
        let error = OuterError::LoadBand {
            source: InnerError::UnknownBand { band: 3 },
        };

        let details = Problem::from_error(&error).details(Uuid::nil());

        assert_eq!(
            details,
            ProblemDetails {
                r#type: "https://geoengine.io/errors/#unknown-band".to_string(),
                title: "Unknown band".to_string(),
                status: 400,
                detail: "Could not load the band".to_string(),
                causes: vec!["Band 3 does not exist".to_string()],
                retryable: false,
                request_id: Uuid::nil(),
                operator_path: None,
            }
        );
    }

    #[test]
    fn it_skips_wrapping_levels_that_repeat_their_source() {
        let error = OuterError::Inner {
            source: InnerError::UnknownBand { band: 3 },
        };

        let details = Problem::from_error(&error).details(Uuid::nil());

        assert_eq!(details.r#type, "https://geoengine.io/errors/#unknown-band");
        assert_eq!(details.detail, "Band 3 does not exist");
        assert_eq!(details.causes, Vec::<String>::new());
    }

    #[test]
    fn it_answers_internal_errors_neutrally() {
        let error = OuterError::Inner {
            source: InnerError::Database,
        };

        let problem = Problem::from_error(&error);
        let details = problem.details(Uuid::nil());

        assert_eq!(problem.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(details.r#type, "https://geoengine.io/errors/#internal");
        assert_eq!(details.title, "Internal server error");
        assert_eq!(
            details.detail,
            "An internal error occurred. Please report the request id to the administrator."
        );
        assert_eq!(details.causes, Vec::<String>::new());
        let json = serde_json::to_string(&details).unwrap_or_default();
        assert!(!json.contains("secrets"), "{json}");
        assert!(!json.contains("/srv"), "{json}");
        assert!(!json.to_lowercase().contains("database"), "{json}");

        assert_eq!(
            problem.report().to_string(),
            "relation \"secrets\" does not exist at /srv/geoengine/db",
            "the log keeps the message"
        );
    }

    #[test]
    fn it_shows_only_public_causes() {
        let error = OuterError::Initialize {
            source: InnerError::Database,
        };

        let problem = Problem::from_error(&error);
        let details = problem.details(Uuid::nil());

        assert_eq!(details.status, 400);
        assert_eq!(details.r#type, "https://geoengine.io/errors/#initialize");
        assert_eq!(details.detail, "Could not initialize the operator");
        assert_eq!(details.causes, Vec::<String>::new());
        assert_eq!(problem.report().messages().len(), 2);
    }

    #[test]
    fn it_answers_internal_messages_of_other_kinds_neutrally() {
        let details = Problem::from_error(&InnerError::HiddenPermission).details(Uuid::nil());

        assert_eq!(details.status, 403);
        assert_eq!(
            details.r#type,
            "https://geoengine.io/errors/#hidden-permission"
        );
        assert_eq!(
            details.detail,
            "The permission to perform this operation is missing."
        );
        assert_eq!(details.causes, Vec::<String>::new());
    }

    #[test]
    fn it_marks_transient_errors_as_retryable() {
        let details = Problem::from_error(&InnerError::PoolTimeout).details(Uuid::nil());

        assert!(details.retryable);
        assert_eq!(details.status, 500);
    }

    #[test]
    fn it_does_not_repeat_the_title_as_the_last_cause() {
        let error = OuterError::LoadBand {
            source: InnerError::UnnamedVariant,
        };

        let details = Problem::from_error(&error).details(Uuid::nil());

        assert_eq!(details.title, "Unnamed variant");
        assert_eq!(details.detail, "Could not load the band");
        assert_eq!(details.causes, Vec::<String>::new());
    }

    #[test]
    fn it_turns_variant_names_without_display_into_sentences() {
        let details = Problem::from_error(&InnerError::UnnamedVariant).details(Uuid::nil());

        assert_eq!(details.detail, "Unnamed variant");
        assert_eq!(details.title, "Unnamed variant");
        assert_eq!(details.status, 404);
    }

    #[test]
    fn it_shows_why_the_deserializer_rejected_the_input_as_a_public_cause() {
        #[derive(Debug, serde::Deserialize)]
        struct Body {
            #[allow(dead_code)]
            name: String,
        }
        let source =
            serde_json::from_str::<Body>("{}").expect_err("the body should lack the field `name`");
        let error = RequestError::InvalidBody {
            source: InputRejection::new(source),
        };

        let problem = Problem::from_error(&error);
        let details = problem.details(Uuid::nil());

        assert_eq!(problem.status(), StatusCode::BAD_REQUEST);
        assert_eq!(details.r#type, "https://geoengine.io/errors/#invalid-body");
        assert_eq!(details.detail, "The request body is invalid");
        assert_eq!(
            details.causes,
            vec!["missing field `name` at line 1 column 2"]
        );
        assert_eq!(
            problem.report().to_string(),
            indoc::indoc! {"
                The request body is invalid
                  1: missing field `name` at line 1 column 2"}
        );
    }

    #[test]
    fn it_names_the_limit_of_a_too_large_body_if_it_is_known() {
        let with_limit = RequestError::PayloadTooLarge { limit: Some(1024) };
        let without_limit = RequestError::PayloadTooLarge { limit: None };

        assert_eq!(
            with_limit.to_string(),
            "The request body is larger than allowed (limit: 1024 bytes)"
        );
        assert_eq!(
            without_limit.to_string(),
            "The request body is larger than allowed"
        );
    }

    #[test]
    fn it_asks_to_report_the_request_id_of_faults_of_the_server_and_of_external_services() {
        let asking = [ErrorKind::Internal, ErrorKind::External];
        let not_asking = [
            ErrorKind::InvalidInput,
            ErrorKind::NotFound,
            ErrorKind::Unauthenticated,
            ErrorKind::PermissionDenied,
            ErrorKind::Conflict,
            ErrorKind::Cancelled,
        ];

        for kind in asking {
            assert!(asks_to_report_request_id(kind), "{kind:?}");
            assert!(status_of_kind(kind).is_server_error(), "{kind:?}");
        }
        for kind in not_asking {
            assert!(!asks_to_report_request_id(kind), "{kind:?}");
            assert!(!status_of_kind(kind).is_server_error(), "{kind:?}");
        }
    }

    #[test]
    fn it_answers_unclassified_responses_by_their_status() {
        let not_found = Problem::unclassified(StatusCode::NOT_FOUND).details(Uuid::nil());
        assert_eq!(
            not_found.r#type,
            "https://geoengine.io/errors/#route-not-found"
        );
        assert_eq!(not_found.status, 404);

        let not_allowed =
            Problem::unclassified(StatusCode::METHOD_NOT_ALLOWED).details(Uuid::nil());
        assert_eq!(
            not_allowed.r#type,
            "https://geoengine.io/errors/#method-not-allowed"
        );
        assert_eq!(not_allowed.status, 405);

        let unsupported_encoding = Problem::unclassified(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        let details = unsupported_encoding.details(Uuid::nil());
        assert_eq!(
            details.r#type,
            "https://geoengine.io/errors/#unsupported-media-type"
        );
        assert_eq!(details.title, "Unsupported media type");
        assert_eq!(details.detail, "The request is invalid.");
        assert_eq!(
            unsupported_encoding.report().to_string(),
            "The response has the status 415 Unsupported Media Type"
        );

        let not_implemented =
            Problem::unclassified(StatusCode::NOT_IMPLEMENTED).details(Uuid::nil());
        assert_eq!(
            not_implemented.r#type,
            "https://geoengine.io/errors/#not-implemented"
        );
        assert_eq!(not_implemented.status, 501);
    }

    /// The level and the fields of the events that `log` emits.
    fn logged_events(log: impl FnOnce()) -> Vec<(tracing::Level, String)> {
        use std::fmt::Write;
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::SubscriberExt;

        #[derive(Clone, Default)]
        struct Recorder(Arc<Mutex<Vec<(tracing::Level, String)>>>);

        struct Fields(String);

        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                let _ = write!(self.0, "{}={value:?};", field.name());
            }
        }

        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Recorder {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _ctx: tracing_subscriber::layer::Context<'_, S>,
            ) {
                let mut fields = Fields(String::new());
                event.record(&mut fields);
                if let Ok(mut events) = self.0.lock() {
                    events.push((*event.metadata().level(), fields.0));
                }
            }
        }

        let recorder = Recorder::default();
        let subscriber = tracing_subscriber::registry().with(recorder.clone());
        tracing::subscriber::with_default(subscriber, log);
        let events = recorder.0.lock().map(|events| events.clone());
        events.unwrap_or_default()
    }

    #[test]
    fn it_logs_by_kind() {
        let request_id = Uuid::new_v4();
        let cases = [
            (
                Problem::from_error(&InnerError::Database),
                tracing::Level::ERROR,
            ),
            (
                Problem::from_error(&InnerError::UnknownBand { band: 3 }),
                tracing::Level::DEBUG,
            ),
            (
                Problem::from_error(&InnerError::HiddenPermission),
                tracing::Level::DEBUG,
            ),
        ];

        for (problem, level) in cases {
            let events = logged_events(|| log_request_error(&problem, request_id));

            assert_eq!(events.len(), 1, "{events:?}");
            let (logged_level, fields) = &events[0];
            assert_eq!(*logged_level, level);
            assert!(
                fields.contains(&format!("request_id={request_id};")),
                "{fields}"
            );
            assert!(
                fields.contains(&format!("status={};", problem.status().as_u16())),
                "{fields}"
            );
            assert!(
                fields.contains(&problem.report().to_string()),
                "the log keeps the full chain: {fields}"
            );
        }
    }

    #[test]
    fn it_logs_cancellations_not_as_errors() {
        #[classified_error]
        #[error(cancelled, "Query canceled")]
        struct Canceled;

        let problem = Problem::from_error(&Canceled);
        let events = logged_events(|| log_request_error(&problem, Uuid::nil()));

        assert_eq!(problem.status().as_u16(), 499);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].0, tracing::Level::DEBUG);
        assert!(events[0].1.contains("Request cancelled"), "{events:?}");
    }

    #[test]
    fn it_logs_external_errors_as_errors() {
        #[classified_error]
        #[error(external, transient, "The STAC API is unreachable")]
        struct Unreachable;

        let problem = Problem::from_error(&Unreachable);
        let events = logged_events(|| log_request_error(&problem, Uuid::nil()));

        assert_eq!(problem.status().as_u16(), 502);
        assert!(problem.details(Uuid::nil()).retryable);
        assert_eq!(events[0].0, tracing::Level::ERROR);
    }
}
