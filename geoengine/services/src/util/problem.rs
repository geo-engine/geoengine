//! The error responses of the REST API as problem details of
//! [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457).
//!
//! Every error response is built here, from the classification of the error:
//!
//! - [`Problem::from_error`] turns any [`ClassifiedError`] into a [`Problem`]: its status comes
//!   from the [`ErrorKind`] ([`status_of_kind`]), its type from the name of the level that
//!   decides the classification, and its `detail` and `causes` from the public levels of the
//!   cause chain ([`ErrorReport::public`]).
//! - Every [`actix_web::ResponseError`] of an error type delegates to it, via
//!   [`problem_response_error!`](crate::util::problem::problem_response_error):
//!   [`Problem::into_response`] stores the problem in the extensions of the response.
//! - The middleware [`ErrorBoundary`](crate::util::middleware::ErrorBoundary) renders the body
//!   with the request id, sets the `x-request-id` header and logs the error with its full cause
//!   chain ([`log_request_error`]).
//!   It also turns error responses that no classified error produced (unknown routes, errors of
//!   `actix-web` itself) into problems ([`Problem::unclassified`]).
//! - The `operator` of a problem is the operator of the processing graph in which the error
//!   occurred, if it occurred in one ([`failed_operator`]): its name, e.g. `GdalSource`, its path,
//!   and the operators above it ([`ProblemOperator`]).
//!   It is set for all kinds, also for internal errors: the user sent the processing graph, so
//!   its operators reveal nothing, and it tells which operator failed when the detail is neutral.
//!   It always refers to the submitted graph: an error in a graph that the server derived from it,
//!   e.g. optimized or with an injected operator, has none
//!   ([`OperatorContext::submitted_path`](geoengine_operators::engine::OperatorContext::submitted_path)).
//!   The text of the operator level (`Operator … failed …`) is a label, so that `detail` starts
//!   with the error itself and the log keeps the operator level.
//! - Where only a text fits, e.g. the status of a failed task or the close reason of a WebSocket,
//!   the same public part of the problem is rendered in one line ([`Problem::public_message`]).

use crate::api::model::responses::{FailedOperator, OperatorAncestor, ProblemDetails};
use actix_web::{HttpMessage, HttpRequest, HttpResponse, http::StatusCode, http::header};
use convert_case::{Case, Casing, Converter, Pattern};
use geoengine_error::{
    Classification, ClassifiedError, ErrorKind, ErrorLevel, ErrorReport, classified_error,
};
use geoengine_operators::engine::{
    BREADCRUMB_SEPARATOR, BreadcrumbLevel, OperatorContext, failed_operator,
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

/// The id of `request`, which `TracingLogger` attaches to every request.
///
/// A fresh id keeps an error response valid if it is missing, but it cannot be found in the log
/// then.
pub fn request_id(request: &HttpRequest) -> Uuid {
    request
        .extensions()
        .get::<tracing_actix_web::RequestId>()
        .map_or_else(Uuid::new_v4, |request_id| Uuid::from(*request_id))
}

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
/// unknown route or an error of `actix-web` itself, to log it like a classified error.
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

/// The id under which the boundary logged an error, which the reader of its public message can
/// report to the administrator ([`asks_to_report_request_id`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportableId {
    /// The id of the request, which the reader finds next to the message: in the problem details
    /// and in the `x-request-id` header.
    RequestId,
    /// The id of the request, which the reader finds nowhere else, so the message starts with it,
    /// e.g. the close reason of a WebSocket, which has room for only 123 bytes.
    RequestIdInMessage(Uuid),
    /// The id of a task, which the reader knows from the URL of the status of the task.
    TaskId,
}

/// The `detail` of a problem whose own message must not be shown to API users: of every
/// [`ErrorKind::Internal`] error, and of errors of other kinds whose top-level message is
/// internal.
///
/// The text of an internal error asks to report the id that the reader has ([`ReportableId`]).
///
/// These are the only generic texts of the error responses.
pub fn neutral_detail(kind: ErrorKind, reportable_id: ReportableId) -> &'static str {
    match kind {
        ErrorKind::InvalidInput => "The request is invalid.",
        ErrorKind::NotFound => "The requested resource does not exist.",
        ErrorKind::Unauthenticated => "The request is not authenticated.",
        ErrorKind::PermissionDenied => "The permission to perform this operation is missing.",
        ErrorKind::Conflict => "The operation conflicts with the current state.",
        ErrorKind::External => "An external data source or service failed.",
        ErrorKind::Internal => match reportable_id {
            ReportableId::RequestId => {
                "An internal error occurred. Please report the request id to the administrator."
            }
            ReportableId::RequestIdInMessage(_) => "Internal error. Report this id.",
            ReportableId::TaskId => {
                "An internal error occurred. Please report the task id to the administrator."
            }
        },
        ErrorKind::Cancelled => "The operation was cancelled.",
    }
}

/// The `detail` of a problem: the message of its first public level, or the [`neutral_detail`]
/// of its kind, which depends on the id that the reader can report.
#[derive(Debug, Clone)]
enum Detail {
    Public(String),
    Neutral,
}

/// The operator of the submitted processing graph in which the error of a problem occurred, the
/// `operator` of the problem details ([`FailedOperator`]).
///
/// Users read it as a breadcrumb of the operators from the root operator down to it, e.g.
/// `RasterTypeConversion → Expression → GdalSource`; its path is for machines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProblemOperator {
    /// The operator itself, with the number of its input if a sibling has the same name.
    pub level: BreadcrumbLevel,
    /// The indices of the sources on the way from the root operator.
    pub path: Vec<u8>,
    /// The operators from the root operator down to the parent of the operator.
    pub ancestors: Vec<BreadcrumbLevel>,
}

impl ProblemOperator {
    /// The operator of `context` if its path refers to the submitted processing graph
    /// ([`OperatorContext::submitted_path`]) and knows the operators above it, which every path
    /// of `initialize` does.
    pub fn of_submitted_graph(context: &OperatorContext) -> Option<Self> {
        let path = context.submitted_path()?;
        Some(Self {
            level: context.level(),
            path: path.indices(),
            ancestors: path.ancestors()?,
        })
    }

    /// The operators from the root operator down to this operator, e.g.
    /// `RasterTypeConversion → Expression → GdalSource`, without the first `skipped_ancestors`
    /// ancestors, which are replaced by `…`, e.g. `… → Expression → GdalSource`.
    pub fn breadcrumb(&self, skipped_ancestors: usize) -> String {
        let skipped = (skipped_ancestors > 0).then_some(SKIPPED_ANCESTORS.to_string());
        skipped
            .into_iter()
            .chain(
                self.ancestors
                    .iter()
                    .skip(skipped_ancestors)
                    .chain(std::iter::once(&self.level))
                    .map(ToString::to_string),
            )
            .collect::<Vec<_>>()
            .join(BREADCRUMB_SEPARATOR)
    }

    /// The end of a one-line message that names the operator:
    /// `` (operator {breadcrumb})``, without the first `skipped_ancestors` ancestors
    /// ([`ProblemOperator::breadcrumb`]).
    pub fn message_suffix(&self, skipped_ancestors: usize) -> String {
        format!(" (operator {})", self.breadcrumb(skipped_ancestors))
    }
}

/// The mark of the ancestors that a shortened breadcrumb leaves out.
const SKIPPED_ANCESTORS: &str = "…";

impl From<&ProblemOperator> for FailedOperator {
    fn from(operator: &ProblemOperator) -> Self {
        Self {
            name: operator.level.name.to_string(),
            input: input_of(&operator.level),
            path: operator.path.clone(),
            ancestors: operator
                .ancestors
                .iter()
                .map(|ancestor| OperatorAncestor {
                    name: ancestor.name.to_string(),
                    input: input_of(ancestor),
                })
                .collect(),
        }
    }
}

/// The `input` of `level` in the problem details.
fn input_of(level: &BreadcrumbLevel) -> Option<u32> {
    level
        .input_number
        .map(|input_number| u32::try_from(input_number).unwrap_or(u32::MAX))
}

/// The public part of a problem in one line ([`Problem::public_message`]), in its parts, so that a
/// place with little room can shorten the text and keep the request id and the failed operator.
///
/// It renders as `{prefix}{text}{suffix}` ([`PublicMessage::prefix`], [`PublicMessage::suffix`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicMessage {
    /// The request id that the message starts with ([`ReportableId::RequestIdInMessage`]).
    pub request_id: Option<Uuid>,
    /// `detail` and `causes`, separated by `": "`.
    pub text: String,
    /// The failed operator, which the message ends with.
    pub failed_operator: Option<ProblemOperator>,
}

impl PublicMessage {
    /// The start of the message before the text: `Request id {request_id}: `, or nothing.
    pub fn prefix(&self) -> String {
        self.request_id.map_or_else(String::new, |request_id| {
            format!("Request id {request_id}: ")
        })
    }

    /// The end of the message after the text: `` (operator {breadcrumb})``, e.g.
    /// `` (operator RasterTypeConversion → Expression → GdalSource)``, or nothing.
    pub fn suffix(&self) -> String {
        self.failed_operator
            .as_ref()
            .map_or_else(String::new, |operator| operator.message_suffix(0))
    }
}

impl std::fmt::Display for PublicMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}{}", self.prefix(), self.text, self.suffix())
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
    detail: Detail,
    causes: Vec<String>,
    retryable: bool,
    failed_operator: Option<ProblemOperator>,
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
    /// - `retryable` from the transience of the error,
    /// - `operator` from the innermost operator of a processing graph in which the error occurred
    ///   ([`failed_operator`]), if its path refers to the submitted graph ([`ProblemOperator`]).
    ///
    /// An [`ErrorKind::Internal`] error is neutral: a fixed type, title and detail, without
    /// causes, so that nothing of the error leaks; it keeps its `operator`, which the user sent
    /// with the processing graph.
    /// An error of another kind whose top-level message is internal gets the [`neutral_detail`]
    /// of its kind and no causes.
    pub fn from_error(error: &dyn ClassifiedError) -> Self {
        let kind = error.kind();
        let report = ErrorReport::new(error);
        let retryable = error.is_transient();
        let failed_operator = failed_operator(error).and_then(ProblemOperator::of_submitted_graph);

        if kind == ErrorKind::Internal {
            return Self {
                kind,
                status: status_of_kind(kind),
                name: INTERNAL_PROBLEM_NAME.to_string(),
                title: INTERNAL_PROBLEM_TITLE.to_string(),
                detail: Detail::Neutral,
                causes: Vec::new(),
                retryable,
                failed_operator,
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
        let (detail, mut causes): (Detail, Vec<String>) = match messages.next() {
            Some(detail) => (Detail::Public(detail), messages.collect()),
            None => (Detail::Neutral, Vec::new()),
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
            failed_operator,
            report,
            format: ProblemFormat::ProblemDetails,
        }
    }

    /// The problem of an error response that no classified error produced: an unknown route,
    /// a method that a route does not allow, or an error of `actix-web` itself, e.g. of the
    /// multipart extractor.
    ///
    /// It keeps the `status` of the response, takes its type and title from the reason phrase
    /// of the status and its detail from [`neutral_detail`], since the message of a foreign
    /// error is never shown.
    /// `error` is only logged.
    pub fn unclassified(status: StatusCode, error: Option<&actix_web::Error>) -> Self {
        match (status, error) {
            (StatusCode::NOT_FOUND, None) => Self::from_error(&RequestError::RouteNotFound),
            (StatusCode::METHOD_NOT_ALLOWED, None) => {
                Self::from_error(&RequestError::MethodNotAllowed).with_status(status)
            }
            _ => {
                let kind = kind_of_status(status);
                let reason = status.canonical_reason().unwrap_or("Error");
                let name = reason.to_case(Case::Pascal);
                Self {
                    kind,
                    status,
                    title: sentence(&name),
                    name,
                    detail: Detail::Neutral,
                    causes: Vec::new(),
                    retryable: false,
                    failed_operator: None,
                    report: error.map_or_else(
                        || ErrorReport::new(&UnclassifiedResponse { status }),
                        |error| ErrorReport::new(error),
                    ),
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

    /// The public part of the problem in one line, for a place that has room only for a text,
    /// e.g. the status of a failed task or the close reason of a WebSocket: `detail` and `causes`,
    /// separated by `": "`, followed by the operators from the root operator down to the failed
    /// operator, e.g.
    /// `Invalid band count. Expected 1, found 2 (operator RasterTypeConversion → GdalSource)`.
    ///
    /// It shows what the problem details show, so an internal error has the neutral detail, which
    /// asks to report `reportable_id`.
    /// With [`ReportableId::RequestIdInMessage`], the message of an error whose request id the
    /// user is asked to report ([`asks_to_report_request_id`]) starts with the request id, e.g.
    /// `Request id 3fa85f64-…: Internal error. Report this id.`.
    pub fn public_message(&self, reportable_id: ReportableId) -> String {
        self.public_message_parts(reportable_id).to_string()
    }

    /// The parts of the [`public_message`](Self::public_message), for a place that may have to
    /// shorten it, e.g. the close reason of a WebSocket.
    pub fn public_message_parts(&self, reportable_id: ReportableId) -> PublicMessage {
        let detail = self.detail(reportable_id);
        let text = std::iter::once(detail)
            .chain(self.causes.iter().map(String::as_str))
            .collect::<Vec<_>>()
            .join(": ");
        let request_id = match reportable_id {
            ReportableId::RequestIdInMessage(request_id) if self.asks_to_report_request_id() => {
                Some(request_id)
            }
            ReportableId::RequestId
            | ReportableId::RequestIdInMessage(_)
            | ReportableId::TaskId => None,
        };
        PublicMessage {
            request_id,
            text,
            failed_operator: self.failed_operator.clone(),
        }
    }

    /// The text of the `detail`, whose neutral form asks to report `reportable_id`.
    fn detail(&self, reportable_id: ReportableId) -> &str {
        match &self.detail {
            Detail::Public(detail) => detail,
            Detail::Neutral => neutral_detail(self.kind, reportable_id),
        }
    }

    /// The problem details of the response to the request with `request_id`.
    pub fn details(&self, request_id: Uuid) -> ProblemDetails {
        ProblemDetails {
            r#type: format!("{PROBLEM_TYPE_BASE_URI}{}", self.name.to_case(Case::Kebab)),
            title: self.title.clone(),
            status: self.status.as_u16(),
            detail: self.detail(ReportableId::RequestId).to_string(),
            causes: self.causes.clone(),
            retryable: self.retryable,
            request_id,
            operator: self.failed_operator.as_ref().map(FailedOperator::from),
        }
    }

    /// The error response of this problem.
    ///
    /// It has the status and the content type of the problem, and the problem itself in its
    /// extensions.
    /// Its body is rendered by the [`ErrorBoundary`](crate::util::middleware::ErrorBoundary),
    /// which knows the request id.
    pub fn into_response(self) -> HttpResponse {
        let mut response = HttpResponse::build(self.status)
            .insert_header((header::CONTENT_TYPE, PROBLEM_JSON))
            .finish();
        response.extensions_mut().insert(self);
        response
    }
}

/// Implements [`actix_web::ResponseError`] for error types that implement [`ClassifiedError`],
/// so that their responses are problem details: the status from the kind, the body from
/// [`Problem::from_error`].
///
/// `problem_response_error!(OgcApiError => OgcApiException)` renders the body in another
/// [`ProblemFormat`].
macro_rules! problem_response_error {
    ($error:ty) => {
        $crate::util::problem::problem_response_error!($error => ProblemDetails);
    };
    ($error:ty => $format:ident) => {
        impl actix_web::ResponseError for $error {
            fn status_code(&self) -> actix_web::http::StatusCode {
                $crate::util::problem::status_of_kind(::geoengine_error::ClassifiedError::kind(
                    self,
                ))
            }

            fn error_response(&self) -> actix_web::HttpResponse {
                $crate::util::problem::Problem::from_error(self)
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

    /// The body is larger than allowed: by the limit of the extractor, or of the payload stream,
    /// which does not name its limit.
    #[error(
        invalid_input,
        "The request body is larger than allowed{}",
        limit.map_or_default(|limit| format!(" (limit: {limit} bytes)"))
    )]
    PayloadTooLarge { limit: Option<usize> },

    #[error(invalid_input, "Could not read the request body")]
    UnreadablePayload {
        source: actix_web::error::PayloadError,
    },

    #[error(internal, "Could not process the request body")]
    UnprocessablePayload {
        source: actix_web::error::JsonPayloadError,
    },

    #[error(not_found, "The requested route does not exist")]
    RouteNotFound,

    #[error(invalid_input, "The HTTP method is not allowed for this route")]
    MethodNotAllowed,
}

problem_response_error!(RequestError);

/// Why a deserializer rejected the client's own input, e.g. ``missing field `layers` ``: the
/// error of the deserializer, as a public cause of a [`RequestError`].
///
/// It is the only information that tells the client what to fix.
/// It describes the client's own input in terms of the public API types (field names,
/// variants, the values that were sent and their position), never data of the server, so it is
/// public although it is the error of a foreign crate.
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
    use geoengine_operators::engine::{OperatorInput, OperatorPhase, ProcessingGraphOperatorPath};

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
                operator: None,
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

    /// The path of `GdalSource` at `[0, 0]` below `Expression` below `RasterTypeConversion`, as
    /// `initialize` builds it.
    fn nested_path() -> ProcessingGraphOperatorPath {
        ProcessingGraphOperatorPath::initialize_root()
            .with_operator(
                "RasterTypeConversion",
                vec![OperatorInput::new("Expression", 0)],
            )
            .clone_and_append(0)
            .with_operator("Expression", vec![OperatorInput::new("GdalSource", 0)])
            .clone_and_append(0)
            .with_operator("GdalSource", vec![])
    }

    /// `source` as an error of the operator `operator` at `path` during a query.
    fn in_operator(
        source: geoengine_operators::error::Error,
        operator: &'static str,
        path: ProcessingGraphOperatorPath,
    ) -> crate::error::Error {
        crate::error::Error::Operator {
            source: source.in_operator(|| OperatorContext {
                operator,
                path,
                phase: OperatorPhase::Query,
            }),
        }
    }

    fn invalid_band_count() -> geoengine_operators::error::Error {
        geoengine_operators::error::Error::InvalidBandCount {
            expected: 1,
            found: 2,
        }
    }

    #[test]
    fn it_names_the_failed_operator_behind_transparent_levels_also_for_internal_errors() {
        let expected_operator = FailedOperator {
            name: "GdalSource".to_string(),
            input: None,
            path: vec![0, 0],
            ancestors: vec![
                OperatorAncestor {
                    name: "RasterTypeConversion".to_string(),
                    input: None,
                },
                OperatorAncestor {
                    name: "Expression".to_string(),
                    input: None,
                },
            ],
        };

        let internal = Problem::from_error(&in_operator(
            geoengine_operators::error::Error::NotYetImplemented,
            "GdalSource",
            nested_path(),
        ));
        let details = internal.details(Uuid::nil());
        assert_eq!(details.status, 500);
        assert_eq!(details.operator.as_ref(), Some(&expected_operator));
        assert_eq!(
            details.detail,
            neutral_detail(ErrorKind::Internal, ReportableId::RequestId)
        );
        assert_eq!(
            internal.report().messages().first().map(String::as_str),
            Some(
                "Operator `GdalSource` at `[0, 0]` (RasterTypeConversion → Expression → GdalSource) \
                 failed during a query"
            ),
            "the log keeps the operator level with the path and the breadcrumb"
        );

        let invalid = Problem::from_error(&in_operator(
            invalid_band_count(),
            "GdalSource",
            nested_path(),
        ))
        .details(Uuid::nil());
        assert_eq!(invalid.status, 400);
        assert_eq!(
            invalid.r#type,
            "https://geoengine.io/errors/#invalid-band-count"
        );
        assert_eq!(invalid.detail, "Invalid band count. Expected 1, found 2");
        assert_eq!(invalid.causes, Vec::<String>::new());
        assert_eq!(invalid.operator, Some(expected_operator));

        let outside =
            Problem::from_error(&InnerError::UnknownBand { band: 3 }).details(Uuid::nil());
        assert_eq!(outside.operator, None);
    }

    #[test]
    fn it_serializes_the_failed_operator_with_the_input_of_an_ambiguous_name() {
        let stacker = ProcessingGraphOperatorPath::initialize_root().with_operator(
            "RasterStacker",
            vec![
                OperatorInput::new("GdalSource", 0),
                OperatorInput::new("GdalSource", 1),
            ],
        );

        let problem = Problem::from_error(&in_operator(
            invalid_band_count(),
            "GdalSource",
            stacker
                .clone_and_append(1)
                .with_operator("GdalSource", vec![]),
        ));

        assert_eq!(
            serde_json::to_value(problem.details(Uuid::nil()))
                .unwrap_or_default()
                .get("operator"),
            Some(&serde_json::json!({
                "name": "GdalSource",
                "input": 2,
                "path": [1],
                "ancestors": [{ "name": "RasterStacker" }]
            }))
        );
        assert_eq!(
            problem.public_message(ReportableId::RequestId),
            "Invalid band count. Expected 1, found 2 (operator RasterStacker → GdalSource (input 2))"
        );
        assert_eq!(
            problem.report().messages().first().map(String::as_str),
            Some(
                "Operator `GdalSource` at `[1]` (RasterStacker → GdalSource (input 2)) failed \
                 during a query"
            ),
        );
    }

    #[test]
    fn it_names_the_root_operator_without_a_breadcrumb() {
        let problem = Problem::from_error(&in_operator(
            invalid_band_count(),
            "Expression",
            ProcessingGraphOperatorPath::initialize_root().with_operator("Expression", vec![]),
        ));

        assert_eq!(
            problem.details(Uuid::nil()).operator,
            Some(FailedOperator {
                name: "Expression".to_string(),
                input: None,
                path: vec![],
                ancestors: vec![],
            })
        );
        assert_eq!(
            problem.public_message(ReportableId::RequestId),
            "Invalid band count. Expected 1, found 2 (operator Expression)"
        );
        assert_eq!(
            problem.report().messages().first().map(String::as_str),
            Some("Operator `Expression` at `[]` failed during a query"),
        );
    }

    #[test]
    fn it_omits_the_operator_of_a_derived_graph_but_logs_it() {
        let error = in_operator(
            geoengine_operators::error::Error::NotYetImplemented,
            "GdalSource",
            ProcessingGraphOperatorPath::initialize_derived_root()
                .with_operator("Reprojection", vec![OperatorInput::new("GdalSource", 0)])
                .clone_and_append(0),
        );

        let problem = Problem::from_error(&error);
        assert_eq!(problem.details(Uuid::nil()).operator, None);
        assert_eq!(
            problem.public_message(ReportableId::RequestId),
            neutral_detail(ErrorKind::Internal, ReportableId::RequestId)
        );
        assert_eq!(
            problem.report().messages().first().map(String::as_str),
            Some(
                "Operator `GdalSource` at `[0]` of a derived processing graph failed during a query"
            ),
        );
    }

    #[test]
    fn it_renders_the_public_part_of_a_problem_in_one_line() {
        assert_eq!(
            Problem::from_error(&in_operator(
                invalid_band_count(),
                "GdalSource",
                nested_path()
            ))
            .public_message(ReportableId::RequestId),
            "Invalid band count. Expected 1, found 2 \
             (operator RasterTypeConversion → Expression → GdalSource)"
        );
        assert_eq!(
            Problem::from_error(&in_operator(
                geoengine_operators::error::Error::NotYetImplemented,
                "GdalSource",
                nested_path(),
            ))
            .public_message(ReportableId::RequestId),
            format!(
                "{} (operator RasterTypeConversion → Expression → GdalSource)",
                neutral_detail(ErrorKind::Internal, ReportableId::RequestId)
            ),
            "an internal error keeps its message out"
        );
        assert_eq!(
            Problem::from_error(&OuterError::Initialize {
                source: InnerError::UnknownBand { band: 3 },
            })
            .public_message(ReportableId::RequestId),
            "Could not initialize the operator: Band 3 does not exist"
        );
        assert_eq!(
            Problem::from_error(&InnerError::HiddenPermission)
                .public_message(ReportableId::RequestId),
            neutral_detail(ErrorKind::PermissionDenied, ReportableId::RequestId)
        );
    }

    #[test]
    fn it_leaves_out_ancestors_of_a_breadcrumb_from_the_left() {
        let operator = ProblemOperator {
            level: BreadcrumbLevel {
                name: "GdalSource",
                input_number: Some(2),
            },
            path: vec![0, 1],
            ancestors: vec![
                BreadcrumbLevel {
                    name: "RasterTypeConversion",
                    input_number: None,
                },
                BreadcrumbLevel {
                    name: "RasterStacker",
                    input_number: None,
                },
            ],
        };

        assert_eq!(
            operator.breadcrumb(0),
            "RasterTypeConversion → RasterStacker → GdalSource (input 2)"
        );
        assert_eq!(
            operator.breadcrumb(1),
            "… → RasterStacker → GdalSource (input 2)"
        );
        assert_eq!(operator.breadcrumb(2), "… → GdalSource (input 2)");
        assert_eq!(
            operator.message_suffix(0),
            " (operator RasterTypeConversion → RasterStacker → GdalSource (input 2))"
        );
    }

    #[test]
    fn it_asks_to_report_the_id_that_the_reader_has() {
        #[classified_error]
        #[error(external, "The STAC API is unreachable")]
        struct Unreachable;

        let request_id = Uuid::nil();
        let internal = Problem::from_error(&InnerError::Database);
        let external = Problem::from_error(&Unreachable);
        let invalid = Problem::from_error(&InnerError::UnknownBand { band: 3 });

        assert_eq!(
            internal.public_message(ReportableId::RequestId),
            "An internal error occurred. Please report the request id to the administrator."
        );
        assert_eq!(
            internal.public_message(ReportableId::TaskId),
            "An internal error occurred. Please report the task id to the administrator."
        );
        assert_eq!(
            internal.public_message(ReportableId::RequestIdInMessage(request_id)),
            "Request id 00000000-0000-0000-0000-000000000000: Internal error. Report this id."
        );
        assert_eq!(
            external.public_message(ReportableId::RequestIdInMessage(request_id)),
            "Request id 00000000-0000-0000-0000-000000000000: The STAC API is unreachable"
        );
        assert_eq!(
            invalid.public_message(ReportableId::RequestIdInMessage(request_id)),
            "Band 3 does not exist",
            "the user is not asked to report the request id of an error of their own"
        );
        assert_eq!(
            internal.details(request_id).detail,
            "An internal error occurred. Please report the request id to the administrator.",
            "the problem details have the request id next to the detail"
        );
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
        let not_found = Problem::unclassified(StatusCode::NOT_FOUND, None).details(Uuid::nil());
        assert_eq!(
            not_found.r#type,
            "https://geoengine.io/errors/#route-not-found"
        );
        assert_eq!(not_found.status, 404);

        let not_allowed =
            Problem::unclassified(StatusCode::METHOD_NOT_ALLOWED, None).details(Uuid::nil());
        assert_eq!(
            not_allowed.r#type,
            "https://geoengine.io/errors/#method-not-allowed"
        );
        assert_eq!(not_allowed.status, 405);

        let foreign = actix_web::error::ErrorBadRequest("secret foreign text");
        let problem = Problem::unclassified(StatusCode::BAD_REQUEST, Some(&foreign));
        let details = problem.details(Uuid::nil());
        assert_eq!(details.r#type, "https://geoengine.io/errors/#bad-request");
        assert_eq!(details.title, "Bad request");
        assert_eq!(details.detail, "The request is invalid.");
        assert_eq!(problem.report().to_string(), "secret foreign text");

        let not_implemented =
            Problem::unclassified(StatusCode::NOT_IMPLEMENTED, None).details(Uuid::nil());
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
