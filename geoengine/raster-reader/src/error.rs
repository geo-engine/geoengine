use snafu::Snafu;
use std::sync::Arc;
use std::time::Duration;

/// Errors of the reader. They are `Clone`, as one failed download is reported to every read that
/// waited for it; causes that are not `Clone` are kept in an `Arc`.
#[derive(Debug, Clone, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    #[snafu(display("{location} does not exist"))]
    NotFound { location: String },

    #[snafu(display("Access to {location} was denied"))]
    Denied { location: String },

    /// The file's version changed since it was opened: open it again.
    #[snafu(display("{location} changed since it was opened"))]
    Changed { location: String },

    /// A failure of the store that may pass, e.g. a timeout or a server error after the retries.
    #[snafu(display("Reading {location} failed: {}", without_body(source)))]
    Store {
        location: String,
        // not a cause: a report of the error prints every cause, and this one has the body
        #[snafu(source(false))]
        source: Arc<object_store::Error>,
    },

    /// A failure of the reader itself that may pass, e.g. a download that was cut off.
    #[snafu(display("Reading {location} failed: {message}"))]
    Transient { location: String, message: String },

    #[snafu(display("{what} is not supported"))]
    Unsupported { what: String },

    /// A read beyond a limit of one read (its bytes or its decoded pixels); the file itself is
    /// fine. What the reader does not take of a file at all, e.g. too large blocks, is
    /// [`Error::Unsupported`].
    #[snafu(display("{what} exceeds a limit"))]
    LimitExceeded { what: String },

    /// The file is not what its format says, e.g. a broken header or block.
    #[snafu(display("{location} is invalid: {message}"))]
    Invalid { location: String, message: String },

    /// The TIFF parser or a block decoder rejected the file.
    #[snafu(display("{location} is not a TIFF the reader can read: {source}"))]
    Tiff {
        location: String,
        source: Arc<async_tiff::error::AsyncTiffError>,
    },

    /// A decode did not end within `max_decode_seconds` from its start; it runs on to its end.
    /// Not a limit of one read: the file's other reads would decode as long.
    #[snafu(display("A decode of {location} took longer than max_decode_seconds ({max_time:?})"))]
    DecodeTimedOut {
        location: String,
        max_time: Duration,
    },

    /// A decode panicked: a bug of the reader or its decoder, which another source may not have.
    #[snafu(display("A decode of {location} panicked"))]
    Panicked { location: String },

    /// The location cannot be parsed, or its store cannot be set up from its options.
    #[snafu(display("Invalid location {location}: {reason}"))]
    InvalidLocation { location: String, reason: String },
}

/// The text of a store's error up to the HTTP status. The answer's body follows the status, and a
/// store may repeat in it what was sent, e.g. a token.
fn without_body(error: &object_store::Error) -> String {
    const STATUS: &str = "status code: ";
    let text = error.to_string();
    match text.find(STATUS) {
        Some(at) => text.chars().take(at + STATUS.len() + 3).collect(),
        None => text,
    }
}

/// The result of the reader's operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The HTTP status of a store that rate limits requests, if this is its answer: 429, or 503 as
    /// S3 answers.
    pub fn rate_limit_status(&self) -> Option<u16> {
        self.http_status()
            .filter(|status| [429, 503].contains(status))
    }

    /// The HTTP status of a store's answer, if this is one.
    pub fn http_status(&self) -> Option<u16> {
        let Self::Store { source, .. } = self else {
            return None;
        };
        // `object_store` keeps its `RetryError`, which has the status, private: the status is
        // only in the text. `it_gives_up_on_a_rate_limit_after_its_time` fails if the text changes.
        // The first one: the answer's body follows it and may name others.
        let text = source.to_string();
        let (_, status) = text.split_once("status code: ")?;
        status.get(..3)?.parse().ok()
    }

    /// The error of a store operation on `location`. Missing and denied files are told apart from
    /// other failures, as they are never retried.
    pub(crate) fn from_store(
        location: &impl std::fmt::Display,
        error: object_store::Error,
    ) -> Self {
        let location = location.to_string();
        match error {
            object_store::Error::NotFound { .. } => Self::NotFound { location },
            object_store::Error::PermissionDenied { .. }
            | object_store::Error::Unauthenticated { .. } => Self::Denied { location },
            object_store::Error::Precondition { .. } => Self::Changed { location },
            // e.g. a web server that answers a request for a range with the whole file
            object_store::Error::NotSupported { source } => Self::Unsupported {
                what: format!("{location}: {source}"),
            },
            other => Self::Store {
                location,
                source: Arc::new(other),
            },
        }
    }
}
