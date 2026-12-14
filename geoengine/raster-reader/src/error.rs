use snafu::Snafu;
use std::sync::Arc;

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

    #[snafu(display("Invalid location {location}: {reason}"))]
    InvalidLocation { location: String, reason: String },

    #[snafu(display("Invalid location {location}: {source}"))]
    InvalidUrl {
        location: String,
        source: url::ParseError,
    },

    #[snafu(display("Invalid location {location}: {source}"))]
    InvalidPath {
        location: String,
        source: Arc<object_store::path::Error>,
    },

    /// The store of the location cannot be set up from its options.
    #[snafu(display("No store for {location}: {source}"))]
    InvalidStore {
        location: String,
        source: Arc<object_store::Error>,
    },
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
        let Self::Store { source, .. } = self else {
            return None;
        };
        // `object_store` keeps its `RetryError`, which has the status, private: the status is
        // only in the text. `it_gives_up_on_a_rate_limit_after_its_time` fails if the text changes.
        // The first one: the answer's body follows it and may name others.
        let text = source.to_string();
        let (_, status) = text.split_once("status code: ")?;
        let status = status.get(..3)?.parse().ok()?;
        [429, 503].contains(&status).then_some(status)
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
