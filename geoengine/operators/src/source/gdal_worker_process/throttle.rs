//! Rate limiting of a data source, as a GDAL worker observes it while it reads.
//!
//! Object stores answer too many requests with HTTP 429, S3 also with 503 (`SlowDown`). GDAL
//! does not retry them in a worker (`GDAL_HTTP_RETRY_CODES`); the worker retries rate limited
//! reads within `WorkerRetryConfig`, so a read can wait for minutes. It waits out a short rate
//! limit itself and hands a longer one back to the pool, which retries the read later and gives
//! the worker to other reads meanwhile. The worker reports each retry as a [`ThrottleEvent`]
//! before the result of the read, so that callers can tell users why a tile takes long. Reads
//! are never aborted for it.
//!
//! Data connectors report the rate limits of their own requests the same way, e.g. the STAC
//! provider those of its search API, so a
//! [`ReadStatusListener`](crate::source::read_status::ReadStatusListener) hears of both.

use crate::source::read_status::ThrottleEvent;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

/// The HTTP statuses that mean that a data source rate limits requests.
pub fn is_throttling_status(status: u16) -> bool {
    matches!(status, 429 | 503)
}

/// GDAL retries an HTTP request, for any status it retries (by default 429, 500, 502, 503 and
/// 504), see [`parse_gdal_http_retry_warning`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpRetry {
    /// The HTTP status of the failed attempt.
    pub http_status: u16,
    /// The pause before the next attempt.
    pub retry_in: Duration,
}

impl From<HttpRetry> for ThrottleEvent {
    fn from(retry: HttpRetry) -> Self {
        Self {
            http_status: retry.http_status,
            retry_in: retry.retry_in,
        }
    }
}

/// Parses the warning GDAL emits before it retries an HTTP request, in one of its two forms
/// (GDAL 3.12, `cpl_http.cpp` and `cpl_vsil_curl.cpp`):
///
/// - `HTTP error code: 429 - <url>. Retrying again in 0.5 secs`
/// - `HTTP error code for <url> range <range>: 429. Retrying again in 0.5 secs`
///
/// Returns `None` for other messages. Whether a retry means rate limiting is up to the caller,
/// see [`is_throttling_status`].
pub fn parse_gdal_http_retry_warning(msg: &str) -> Option<HttpRetry> {
    let (head, delay) = msg.rsplit_once(". Retrying again in ")?;
    let retry_in =
        Duration::try_from_secs_f64(delay.strip_suffix(" secs")?.trim().parse().ok()?).ok()?;

    let status = if let Some(rest) = head.strip_prefix("HTTP error code: ") {
        rest.split_once(" - ").map_or(rest, |(status, _url)| status)
    } else {
        let rest = head.strip_prefix("HTTP error code for ")?;
        rest.rsplit_once(": ")?.1
    };
    let http_status = status.trim().parse().ok()?;

    Some(HttpRetry {
        http_status,
        retry_in,
    })
}

/// The throttling HTTP status of the message of a failed GDAL call, if it says that the data
/// source rate limits requests.
pub fn throttling_status_of_error_message(msg: &str) -> Option<u16> {
    // `response_code=…`: a failed request of a multi-range read, e.g. `Request for <url> range
    // 0-99 failed with response_code=429`
    const TOO_MANY_REQUESTS: [&str; 6] = [
        "HTTP response code: 429",
        "response_code=429",
        "HTTP error code: 429",
        "HTTP error code : 429",
        "Too Many Requests",
        "TooManyRequests",
    ];
    // S3 answers `SlowDown` with a 503
    const UNAVAILABLE: [&str; 5] = [
        "HTTP response code: 503",
        "response_code=503",
        "HTTP error code: 503",
        "HTTP error code : 503",
        "SlowDown",
    ];

    if TOO_MANY_REQUESTS
        .iter()
        .any(|pattern| msg.contains(pattern))
    {
        Some(429)
    } else if UNAVAILABLE.iter().any(|pattern| msg.contains(pattern)) {
        Some(503)
    } else {
        None
    }
}

/// The HTTP status of the latest rate limit that GDAL reported in this process since
/// [`take_rate_limit_status`], 0 for none. A worker reads one file at a time, so it belongs to
/// the running attempt; GDAL also reports from its decoder threads, hence an atomic.
static RATE_LIMIT_STATUS: AtomicU16 = AtomicU16::new(0);

/// Notes a message of GDAL's error handler if it tells of a rate limit, e.g. `HTTP response code:
/// 429`. GDAL may fail the read later with an error that does not say so, e.g. `IReadBlock
/// failed`, and the worker still retries it as a rate limit, see [`take_rate_limit_status`].
pub fn note_gdal_error_message(msg: &str) {
    if let Some(status) = throttling_status_of_error_message(msg) {
        RATE_LIMIT_STATUS.store(status, Ordering::Relaxed);
    }
}

/// Notes a debug message of GDAL's `/vsicurl/` and its relatives if it tells of a rate limited
/// request, e.g. `VSICURL: Got response_code=429` or `S3: Got response_code=503`.
///
/// GDAL reports a rate limited range request of a block only this way: the read then fails with
/// e.g. `IReadBlock failed`, without an error that names the status. A worker turns on these debug
/// messages with [`super::process_impl::GDAL_CPL_DEBUG_HTTP_KEYS`].
pub fn note_gdal_debug_message(msg: &str) {
    if let Some(status) = http_status_of_gdal_debug_message(msg)
        && is_throttling_status(status)
    {
        RATE_LIMIT_STATUS.store(status, Ordering::Relaxed);
    }
}

/// The HTTP status of a debug message of GDAL about an answered request, e.g. `VSICURL: Got
/// response_code=429`.
fn http_status_of_gdal_debug_message(msg: &str) -> Option<u16> {
    let (_, rest) = msg.split_once("Got response_code=")?;
    let digits = rest
        .find(|c: char| !c.is_ascii_digit())
        .map_or(rest, |end| &rest[..end]);
    digits.parse().ok()
}

/// The HTTP status of the rate limit noted since the last call, see
/// [`note_gdal_error_message`] and [`note_gdal_debug_message`]; `None` if GDAL reported none.
pub fn take_rate_limit_status() -> Option<u16> {
    match RATE_LIMIT_STATUS.swap(0, Ordering::Relaxed) {
        0 => None,
        status => Some(status),
    }
}

type Reporter = Box<dyn Fn(ThrottleEvent) + Send + Sync>;

/// Where a worker process sends its [`ThrottleEvent`]s, set once when it starts. GDAL emits
/// warnings from its decoder threads too, so the reporter is `Sync` and called without a lock.
static REPORTER: OnceLock<Reporter> = OnceLock::new();

/// Sets where [`report_throttled`] sends events in this process. Only the first call has an
/// effect.
pub fn set_throttle_reporter(reporter: impl Fn(ThrottleEvent) + Send + Sync + 'static) {
    let _ = REPORTER.set(Box::new(reporter));
}

/// Reports that a request of the current read is rate limited. Does nothing without a reporter,
/// e.g. in tests that read in the server process.
pub fn report_throttled(event: ThrottleEvent) {
    if let Some(reporter) = REPORTER.get() {
        reporter(event);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn it_parses_both_forms_of_gdal_http_retry_warnings() {
        assert_eq!(
            parse_gdal_http_retry_warning(
                "HTTP error code: 429 - https://bucket.s3.example.com/a.tif. Retrying again in 0.5 secs"
            ),
            Some(HttpRetry {
                http_status: 429,
                retry_in: Duration::from_millis(500),
            })
        );
        assert_eq!(
            parse_gdal_http_retry_warning(
                "HTTP error code for https://host/a.tif range 0-16383: 503. Retrying again in 2.3 secs"
            ),
            Some(HttpRetry {
                http_status: 503,
                retry_in: Duration::from_secs_f64(2.3),
            })
        );
    }

    #[test]
    fn it_parses_http_retries_of_any_status() {
        assert_eq!(
            parse_gdal_http_retry_warning(
                "HTTP error code: 502 - https://host/a.tif. Retrying again in 0.5 secs"
            ),
            Some(HttpRetry {
                http_status: 502,
                retry_in: Duration::from_millis(500),
            })
        );
    }

    #[test]
    fn it_ignores_other_gdal_warnings() {
        assert_eq!(
            parse_gdal_http_retry_warning("HTTP error code: 429 - https://host/a.tif"),
            None
        );
        assert_eq!(
            parse_gdal_http_retry_warning("TIFFReadDirectory: Unknown field with tag 42112"),
            None
        );
    }

    /// The wording of GDAL 3.12 for a failed request of a multi-range read, which `GTiff` uses for
    /// the blocks of a remote file.
    #[test]
    fn it_finds_rate_limits_in_failed_multi_range_requests() {
        assert_eq!(
            throttling_status_of_error_message(
                "Request for http://127.0.0.1:45033/file_2.tif range 78685-81998 failed with response_code=429"
            ),
            Some(429)
        );
        assert_eq!(
            throttling_status_of_error_message(
                "Request for https://bucket.s3.amazonaws.com/a.tif range 0-99 failed with response_code=503"
            ),
            Some(503)
        );
        assert_eq!(
            throttling_status_of_error_message(
                "Request for https://host/a.tif range 0-99 failed with response_code=404"
            ),
            None
        );
    }

    /// The wording of GDAL 3.12 for range requests of `/vsicurl/` and `/vsis3/`.
    #[test]
    fn it_parses_the_http_status_of_gdal_debug_messages() {
        assert_eq!(
            http_status_of_gdal_debug_message("VSICURL: Got response_code=429"),
            Some(429)
        );
        assert_eq!(
            http_status_of_gdal_debug_message("S3: Got response_code=503"),
            Some(503)
        );
        assert_eq!(
            http_status_of_gdal_debug_message("VSICURL: Got response_code=206"),
            Some(206)
        );
        assert_eq!(
            http_status_of_gdal_debug_message(
                "VSICURL: Downloading 196608-262429 (https://host/a.tif)..."
            ),
            None
        );
        assert_eq!(
            http_status_of_gdal_debug_message("GTiff: ScanDirectories()"),
            None
        );
    }

    #[test]
    fn it_counts_only_429_and_503_as_throttling() {
        assert!(is_throttling_status(429));
        assert!(is_throttling_status(503));
        assert!(!is_throttling_status(500));
        assert!(!is_throttling_status(502));
        assert!(!is_throttling_status(504));
    }

    #[test]
    fn it_detects_rate_limits_in_error_messages() {
        assert_eq!(
            throttling_status_of_error_message("HTTP response code: 429"),
            Some(429)
        );
        assert_eq!(
            throttling_status_of_error_message("SlowDown: Please reduce your request rate."),
            Some(503)
        );
        assert_eq!(
            throttling_status_of_error_message("HTTP response code: 503"),
            Some(503)
        );
        assert_eq!(
            throttling_status_of_error_message("/vsis3/bucket/429.tif: No such file or directory"),
            None
        );
    }
}
