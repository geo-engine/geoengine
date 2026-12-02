//! Rate limiting of a data source, as a GDAL worker observes it while it reads.
//!
//! Object stores answer too many requests with HTTP 429, S3 also with 503 (`SlowDown`). GDAL
//! does not retry them in a worker (`GDAL_HTTP_RETRY_CODES`); the worker retries rate limited
//! reads within `WorkerRetryConfig`, so a read can wait for minutes. It waits out a short rate
//! limit itself and hands a longer one back to the pool, which retries the read later and gives
//! the worker to other reads meanwhile. The worker reports each retry as a [`ThrottleEvent`]
//! before the result of the read, so that callers can tell users why a tile takes long. Reads
//! are never aborted for it.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// A request of a read was rate limited by its data source and is retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThrottleEvent {
    /// The HTTP status the data source answered with, 429 or 503.
    pub http_status: u16,
    /// The pause before the next attempt.
    pub retry_in: Duration,
}

/// A [`ThrottleEvent`] and when the pool received it from the worker.
///
/// Callers that join a read later get the event with its original time, so that an old rate
/// limit does not count as a new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedThrottle {
    pub event: ThrottleEvent,
    pub at: Instant,
}

impl ObservedThrottle {
    /// `event`, received now.
    pub fn now(event: ThrottleEvent) -> Self {
        Self {
            event,
            at: Instant::now(),
        }
    }
}

/// Identifies a read of the pool, which all callers of a deduplicated read share, so that a
/// [`ReadStatusListener`] can count reads instead of callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadId(u64);

impl ReadId {
    /// A new id, unique within the process.
    pub fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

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

/// Hears about the reads of a query that their data source rate limits, e.g. to tell the user
/// why tiles take long. This includes reads that wait in the queue of the pool while all workers
/// retry rate limited reads, also those of other queries. Set per query, see `GdalProcessPoolAccess::read_status_listener`.
///
/// For each rate limited read and caller, `read_throttled` is called for every
/// [`ObservedThrottle`] (`first` for the first one), then `throttled_read_ended` exactly once:
/// when the read is done, failed, or the caller stopped waiting for it. Callers of a deduplicated
/// read share its [`ReadId`], so a listener of several of them sees each of them with the same id.
pub trait ReadStatusListener: Send + Sync {
    fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, first: bool);
    fn throttled_read_ended(&self, read: ReadId);
}

/// Lets structs that hold a listener derive `Debug`.
impl std::fmt::Debug for dyn ReadStatusListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadStatusListener")
    }
}

/// A [`ReadStatusListener`] for contexts without a user to tell, e.g. while operators are
/// initialized or in tests.
pub struct NoopReadStatusListener;

impl ReadStatusListener for NoopReadStatusListener {
    fn read_throttled(&self, _read: ReadId, _throttle: ObservedThrottle, _first: bool) {}

    fn throttled_read_ended(&self, _read: ReadId) {}
}

/// The shared [`NoopReadStatusListener`], so that contexts do not allocate one per query.
pub fn noop_read_status_listener() -> Arc<dyn ReadStatusListener> {
    static NOOP: LazyLock<Arc<dyn ReadStatusListener>> =
        LazyLock::new(|| Arc::new(NoopReadStatusListener));
    NOOP.clone()
}

/// The reads of an operation that several callers share, e.g. a STAC search, that are currently
/// rate limited, each with its latest [`ObservedThrottle`].
pub type ActiveThrottles = HashMap<ReadId, ObservedThrottle>;

/// The [`ReadStatusListener`] of an operation that several callers share. It publishes the rate
/// limited reads of the operation in a [`watch`] channel, and each caller forwards them to its
/// own listener with [`forward_active_throttles`], like the callers of a deduplicated read in the
/// pool. A caller that joins later learns about the reads that are already rate limited.
pub struct WatchReadStatusListener(pub watch::Sender<ActiveThrottles>);

impl ReadStatusListener for WatchReadStatusListener {
    fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, _first: bool) {
        self.0.send_modify(|reads| {
            reads.insert(read, throttle);
        });
    }

    fn throttled_read_ended(&self, read: ReadId) {
        self.0
            .send_if_modified(|reads| reads.remove(&read).is_some());
    }
}

/// Awaits `until` and meanwhile tells `listener` about the rate limited reads in `active`, see
/// [`WatchReadStatusListener`]. Reads it reported end for `listener` when they leave `active`, or
/// when `until` finishes or is dropped.
///
/// Like the status of a read in the pool, the channel merges updates, so a read that is rate
/// limited and ends between two updates may not be reported.
pub async fn forward_active_throttles<T>(
    mut active: watch::Receiver<ActiveThrottles>,
    listener: &dyn ReadStatusListener,
    until: impl Future<Output = T>,
) -> T {
    let mut forwarded = ForwardedThrottles {
        listener,
        reported: HashMap::new(),
    };
    // a clone, so that the listener is not called while the channel is locked
    let reads = active.borrow_and_update().clone();
    forwarded.update(&reads);

    let mut until = std::pin::pin!(until);
    let mut open = true;
    loop {
        tokio::select! {
            output = &mut until => return output,
            changed = active.changed(), if open => {
                open = changed.is_ok();
                if open {
                    let reads = active.borrow_and_update().clone();
                    forwarded.update(&reads);
                }
            }
        }
    }
}

/// The reads that [`forward_active_throttles`] reported to a listener, with the time of the
/// last [`ObservedThrottle`] of each. They end for the listener when it is dropped.
struct ForwardedThrottles<'l> {
    listener: &'l dyn ReadStatusListener,
    reported: HashMap<ReadId, Instant>,
}

impl ForwardedThrottles<'_> {
    fn update(&mut self, active: &ActiveThrottles) {
        let listener = self.listener;
        self.reported.retain(|read, _| {
            let still_active = active.contains_key(read);
            if !still_active {
                listener.throttled_read_ended(*read);
            }
            still_active
        });
        for (read, throttle) in active {
            match self.reported.insert(*read, throttle.at) {
                None => listener.read_throttled(*read, *throttle, true),
                Some(reported_at) if reported_at != throttle.at => {
                    listener.read_throttled(*read, *throttle, false);
                }
                Some(_) => {}
            }
        }
    }
}

impl Drop for ForwardedThrottles<'_> {
    fn drop(&mut self) {
        for read in self.reported.keys() {
            self.listener.throttled_read_ended(*read);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVENT: ThrottleEvent = ThrottleEvent {
        http_status: 429,
        retry_in: Duration::from_secs(1),
    };

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Recorded {
        Throttled {
            read: ReadId,
            at: Instant,
            first: bool,
        },
        Ended(ReadId),
    }

    #[derive(Default)]
    struct RecordingListener(std::sync::Mutex<Vec<Recorded>>);

    impl RecordingListener {
        fn recorded(&self) -> Vec<Recorded> {
            self.0.lock().unwrap().clone()
        }
    }

    impl ReadStatusListener for RecordingListener {
        fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, first: bool) {
            self.0.lock().unwrap().push(Recorded::Throttled {
                read,
                at: throttle.at,
                first,
            });
        }

        fn throttled_read_ended(&self, read: ReadId) {
            self.0.lock().unwrap().push(Recorded::Ended(read));
        }
    }

    async fn yield_a_few_times() {
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn it_forwards_the_rate_limits_of_a_shared_operation_to_a_caller_that_joins_late() {
        let (sender, _) = watch::channel(ActiveThrottles::new());
        let shared = WatchReadStatusListener(sender.clone());

        let ended_before = ReadId::next();
        shared.read_throttled(ended_before, ObservedThrottle::now(EVENT), true);
        shared.throttled_read_ended(ended_before);

        let read = ReadId::next();
        let old = ObservedThrottle {
            event: EVENT,
            at: Instant::now().checked_sub(Duration::from_secs(60)).unwrap(),
        };
        shared.read_throttled(read, old, true);

        let recorder = RecordingListener::default();
        let newer = ObservedThrottle::now(EVENT);
        let (done, until) = tokio::sync::oneshot::channel::<()>();
        tokio::join!(
            forward_active_throttles(sender.subscribe(), &recorder, until),
            async {
                yield_a_few_times().await;
                shared.read_throttled(read, newer, false);
                yield_a_few_times().await;
                shared.throttled_read_ended(read);
                yield_a_few_times().await;
                done.send(()).unwrap();
            }
        )
        .0
        .unwrap();

        assert_eq!(
            recorder.recorded(),
            vec![
                Recorded::Throttled {
                    read,
                    at: old.at,
                    first: true
                },
                Recorded::Throttled {
                    read,
                    at: newer.at,
                    first: false
                },
                Recorded::Ended(read),
            ]
        );
    }

    #[tokio::test]
    async fn it_ends_the_rate_limits_only_for_the_caller_that_stops_waiting() {
        let (sender, _) = watch::channel(ActiveThrottles::new());
        let shared = WatchReadStatusListener(sender.clone());
        let read = ReadId::next();
        let throttle = ObservedThrottle::now(EVENT);

        let leaving = RecordingListener::default();
        let staying = RecordingListener::default();
        let (leave, leaving_until) = tokio::sync::oneshot::channel::<()>();
        let (done, staying_until) = tokio::sync::oneshot::channel::<()>();
        let (left, stayed, ()) = tokio::join!(
            forward_active_throttles(sender.subscribe(), &leaving, leaving_until),
            forward_active_throttles(sender.subscribe(), &staying, staying_until),
            async {
                yield_a_few_times().await;
                shared.read_throttled(read, throttle, true);
                yield_a_few_times().await;
                leave.send(()).unwrap();
                yield_a_few_times().await;
                assert_eq!(
                    staying.recorded(),
                    vec![Recorded::Throttled {
                        read,
                        at: throttle.at,
                        first: true
                    }]
                );
                shared.throttled_read_ended(read);
                yield_a_few_times().await;
                done.send(()).unwrap();
            }
        );
        left.unwrap();
        stayed.unwrap();

        let expected = vec![
            Recorded::Throttled {
                read,
                at: throttle.at,
                first: true,
            },
            Recorded::Ended(read),
        ];
        assert_eq!(leaving.recorded(), expected);
        assert_eq!(staying.recorded(), expected);
    }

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
