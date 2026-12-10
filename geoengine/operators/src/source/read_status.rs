//! Who hears of the rate limits of a query's reads, whoever reads: the GDAL workers, the native
//! raster reader, or a data connector with requests of its own, e.g. the STAC provider's search.
//!
//! A reader reports each rate limited request as a [`ThrottleEvent`]; a [`ReadStatusListener`]
//! hears of them per read, so that callers can tell users why a tile takes long.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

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

/// The rate limited reads that a caller reported to its [`ReadStatusListener`], with the time of
/// the last [`ObservedThrottle`] of each.
///
/// It keeps the contract of the listener: the first report of a read is marked `first`, an
/// observation it already reported is not reported again, and every reported read ends exactly
/// once, at the latest when the guard is dropped, e.g. because the caller stopped waiting.
pub struct ReportedThrottles<'l> {
    listener: &'l dyn ReadStatusListener,
    reported: HashMap<ReadId, Instant>,
}

impl<'l> ReportedThrottles<'l> {
    pub fn new(listener: &'l dyn ReadStatusListener) -> Self {
        Self {
            listener,
            reported: HashMap::new(),
        }
    }

    /// Reports `throttle` for `read`, unless it was already reported.
    pub fn report(&mut self, read: ReadId, throttle: ObservedThrottle) {
        match self.reported.insert(read, throttle.at) {
            None => self.listener.read_throttled(read, throttle, true),
            Some(reported_at) if reported_at != throttle.at => {
                self.listener.read_throttled(read, throttle, false);
            }
            Some(_) => {}
        }
    }

    /// Ends `read` if it was reported.
    pub fn end(&mut self, read: ReadId) {
        if self.reported.remove(&read).is_some() {
            self.listener.throttled_read_ended(read);
        }
    }

    /// Ends the reported reads that `still_throttled` rejects.
    pub fn end_unless(&mut self, mut still_throttled: impl FnMut(ReadId) -> bool) {
        let listener = self.listener;
        self.reported.retain(|read, _| {
            let keep = still_throttled(*read);
            if !keep {
                listener.throttled_read_ended(*read);
            }
            keep
        });
    }
}

impl Drop for ReportedThrottles<'_> {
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

    #[test]
    fn it_reports_each_observation_once_and_ends_reported_reads_once() {
        let listener = RecordingListener::default();
        let read = ReadId::next();
        let other = ReadId::next();
        let first = ObservedThrottle::now(EVENT);
        let later = ObservedThrottle {
            event: EVENT,
            at: first.at + Duration::from_secs(1),
        };
        {
            let mut reported = ReportedThrottles::new(&listener);
            reported.report(read, first);
            reported.report(read, first);
            reported.report(read, later);
            reported.report(other, first);
            reported.end_unless(|r| r == read);
            reported.end(other);
        }

        assert_eq!(
            listener.recorded(),
            vec![
                Recorded::Throttled {
                    read,
                    at: first.at,
                    first: true
                },
                Recorded::Throttled {
                    read,
                    at: later.at,
                    first: false
                },
                Recorded::Throttled {
                    read: other,
                    at: first.at,
                    first: true
                },
                Recorded::Ended(other),
                Recorded::Ended(read),
            ]
        );
    }
}
