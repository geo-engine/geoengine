//! Which processing graphs of a session currently wait for reads that their data source rate
//! limits, so that the UI can tell users why tiles take long, see
//! [`geoengine_operators::source::gdal_worker_process::ReadStatusListener`].

use crate::contexts::SessionId;
use crate::processing_graphs::processing_graph::ProcessingGraphId;
use dashmap::{DashMap, mapref::entry::Entry};
use geoengine_operators::source::gdal_worker_process::{
    ObservedThrottle, ReadId, ReadStatusListener, ThrottleEvent,
};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The rate limited reads of the queries of all sessions, by session and processing graph.
///
/// Entries only exist while a read is rate limited: each read removes itself when it ends, so the
/// registry does not grow with the number of sessions.
#[derive(Debug)]
pub struct ReadStatusRegistry {
    /// The rate limited reads of each processing graph of a session. A processing graph without
    /// rate limited reads has no entry, so a map is never empty.
    entries: DashMap<(SessionId, ProcessingGraphId), HashMap<ReadId, ThrottledRead>>,
    /// A read without a new event for this long after the pauses its events announced is not
    /// reported anymore.
    expiry: Duration,
}

/// A rate limited read of a processing graph. Its state ends with it, so a read that ends does
/// not keep the hint of the others visible.
#[derive(Debug, Clone)]
struct ThrottledRead {
    /// How many callers of the processing graph wait for the read: callers of a deduplicated read
    /// share it, so it counts once.
    callers: NonZeroUsize,
    since: Instant,
    last_event_at: Instant,
    last_event: ThrottleEvent,
    /// Until when the read is reported without a new event, see
    /// [`ReadStatusRegistry::visible_until`].
    visible_until: Instant,
}

impl ThrottledRead {
    fn new(throttle: ObservedThrottle, visible_until: Instant) -> Self {
        Self {
            callers: NonZeroUsize::MIN,
            since: throttle.at,
            last_event_at: throttle.at,
            last_event: throttle.event,
            visible_until,
        }
    }

    /// Records `throttle`, which keeps the read visible until `visible_until` at least. An older
    /// event that arrives late does not replace a newer one.
    fn record(&mut self, throttle: ObservedThrottle, visible_until: Instant) {
        if throttle.at >= self.last_event_at {
            self.last_event_at = throttle.at;
            self.last_event = throttle.event;
        }
        self.since = self.since.min(throttle.at);
        self.visible_until = self.visible_until.max(visible_until);
    }
}

/// A processing graph of a session that waits for reads its data source rate limits.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ProcessingGraphReadStatus {
    pub processing_graph: ProcessingGraphId,
    /// The number of its reads that are currently rate limited.
    pub throttled_reads: NonZeroUsize,
    /// How long the first of these reads has been rate limited.
    pub throttled_for: Duration,
    /// The latest rate limit of these reads.
    pub last_event: ThrottleEvent,
}

impl ReadStatusRegistry {
    pub fn new(expiry: Duration) -> Self {
        Self {
            entries: DashMap::default(),
            expiry,
        }
    }

    /// A listener for the queries of `processing_graph` in `session`.
    pub fn listener(
        self: &Arc<Self>,
        session: SessionId,
        processing_graph: ProcessingGraphId,
    ) -> Arc<dyn ReadStatusListener> {
        Arc::new(QueryReadStatusListener {
            registry: self.clone(),
            key: (session, processing_graph),
        })
    }

    /// The processing graphs of `session` with reads that were rate limited within the expiry,
    /// counted per read from when the last of the pauses that its rate limits announced ends.
    pub fn session_status(&self, session: SessionId) -> Vec<ProcessingGraphReadStatus> {
        self.session_status_at(session, Instant::now())
    }

    fn session_status_at(
        &self,
        session: SessionId,
        now: Instant,
    ) -> Vec<ProcessingGraphReadStatus> {
        self.entries
            .iter()
            .filter(|entry| entry.key().0 == session)
            .filter_map(|entry| {
                let mut visible = entry.values().filter(|read| now <= read.visible_until);
                let first = visible.next()?;
                let (throttled_reads, since, latest) = visible.fold(
                    (NonZeroUsize::MIN, first.since, first),
                    |(count, since, latest), read| {
                        (
                            count.saturating_add(1),
                            since.min(read.since),
                            if read.last_event_at > latest.last_event_at {
                                read
                            } else {
                                latest
                            },
                        )
                    },
                );
                Some(ProcessingGraphReadStatus {
                    processing_graph: entry.key().1,
                    throttled_reads,
                    throttled_for: now.saturating_duration_since(since),
                    last_event: latest.last_event,
                })
            })
            .collect()
    }

    /// Until when a read that `throttle` rate limits is reported without a new event: a read that
    /// waits out a long pause is still rate limited, so the expiry starts when the pause ends.
    fn visible_until(&self, throttle: ObservedThrottle) -> Instant {
        let visible_for = throttle.event.retry_in.saturating_add(self.expiry);
        throttle
            .at
            .checked_add(visible_for)
            .or_else(|| throttle.at.checked_add(self.expiry))
            .unwrap_or(throttle.at)
    }

    /// Records `throttle` at the time it arrived, not now: a query that joins a read that was
    /// rate limited long ago must not make the old rate limit visible again.
    fn read_throttled(
        &self,
        key: (SessionId, ProcessingGraphId),
        read: ReadId,
        throttle: ObservedThrottle,
        first: bool,
    ) {
        let visible_until = self.visible_until(throttle);
        match self.entries.entry(key).or_default().entry(read) {
            std::collections::hash_map::Entry::Occupied(mut occupied) => {
                let read = occupied.get_mut();
                if first {
                    read.callers = read.callers.saturating_add(1);
                }
                read.record(throttle, visible_until);
            }
            // a caller that is not `first` only finds no read if it raced with its own end, so it
            // counts as a new caller either way
            std::collections::hash_map::Entry::Vacant(vacant) => {
                vacant.insert(ThrottledRead::new(throttle, visible_until));
            }
        }
    }

    /// A caller of `read` stopped waiting for it. The read and its state end with its last
    /// caller, the entry with its last read.
    fn throttled_read_ended(&self, key: (SessionId, ProcessingGraphId), read: ReadId) {
        let Entry::Occupied(mut occupied) = self.entries.entry(key) else {
            return;
        };
        let reads = occupied.get_mut();
        let Some(throttled) = reads.get_mut(&read) else {
            return;
        };
        match NonZeroUsize::new(throttled.callers.get() - 1) {
            Some(remaining) => throttled.callers = remaining,
            None => {
                reads.remove(&read);
            }
        }
        if reads.is_empty() {
            occupied.remove();
        }
    }
}

/// Reports the rate limited reads of one query to the [`ReadStatusRegistry`].
struct QueryReadStatusListener {
    registry: Arc<ReadStatusRegistry>,
    key: (SessionId, ProcessingGraphId),
}

impl ReadStatusListener for QueryReadStatusListener {
    fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, first: bool) {
        self.registry
            .read_throttled(self.key, read, throttle, first);
    }

    fn throttled_read_ended(&self, read: ReadId) {
        self.registry.throttled_read_ended(self.key, read);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::Identifier;

    fn event(retry_in_ms: u64) -> ThrottleEvent {
        ThrottleEvent {
            http_status: 429,
            retry_in: Duration::from_millis(retry_in_ms),
        }
    }

    fn observed(event: ThrottleEvent, at: Instant) -> ObservedThrottle {
        ObservedThrottle { event, at }
    }

    #[test]
    fn it_reports_the_throttled_reads_of_a_session() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let other_session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let (a, b) = (ReadId::next(), ReadId::next());

        registry.read_throttled((session, graph), a, observed(event(500), start), true);
        registry.read_throttled((session, graph), b, observed(event(500), start), true);
        registry.read_throttled(
            (session, graph),
            b,
            observed(event(1000), start + Duration::from_secs(1)),
            false,
        );
        registry.read_throttled((other_session, graph), a, observed(event(500), start), true);

        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(2)),
            vec![ProcessingGraphReadStatus {
                processing_graph: graph,
                throttled_reads: NonZeroUsize::new(2).unwrap(),
                throttled_for: Duration::from_secs(2),
                last_event: event(1000),
            }]
        );
    }

    #[test]
    fn it_removes_a_processing_graph_when_its_last_throttled_read_ends() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();

        let (a, b) = (ReadId::next(), ReadId::next());

        registry.read_throttled((session, graph), a, observed(event(500), start), true);
        registry.read_throttled((session, graph), b, observed(event(500), start), true);

        registry.throttled_read_ended((session, graph), a);
        assert_eq!(
            registry.session_status_at(session, start)[0].throttled_reads,
            NonZeroUsize::MIN
        );

        registry.throttled_read_ended((session, graph), b);
        assert_eq!(registry.session_status_at(session, start), []);
        assert!(registry.entries.is_empty());
    }

    #[test]
    fn it_counts_a_read_that_several_callers_share_once() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let read = ReadId::next();

        // two tiles of the processing graph wait for the same deduplicated read
        registry.read_throttled((session, graph), read, observed(event(500), start), true);
        registry.read_throttled((session, graph), read, observed(event(500), start), true);
        assert_eq!(
            registry.session_status_at(session, start)[0].throttled_reads,
            NonZeroUsize::MIN
        );

        registry.throttled_read_ended((session, graph), read);
        assert_eq!(
            registry.session_status_at(session, start).len(),
            1,
            "the other caller still waits"
        );

        registry.throttled_read_ended((session, graph), read);
        assert!(registry.entries.is_empty());
    }

    #[test]
    fn it_hides_throttled_reads_without_events_within_the_expiry() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();

        registry.read_throttled(
            (session, graph),
            ReadId::next(),
            observed(event(500), start),
            true,
        );

        assert_eq!(
            registry
                .session_status_at(session, start + Duration::from_secs(30))
                .len(),
            1
        );
        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(31)),
            []
        );
    }

    #[test]
    fn it_starts_the_expiry_after_the_pause_that_a_rate_limit_announced() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let (paused, short) = (ReadId::next(), ReadId::next());

        registry.read_throttled(
            (session, graph),
            paused,
            observed(event(60_000), start),
            true,
        );
        // a later, shorter rate limit of another read does not hide the long pause
        registry.read_throttled(
            (session, graph),
            short,
            observed(event(500), start + Duration::from_secs(1)),
            true,
        );

        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(2))[0].last_event,
            event(500)
        );
        // the shorter rate limit has expired, so only the paused read is reported
        let status = registry.session_status_at(session, start + Duration::from_secs(90));
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].throttled_reads, NonZeroUsize::MIN);
        assert_eq!(status[0].last_event, event(60_000));
        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(91)),
            []
        );
    }

    #[test]
    fn it_hides_a_processing_graph_when_the_read_with_the_long_pause_ends() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let (paused, short) = (ReadId::next(), ReadId::next());

        registry.read_throttled(
            (session, graph),
            paused,
            observed(event(60_000), start),
            true,
        );
        registry.read_throttled(
            (session, graph),
            short,
            observed(event(500), start + Duration::from_secs(1)),
            true,
        );
        registry.throttled_read_ended((session, graph), paused);

        let status = registry.session_status_at(session, start + Duration::from_secs(2));
        assert_eq!(
            status,
            vec![ProcessingGraphReadStatus {
                processing_graph: graph,
                throttled_reads: NonZeroUsize::MIN,
                throttled_for: Duration::from_secs(1),
                last_event: event(500),
            }],
            "only the remaining read counts"
        );
        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(32)),
            [],
            "the pause of the ended read does not keep the remaining one visible"
        );
    }

    #[test]
    fn it_counts_only_the_reads_that_are_still_visible() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let (expired, recent) = (ReadId::next(), ReadId::next());

        registry.read_throttled((session, graph), expired, observed(event(0), start), true);
        registry.read_throttled(
            (session, graph),
            recent,
            observed(event(1000), start + Duration::from_secs(20)),
            true,
        );

        let status = registry.session_status_at(session, start + Duration::from_secs(40));
        assert_eq!(status[0].throttled_reads, NonZeroUsize::MIN);
        assert_eq!(status[0].throttled_for, Duration::from_secs(20));
        assert_eq!(status[0].last_event, event(1000));
    }

    #[test]
    fn it_keeps_the_time_of_an_event_that_is_reported_late() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();

        let read = ReadId::next();

        registry.read_throttled((session, graph), read, observed(event(500), start), true);
        // a query joins the read later and reports its old event, then the original caller ends
        registry.read_throttled((session, graph), read, observed(event(500), start), true);
        registry.throttled_read_ended((session, graph), read);

        assert_eq!(
            registry.session_status_at(session, start + Duration::from_secs(31)),
            [],
            "the old event does not count as new"
        );
    }

    #[test]
    fn it_keeps_the_latest_event_when_an_older_one_arrives_later() {
        let registry = ReadStatusRegistry::new(Duration::from_secs(30));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let start = Instant::now();
        let later = start + Duration::from_secs(5);

        let read = ReadId::next();

        registry.read_throttled((session, graph), read, observed(event(1000), later), true);
        registry.read_throttled((session, graph), read, observed(event(500), start), false);

        let status = registry.session_status_at(session, later);
        assert_eq!(status[0].last_event, event(1000));
        assert_eq!(status[0].throttled_for, Duration::from_secs(5));
    }

    #[test]
    fn it_reports_through_the_listener_of_a_query() {
        let registry = Arc::new(ReadStatusRegistry::new(Duration::from_secs(30)));
        let session = SessionId::new();
        let graph = ProcessingGraphId::new();
        let listener = registry.listener(session, graph);

        let read = ReadId::next();

        listener.read_throttled(read, ObservedThrottle::now(event(500)), true);
        assert_eq!(registry.session_status(session).len(), 1);

        listener.throttled_read_ended(read);
        assert_eq!(registry.session_status(session), []);
    }
}
