//! Rate limits of an operation that several queries share, e.g. a STAC search that the query
//! cache deduplicates, so that each query that waits for it hears of them.

use geoengine_operators::source::gdal_worker_process::{
    ObservedThrottle, ReadId, ReadStatusListener, ReportedThrottles,
};
use std::collections::HashMap;
use std::future::Future;
use tokio::sync::watch;

/// The reads of an operation that several callers share, e.g. a STAC search, that are currently
/// rate limited, each with its latest [`ObservedThrottle`].
pub(crate) type ActiveThrottles = HashMap<ReadId, ObservedThrottle>;

/// The [`ReadStatusListener`] of an operation that several callers share. It publishes the rate
/// limited reads of the operation in a [`watch`] channel, and each caller forwards them to its
/// own listener with [`forward_active_throttles`], like the callers of a deduplicated read in the
/// GDAL pool. A caller that joins later learns about the reads that are already rate limited.
pub(crate) struct WatchReadStatusListener(pub watch::Sender<ActiveThrottles>);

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

/// Awaits `operation` and meanwhile tells `listener` about the rate limited reads in
/// `active_throttles`, see [`WatchReadStatusListener`]. Reads it reported end for `listener` when
/// they leave `active_throttles`, or when `operation` finishes or is dropped.
///
/// Like the status of a read in the pool, the channel merges updates, so a read that is rate
/// limited and ends between two updates may not be reported.
pub(crate) async fn forward_active_throttles<T>(
    mut active_throttles: watch::Receiver<ActiveThrottles>,
    listener: &dyn ReadStatusListener,
    operation: impl Future<Output = T>,
) -> T {
    let mut reported = ReportedThrottles::new(listener);
    forward_latest(&mut active_throttles, &mut reported);

    let mut operation = std::pin::pin!(operation);
    loop {
        tokio::select! {
            output = &mut operation => return output,
            Ok(()) = active_throttles.changed() => forward_latest(&mut active_throttles, &mut reported),
        }
    }
}

/// Brings `reported` in line with the latest value of `active_throttles`.
fn forward_latest(
    active_throttles: &mut watch::Receiver<ActiveThrottles>,
    reported: &mut ReportedThrottles<'_>,
) {
    // a clone, so that the listener is not called while the channel is locked
    let reads = active_throttles.borrow_and_update().clone();
    reported.end_unless(|read| reads.contains_key(&read));
    for (read, throttle) in &reads {
        reported.report(*read, *throttle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_operators::source::gdal_worker_process::ThrottleEvent;
    use std::time::{Duration, Instant};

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
}
