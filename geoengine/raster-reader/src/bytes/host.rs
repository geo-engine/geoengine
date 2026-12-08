//! What the byte source knows of a host: its connection limit, and how it rate limits.
//!
//! Object stores answer too many requests with HTTP 429, S3 also with 503 (`SlowDown`). The
//! stores retry such a request a few times at once ([`Retries::max`]). If it is still rate
//! limited then, the host is paced: its requests are sent one after the other with a time between
//! them, the rate limited one again among them, and not all at once as before.
//!
//! - The time between two requests starts at [`Retries::rate_limit_pause`]. Each rate limit
//!   doubles it, up to 16 times the start; each request the host answers takes a fifth off.
//!   So the requests settle near the rate the host allows.
//! - The requests of a paced host pass a gate one at a time, in the order they came. Each takes
//!   its turn with the time between requests of that moment, so a change reaches the requests
//!   that wait. A request that nobody waits for any more takes no turn.
//! - A request is sent again however often, for up to [`Retries::rate_limit_timeout`] from its
//!   first attempt; if its turn would come later, it gives up. It holds no connection while it
//!   waits for its turn.
//! - After [`Retries::rate_limit_timeout`] without a rate limit, the host is not paced any more.
//! - A host that says when it takes requests again (`Retry-After`, `x-ratelimit-reset` with its
//!   rate limit, e.g. a fixed window of requests per minute) is believed: its requests wait exactly
//!   that long and are then sent without a time between them, and none is sent to it before.
//!   Without that, the host is paced by the rules above, which guess its rate.
//!
//! Each rate limit is published, so that a reader can tell its users why a read takes long.

use super::stores::Retries;
use crate::error::{Error, Result};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// The time between two requests grows up to this many times [`Retries::rate_limit_pause`].
const MAX_PAUSE_FACTOR: u64 = 16;

/// A host answered a request with HTTP 429 or 503: it rate limits requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimited {
    /// the status the host answered with
    pub http_status: u16,
    /// when it did
    pub at: Instant,
    /// the time between two requests to the host from now on
    pub retry_in: Duration,
}

/// A host of requests.
#[derive(Debug)]
pub(super) struct Host {
    connections: Arc<Semaphore>,
    retries: Retries,
    rate_limit: watch::Sender<Option<RateLimited>>,
    /// the origin of the times below, which are nanoseconds since then
    started: Instant,
    /// the time between two requests while the host is paced, in nanoseconds; 0: not paced
    interval: AtomicU64,
    /// when the next request may be sent
    next_turn: AtomicU64,
    /// when a rate limit last changed `interval`
    limited_at: AtomicU64,
    /// until when the host said it takes no requests; 0: it said nothing
    told_until: AtomicU64,
    /// The requests of a paced host pass it one at a time, in the order they came: each takes the
    /// next turn with the interval of that moment, so a change of the interval reaches the
    /// requests that wait. A queue, not a lock around data: tokio's mutex is fair and may be held
    /// while its holder sleeps until its turn.
    gate: tokio::sync::Mutex<()>,
}

/// Why a request got no connection.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum NoTurn {
    /// nobody waits for the request any more
    Unwanted,
    /// its turn would come after its deadline
    Deadline,
}

impl Host {
    pub fn new(connections: usize, retries: Retries) -> Self {
        Self {
            connections: Arc::new(Semaphore::new(connections)),
            retries,
            rate_limit: watch::Sender::new(None),
            started: Instant::now(),
            interval: AtomicU64::new(0),
            next_turn: AtomicU64::new(0),
            limited_at: AtomicU64::new(0),
            told_until: AtomicU64::new(0),
            gate: tokio::sync::Mutex::new(()),
        }
    }

    /// The rate limits of the host from now on; the value is the last one.
    pub fn rate_limits(&self) -> watch::Receiver<Option<RateLimited>> {
        self.rate_limit.subscribe()
    }

    fn now(&self) -> u64 {
        nanos(self.started.elapsed())
    }

    /// A connection to the host, once it is this request's turn and a connection is free. A paced
    /// host sends one request per interval. `wanted` is asked before a turn is taken, so a
    /// request that nobody waits for takes none; one whose turn would come after `deadline`
    /// takes none either.
    pub async fn connection(
        &self,
        wanted: impl Fn() -> bool,
        deadline: Option<Instant>,
    ) -> Result<Option<OwnedSemaphorePermit>, NoTurn> {
        let connection = self.connections.clone().acquire_owned().await.ok();
        if self.interval.load(Ordering::Relaxed) == 0 {
            return Ok(connection);
        }
        // the host may have been paced while this request waited for the connection; it holds no
        // connection while it waits for its turn
        drop(connection);
        let gate = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline.into(), self.gate.lock())
                .await
                .map_err(|_| NoTurn::Deadline)?,
            None => self.gate.lock().await,
        };
        loop {
            if !wanted() {
                return Err(NoTurn::Unwanted);
            }
            let interval = self.interval.load(Ordering::Relaxed);
            if interval == 0 {
                break;
            }
            let now = self.now();
            let quiet = now.saturating_sub(self.limited_at.load(Ordering::Relaxed));
            if quiet > nanos(self.retries.rate_limit_timeout) {
                // unless a rate limit raised it meanwhile
                let _ = self.interval.compare_exchange(
                    interval,
                    0,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                break;
            }
            let next = self.next_turn.load(Ordering::Relaxed);
            if next <= now {
                break;
            }
            let turn = self.started + Duration::from_nanos(next);
            if deadline.is_some_and(|deadline| deadline < turn) {
                return Err(NoTurn::Deadline);
            }
            // then again: a rate limit may have moved the turn meanwhile
            tokio::time::sleep_until(turn.into()).await;
        }
        // with the connection under the gate, the turn is when the request is sent; requests
        // in flight never wait for the gate, so they free the connections
        let connection = self.connections.clone().acquire_owned().await.ok();
        let interval = self.interval.load(Ordering::Relaxed);
        if interval > 0 {
            self.next_turn
                .fetch_max(self.now().saturating_add(interval), Ordering::Relaxed);
        }
        drop(gate);
        Ok(connection)
    }

    /// The host answered a rate limited request with the time after which it takes requests again.
    /// A time beyond [`Retries::rate_limit_timeout`] is not believed: no request would wait that
    /// long, and a header in another unit (e.g. a Unix time) must not stop the host for good.
    pub fn told_to_wait(&self, wait: Duration) {
        if wait <= self.retries.rate_limit_timeout {
            self.told_until
                .fetch_max(self.now().saturating_add(nanos(wait)), Ordering::Relaxed);
        }
    }

    /// Whether the host said that it takes no requests now.
    pub fn takes_no_requests(&self) -> bool {
        self.told_until.load(Ordering::Relaxed) > self.now()
    }

    /// The host rate limited a request sent at `sent_at`: its requests get more time between
    /// them, unless that was already done for requests sent at the same time. Returns the time.
    fn slower(&self, sent_at: u64) -> Duration {
        let now = self.now();
        let told = self.told_until.load(Ordering::Relaxed);
        // the answer to this request, or a later one, said when the host takes requests again
        if told > 0 && told >= sent_at {
            self.limited_at.fetch_max(now, Ordering::Relaxed);
            // paced, so that requests wait at the gate for the turn, but without a time between
            // requests once it has come: the host said what it allows, nothing is to be guessed
            self.interval.store(1, Ordering::Relaxed);
            // the host's word replaces what pacing guessed
            self.next_turn.store(told, Ordering::Relaxed);
            return Duration::from_nanos(told.saturating_sub(now));
        }
        let last = self.limited_at.load(Ordering::Relaxed);
        // later than the last stamp also within one nanosecond, so that one caller of two wins
        let now = now.max(last.saturating_add(1));
        // the check and the stamp in one step: of rate limits at the same time, one raises
        let first_of_burst = sent_at >= last
            && self
                .limited_at
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok();
        if first_of_burst {
            let first = nanos(self.retries.rate_limit_pause).max(1);
            let slower = |interval: u64| {
                interval
                    .saturating_mul(2)
                    .clamp(first, first.saturating_mul(MAX_PAUSE_FACTOR))
            };
            let before = self
                .interval
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |i| Some(slower(i)))
                .unwrap_or_default();
            // the host is not asked again before that time has passed
            self.next_turn
                .fetch_max(now.saturating_add(slower(before)), Ordering::Relaxed);
        }
        Duration::from_nanos(self.interval.load(Ordering::Relaxed))
    }

    /// Paces the host as a rate limit does.
    #[cfg(test)]
    pub(in crate::bytes) fn limit_for_tests(&self) {
        self.slower(self.now());
    }

    /// The host answered a request: a paced host gets a fifth less time between its requests.
    fn faster(&self) {
        let _ = self
            .interval
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |interval| {
                (interval > 0).then(|| (interval - interval / 5).max(1))
            });
    }

    /// Sends `request`, which holds `connection`, and sends it again in its turn as long as the
    /// host rate limits it and the retries allow.
    pub async fn send<T, F>(
        &self,
        mut connection: Option<OwnedSemaphorePermit>,
        mut request: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let started = Instant::now();
        loop {
            let sent_at = self.now();
            let result = request().await;
            let Some(http_status) = result.as_ref().err().and_then(Error::rate_limit_status) else {
                if result.is_ok() {
                    self.faster();
                }
                return result;
            };
            let retry_in = self.slower(sent_at);
            if started.elapsed() + retry_in > self.retries.rate_limit_timeout {
                return result;
            }
            // other hosts' requests and the reads of the cache go on meanwhile
            drop(connection.take());
            tracing::debug!(
                http_status,
                retry_in_ms = retry_in.as_millis(),
                "the host rate limits requests"
            );
            self.rate_limit.send_replace(Some(RateLimited {
                http_status,
                at: Instant::now(),
                retry_in,
            }));
            let deadline = started + self.retries.rate_limit_timeout;
            match self.connection(|| true, Some(deadline)).await {
                Ok(again) => connection = again,
                // its turn would come too late
                Err(_) => return result,
            }
        }
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A host with a first pause of `pause_ms`, paced as after a rate limit.
    fn paced(pause_ms: u64) -> Arc<Host> {
        let host = Host::new(
            8,
            Retries {
                max: 0,
                timeout: Duration::from_secs(30),
                rate_limit_timeout: Duration::from_secs(60),
                rate_limit_pause: Duration::from_millis(pause_ms),
            },
        );
        host.limit_for_tests();
        Arc::new(host)
    }

    /// When each of `requests` got its connection, from the start of the test.
    fn connections(host: &Arc<Host>, requests: usize) -> Vec<tokio::task::JoinHandle<Duration>> {
        let started = Instant::now();
        (0..requests)
            .map(|_| {
                let host = host.clone();
                tokio::spawn(async move {
                    let connection = host.connection(|| true, None).await;
                    assert!(matches!(connection, Ok(Some(_))));
                    started.elapsed()
                })
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_applies_a_slowdown_to_the_requests_that_wait() {
        let host = paced(100);
        let waiting = connections(&host, 10);
        tokio::time::sleep(Duration::from_millis(250)).await;
        // two rate limits: 400 ms between requests from now on
        host.limit_for_tests();
        host.limit_for_tests();
        let mut times = Vec::new();
        for request in waiting {
            times.push(request.await.unwrap());
        }
        times.sort_unstable();
        let later: Vec<_> = times
            .into_iter()
            .filter(|t| *t > Duration::from_millis(300))
            .collect();
        assert!(later.len() >= 7, "{later:?}");
        for pair in later.windows(2) {
            let gap = pair[1].saturating_sub(pair[0]);
            assert!(gap >= Duration::from_millis(350), "{later:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_takes_no_turn_for_a_request_nobody_waits_for() {
        let host = paced(200);
        for _ in 0..5 {
            assert_eq!(
                host.connection(|| false, None).await.err(),
                Some(NoTurn::Unwanted)
            );
        }
        let started = Instant::now();
        assert!(matches!(host.connection(|| true, None).await, Ok(Some(_))));
        let waited = started.elapsed();
        assert!(waited < Duration::from_millis(400), "{waited:?}");
    }

    #[test]
    fn it_raises_the_interval_once_for_rate_limits_at_the_same_time() {
        for _ in 0..300 {
            let host = paced(1000);
            let first = host.interval.load(Ordering::Relaxed);
            std::thread::sleep(Duration::from_micros(50));
            let together = Arc::new(std::sync::Barrier::new(8));
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let (host, together) = (host.clone(), together.clone());
                    std::thread::spawn(move || {
                        let sent = host.now();
                        together.wait();
                        host.slower(sent);
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            assert_eq!(host.interval.load(Ordering::Relaxed), 2 * first);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_waits_as_long_as_the_host_says_and_then_sends_at_once() {
        // a guess of 10 s between requests, which the host's word replaces
        let host = paced(10_000);
        host.told_to_wait(Duration::from_millis(300));
        assert!(host.takes_no_requests());
        host.slower(host.now());
        let mut times = Vec::new();
        for request in connections(&host, 8) {
            times.push(request.await.unwrap());
        }
        times.sort_unstable();
        assert!(times[0] >= Duration::from_millis(250), "{times:?}");
        assert!(times[7] < Duration::from_millis(600), "{times:?}");
        assert!(!host.takes_no_requests());
    }

    #[test]
    fn it_does_not_believe_a_wait_beyond_its_timeout() {
        let host = paced(100);
        // e.g. a Unix time in a header of seconds to wait
        host.told_to_wait(Duration::from_secs(1_796_760_013));
        assert!(!host.takes_no_requests());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_gives_up_waiting_for_a_turn_at_its_deadline() {
        let host = paced(300);
        let _waiting = connections(&host, 5);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = Instant::now();
        let deadline = started + Duration::from_millis(100);
        let connection = host.connection(|| true, Some(deadline)).await;
        assert_eq!(connection.err(), Some(NoTurn::Deadline));
        let waited = started.elapsed();
        assert!(waited < Duration::from_millis(200), "{waited:?}");
    }
}
