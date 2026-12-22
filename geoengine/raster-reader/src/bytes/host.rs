//! What the byte source knows of a host: its connection limit, and how it rate limits.
//!
//! Object stores answer too many requests with HTTP 429, S3 also with 503 (`SlowDown`). The
//! stores retry such a request a few times at once ([`Retries::max_retry_count`]). If it is still rate
//! limited then, the host is paced: its requests are sent one after the other with a time between
//! them, the rate limited one again among them.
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
//!   Without that, or if the stated time has already come (e.g. a reset of 0 s), the host is paced
//!   by the rules above, which guess its rate.
//!
//! Each rate limit is published, so that a reader can tell its users why a read takes long.
//!
//! A [`Host`] is an endpoint as one access key reaches it ([`PacePer::Credentials`]), or as all
//! keys do ([`PacePer::Endpoint`]): its pace is its own. Its connections are those of the
//! endpoint, which all its keys share: whether a provider counts connections per key or per
//! client is not known, and a limit per key would let each key open as many connections as the
//! whole endpoint allows.
//!
//! [`PacePer::Credentials`]: super::PacePer::Credentials
//! [`PacePer::Endpoint`]: super::PacePer::Endpoint

use super::stores::Retries;
use crate::error::{Error, Result};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::Instant;

/// The time between two requests grows up to this many times [`Retries::rate_limit_pause`].
const MAX_PAUSE_FACTOR: u32 = 16;

/// A host answered a request with HTTP 429 or 503: it rate limits requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimited {
    /// the status the host answered with
    pub http_status: u16,
    /// when it did
    pub at: std::time::Instant,
    /// the time between two requests to the host from now on
    pub retry_in: Duration,
}

/// A host of requests: an endpoint as one access key, or all, reach it.
#[derive(Debug)]
pub(super) struct Host {
    retries: Retries,
    pub(super) rate_limit: watch::Sender<Option<RateLimited>>,
    /// Plain data, locked only to change it and never across an `.await`.
    pace: Mutex<Pace>,
    /// The requests of a paced host pass it one at a time, in the order they came: each takes the
    /// next turn with the pace of that moment, so a change of the pace reaches the requests that
    /// wait. A semaphore of one permit, not a mutex: it guards no data, queues fairly, and its
    /// permit is made to be held across `.await`.
    one_request_at_a_time: Semaphore,
}

/// How a host is paced. Its methods take the time as an argument and do no I/O.
#[derive(Debug, Default)]
struct Pace {
    /// the time between two requests while the host is paced; `None`: not paced. Zero after the
    /// host said when it takes requests again: requests wait for that turn, then go at once.
    interval: Option<Duration>,
    /// when the next request may be sent
    next_turn: Option<Instant>,
    /// when a rate limit last changed the pace
    limited_at: Option<Instant>,
    /// until when the host said it takes no requests
    told_until: Option<Instant>,
}

/// What a request at the gate does.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    Go,
    WaitUntil(Instant),
}

impl Pace {
    fn turn(&mut self, now: Instant, retries: &Retries) -> Turn {
        let Some(interval) = self.interval else {
            return Turn::Go;
        };
        let quiet = self
            .limited_at
            .is_none_or(|at| now.saturating_duration_since(at) > retries.rate_limit_timeout);
        let due = self.next_turn.is_none_or(|turn| turn <= now);
        if quiet || (due && interval.is_zero()) {
            // no rate limit for long, or the time the host stated has come
            self.interval = None;
            return Turn::Go;
        }
        match self.next_turn {
            Some(turn) if turn > now => Turn::WaitUntil(turn),
            _ => Turn::Go,
        }
    }

    /// A request is sent now.
    fn sent(&mut self, now: Instant) {
        if let Some(interval) = self.interval {
            self.next_turn = self.next_turn.max(Some(now + interval));
        }
    }

    fn told(&mut self, now: Instant, wait: Duration, retries: &Retries) {
        // a time beyond the timeout is not believed: no request would wait that long, and a header
        // in another unit (e.g. a Unix time) must not stop the host for good
        if wait <= retries.rate_limit_timeout {
            self.told_until = self.told_until.max(Some(now + wait));
        }
    }

    fn takes_no_requests(&self, now: Instant) -> bool {
        self.told_until.is_some_and(|until| until > now)
    }

    /// A request sent at `sent_at` was rate limited. Returns the time until the host is asked again.
    fn limited(&mut self, sent_at: Instant, now: Instant, retries: &Retries) -> Duration {
        // the host's word replaces what pacing guessed, as long as it lies ahead: a stated wait of
        // 0 s, or one that has passed, says nothing about when to ask again
        if let Some(until) = self.told_until.filter(|until| *until > now) {
            self.limited_at = self.limited_at.max(Some(now));
            self.interval = Some(Duration::ZERO);
            self.next_turn = Some(until);
            return until - now;
        }
        // of the rate limits of requests sent before the last one raised the pace, none raises it
        // again: they are the same burst
        if self.limited_at.is_none_or(|at| sent_at > at) {
            let min_interval = retries.rate_limit_pause.max(Duration::from_millis(1));
            let interval = self
                .interval
                .unwrap_or_default()
                .saturating_mul(2)
                .clamp(min_interval, min_interval.saturating_mul(MAX_PAUSE_FACTOR));
            self.interval = Some(interval);
            self.limited_at = Some(now);
            self.next_turn = self.next_turn.max(Some(now + interval));
        }
        self.interval.unwrap_or_default()
    }

    /// The host answered a request: a paced host gets a fifth less time between its requests.
    fn answered(&mut self) {
        if let Some(interval) = &mut self.interval {
            *interval -= *interval / 5;
        }
    }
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
    pub fn new(retries: Retries) -> Self {
        Self {
            retries,
            rate_limit: watch::Sender::new(None),
            pace: Mutex::default(),
            one_request_at_a_time: Semaphore::new(1),
        }
    }

    fn pace(&self) -> MutexGuard<'_, Pace> {
        // the pace is plain data that each change leaves whole
        self.pace.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One of `connections`, those of the host's endpoint, once it is this request's turn and one
    /// is free. A paced
    /// host sends one request per interval. `wanted` is asked before a turn is taken, so a
    /// request that nobody waits for takes none; one whose turn would come after `deadline`
    /// takes none either.
    pub async fn connection(
        &self,
        connections: &Arc<Semaphore>,
        wanted: impl Fn() -> bool,
        deadline: Option<Instant>,
    ) -> Result<OwnedSemaphorePermit, NoTurn> {
        let connection = connections
            .clone()
            .acquire_owned()
            .await
            .expect("the connections of a host are never closed");
        if self.pace().interval.is_none() {
            return Ok(connection);
        }
        // the host may have been paced while this request waited for the connection; it holds no
        // connection while it waits for its turn
        drop(connection);
        let my_turn = self.one_request_at_a_time.acquire();
        let my_turn = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, my_turn)
                .await
                .map_err(|_| NoTurn::Deadline)?,
            None => my_turn.await,
        }
        .expect("the turns of a host are never closed");
        loop {
            if !wanted() {
                return Err(NoTurn::Unwanted);
            }
            let turn = self.pace().turn(Instant::now(), &self.retries);
            let Turn::WaitUntil(turn) = turn else {
                break;
            };
            if deadline.is_some_and(|deadline| deadline < turn) {
                return Err(NoTurn::Deadline);
            }
            // then again: a rate limit may have moved the turn meanwhile
            tokio::time::sleep_until(turn).await;
        }
        // with the connection under the gate, the turn is when the request is sent; requests
        // in flight never wait for the gate, so they free the connections
        let free = connections.clone().acquire_owned();
        let connection = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, free)
                .await
                .map_err(|_| NoTurn::Deadline)?,
            None => free.await,
        }
        .expect("the connections of a host are never closed");
        self.pace().sent(Instant::now());
        drop(my_turn);
        Ok(connection)
    }

    /// The host answered a rate limited request with the time after which it takes requests again.
    pub fn told_to_wait(&self, wait: Duration) {
        self.pace().told(Instant::now(), wait, &self.retries);
    }

    /// Whether the host said that it takes no requests now.
    pub fn takes_no_requests(&self) -> bool {
        self.pace().takes_no_requests(Instant::now())
    }

    /// Paces the host as a rate limit does.
    #[cfg(test)]
    pub(in crate::bytes) fn limit_for_tests(&self) {
        let now = Instant::now();
        self.pace().limited(now, now, &self.retries);
    }

    /// Sends `request`, which holds `connection`, one of `connections`, and sends it again in its
    /// turn as long as the host rate limits it, the retries allow and `wanted` says that somebody
    /// waits for it.
    pub async fn send<T, F>(
        &self,
        connections: &Arc<Semaphore>,
        mut connection: OwnedSemaphorePermit,
        wanted: impl Fn() -> bool,
        mut request: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let started = Instant::now();
        let deadline = started + self.retries.rate_limit_timeout;
        loop {
            let sent_at = Instant::now();
            let result = request().await;
            let Some(http_status) = result.as_ref().err().and_then(Error::rate_limit_status) else {
                if result.is_ok() {
                    self.pace().answered();
                }
                return result;
            };
            let retry_in = self.pace().limited(sent_at, Instant::now(), &self.retries);
            if Instant::now() + retry_in > deadline {
                return result;
            }
            // other hosts' requests and the reads of the cache go on meanwhile
            drop(connection);
            tracing::debug!(
                http_status,
                retry_in_ms = retry_in.as_millis(),
                "the host rate limits requests"
            );
            self.rate_limit.send_replace(Some(RateLimited {
                http_status,
                at: std::time::Instant::now(),
                retry_in,
            }));
            match self.connection(connections, &wanted, Some(deadline)).await {
                Ok(again) => connection = again,
                // its turn would come too late, or nobody waits for it any more
                Err(_) => return result,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    fn retries(pause_ms: u64) -> Retries {
        Retries {
            max_retry_count: 0,
            timeout: Duration::from_secs(30),
            rate_limit_timeout: Duration::from_secs(60),
            rate_limit_pause: Duration::from_millis(pause_ms),
        }
    }

    /// A host with a first pause of `pause_ms`, paced as after a rate limit.
    fn paced(pause_ms: u64) -> Arc<Host> {
        let host = Host::new(retries(pause_ms));
        host.limit_for_tests();
        Arc::new(host)
    }

    /// When each of `requests` got its connection, from the start of the test.
    fn connections(host: &Arc<Host>, requests: usize) -> Vec<tokio::task::JoinHandle<Duration>> {
        let started = Instant::now();
        let free = Arc::new(Semaphore::new(8));
        (0..requests)
            .map(|_| {
                let (host, free) = (host.clone(), free.clone());
                tokio::spawn(async move {
                    let connection = host.connection(&free, || true, None).await;
                    assert!(connection.is_ok());
                    started.elapsed()
                })
            })
            .collect()
    }

    async fn times(requests: Vec<tokio::task::JoinHandle<Duration>>) -> Vec<Duration> {
        let mut times = Vec::new();
        for request in requests {
            times.push(request.await.unwrap());
        }
        times.sort_unstable();
        times
    }

    fn rate_limited() -> Result<()> {
        Err(Error::Store {
            location: "test".to_owned(),
            source: Arc::new(object_store::Error::Generic {
                store: "test",
                source: "status code: 429 Too Many Requests".into(),
            }),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn it_applies_a_slowdown_to_the_requests_that_wait() {
        let host = paced(100);
        let waiting = connections(&host, 10);
        tokio::time::sleep(Duration::from_millis(250)).await;
        // two rate limits: 400 ms between requests from now on
        host.limit_for_tests();
        tokio::time::sleep(Duration::from_millis(1)).await;
        host.limit_for_tests();
        let times = times(waiting).await;
        let later: Vec<_> = times
            .into_iter()
            .filter(|t| *t > Duration::from_millis(251))
            .collect();
        assert!(later.len() >= 7, "{later:?}");
        for pair in later.windows(2) {
            assert!(
                pair[1].saturating_sub(pair[0]) >= Duration::from_millis(400),
                "{later:?}"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn it_takes_no_turn_for_a_request_nobody_waits_for() {
        let host = paced(200);
        let free = Arc::new(Semaphore::new(8));
        for _ in 0..5 {
            assert_eq!(
                host.connection(&free, || false, None).await.err(),
                Some(NoTurn::Unwanted)
            );
        }
        let started = Instant::now();
        assert!(host.connection(&free, || true, None).await.is_ok());
        assert_eq!(started.elapsed(), Duration::from_millis(200));
    }

    #[test]
    fn it_raises_the_interval_once_for_a_burst_of_rate_limits() {
        let retries = retries(1000);
        let mut pace = Pace::default();
        let sent = Instant::now();
        let now = sent + Duration::from_millis(10);
        // eight requests sent before the first rate limit was seen
        for _ in 0..8 {
            assert_eq!(pace.limited(sent, now, &retries), Duration::from_secs(1));
        }
        // a request sent after it raises the pace again
        let later = now + Duration::from_millis(1);
        assert_eq!(pace.limited(later, later, &retries), Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn it_waits_as_long_as_the_host_says_and_then_sends_at_once() {
        // a guess of 10 s between requests, which the host's word replaces
        let host = paced(10_000);
        host.told_to_wait(Duration::from_millis(300));
        assert!(host.takes_no_requests());
        host.limit_for_tests();
        let times = times(connections(&host, 8)).await;
        assert_eq!(times, vec![Duration::from_millis(300); 8]);
        assert!(!host.takes_no_requests());
        assert!(host.pace().interval.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn it_paces_a_host_that_says_to_wait_no_time() {
        let host = Host::new(retries(100));
        let mut sent = 0;
        let connections = Arc::new(Semaphore::new(8));
        let connection = connections.clone().acquire_owned().await.unwrap();
        let started = Instant::now();
        let result: Result<()> = host
            .send(
                &connections,
                connection,
                || true,
                || {
                    sent += 1;
                    // without pacing the requests come back at once and time never passes
                    assert!(sent <= 50, "resent without a pause");
                    // as `RateLimitReportingClient` does with `Retry-After: 0`
                    host.told_to_wait(Duration::ZERO);
                    async { rate_limited() }
                },
            )
            .await;
        assert!(result.is_err());
        // 100 ms doubling up to 1.6 s: 1 + 5 + 36 requests in 60 s, and none resent at once
        let elapsed = started.elapsed();
        assert!(elapsed <= Duration::from_secs(60), "{elapsed:?}");
        assert!((30..=50).contains(&sent), "{sent} requests in {elapsed:?}");
    }

    #[test]
    fn it_does_not_believe_a_wait_beyond_its_timeout() {
        let host = paced(100);
        // e.g. a Unix time in a header of seconds to wait
        host.told_to_wait(Duration::from_secs(1_796_760_013));
        assert!(!host.takes_no_requests());
    }

    #[tokio::test(start_paused = true)]
    async fn it_gives_up_waiting_for_a_turn_at_its_deadline() {
        let host = paced(300);
        let _waiting = connections(&host, 5);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let started = Instant::now();
        let deadline = started + Duration::from_millis(100);
        let free = Arc::new(Semaphore::new(8));
        let connection = host.connection(&free, || true, Some(deadline)).await;
        assert_eq!(connection.err(), Some(NoTurn::Deadline));
        assert!(started.elapsed() <= Duration::from_millis(100));
    }
}
