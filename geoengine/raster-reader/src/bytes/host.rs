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
//! - A request is sent again however often, for up to [`Retries::rate_limit_timeout`] from its
//!   first attempt. It holds no connection while it waits for its turn.
//! - After [`Retries::rate_limit_timeout`] without a rate limit, the host is not paced any more.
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
        }
    }

    /// The rate limits of the host from now on; the value is the last one.
    pub fn rate_limits(&self) -> watch::Receiver<Option<RateLimited>> {
        self.rate_limit.subscribe()
    }

    fn now(&self) -> u64 {
        nanos(self.started.elapsed())
    }

    /// A connection to the host, once a connection is free and it is this request's turn.
    pub async fn connection(&self) -> Option<OwnedSemaphorePermit> {
        let connection = self.connections.clone().acquire_owned().await.ok();
        // the host may have been paced while this request waited for the connection
        let wait = self.turn();
        if wait.is_zero() {
            return connection;
        }
        // it holds no connection while it waits for its turn
        drop(connection);
        tokio::time::sleep(wait).await;
        self.connections.clone().acquire_owned().await.ok()
    }

    /// Takes the next turn of a paced host and returns the time until then.
    fn turn(&self) -> Duration {
        let interval = self.interval.load(Ordering::Relaxed);
        if interval == 0 {
            return Duration::ZERO;
        }
        let now = self.now();
        let quiet = now.saturating_sub(self.limited_at.load(Ordering::Relaxed));
        if quiet > nanos(self.retries.rate_limit_timeout) {
            self.interval.store(0, Ordering::Relaxed);
            return Duration::ZERO;
        }
        // each request takes the turn after the last one taken
        let taken = self
            .next_turn
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |turn| {
                Some(turn.max(now).saturating_add(interval))
            })
            .unwrap_or(now);
        Duration::from_nanos(taken.max(now) - now)
    }

    /// The host rate limited a request sent at `sent_at`: its requests get more time between
    /// them, unless that was already done for requests sent at the same time. Returns the time.
    fn slower(&self, sent_at: u64) -> Duration {
        if sent_at >= self.limited_at.load(Ordering::Relaxed) {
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
            let now = self.now();
            self.limited_at.store(now, Ordering::Relaxed);
            // the host is not asked again before that time has passed
            self.next_turn
                .fetch_max(now.saturating_add(slower(before)), Ordering::Relaxed);
        }
        Duration::from_nanos(self.interval.load(Ordering::Relaxed))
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
            connection = self.connection().await;
        }
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
