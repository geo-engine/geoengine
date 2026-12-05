//! What the byte source knows of a host: its connection limit, and its last rate limit.
//!
//! Object stores answer too many requests with HTTP 429, S3 also with 503 (`SlowDown`). The
//! stores retry such a request a few times at once ([`Retries::max`]). If it is still
//! rate limited then, the request gives its connection back, the host is paused for all
//! requests, and the request is sent again after the pause: within
//! [`Retries::rate_limit_timeout`], however often. The pauses of a request start at
//! [`Retries::rate_limit_pause`] and double. Each rate limit is published, so that a reader can
//! tell its users why a read takes long.

use super::stores::Retries;
use crate::error::{Error, Result};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// The pause of a request grows up to this many times its first pause.
const MAX_PAUSE_FACTOR: u32 = 16;

/// A host answered a request with HTTP 429 or 503: it rate limits requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimited {
    /// the status the host answered with
    pub http_status: u16,
    /// when it did
    pub at: Instant,
    /// the pause before the next request to the host
    pub retry_in: Duration,
}

/// A host of requests.
#[derive(Debug)]
pub(super) struct Host {
    connections: Arc<Semaphore>,
    rate_limit: watch::Sender<Option<RateLimited>>,
}

impl Host {
    pub fn new(connections: usize) -> Self {
        Self {
            connections: Arc::new(Semaphore::new(connections)),
            rate_limit: watch::Sender::new(None),
        }
    }

    /// The rate limits of the host from now on; the value is the last one.
    pub fn rate_limits(&self) -> watch::Receiver<Option<RateLimited>> {
        self.rate_limit.subscribe()
    }

    /// A connection to the host, once one is free and the pause of its last rate limit is over.
    pub async fn connection(&self) -> Option<OwnedSemaphorePermit> {
        loop {
            let connection = self.connections.clone().acquire_owned().await.ok();
            // the host may have been paused while this request waited for the connection
            let Some(pause) = self.pause_left() else {
                return connection;
            };
            drop(connection);
            tokio::time::sleep(pause).await;
        }
    }

    fn pause_left(&self) -> Option<Duration> {
        let last = (*self.rate_limit.borrow())?;
        (last.at + last.retry_in)
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
    }

    /// Sends `request`, which holds `connection`, and sends it again after a pause as long as
    /// the host rate limits it and `retries` allow.
    pub async fn send<T, F>(
        &self,
        retries: Retries,
        mut connection: Option<OwnedSemaphorePermit>,
        mut request: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let started = Instant::now();
        let mut pause = retries.rate_limit_pause;
        loop {
            let result = request().await;
            let Some(http_status) = result.as_ref().err().and_then(Error::rate_limit_status) else {
                return result;
            };
            if started.elapsed() + pause > retries.rate_limit_timeout {
                return result;
            }
            // other hosts' requests and the reads of the cache go on meanwhile
            drop(connection.take());
            tracing::debug!(
                http_status,
                retry_in_ms = pause.as_millis(),
                "the host rate limits requests"
            );
            self.rate_limit.send_replace(Some(RateLimited {
                http_status,
                at: Instant::now(),
                retry_in: pause,
            }));
            connection = self.connection().await;
            pause = (pause * 2).min(retries.rate_limit_pause * MAX_PAUSE_FACTOR);
        }
    }
}
