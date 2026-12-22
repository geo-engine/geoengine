//! Decoding runs on blocking threads inside the query's rayon pool, under one limit for the whole
//! store: without it, every block of every read in flight would decode at once.

use crate::error::{LimitExceededSnafu, PanickedSnafu, Result};
use rayon::ThreadPool;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tracing::field::Empty;

/// The decoder of a decode, named in its span.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Decoder {
    Tiff,
    J2kNative,
}

impl Decoder {
    /// The name in the span and the log.
    pub fn name(self) -> &'static str {
        match self {
            Self::Tiff => "tiff",
            Self::J2kNative => "j2k-native",
        }
    }
}

/// Bounds the decodes in flight, and so the memory they hold. It has no threads: each decode
/// runs in the rayon pool of its read.
#[derive(Clone, Debug)]
pub(crate) struct DecodeLimit {
    decodes: Arc<Semaphore>,
    /// the time a decode may take once a thread of its pool runs it
    max_time: Duration,
}

impl DecodeLimit {
    /// At most `max_decodes` at once, each for at most `max_time`; `None` is one per core.
    pub fn new(max_decodes: Option<NonZeroUsize>, max_time: Duration) -> Self {
        let decodes = max_decodes
            .or_else(|| std::thread::available_parallelism().ok())
            .map_or(1, NonZeroUsize::get);
        Self {
            decodes: Arc::new(Semaphore::new(decodes.min(Semaphore::MAX_PERMITS))),
            max_time,
        }
    }

    /// Runs `decode` of the file at `location` with `decoder` on a blocking
    /// thread inside `pool`, once fewer than the limit run. [`crate::Error::Panicked`] if it
    /// panicked, [`crate::Error::LimitExceeded`] if it did not end within the time limit
    /// (`max_decode_seconds`) from when a thread of `pool` started it, both logged as errors; the
    /// waits for a permit and for that thread do not count. A decode that was
    /// started runs to its end and keeps its permit until then, also if the caller is dropped or
    /// its time is up.
    pub async fn run<T: Send + 'static>(
        &self,
        decoder: Decoder,
        pool: &Arc<ThreadPool>,
        location: &str,
        decode: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T> {
        // a span of the read it decodes for, with the time it waited for a permit
        let decoder = decoder.name();
        let span = tracing::debug_span!("raster_reader_decode", decoder, wait_ms = Empty);
        let waiting = std::time::Instant::now();
        let permit = (self.decodes.clone().acquire_owned().await)
            .expect("the semaphore of the decodes is never closed");
        span.record("wait_ms", waiting.elapsed().as_secs_f64() * 1000.);
        let pool = pool.clone();
        let (started, has_started) = tokio::sync::oneshot::channel();
        let decoded = tokio::task::spawn_blocking(move || {
            let (_permit, _entered) = (permit, span.entered());
            // j2k-native asks rayon for its pool's threads, and the server has no global pool
            pool.install(move || {
                // the caller may have gone; the decode runs anyway
                let _ = started.send(());
                decode()
            })
        });
        // the time limit counts from when a thread of the pool runs the decode, not the wait for
        // one; a sender dropped unsent goes on to the limit
        let _ = has_started.await;
        // shortcut: a decode over the time limit is not stopped, it keeps its permit and a core
        // until it ends (j2k-native's cancellation flag makes every decode serial, TIFF decoders
        // have none); upgrade when j2k-native can cancel without that
        let Ok(decoded) = tokio::time::timeout(self.max_time, decoded).await else {
            tracing::error!(location, decoder, "a decode did not end in time");
            return LimitExceededSnafu {
                what: format!(
                    "a decode of {location} that took longer than max_decode_seconds ({:?})",
                    self.max_time
                ),
            }
            .fail();
        };
        // a panic in `install` comes back to the blocking thread, the pool keeps its threads
        decoded.or_else(|error| {
            tracing::error!(location, decoder, %error, "a decode panicked");
            PanickedSnafu { location }.fail()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_data::pool;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn it_bounds_the_decodes_at_once_and_runs_them_in_the_pool() {
        let decodes = DecodeLimit::new(NonZeroUsize::new(3), Duration::from_secs(60));
        let (running, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        let runs = (0..12).map(|_| {
            let (running, most) = (running.clone(), most.clone());
            decodes.run(Decoder::Tiff, pool(), "f", move || {
                assert!(rayon::current_thread_index().is_some(), "outside the pool");
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                running.fetch_sub(1, Ordering::SeqCst);
            })
        });
        let done = futures::future::join_all(runs).await;
        assert!(done.iter().all(Result::is_ok));
        assert_eq!(most.load(Ordering::SeqCst), 3);
    }

    /// A panic is an error of the read; the permit is released and the pool decodes on.
    #[tokio::test]
    async fn it_fails_a_decode_that_panics() {
        let decodes = DecodeLimit::new(NonZeroUsize::new(1), Duration::from_secs(60));
        let panicked = decodes
            .run(Decoder::Tiff, pool(), "f", || panic!("a test's decode"))
            .await;
        assert!(
            matches!(panicked, Err(crate::Error::Panicked { .. })),
            "{panicked:?}"
        );
        assert_eq!(
            decodes.run(Decoder::Tiff, pool(), "f", || 7).await.ok(),
            Some(7)
        );
    }

    /// A decode over the time limit fails as a limit while it still runs, and keeps its permit
    /// until it ends: the next decode starts only then.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_fails_a_decode_over_the_time_limit_and_keeps_its_permit() {
        let decodes = DecodeLimit::new(NonZeroUsize::new(1), Duration::from_millis(100));
        let (release, released) = std::sync::mpsc::channel::<()>();
        // it cannot end before the test releases it
        let slow = decodes
            .run(Decoder::Tiff, pool(), "f", move || released.recv().unwrap())
            .await;
        assert!(
            matches!(&slow, Err(crate::Error::LimitExceeded { what }) if what.contains("max_decode_seconds")),
            "{slow:?}"
        );

        let limit = decodes.clone();
        let mut next =
            tokio::spawn(async move { limit.run(Decoder::Tiff, pool(), "f", || 7).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut next)
                .await
                .is_err(),
            "the next decode got the permit of a running one"
        );
        release.send(()).unwrap();
        let next = tokio::time::timeout(Duration::from_secs(10), next)
            .await
            .expect("the next decode after the slow one ended")
            .unwrap();
        assert_eq!(next.ok(), Some(7));
    }

    /// The time limit counts from when the pool runs the decode: a decode that waits longer than
    /// the limit for a busy pool still decodes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_does_not_count_the_wait_for_a_thread_of_the_pool() {
        let pool = Arc::new(
            rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .build()
                .unwrap(),
        );
        let (release, released) = std::sync::mpsc::channel::<()>();
        // the pool's one thread is busy until the test releases it
        pool.spawn(move || released.recv().unwrap());
        let decodes = DecodeLimit::new(NonZeroUsize::new(1), Duration::from_millis(50));

        let waiting = {
            let pool = pool.clone();
            tokio::spawn(async move { decodes.run(Decoder::Tiff, &pool, "f", || 7).await })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        release.send(()).unwrap();
        let decoded = tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the decode after the pool was free")
            .unwrap();
        assert_eq!(decoded.ok(), Some(7));
    }
}
