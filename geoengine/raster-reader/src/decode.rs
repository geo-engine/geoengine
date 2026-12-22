//! Decoding runs on blocking threads inside the query's rayon pool, under one limit for the whole
//! store: without it, every block of every read in flight would decode at once.

use crate::error::{PanickedSnafu, Result};
use rayon::ThreadPool;
use std::num::NonZeroUsize;
use std::sync::Arc;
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
}

impl DecodeLimit {
    /// At most `max_decodes` at once; `None` is one per core.
    pub fn new(max_decodes: Option<NonZeroUsize>) -> Self {
        let decodes = max_decodes
            .or_else(|| std::thread::available_parallelism().ok())
            .map_or(1, NonZeroUsize::get);
        Self {
            decodes: Arc::new(Semaphore::new(decodes.min(Semaphore::MAX_PERMITS))),
        }
    }

    /// Runs `decode` of the file at `location` with `decoder` on a blocking
    /// thread inside `pool`, once fewer than the limit run. [`crate::Error::Panicked`] if it
    /// panicked, logged as an error. A decode that was started runs to its end and keeps its
    /// permit until then, also if the caller is dropped.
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
        let decoded = tokio::task::spawn_blocking(move || {
            let (_permit, _entered) = (permit, span.entered());
            // j2k-native asks rayon for its pool's threads, and the server has no global pool
            pool.install(decode)
        });
        // a panic in `install` comes back to the blocking thread, the pool keeps its threads
        decoded.await.or_else(|error| {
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
        let decodes = DecodeLimit::new(NonZeroUsize::new(3));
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
        let decodes = DecodeLimit::new(NonZeroUsize::new(1));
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
}
