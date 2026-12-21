//! Decoding runs on blocking threads inside the query's rayon pool, under one limit for the whole
//! store: without it, every block of every read in flight would decode at once.

use rayon::ThreadPool;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing::field::Empty;

/// Bounds the decodes in flight, and so the memory they hold, and runs each in a rayon pool.
#[derive(Clone, Debug)]
pub(crate) struct DecodePool {
    decodes: Arc<Semaphore>,
}

impl DecodePool {
    /// At most `decodes` at once; 0 is one per core.
    pub fn new(decodes: usize) -> Self {
        let decodes = if decodes == 0 {
            std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
        } else {
            decodes
        };
        Self {
            decodes: Arc::new(Semaphore::new(decodes.min(Semaphore::MAX_PERMITS))),
        }
    }

    /// Runs `decode` of the decoder named `decoder` on a blocking thread inside `pool`, once fewer
    /// than the limit run. `None` if it panicked. A decode that was started runs to its end and
    /// keeps its permit until then, also if the caller is dropped.
    pub async fn run<T: Send + 'static>(
        &self,
        decoder: &'static str,
        pool: &Arc<ThreadPool>,
        decode: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        // a span of the read it decodes for, with the time it waited for a permit
        let span = tracing::debug_span!("raster_reader_decode", decoder, wait_ms = Empty);
        let waiting = std::time::Instant::now();
        let permit = self.decodes.clone().acquire_owned().await.ok()?;
        span.record("wait_ms", waiting.elapsed().as_secs_f64() * 1000.);
        let pool = pool.clone();
        tokio::task::spawn_blocking(move || {
            let (_permit, _entered) = (permit, span.entered());
            // j2k-native asks rayon for its pool's threads, and the server has no global pool
            pool.install(decode)
        })
        .await
        .ok()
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
        let decodes = DecodePool::new(3);
        let (running, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        let runs = (0..12).map(|_| {
            let (running, most) = (running.clone(), most.clone());
            decodes.run("test", pool(), move || {
                assert!(rayon::current_thread_index().is_some(), "outside the pool");
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                running.fetch_sub(1, Ordering::SeqCst);
            })
        });
        let done = futures::future::join_all(runs).await;
        assert!(done.iter().all(Option::is_some));
        assert_eq!(most.load(Ordering::SeqCst), 3);
    }
}
