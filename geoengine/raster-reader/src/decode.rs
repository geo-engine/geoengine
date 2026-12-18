//! Decoding runs on blocking threads, under one limit for the whole store: without it, every
//! block of every read in flight would decode at once.

use std::sync::Arc;
use tokio::sync::Semaphore;
use tracing::field::Empty;

/// Runs decodes on blocking threads and bounds the threads that decode at the same time.
#[derive(Clone, Debug)]
pub(crate) struct DecodePool {
    threads: Arc<Semaphore>,
    size: u32,
}

impl DecodePool {
    /// A pool of `threads` threads; 0 is one per core.
    pub fn new(threads: usize) -> Self {
        let threads = if threads == 0 {
            std::thread::available_parallelism().map_or(1, std::num::NonZero::get)
        } else {
            threads
        };
        let size = u32::try_from(threads.min(Semaphore::MAX_PERMITS)).unwrap_or(u32::MAX);
        Self {
            threads: Arc::new(Semaphore::new(size as usize)),
            size,
        }
    }

    /// Runs `decode` of the decoder named `decoder`, which uses `threads` threads, once that many
    /// are free. `None` if it panicked. A decode that was started runs to its end and keeps its threads until then, also
    /// if the caller is dropped.
    pub async fn run<T: Send + 'static>(
        &self,
        decoder: &'static str,
        threads: u32,
        decode: impl FnOnce() -> T + Send + 'static,
    ) -> Option<T> {
        // a span of the read it decodes for, with the time it waited for free threads
        let span = tracing::debug_span!("raster_reader_decode", decoder, threads, wait_ms = Empty);
        let waiting = std::time::Instant::now();
        // a decode that wants more threads than the pool has takes all of them
        let permit = self
            .threads
            .clone()
            .acquire_many_owned(threads.clamp(1, self.size))
            .await
            .ok()?;
        span.record("wait_ms", waiting.elapsed().as_secs_f64() * 1000.);
        tokio::task::spawn_blocking(move || {
            let (_permit, _entered) = (permit, span.entered());
            decode()
        })
        .await
        .ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn it_bounds_the_threads_that_decode_at_once() {
        let pool = DecodePool::new(4);
        let (running, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        let decodes = (0..12).map(|i| {
            // every third decode uses two threads
            let threads = if i % 3 == 0 { 2 } else { 1 };
            let (running, most) = (running.clone(), most.clone());
            pool.run("test", threads, move || {
                let now = running.fetch_add(threads, Ordering::SeqCst) + threads;
                most.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                running.fetch_sub(threads, Ordering::SeqCst);
            })
        });
        let done = futures::future::join_all(decodes).await;
        assert!(done.iter().all(Option::is_some));
        assert_eq!(most.load(Ordering::SeqCst), 4);

        // more threads than the pool has: all of them, not a deadlock
        assert_eq!(pool.run("test", 64, || 7).await, Some(7));
    }
}
