use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use futures::Future;

/// A method wrapper for calling a method that may fail spuriously until it succeeds.
/// The method is called at most `max_retries + 1` times.
/// If it still fails after `max_retries` times, the error is returned.
///
/// Uses exponential backoff by taking the `initial_delay_ms` and multiplying each time an `exponential_backoff_factor` on it.
pub async fn retry<F, T, E, Fut>(
    mut max_retries: usize,
    initial_delay_ms: u64,
    exponential_backoff_factor: f64,
    max_delay_ms: Option<u64>,
    mut f: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut result = (f)().await;

    let mut sleep_delay = initial_delay_ms as f64;

    while result.is_err() && max_retries > 0 {
        tokio::time::sleep(Duration::from_millis(sleep_delay as u64)).await;

        result = (f)().await;

        max_retries -= 1;
        sleep_delay *= exponential_backoff_factor;

        if let Some(max_delay_ms) = max_delay_ms {
            sleep_delay = sleep_delay.min(max_delay_ms as f64);
        }
    }

    result
}

/// The limits of [`retry_sync`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SyncRetryLimits {
    /// The number of retries after the first attempt.
    pub max_retries: usize,
    /// The pause before the first retry.
    pub initial_delay: Duration,
    /// Each pause is the previous one times this factor.
    pub backoff_factor: f64,
    /// The longest pause between two attempts.
    pub max_delay: Option<Duration>,
    /// No retry starts if its pause would end after this time, counted from the first attempt.
    pub max_duration: Option<Duration>,
}

/// What [`retry_sync`] does after a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// The next attempt starts after `delay`.
    RetryAfter { attempt: usize, delay: Duration },
    /// The error is returned.
    GiveUp {
        attempt: usize,
        reason: GiveUpReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GiveUpReason {
    /// The error does not go away by retrying.
    Permanent,
    /// All `max_retries` retries failed.
    RetriesExhausted,
    /// The next pause would end after `max_duration`.
    DurationExhausted,
}

/// How far a retry loop of [`retry_sync_resumable`] got, so that another one, e.g. in another
/// process, can continue it within the same limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RetryProgress {
    /// The number of the next attempt, counted from 1: one more than the attempts that failed.
    /// The pause before a retry grows with it.
    pub next_attempt: NonZeroUsize,
    /// The failed attempts that count against `max_retries`, see `counts_against_max_retries`
    /// of [`retry_sync_resumable`].
    pub counted_failures: usize,
    /// The time since the first attempt.
    pub elapsed: Duration,
}

impl Default for RetryProgress {
    /// Before the first attempt.
    fn default() -> Self {
        Self {
            next_attempt: NonZeroUsize::MIN,
            counted_failures: 0,
            elapsed: Duration::ZERO,
        }
    }
}

/// How [`retry_sync_resumable`] ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetryOutcome<T, E> {
    /// The value or the error that is not retried.
    Done(std::result::Result<T, E>),
    /// The error is retried, but by the caller: the next attempt is due after `delay` and
    /// continues from `progress`.
    Deferred {
        error: E,
        progress: RetryProgress,
        delay: Duration,
    },
}

/// Calls `f` until it succeeds, it fails with an error for which `is_permanent` is true, or the
/// `limits` are reached. Pauses between attempts grow exponentially and block the thread.
///
/// `on_failure` is called after every failed attempt with what happens next, e.g. for logging.
pub fn retry_sync<F, T, E, P, L>(
    limits: &SyncRetryLimits,
    f: F,
    is_permanent: P,
    on_failure: L,
) -> std::result::Result<T, E>
where
    F: FnMut() -> std::result::Result<T, E>,
    P: Fn(&E) -> bool,
    L: FnMut(&E, RetryDecision),
{
    match retry_sync_resumable(
        limits,
        RetryProgress::default(),
        f,
        is_permanent,
        |_| true,
        |_, _| false,
        on_failure,
    ) {
        RetryOutcome::Done(result) => result,
        RetryOutcome::Deferred { error, .. } => Err(error),
    }
}

/// [`retry_sync`] that continues from `progress`, and that returns instead of pausing before a
/// retry of an error for which `defer` is true, so that the caller schedules the retry. `defer`
/// gets the error and the pause that the retry would wait for here.
///
/// An error for which `counts_against_max_retries` is false is retried within `max_duration`
/// of the `limits` only, however often it occurs, e.g. a rate limit that a data source keeps up.
pub fn retry_sync_resumable<F, T, E, P, C, D, L>(
    limits: &SyncRetryLimits,
    progress: RetryProgress,
    mut f: F,
    is_permanent: P,
    counts_against_max_retries: C,
    mut defer: D,
    mut on_failure: L,
) -> RetryOutcome<T, E>
where
    F: FnMut() -> std::result::Result<T, E>,
    P: Fn(&E) -> bool,
    C: Fn(&E) -> bool,
    D: FnMut(&E, Duration) -> bool,
    L: FnMut(&E, RetryDecision),
{
    // the time of earlier attempts is an offset, not a start in the past: `Instant` may not
    // reach back that far, e.g. shortly after the host booted
    let resumed = Instant::now();
    let elapsed = || progress.elapsed.saturating_add(resumed.elapsed());
    let mut attempt = progress.next_attempt.get();
    let mut counted_failures = progress.counted_failures;

    loop {
        let error = match f() {
            Ok(value) => return RetryOutcome::Done(Ok(value)),
            Err(error) => error,
        };
        let delay = limits.delay_before_retry(attempt);
        // e.g. rate limits in between do not use up the retries of other errors
        let counts = counts_against_max_retries(&error);
        if counts {
            counted_failures += 1;
        }

        let decision = limits.decide(
            attempt,
            delay,
            is_permanent(&error),
            counts && counted_failures > limits.max_retries,
            elapsed(),
        );
        on_failure(&error, decision);
        if let RetryDecision::GiveUp { .. } = decision {
            return RetryOutcome::Done(Err(error));
        }

        if defer(&error, delay) {
            return RetryOutcome::Deferred {
                error,
                progress: RetryProgress {
                    next_attempt: NonZeroUsize::new(attempt.saturating_add(1))
                        .unwrap_or(NonZeroUsize::MAX),
                    counted_failures,
                    elapsed: elapsed(),
                },
                delay,
            };
        }
        std::thread::sleep(delay);
        attempt += 1;
    }
}

/// Calls `f` until it succeeds, it fails with an error for which `is_permanent` is true, or the
/// `limits` are reached, as [`retry_sync`] decides, but without blocking the thread. Each pause is
/// `jitter` of the pause [`retry_sync`] would take, e.g. [`half_jitter`], so that reads that failed
/// together do not retry together; the `max_duration` of the `limits` counts the pauses taken.
pub async fn retry_async<F, Fut, T, E, P, J, L>(
    limits: &SyncRetryLimits,
    mut f: F,
    is_permanent: P,
    jitter: J,
    mut on_failure: L,
) -> std::result::Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<T, E>>,
    P: Fn(&E) -> bool,
    J: Fn(Duration) -> Duration,
    L: FnMut(&E, RetryDecision),
{
    // tokio's clock, which tests can pause
    let started = tokio::time::Instant::now();
    let mut attempt = 1;
    loop {
        let error = match f().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let delay = jitter(limits.delay_before_retry(attempt));
        let decision = limits.decide(
            attempt,
            delay,
            is_permanent(&error),
            attempt > limits.max_retries,
            started.elapsed(),
        );
        on_failure(&error, decision);
        if let RetryDecision::GiveUp { .. } = decision {
            return Err(error);
        }
        tokio::time::sleep(delay).await;
        attempt += 1;
    }
}

/// A pause drawn at random in `[delay / 2, delay]`.
pub fn half_jitter(delay: Duration) -> Duration {
    use rand::RngExt;
    delay.mul_f64(rand::rng().random_range(0.5..=1.0))
}

impl SyncRetryLimits {
    /// What happens after the failed `attempt` whose retry would pause for `delay`, `elapsed`
    /// after the first attempt.
    fn decide(
        &self,
        attempt: usize,
        delay: Duration,
        permanent: bool,
        retries_exhausted: bool,
        elapsed: Duration,
    ) -> RetryDecision {
        let reason = if permanent {
            GiveUpReason::Permanent
        } else if retries_exhausted {
            GiveUpReason::RetriesExhausted
        } else if self
            .max_duration
            .is_some_and(|max_duration| elapsed.saturating_add(delay) > max_duration)
        {
            GiveUpReason::DurationExhausted
        } else {
            return RetryDecision::RetryAfter { attempt, delay };
        };
        RetryDecision::GiveUp { attempt, reason }
    }

    /// The pause after the failed `attempt`, counted from 1.
    pub fn delay_before_retry(&self, attempt: usize) -> Duration {
        let exponent = i32::try_from(attempt.saturating_sub(1)).unwrap_or(i32::MAX);
        let delay = Duration::try_from_secs_f64(
            self.initial_delay.as_secs_f64() * self.backoff_factor.powi(exponent),
        )
        .unwrap_or(Duration::MAX);
        match self.max_delay {
            Some(max_delay) => delay.min(max_delay),
            None => delay,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Poll;

    use futures::future::{err, ok, poll_fn};

    use super::*;

    #[tokio::test]
    async fn test_immediate_success() {
        let result: Result<(), ()> = retry(3, 0, 1., None, || ok(())).await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_retry_success_after_tries() {
        let i = Arc::new(AtomicUsize::new(0));

        let result = retry(3, 0, 1., None, || {
            let i = i.clone();
            poll_fn(move |_ctx| {
                Poll::Ready(match i.fetch_add(1, Ordering::Relaxed) {
                    0..=2 => Err(()),
                    _ => Ok(()),
                })
            })
        })
        .await;

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_failure() {
        let result: Result<(), ()> = retry(3, 0, 1., None, || err(())).await;

        assert!(result.is_err());
    }

    fn sync_limits(max_retries: usize) -> SyncRetryLimits {
        SyncRetryLimits {
            max_retries,
            initial_delay: Duration::ZERO,
            backoff_factor: 2.,
            max_delay: None,
            max_duration: None,
        }
    }

    #[derive(Debug, PartialEq)]
    enum TestError {
        Transient,
        Permanent,
    }

    #[test]
    fn retry_sync_retries_until_success() {
        let mut calls = 0;
        let mut decisions = Vec::new();

        let result = retry_sync(
            &sync_limits(5),
            || {
                calls += 1;
                if calls < 3 {
                    Err(TestError::Transient)
                } else {
                    Ok(calls)
                }
            },
            |e| *e == TestError::Permanent,
            |_, decision| decisions.push(decision),
        );

        assert_eq!(result, Ok(3));
        assert_eq!(
            decisions,
            vec![
                RetryDecision::RetryAfter {
                    attempt: 1,
                    delay: Duration::ZERO
                },
                RetryDecision::RetryAfter {
                    attempt: 2,
                    delay: Duration::ZERO
                },
            ]
        );
    }

    #[test]
    fn retry_sync_stops_after_max_retries() {
        let mut calls = 0;
        let mut decisions = Vec::new();

        let result: Result<(), _> = retry_sync(
            &sync_limits(2),
            || {
                calls += 1;
                Err(TestError::Transient)
            },
            |e| *e == TestError::Permanent,
            |_, decision| decisions.push(decision),
        );

        assert_eq!(result, Err(TestError::Transient));
        assert_eq!(calls, 3);
        assert_eq!(
            decisions.last(),
            Some(&RetryDecision::GiveUp {
                attempt: 3,
                reason: GiveUpReason::RetriesExhausted
            })
        );
    }

    #[test]
    fn retry_sync_does_not_retry_a_permanent_first_error() {
        let mut calls = 0;
        let mut decisions = Vec::new();

        let result: Result<(), _> = retry_sync(
            &SyncRetryLimits {
                initial_delay: Duration::from_secs(3600),
                ..sync_limits(99)
            },
            || {
                calls += 1;
                Err(TestError::Permanent)
            },
            |e| *e == TestError::Permanent,
            |_, decision| decisions.push(decision),
        );

        assert_eq!(result, Err(TestError::Permanent));
        assert_eq!(calls, 1);
        assert_eq!(
            decisions,
            vec![RetryDecision::GiveUp {
                attempt: 1,
                reason: GiveUpReason::Permanent
            }]
        );
    }

    #[test]
    fn retry_sync_stops_at_a_later_permanent_error() {
        let mut calls = 0;

        let result: Result<(), _> = retry_sync(
            &sync_limits(99),
            || {
                calls += 1;
                if calls < 2 {
                    Err(TestError::Transient)
                } else {
                    Err(TestError::Permanent)
                }
            },
            |e| *e == TestError::Permanent,
            |_, _| {},
        );

        assert_eq!(result, Err(TestError::Permanent));
        assert_eq!(calls, 2);
    }

    #[test]
    fn retry_sync_caps_the_delay() {
        let mut decisions = Vec::new();

        let result: Result<(), _> = retry_sync(
            &SyncRetryLimits {
                max_retries: 4,
                initial_delay: Duration::from_millis(1),
                backoff_factor: 10.,
                max_delay: Some(Duration::from_millis(5)),
                max_duration: None,
            },
            || Err(TestError::Transient),
            |e| *e == TestError::Permanent,
            |_, decision| decisions.push(decision),
        );

        assert!(result.is_err());
        let delays: Vec<_> = decisions
            .iter()
            .filter_map(|decision| match decision {
                RetryDecision::RetryAfter { delay, .. } => Some(*delay),
                RetryDecision::GiveUp { .. } => None,
            })
            .collect();
        assert_eq!(
            delays,
            vec![
                Duration::from_millis(1),
                Duration::from_millis(5),
                Duration::from_millis(5),
                Duration::from_millis(5),
            ]
        );
    }

    #[test]
    fn retry_sync_stops_when_the_next_pause_exceeds_the_duration() {
        let mut calls = 0;
        let mut decisions = Vec::new();
        let start = Instant::now();

        let result: Result<(), _> = retry_sync(
            &SyncRetryLimits {
                max_retries: 99,
                initial_delay: Duration::from_millis(20),
                backoff_factor: 2.,
                max_delay: None,
                max_duration: Some(Duration::from_millis(100)),
            },
            || {
                calls += 1;
                Err(TestError::Transient)
            },
            |e| *e == TestError::Permanent,
            |_, decision| decisions.push(decision),
        );

        assert!(result.is_err());
        // pauses of 20 and 40 ms fit into 100 ms, the next one of 80 ms does not
        assert_eq!(calls, 3);
        assert_eq!(
            decisions.last(),
            Some(&RetryDecision::GiveUp {
                attempt: 3,
                reason: GiveUpReason::DurationExhausted
            })
        );
        assert!(start.elapsed() < Duration::from_millis(100));
    }

    #[test]
    fn retry_sync_resumable_defers_and_continues_within_the_limits() {
        let limits = SyncRetryLimits {
            initial_delay: Duration::from_secs(1),
            max_delay: Some(Duration::from_secs(4)),
            ..sync_limits(3)
        };

        let outcome: RetryOutcome<(), _> = retry_sync_resumable(
            &limits,
            RetryProgress::default(),
            || Err(TestError::Transient),
            |e| *e == TestError::Permanent,
            |_| true,
            |_, _| true,
            |_, _| {},
        );
        let RetryOutcome::Deferred {
            progress, delay, ..
        } = outcome
        else {
            panic!("expected a deferred retry, got {outcome:?}");
        };
        assert_eq!(progress.next_attempt.get(), 2);
        assert_eq!(delay, Duration::from_secs(1));

        // the third failed attempt pauses for 4 s, the fourth is the last retry
        let mut decisions = Vec::new();
        let outcome: RetryOutcome<(), _> = retry_sync_resumable(
            &limits,
            RetryProgress {
                next_attempt: NonZeroUsize::new(3).unwrap(),
                counted_failures: 2,
                elapsed: Duration::ZERO,
            },
            || Err(TestError::Transient),
            |e| *e == TestError::Permanent,
            |_| true,
            |_, _| true,
            |_, decision| decisions.push(decision),
        );
        assert!(matches!(
            outcome,
            RetryOutcome::Deferred { delay, progress, .. }
                if delay == Duration::from_secs(4) && progress.next_attempt.get() == 4
        ));

        let outcome: RetryOutcome<(), _> = retry_sync_resumable(
            &limits,
            RetryProgress {
                next_attempt: NonZeroUsize::new(4).unwrap(),
                counted_failures: 3,
                elapsed: Duration::ZERO,
            },
            || Err(TestError::Transient),
            |e| *e == TestError::Permanent,
            |_| true,
            |_, _| true,
            |_, decision| decisions.push(decision),
        );
        assert_eq!(outcome, RetryOutcome::Done(Err(TestError::Transient)));
        assert_eq!(
            decisions.last(),
            Some(&RetryDecision::GiveUp {
                attempt: 4,
                reason: GiveUpReason::RetriesExhausted
            })
        );
    }

    #[test]
    fn retry_sync_resumable_counts_the_elapsed_time_of_earlier_attempts() {
        let limits = SyncRetryLimits {
            initial_delay: Duration::from_secs(1),
            max_duration: Some(Duration::from_secs(10)),
            ..sync_limits(99)
        };

        let outcome: RetryOutcome<(), _> = retry_sync_resumable(
            &limits,
            RetryProgress {
                next_attempt: NonZeroUsize::new(2).unwrap(),
                counted_failures: 1,
                elapsed: Duration::from_secs(9),
            },
            || Err(TestError::Transient),
            |e| *e == TestError::Permanent,
            |_| true,
            |_, _| true,
            |_, _| {},
        );

        assert_eq!(outcome, RetryOutcome::Done(Err(TestError::Transient)));
    }

    #[tokio::test(start_paused = true)]
    async fn it_stops_retrying_at_the_time_cap() {
        let limits = SyncRetryLimits {
            max_retries: 99,
            initial_delay: Duration::from_secs(1),
            backoff_factor: 2.,
            max_delay: Some(Duration::from_secs(8)),
            max_duration: Some(Duration::from_secs(20)),
        };
        let started = tokio::time::Instant::now();
        let mut calls = 0;
        let mut decisions = Vec::new();

        let result: Result<(), _> = retry_async(
            &limits,
            || {
                calls += 1;
                err(TestError::Transient)
            },
            |e| *e == TestError::Permanent,
            // a fixed jitter: half of each pause
            |delay| delay / 2,
            |_, decision| decisions.push(decision),
        )
        .await;

        assert_eq!(result, Err(TestError::Transient));
        // pauses of 0.5, 1, 2, 4, 4, 4 and 4 s end at 19.5 s, the next one would end at 23.5 s
        assert_eq!(calls, 8);
        assert_eq!(started.elapsed(), Duration::from_millis(19_500));
        assert_eq!(
            decisions.last(),
            Some(&RetryDecision::GiveUp {
                attempt: 8,
                reason: GiveUpReason::DurationExhausted
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn it_retries_asynchronously_until_success_or_a_permanent_error() {
        let mut calls = 0;
        let result = retry_async(
            &sync_limits(5),
            || {
                calls += 1;
                futures::future::ready(if calls < 3 {
                    Err(TestError::Transient)
                } else {
                    Ok(calls)
                })
            },
            |e| *e == TestError::Permanent,
            |delay| delay,
            |_, _| {},
        )
        .await;
        assert_eq!(result, Ok(3));

        let mut calls = 0;
        let result: Result<(), _> = retry_async(
            &sync_limits(5),
            || {
                calls += 1;
                err(TestError::Permanent)
            },
            |e| *e == TestError::Permanent,
            |delay| delay,
            |_, _| {},
        )
        .await;
        assert_eq!((result, calls), (Err(TestError::Permanent), 1));

        let mut calls = 0;
        let result: Result<(), _> = retry_async(
            &sync_limits(2),
            || {
                calls += 1;
                err(TestError::Transient)
            },
            |e| *e == TestError::Permanent,
            |delay| delay,
            |_, _| {},
        )
        .await;
        assert_eq!((result, calls), (Err(TestError::Transient), 3));
    }

    #[test]
    fn it_draws_pauses_between_half_and_the_whole_backoff() {
        let delay = Duration::from_secs(8);
        let draws: Vec<_> = (0..1000).map(|_| half_jitter(delay)).collect();
        assert!(
            draws.iter().all(|d| (delay / 2..=delay).contains(d)),
            "{draws:?}"
        );
        assert!(draws.iter().any(|d| *d != draws[0]), "all equal");
    }

    #[test]
    fn it_retries_errors_that_do_not_count_against_max_retries_within_the_duration() {
        let mut calls = 0;
        let mut decisions = Vec::new();

        let outcome = retry_sync_resumable(
            &SyncRetryLimits {
                max_duration: Some(Duration::from_secs(1)),
                ..sync_limits(0)
            },
            RetryProgress::default(),
            || {
                calls += 1;
                if calls < 4 {
                    Err(TestError::Transient)
                } else {
                    Ok(calls)
                }
            },
            |e| *e == TestError::Permanent,
            |_| false,
            |_, _| false,
            |_, decision| decisions.push(decision),
        );

        assert_eq!(outcome, RetryOutcome::Done(Ok(4)), "{decisions:?}");
    }

    #[test]
    fn it_does_not_count_rate_limits_against_the_retries_of_other_errors() {
        #[derive(Debug, PartialEq)]
        enum Answer {
            RateLimited,
            ServerError,
        }
        let mut answers = vec![
            Answer::RateLimited,
            Answer::RateLimited,
            Answer::ServerError,
        ];
        answers.reverse();

        // one retry for errors that count, after two rate limits
        let outcome = retry_sync_resumable(
            &sync_limits(1),
            RetryProgress::default(),
            || answers.pop().map_or(Ok("read"), Err),
            |_| false,
            |answer| *answer != Answer::RateLimited,
            |_, _| false,
            |_, _| {},
        );

        assert_eq!(outcome, RetryOutcome::Done(Ok("read")));
    }
}
