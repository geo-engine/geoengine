//! Actor scheduling tests that do not require opening local TCP sockets.
use super::*;
use std::future::pending;

fn test_job(
    coordinator: &ActorChannels,
    id: usize,
) -> (
    AttemptJob,
    oneshot::Receiver<Result<AttemptReply, StacClientError>>,
) {
    let client = reqwest::Client::new();
    let request = client
        .get(format!("https://actor.test/{id}"))
        .build()
        .expect("test URL should build");
    let (reply, receiver) = oneshot::channel();
    (
        AttemptJob {
            client,
            request,
            authentication: None,
            lazy_auth: None,
            access: None,
            rejected: None,
            reply,
            permit: coordinator.capacity.clone().try_acquire_owned().unwrap(),
            admission: Admission::pending().0,
        },
        receiver,
    )
}

#[tokio::test]
async fn it_runs_parallel_attempts_and_skips_a_cancelled_fifo_head() {
    let registry = StacRequestRegistry::new();
    let (started, mut starts) = mpsc::unbounded_channel::<String>();
    let identity = identity_for(&Url::parse("https://parallel.actor.test").unwrap(), None);
    let coordinator = registry
        .shared_with_dispatch(identity, move |job, completed_before| {
            let path = job.request.url().path().to_owned();
            let started = started.clone();
            Box::pin(async move {
                let AttemptJob {
                    mut reply, permit, ..
                } = job;
                let _ = started.send(path);
                tokio::select! {
                    () = reply.closed() => AttemptCompletion {
                        completed_before,
                        reply,
                        response: None,
                        delegated_token: None,
                        permit,
                    },
                    completion = pending::<AttemptCompletion>() => completion,
                }
            }) as RunningAttempt
        })
        .unwrap();
    let jobs = coordinator.jobs.clone();
    let cancellations = coordinator.cancellations.clone();

    let mut replies = Vec::new();
    for id in 0..10 {
        let (job, reply) = test_job(&coordinator, id);
        jobs.send(job)
            .await
            .expect("actor should receive each test job");
        replies.push(reply);
    }
    let mut first_wave = Vec::new();
    for _ in 0..10 {
        first_wave.push(
            tokio::time::timeout(Duration::from_secs(1), starts.recv())
                .await
                .expect("fallback capacity should admit ten requests")
                .expect("actor should report each started request"),
        );
    }
    assert_eq!(
        first_wave,
        (0..10).map(|id| format!("/{id}")).collect::<Vec<_>>()
    );

    let (cancelled_job, cancelled_reply) = test_job(&coordinator, 10);
    let (later_job, later_reply) = test_job(&coordinator, 11);
    jobs.send(cancelled_job)
        .await
        .expect("actor should receive the queued test job");
    jobs.send(later_job)
        .await
        .expect("actor should receive the following test job");
    replies.push(cancelled_reply);
    replies.push(later_reply);

    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );

    drop(replies.remove(10));
    cancellations.notify_one();
    let next = tokio::time::timeout(Duration::from_secs(2), starts.recv())
        .await
        .expect("the next FIFO job should run when the rate window opens")
        .expect("actor should report the next started request");
    assert_eq!(next, "/11", "the cancelled queue head must be skipped");
    assert!(!first_wave.contains(&"/10".to_owned()));

    drop(replies);
    drop(jobs);
    drop(cancellations);
}

// Drive real actor jobs and reply decoding with controlled responses and no sockets.
type StartedAttempt = (String, oneshot::Sender<reqwest::Response>);

fn controlled_coordinator(
    label: &str,
) -> (
    StacRequestRegistry,
    Arc<ActorChannels>,
    mpsc::UnboundedReceiver<StartedAttempt>,
) {
    let registry = StacRequestRegistry::new();
    let (started, starts) = mpsc::unbounded_channel();
    let identity = identity_for(
        &Url::parse(&format!("https://{label}.actor.test")).unwrap(),
        None,
    );
    let coordinator = registry
        .shared_with_dispatch(identity, move |job, completed_before| {
            let started = started.clone();
            Box::pin(async move {
                let (finish, response) = oneshot::channel();
                let path = job.request.url().path().to_owned();
                let mut reply = job.reply;
                started.send((path, finish)).unwrap();
                let response = tokio::select! {
                    () = reply.closed() => None,
                    response = response => response.ok().map(Ok),
                };
                AttemptCompletion {
                    completed_before,
                    reply,
                    response,
                    delegated_token: None,
                    permit: job.permit,
                }
            }) as RunningAttempt
        })
        .unwrap();
    (registry, coordinator, starts)
}

fn execute_job(
    coordinator: Arc<ActorChannels>,
    id: usize,
) -> tokio::task::JoinHandle<Result<serde_json::Value, StacClientError>> {
    execute_job_with_policy(coordinator, id, RetryPolicy::new().max_retries(1))
}

fn execute_job_with_policy(
    coordinator: Arc<ActorChannels>,
    id: usize,
    policy: RetryPolicy,
) -> tokio::task::JoinHandle<Result<serde_json::Value, StacClientError>> {
    execute_job_reporting(coordinator, id, policy, Arc::new(NoopReadStatusListener))
}

fn execute_job_reporting(
    coordinator: Arc<ActorChannels>,
    id: usize,
    policy: RetryPolicy,
    listener: Arc<dyn ReadStatusListener>,
) -> tokio::task::JoinHandle<Result<serde_json::Value, StacClientError>> {
    tokio::spawn(async move {
        // Use the fixture's registry and origin so lookup selects its dispatcher.
        let registry = StacRequestRegistry {
            ted_grants: Default::default(),
            coordinators: coordinator.registry.upgrade().unwrap(),
            ..StacRequestRegistry::default()
        };
        let origin = format!("https://{}/", coordinator.identity.host);
        let client = StacClient::new(reqwest::Client::new(), &origin, registry).unwrap();
        client
            .execute_json(
                client.get(format!("https://actor.test/{id}")),
                &policy,
                listener.as_ref(),
            )
            .await
    })
}

async fn next_start(starts: &mut mpsc::UnboundedReceiver<StartedAttempt>) -> StartedAttempt {
    tokio::time::timeout(Duration::from_secs(2), starts.recv())
        .await
        .expect("the actor should dispatch the eligible attempt")
        .expect("the actor should keep its dispatch channel open")
}

#[tokio::test]
async fn it_backpressures_attempts_until_an_inflight_job_completes() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("backpressure-completion");
    // Leave two slots, keeping the test independent of the production limit.
    let _reserved = coordinator
        .capacity
        .clone()
        .acquire_many_owned(u32::try_from(MAX_PENDING_ATTEMPTS - 2).unwrap())
        .await
        .unwrap();
    let first = execute_job(coordinator.clone(), 1);
    let (_, first_response) = next_start(&mut starts).await;
    let second = execute_job(coordinator.clone(), 2);
    let (_, second_response) = next_start(&mut starts).await;
    let third = execute_job(coordinator.clone(), 3);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );
    assert_eq!(coordinator.capacity.available_permits(), 0);
    first_response.send(response(1, None)).unwrap();
    first.await.unwrap().unwrap();
    let (path, third_response) = next_start(&mut starts).await;
    assert_eq!(path, "/3");
    assert!(!second.is_finished());
    third_response.send(response(3, None)).unwrap();
    third.await.unwrap().unwrap();
    second_response.send(response(2, None)).unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(coordinator.capacity.available_permits(), 2);
}

#[tokio::test]
async fn it_releases_backpressure_when_waiting_queued_and_inflight_callers_cancel() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("backpressure-cancellation");
    let _reserved = coordinator
        .capacity
        .clone()
        .acquire_many_owned(u32::try_from(MAX_PENDING_ATTEMPTS - 2).unwrap())
        .await
        .unwrap();
    let first = execute_job(coordinator.clone(), 1);
    let (_, first_response) = next_start(&mut starts).await;
    let inflight = execute_job(coordinator.clone(), 2);
    let (_, mut inflight_response) = next_start(&mut starts).await;
    let queued = execute_job(coordinator.clone(), 3);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );
    let mut limited = response(1, Some(0));
    limited
        .headers_mut()
        .insert("x-ratelimit-reset", "60".parse().unwrap());
    first_response.send(limited).unwrap();
    first.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while coordinator.capacity.available_permits() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // One in-flight job and one job waiting for server quota now occupy both slots.
    let waiting = execute_job(coordinator.clone(), 4);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );
    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    assert_eq!(coordinator.capacity.available_permits(), 0);
    queued.abort();
    assert!(queued.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), async {
        while coordinator.capacity.available_permits() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("cancelling a queued job must release capacity before quota reset");
    inflight.abort();
    assert!(inflight.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), inflight_response.closed())
        .await
        .unwrap();
    assert_eq!(coordinator.capacity.available_permits(), 2);
}

fn response(id: usize, remaining: Option<usize>) -> reqwest::Response {
    let mut builder = httptest::http::Response::builder();
    if let Some(remaining) = remaining {
        builder = builder
            .header("x-ratelimit-limit", "100;w=60")
            .header("x-ratelimit-remaining", remaining)
            .header("x-ratelimit-reset", "1");
    }
    builder.body(format!("{{\"id\":{id}}}")).unwrap().into()
}

#[tokio::test]
async fn it_returns_invalid_timing_without_retrying_or_stopping_the_actor() {
    for (header, value, status) in [
        ("x-ratelimit-reset", u64::MAX.to_string(), 200),
        ("x-ratelimit-reset", u64::MAX.to_string(), 429),
        ("retry-after", u64::MAX.to_string(), 429),
        ("x-ratelimit-limit", format!("1;w={}", u64::MAX), 200),
    ] {
        let (_registry, coordinator, mut starts) = controlled_coordinator("invalid-timing");
        let query = execute_job_with_policy(
            coordinator.clone(),
            1,
            RetryPolicy::new().max_retries(3).initial_delay_ms(1),
        );
        let (_, first_response) = next_start(&mut starts).await;
        first_response
            .send(
                httptest::http::Response::builder()
                    .status(status)
                    .header(header, value)
                    .header("x-ratelimit-remaining", "0")
                    .body("")
                    .unwrap()
                    .into(),
            )
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(1), query)
            .await
            .expect("invalid timing must fail without waiting or retrying")
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, StacClientError::InvalidRateLimitTiming));
        assert_eq!(error.status(), None);

        let next = execute_job(coordinator, 2);
        let (path, next_response) = next_start(&mut starts).await;
        assert_eq!(path, "/2", "invalid timing must not trigger a retry");
        next_response.send(response(2, None)).unwrap();
        next.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn it_routes_out_of_order_responses_without_waiting_for_earlier_attempts() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("response-routing");
    let first = execute_job(coordinator.clone(), 1);
    let (first_path, first_response) = next_start(&mut starts).await;
    let second = execute_job(coordinator, 2);
    let (second_path, second_response) = next_start(&mut starts).await;
    assert_eq!(first_path, "/1");
    assert_eq!(second_path, "/2");
    second_response.send(response(2, None)).unwrap();
    assert_eq!(second.await.unwrap().unwrap(), serde_json::json!({"id": 2}));
    assert!(
        !first.is_finished(),
        "a slow response must not serialize other attempts"
    );
    first_response.send(response(1, None)).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), serde_json::json!({"id": 1}));
}

#[tokio::test]
async fn it_releases_cancelled_inflight_bookkeeping_before_merging_feedback() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("inflight-cancel");
    let first = execute_job(coordinator.clone(), 1);
    let (_, first_response) = next_start(&mut starts).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    let second = execute_job(coordinator.clone(), 2);
    let (_, second_response) = next_start(&mut starts).await;
    second_response.send(response(2, Some(1))).unwrap();
    second.await.unwrap().unwrap();
    assert!(
        first_response.is_closed(),
        "cancellation must drop the HTTP future"
    );
    let third = execute_job(coordinator, 3);
    let (_, third_response) =
        tokio::time::timeout(Duration::from_millis(200), next_start(&mut starts))
            .await
            .expect("cancelled attempts must not reduce the next server remaining quota");
    third_response.send(response(3, None)).unwrap();
    third.await.unwrap().unwrap();
}

#[tokio::test]
async fn it_retries_rate_limits_through_admission_without_policy_backoff() {
    for (header, value) in [
        ("retry-after", "1"),
        ("x-ratelimit-reset", "1"),
        ("x-ratelimit-limit", "100;w=1"),
    ] {
        let (_registry, coordinator, mut starts) = controlled_coordinator("rate-limit-retry");
        let query = execute_job_with_policy(
            coordinator,
            1,
            RetryPolicy::new().max_retries(2).initial_delay_ms(10_000),
        );
        let (_, first_response) = next_start(&mut starts).await;
        let limited = Instant::now();
        first_response
            .send(
                httptest::http::Response::builder()
                    .status(429)
                    .header(header, value)
                    .body("")
                    .unwrap()
                    .into(),
            )
            .unwrap();
        let (path, retried_response) = next_start(&mut starts).await;
        assert_eq!(path, "/1");
        assert!(limited.elapsed() >= Duration::from_secs(1));
        retried_response.send(response(1, None)).unwrap();
        assert_eq!(query.await.unwrap().unwrap(), serde_json::json!({"id": 1}));
    }
}

#[tokio::test]
async fn it_charges_completed_newer_attempts_against_delayed_quota_feedback() {
    for (scoped, cancelled) in [(false, false), (false, true), (true, false), (true, true)] {
        let (_registry, coordinator, mut starts) = controlled_coordinator("delayed-quota");
        let first = execute_job(coordinator.clone(), 1);
        let (_, first_response) = next_start(&mut starts).await;
        let second = execute_job(coordinator.clone(), 2);
        let (_, mut second_response) = next_start(&mut starts).await;

        // The newer request consumes the server's final slot, but supplies no
        // feedback, either because its headers omit quotas or it is cancelled.
        if cancelled {
            second.abort();
            assert!(second.await.unwrap_err().is_cancelled());
            tokio::time::timeout(Duration::from_secs(1), second_response.closed())
                .await
                .unwrap();
        } else {
            second_response.send(response(2, None)).unwrap();
            second.await.unwrap().unwrap();
        }

        // The older response was prepared before the newer request consumed its
        // slot. Its remaining=1 must not make that capacity available again.
        let mut delayed = response(1, Some(1));
        if !scoped {
            delayed.headers_mut().remove("x-ratelimit-limit");
        }
        first_response.send(delayed).unwrap();
        first.await.unwrap().unwrap();

        let third = execute_job(coordinator, 3);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), starts.recv())
                .await
                .is_err(),
            "a completed newer attempt must stay charged until reset"
        );
        let (_, third_response) = next_start(&mut starts).await;
        third_response.send(response(3, None)).unwrap();
        third.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn it_preserves_learned_quota_when_providers_are_reconstructed() {
    let (registry, coordinator, mut starts) = controlled_coordinator("retained-quota");
    let previous = Arc::downgrade(&coordinator);
    let first = execute_job(coordinator.clone(), 1);
    let (_, first_response) = next_start(&mut starts).await;
    first_response.send(response(1, Some(0))).unwrap();
    first.await.unwrap().unwrap();
    drop(coordinator);
    let reconstructed = registry
        .shared(
            &Url::parse("https://retained-quota.actor.test/collection").unwrap(),
            None,
        )
        .unwrap();
    assert!(previous.ptr_eq(&Arc::downgrade(&reconstructed)));
    let second = execute_job(reconstructed, 2);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), starts.recv())
            .await
            .is_err()
    );
    let (_, second_response) = next_start(&mut starts).await;
    second_response.send(response(2, None)).unwrap();
    second.await.unwrap().unwrap();
}

#[tokio::test]
async fn it_retires_only_registry_owned_coordinators() {
    let registry = StacRequestRegistry::new();
    let coordinator = registry
        .shared(
            &Url::parse("https://idle-retirement.actor.test").unwrap(),
            None,
        )
        .unwrap();
    let weak = Arc::downgrade(&coordinator);
    assert!(!ActorChannels::try_retire(&weak));
    drop(coordinator);
    assert!(ActorChannels::try_retire(&weak));
    assert!(weak.upgrade().is_none());
    tokio::task::yield_now().await;
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Heard {
    Throttled {
        read: ReadId,
        throttle: ObservedThrottle,
        first: bool,
    },
    Ended(ReadId),
}

#[derive(Debug, Default)]
struct RecordingListener(std::sync::Mutex<Vec<Heard>>);

impl RecordingListener {
    fn heard(&self) -> Vec<Heard> {
        self.0.lock().unwrap().clone()
    }

    async fn wait_for(&self, count: usize) -> Vec<Heard> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let heard = self.heard();
                if heard.len() >= count {
                    return heard;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {count} events, heard {:?}", self.heard()))
    }
}

impl ReadStatusListener for RecordingListener {
    fn read_throttled(&self, read: ReadId, throttle: ObservedThrottle, first: bool) {
        self.0.lock().unwrap().push(Heard::Throttled {
            read,
            throttle,
            first,
        });
    }

    fn throttled_read_ended(&self, read: ReadId) {
        self.0.lock().unwrap().push(Heard::Ended(read));
    }
}

fn too_many_requests(retry_after_secs: u64) -> reqwest::Response {
    httptest::http::Response::builder()
        .status(429)
        .header("retry-after", retry_after_secs.to_string())
        .body("")
        .unwrap()
        .into()
}

/// The single rate limit that `heard` reports and ends, and its read.
fn reported_and_ended(heard: &[Heard]) -> (ReadId, ObservedThrottle) {
    let [
        Heard::Throttled {
            read,
            throttle,
            first: true,
        },
        Heard::Ended(ended),
    ] = heard
    else {
        panic!("expected one rate limit that ends, heard {heard:?}");
    };
    assert_eq!(read, ended);
    (*read, *throttle)
}

#[tokio::test]
async fn it_reports_a_429_to_its_request_and_to_requests_that_wait_for_its_cooldown() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("report-429");
    let limited_listener = Arc::new(RecordingListener::default());
    let limited = execute_job_reporting(
        coordinator.clone(),
        1,
        RetryPolicy::new().max_retries(2),
        limited_listener.clone(),
    );
    let (_, first_response) = next_start(&mut starts).await;
    first_response.send(too_many_requests(1)).unwrap();
    limited_listener.wait_for(1).await;

    // a request of another query that arrives during the cooldown waits for it
    let waiting_listener = Arc::new(RecordingListener::default());
    let waiting = execute_job_reporting(
        coordinator,
        2,
        RetryPolicy::new().max_retries(1),
        waiting_listener.clone(),
    );
    waiting_listener.wait_for(1).await;

    // admission resumes after the cooldown, which ends the rate limit before the attempts start
    let mut restarted = [next_start(&mut starts).await, next_start(&mut starts).await];
    restarted.sort_by(|a, b| a.0.cmp(&b.0));
    let limited_heard = limited_listener.wait_for(2).await;
    let waiting_heard = waiting_listener.wait_for(2).await;
    let [(_, limited_response), (_, waiting_response)] = restarted;
    limited_response.send(response(1, None)).unwrap();
    waiting_response.send(response(2, None)).unwrap();
    assert_eq!(
        limited.await.unwrap().unwrap(),
        serde_json::json!({"id": 1})
    );
    assert_eq!(
        waiting.await.unwrap().unwrap(),
        serde_json::json!({"id": 2})
    );

    let (limited_read, limited_throttle) = reported_and_ended(&limited_heard);
    let (waiting_read, waiting_throttle) = reported_and_ended(&waiting_heard);
    assert_ne!(limited_read, waiting_read);
    // both wait for the same 429, so the waiting request does not report it as a new one
    assert_eq!(limited_throttle, waiting_throttle);
    assert_eq!(limited_throttle.event.http_status, 429);
    assert!(limited_throttle.event.retry_in <= Duration::from_secs(1));
    assert!(limited_throttle.event.retry_in > Duration::from_millis(900));
    // nothing more after the requests are done
    assert_eq!(limited_listener.heard(), limited_heard);
    assert_eq!(waiting_listener.heard(), waiting_heard);
}

#[tokio::test]
async fn it_does_not_report_a_cooldown_to_a_request_whose_attempt_already_runs() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("report-running");
    let running_listener = Arc::new(RecordingListener::default());
    let running = execute_job_reporting(
        coordinator.clone(),
        1,
        RetryPolicy::new().max_retries(1),
        running_listener.clone(),
    );
    let (_, running_response) = next_start(&mut starts).await;

    // another request receives a 429 while the attempt of the first one runs
    let limited_listener = Arc::new(RecordingListener::default());
    let limited = execute_job_reporting(
        coordinator,
        2,
        RetryPolicy::new().max_retries(2),
        limited_listener.clone(),
    );
    let (_, limited_response) = next_start(&mut starts).await;
    limited_response.send(too_many_requests(10)).unwrap();
    limited_listener.wait_for(1).await;

    running_response.send(response(1, None)).unwrap();
    assert_eq!(
        running.await.unwrap().unwrap(),
        serde_json::json!({"id": 1})
    );
    assert_eq!(running_listener.heard(), Vec::new());
    limited.abort();
}

#[tokio::test]
async fn it_reports_a_headerless_429_until_the_retry_after_its_own_backoff_is_admitted() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("report-backoff");
    let listener = Arc::new(RecordingListener::default());
    let limited = execute_job_reporting(
        coordinator,
        1,
        RetryPolicy::new().max_retries(2).initial_delay_ms(2_000),
        listener.clone(),
    );
    let (_, first_response) = next_start(&mut starts).await;
    let received = Instant::now();
    first_response
        .send(
            httptest::http::Response::builder()
                .status(429)
                .body("")
                .unwrap()
                .into(),
        )
        .unwrap();
    listener.wait_for(1).await;

    // the shared cooldown of a second ends, but the request still backs off for two seconds
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(listener.heard().len(), 1, "heard {:?}", listener.heard());

    let (_, retry_response) = next_start(&mut starts).await;
    assert!(received.elapsed() >= Duration::from_secs(2));
    // the hint announces the backoff, not the shorter cooldown
    let (_, throttle) = reported_and_ended(&listener.wait_for(2).await);
    assert_eq!(throttle.event.retry_in, Duration::from_secs(2));
    retry_response.send(response(1, None)).unwrap();
    assert_eq!(
        limited.await.unwrap().unwrap(),
        serde_json::json!({"id": 1})
    );
    assert_eq!(listener.heard().len(), 2);
}

#[tokio::test]
async fn it_ends_the_rate_limit_of_a_request_that_stops_waiting_for_a_cooldown() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("report-429-cancel");
    let limited =
        execute_job_with_policy(coordinator.clone(), 1, RetryPolicy::new().max_retries(2));
    let (_, first_response) = next_start(&mut starts).await;
    first_response.send(too_many_requests(10)).unwrap();

    let leaving_listener = Arc::new(RecordingListener::default());
    let leaving = execute_job_reporting(
        coordinator,
        2,
        RetryPolicy::new().max_retries(1),
        leaving_listener.clone(),
    );
    leaving_listener.wait_for(1).await;
    leaving.abort();

    reported_and_ended(&leaving_listener.wait_for(2).await);
    limited.abort();
}

#[tokio::test]
async fn it_does_not_report_pacing_by_learned_quota_windows() {
    let (_registry, coordinator, mut starts) = controlled_coordinator("report-pacing");
    let exhausting = execute_job(coordinator.clone(), 1);
    let (_, exhausting_response) = next_start(&mut starts).await;
    // the quota is used up until it resets in a second, without a 429
    exhausting_response.send(response(1, Some(0))).unwrap();
    exhausting.await.unwrap().unwrap();

    let paced_listener = Arc::new(RecordingListener::default());
    let paced = execute_job_reporting(
        coordinator,
        2,
        RetryPolicy::new().max_retries(1),
        paced_listener.clone(),
    );
    let (_, paced_response) = next_start(&mut starts).await;
    paced_response.send(response(2, None)).unwrap();
    paced.await.unwrap().unwrap();

    assert_eq!(paced_listener.heard(), Vec::new());
}
