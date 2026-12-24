use super::*;
use crate::bytes::StoreOptions;
use crate::test_server::RangeServer;

const KIB: u64 = 1024;

/// Opens fetch one chunk, misses fetch what they need.
const FETCH: Fetch = Fetch {
    open_bytes: std::num::NonZeroU64::new(KIB).unwrap(),
    miss_bytes: KIB,
};

/// Small sizes, so that the tests count chunks of one KiB.
fn config() -> ByteSourceConfig {
    ByteSourceConfig {
        chunk_size: std::num::NonZeroU64::new(KIB).unwrap(),
        merge_gap: 0,
        max_request_size: 64 * KIB,
        cache_size: 1024 * KIB,
        connections_per_host: NonZeroUsize::new(8).unwrap(),
        pace_per: PacePer::Credentials,
        max_bytes_in_flight: std::num::NonZeroU64::new(1024 * KIB).unwrap(),
        max_bytes_per_read: 1024 * KIB,
        version_check: Duration::from_secs(60),
        idle_host: Duration::from_secs(3600),
        retries: Retries {
            max_retry_count: 2,
            timeout: Duration::from_secs(10),
            rate_limit_timeout: Duration::from_secs(10),
            rate_limit_pause: Duration::from_millis(50),
        },
    }
}

fn content(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// A directory with a file of 64 KiB, served by a range server answering after `latency`.
fn serve(latency: Duration) -> (tempfile::TempDir, RangeServer, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(64 * 1024, 0);
    std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
    let server = RangeServer::start(dir.path().into(), latency);
    (dir, server, bytes)
}

fn location(server: &RangeServer, file: &str) -> Location {
    Location::parse(
        &server.url(file),
        StoreOptions {
            allow_http: true,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

fn requests(server: &RangeServer) -> u64 {
    server.totals().0
}

#[tokio::test]
async fn it_reads_the_bytes_of_ranges() {
    let (_dir, server, bytes) = serve(Duration::ZERO);
    let source = ByteSource::new(config());
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    assert_eq!(file.size(), 64 * KIB);

    let RangesRead { bytes: read, stats } = source
        .read(
            &file,
            &[10..20, 5000..7000, 65_000..70_000],
            &source.budget(),
        )
        .await
        .unwrap();
    assert_eq!(read[0], bytes[10..20]);
    assert_eq!(read[1], bytes[5000..7000]);
    assert_eq!(read[2], bytes[65_000..], "clamped to the file");
    assert_eq!(stats.cached_chunks, 1, "the open fetched the first chunk");

    let RangesRead {
        bytes: again,
        stats,
    } = source
        .read(&file, &[5000..7000], &source.budget())
        .await
        .unwrap();
    assert_eq!(again[0], bytes[5000..7000]);
    assert_eq!((stats.requests, stats.cached_chunks), (0, 3));
}

#[tokio::test]
async fn it_downloads_chunks_once_for_concurrent_readers() {
    let (_dir, server, bytes) = serve(Duration::from_millis(200));
    let source = ByteSource::new(config());
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);

    let budget = source.budget();
    let read = || source.read(&file, &[2048..4096], &budget);
    let (a, b, c) = tokio::join!(read(), read(), read());
    for result in [a, b, c] {
        assert_eq!(result.unwrap().bytes[0], bytes[2048..4096]);
    }
    assert_eq!(requests(&server) - before, 1);
}

#[tokio::test]
async fn it_requests_its_own_chunks_while_it_awaits_another_reads() {
    let latency = Duration::from_millis(300);
    let (_dir, server, bytes) = serve(latency);
    let source = Arc::new(ByteSource::new(config()));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);

    let first = {
        let (source, file) = (source.clone(), file.clone());
        tokio::spawn(async move { source.read(&file, &[2048..3072], &source.budget()).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = Instant::now();
    let RangesRead { bytes: read, stats } = source
        .read(&file, &[2048..6144], &source.budget())
        .await
        .unwrap();
    let took = started.elapsed();

    assert_eq!(read[0], bytes[2048..6144]);
    assert_eq!((stats.shared_chunks, stats.requests), (1, 1));
    assert!(took < latency * 3 / 2, "one round trip, not two: {took:?}");
    first.await.unwrap().unwrap();
    assert_eq!(requests(&server) - before, 2);
}

#[tokio::test]
async fn it_merges_nearby_ranges_and_caps_requests() {
    let (_dir, server, bytes) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        merge_gap: 4 * KIB,
        max_request_size: 8 * KIB,
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();

    let RangesRead { bytes: read, stats } = source
        .read(&file, &[10_240..11_264, 12_288..13_312], &source.budget())
        .await
        .unwrap();
    assert_eq!(read, [&bytes[10_240..11_264], &bytes[12_288..13_312]]);
    assert_eq!(stats.requests, 1, "a gap of one chunk is merged");

    let before = requests(&server);
    let RangesRead { bytes: read, stats } = source
        .read(&file, &[20_480..53_248], &source.budget())
        .await
        .unwrap();
    assert_eq!(read[0], bytes[20_480..53_248]);
    assert_eq!(stats.requests, 4, "32 KiB in requests of at most 8 KiB");
    assert_eq!(requests(&server) - before, 4);
}

#[tokio::test]
async fn it_limits_the_connections_per_host() {
    let latency = Duration::from_millis(200);
    let (_dir, server, _) = serve(latency);
    let source = ByteSource::new(ByteSourceConfig {
        connections_per_host: NonZeroUsize::new(2).unwrap(),
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    server.reset();

    let ranges: Vec<Range<u64>> = (1..=6).map(|i| i * 8 * KIB..i * 8 * KIB + 100).collect();
    let started = Instant::now();
    let RangesRead { stats, .. } = source.read(&file, &ranges, &source.budget()).await.unwrap();

    assert_eq!(stats.requests, 6);
    assert_eq!(server.peak_concurrent_requests(), 2);
    assert!(started.elapsed() >= latency * 3, "three rounds of two");
}

#[tokio::test]
async fn it_waits_for_the_byte_budget() {
    let (_dir, server, _) = serve(Duration::from_millis(200));
    let source = ByteSource::new(ByteSourceConfig {
        max_bytes_in_flight: std::num::NonZeroU64::new(2 * KIB).unwrap(),
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    server.reset();

    let ranges: Vec<Range<u64>> = (1..=6).map(|i| i * 8 * KIB..i * 8 * KIB + 100).collect();
    source.read(&file, &ranges, &source.budget()).await.unwrap();
    assert_eq!(
        server.peak_concurrent_requests(),
        2,
        "two chunks of one KiB fit"
    );
}

#[tokio::test]
async fn it_reads_with_a_budget_smaller_than_a_chunk() {
    let (_dir, server, data) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        chunk_size: std::num::NonZeroU64::new(4 * KIB).unwrap(),
        // one byte, which is one KiB, less than a chunk
        max_bytes_in_flight: NonZeroU64::MIN,
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let RangesRead { bytes, .. } = source
        .read(&file, &[10 * KIB..30 * KIB], &source.budget())
        .await
        .unwrap();
    assert_eq!(bytes[0], data[10 * 1024..30 * 1024]);
}

/// A read can be dropped after it registered a download and before the download first ran; the
/// next read of the file removes what is left of it.
#[tokio::test]
async fn it_forgets_downloads_whose_reads_went_before_they_started() {
    let (_dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(config());
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let mut downloads = source.in_flight.entry(file.id.clone()).or_default();
    let (download, _) = source.start_download(&file, &mut downloads, 4..8).unwrap();
    drop(downloads);
    drop(download);

    source
        .read(&file, &[20 * KIB..21 * KIB], &source.budget())
        .await
        .unwrap();
    assert!(source.in_flight.is_empty());
}

/// Whether a read fits its limit depends on the chunks it needs, not on what the cache holds or
/// what its requests read ahead.
#[tokio::test]
async fn it_gives_the_same_answer_with_a_warm_chunk_cache() {
    let (_dir, server, bytes) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        merge_gap: 4 * KIB,
        max_bytes_per_read: 4 * KIB,
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    // two chunks, which one request over the gap between them downloads as five
    let within = [10 * KIB..11 * KIB, 14 * KIB..15 * KIB];
    let beyond = [20 * KIB..25 * KIB];
    for cache in ["cold", "warm"] {
        let RangesRead { bytes: read, .. } = source
            .read(&file, &within, &source.budget())
            .await
            .unwrap_or_else(|e| panic!("{cache}: {e}"));
        assert_eq!(read[0], bytes[10 * 1024..11 * 1024], "{cache}");
        assert_eq!(read[1], bytes[14 * 1024..15 * 1024], "{cache}");

        let before = requests(&server);
        let result = source.read(&file, &beyond, &source.budget()).await;
        assert!(
            matches!(result, Err(Error::LimitExceeded { .. })),
            "{cache}: {result:?}"
        );
        assert_eq!(requests(&server), before, "{cache}: nothing was requested");
        assert!(source.in_flight.is_empty());

        // the cache then holds every chunk of both reads
        for range in [20 * KIB..23 * KIB, 23 * KIB..25 * KIB] {
            source
                .read(&file, &[range], &source.budget())
                .await
                .unwrap();
        }
    }
}

/// The reads of a chunk within one read count once.
#[tokio::test]
async fn it_counts_a_chunk_once_per_read() {
    let (_dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        max_bytes_per_read: 4 * KIB,
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let budget = source.budget();
    for range in [0..4 * KIB, 1024..3000, 0..4 * KIB] {
        source.read(&file, &[range], &budget).await.unwrap();
    }
    let result = source.read(&file, &[4 * KIB..4 * KIB + 1], &budget).await;
    assert!(
        matches!(result, Err(Error::LimitExceeded { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn it_notices_a_changed_file() {
    let (dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(config());
    let location = location(&server, "a.bin");
    let file = source.open(&location, FETCH).await.unwrap();
    source
        .read(&file, &[5 * KIB..6 * KIB], &source.budget())
        .await
        .unwrap();

    let replaced = content(65 * 1024, 7);
    std::fs::write(dir.path().join("a.bin"), &replaced).unwrap();

    let result = source
        .read(&file, &[10 * KIB..11 * KIB], &source.budget())
        .await;
    assert!(matches!(result, Err(Error::Changed { .. })), "{result:?}");

    let file = source.open(&location, FETCH).await.unwrap();
    assert_eq!(file.size(), 65 * KIB);
    let RangesRead { bytes: read, .. } = source
        .read(&file, &[5 * KIB..6 * KIB], &source.budget())
        .await
        .unwrap();
    assert_eq!(read[0], replaced[5 * 1024..6 * 1024], "not the old chunk");
}

#[tokio::test]
async fn it_keeps_a_shared_download_when_one_reader_is_dropped() {
    let (_dir, server, bytes) = serve(Duration::from_millis(300));
    let source = Arc::new(ByteSource::new(config()));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);

    let read = |source: Arc<ByteSource>, file: OpenFile| {
        tokio::spawn(async move {
            source
                .read(&file, &[7 * KIB..8 * KIB], &source.budget())
                .await
        })
    };
    let dropped = read(source.clone(), file.clone());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let kept = read(source.clone(), file.clone());
    tokio::time::sleep(Duration::from_millis(50)).await;
    dropped.abort();

    let RangesRead { bytes: read, stats } = kept.await.unwrap().unwrap();
    assert_eq!(read[0], bytes[7 * 1024..8 * 1024]);
    assert_eq!(stats.shared_chunks, 1);
    assert_eq!(requests(&server) - before, 1);
}

#[tokio::test]
async fn it_keeps_a_shared_open_when_one_opener_is_dropped() {
    let (_dir, server, _) = serve(Duration::from_millis(300));
    let source = Arc::new(ByteSource::new(config()));
    let location = location(&server, "a.bin");

    let open = |source: Arc<ByteSource>, location: Location| {
        tokio::spawn(async move { source.open(&location, FETCH).await })
    };
    let dropped = open(source.clone(), location.clone());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let kept = open(source.clone(), location);
    tokio::time::sleep(Duration::from_millis(50)).await;
    dropped.abort();

    kept.await.unwrap().unwrap();
    assert_eq!(requests(&server), 1, "the request of the dropped opener");
}

#[tokio::test]
async fn it_keeps_the_cache_within_its_size() {
    let (_dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        cache_size: 8 * KIB,
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    source
        .read(&file, &[0..32 * KIB], &source.budget())
        .await
        .unwrap();
    assert!(source.cached_bytes().await <= 8 * KIB);
}

#[tokio::test]
async fn it_reads_local_files_without_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(10_000, 3);
    let path = dir.path().join("a.bin");
    std::fs::write(&path, &bytes).unwrap();
    let source = ByteSource::new(config());

    let location = Location::parse(path.to_str().unwrap(), StoreOptions::default()).unwrap();
    let file = source.open(&location, FETCH).await.unwrap();
    let RangesRead { bytes: read, .. } = source
        .read(&file, &[100..5000], &source.budget())
        .await
        .unwrap();

    assert_eq!(read[0], bytes[100..5000]);
    assert_eq!(source.cached_bytes().await, 0);

    // rewritten in place: the next open sees it, without waiting for a version check
    std::fs::write(&path, content(20_000, 4)).unwrap();
    let rewritten = source.open(&location, FETCH).await.unwrap();
    assert_ne!(rewritten.version_tag(), file.version_tag());
    assert_eq!(rewritten.size(), 20_000);
}

/// A server that answers every request with `status` and counts the requests.
#[test]
fn it_sends_only_strong_etags_as_if_match() {
    let meta = |e_tag: Option<&str>| object_store::ObjectMeta {
        location: object_store::path::Path::from("a.tif"),
        last_modified: Default::default(),
        size: 10,
        e_tag: e_tag.map(str::to_string),
        version: None,
    };
    let strong = version_of(&meta(Some("\"abc\""))).unchanged;
    assert_eq!(strong.if_match.as_deref(), Some("\"abc\""));
    assert_eq!(strong.if_unmodified_since, None);
    let weak = version_of(&meta(Some("W/\"abc\"")));
    assert_eq!(weak.unchanged.if_match, None);
    assert_eq!(weak.tag, "W/\"abc\"", "it still tells versions apart");
    assert_eq!(version_of(&meta(None)).unchanged.if_match, None);
    assert_ne!(
        version_of(&meta(None)).tag,
        version_of(&meta(None)).tag,
        "without a tag and a time, each look at the file is a version of its own"
    );
    // a server that gave no time: nothing to compare
    assert_eq!(weak.unchanged.if_unmodified_since, None);

    let modified = object_store::ObjectMeta {
        last_modified: "2026-01-02T03:04:05Z".parse().unwrap(),
        ..meta(Some("W/\"abc\""))
    };
    assert_eq!(
        version_of(&modified).unchanged.if_unmodified_since,
        Some(modified.last_modified),
        "without a strong tag, the time is the check"
    );
}

/// A full cache must take what a miss read ahead, or every read of a neighbour is a request.
#[tokio::test]
async fn it_keeps_read_ahead_in_a_full_cache() {
    let (_dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        cache_size: 8 * KIB,
        ..config()
    });
    let ahead = Fetch {
        miss_bytes: 4 * KIB,
        ..FETCH
    };
    let file = source
        .open(&location(&server, "a.bin"), ahead)
        .await
        .unwrap();
    source
        .read(&file, &[0..32 * KIB], &source.budget())
        .await
        .unwrap();
    source.cached_bytes().await;
    source
        .read(&file, &[40 * KIB..41 * KIB], &source.budget())
        .await
        .unwrap();
    source.cached_bytes().await;

    let before = requests(&server);
    source
        .read(&file, &[41 * KIB..44 * KIB], &source.budget())
        .await
        .unwrap();
    assert_eq!(requests(&server), before);
}

/// Opens a file with `config` on a server that answers every request with `status`, and checks
/// that it got `requests` requests.
async fn open_failing(
    status: u16,
    requests: impl httptest::IntoTimes,
    config: ByteSourceConfig,
) -> Result<OpenFile> {
    use httptest::{Expectation, Server, matchers::any, responders::status_code};
    let server = Server::run();
    server.expect(
        Expectation::matching(any())
            .times(requests)
            .respond_with(status_code(status)),
    );
    let options = StoreOptions {
        allow_http: true,
        ..StoreOptions::default()
    };
    let location = Location::parse(&server.url("/a.bin").to_string(), options).unwrap();
    ByteSource::new(config).open(&location, FETCH).await
}

/// A store may repeat in its answer what was sent, e.g. a token: no level of the error's chain
/// shows the answer's body, as a report of the error prints every level.
#[tokio::test]
async fn it_keeps_the_answer_of_a_store_out_of_every_level_of_its_error() {
    use httptest::{Expectation, Server, matchers::any, responders::status_code};
    let server = Server::run();
    server.expect(
        Expectation::matching(any())
            .times(1..)
            .respond_with(status_code(400).body("<Token>secret-marker</Token>")),
    );
    let mut config = config();
    config.retries.max_retry_count = 0;
    let options = StoreOptions {
        allow_http: true,
        ..StoreOptions::default()
    };
    let location = Location::parse(&server.url("/a.bin").to_string(), options).unwrap();
    let error = ByteSource::new(config)
        .open(&location, FETCH)
        .await
        .unwrap_err();

    assert!(matches!(error, Error::Store { .. }), "{error}");
    let mut level: Option<&dyn std::error::Error> = Some(&error);
    while let Some(error) = level {
        assert!(!error.to_string().contains("secret-marker"), "{error}");
        level = error.source();
    }
}

#[tokio::test]
async fn it_does_not_retry_a_missing_file() {
    let result = open_failing(404, 1, config()).await;
    assert!(matches!(result, Err(Error::NotFound { .. })), "{result:?}");
}

/// A server that answers a request for a range with the whole file: the file is one the reader
/// does not support, so that its caller reads it otherwise.
#[tokio::test]
async fn it_leaves_a_server_without_ranges() {
    let result = open_failing(200, 1, config()).await;
    assert!(
        matches!(result, Err(Error::Unsupported { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn it_does_not_retry_a_denied_file() {
    let result = open_failing(403, 1, config()).await;
    assert!(matches!(result, Err(Error::Denied { .. })), "{result:?}");
}

#[tokio::test]
async fn it_retries_server_errors_and_then_fails() {
    // the request and two retries
    let result = open_failing(500, 3, config()).await;
    assert!(matches!(result, Err(Error::Store { .. })), "{result:?}");
    assert_eq!(result.unwrap_err().rate_limit_status(), None);
}

/// A server that answers more than 20 requests per second with HTTP 429: every read gets its
/// bytes, later, and the rate limit is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_waits_out_a_rate_limit() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(64 * 1024, 0);
    std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
    let limit = RateLimit {
        requests: NonZeroU32::new(20).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::new(2).unwrap(),
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let source = Arc::new(ByteSource::new(config()));
    let location = location(&server, "a.bin");
    let rate_limits = source.rate_limits(&location);
    let file = source.open(&location, FETCH).await.unwrap();

    // 16 chunks that are apart, so each is a request of its own
    let reads = (0..16_u64).map(|i| {
        let (source, file) = (source.clone(), file.clone());
        let range = (4 * i + 2) * KIB..(4 * i + 3) * KIB;
        tokio::spawn(async move {
            source
                .read(&file, &[range], &source.budget())
                .await
                .map(|read| read.bytes)
        })
    });
    for (i, read) in futures::future::join_all(reads)
        .await
        .into_iter()
        .enumerate()
    {
        let from = (4 * i + 2) * 1024;
        assert_eq!(
            read.unwrap().unwrap()[0],
            bytes[from..from + 1024],
            "read {i}"
        );
    }
    assert!(
        server.requests_answered_with_429() > 0,
        "the server limited"
    );
    let last = rate_limits.borrow().expect("a rate limit was published");
    assert_eq!(last.http_status, 429);
}

/// A host with a fixed window that says when the next one starts, as CODE-DE: the reads wait for
/// that and go on at once, with the store's own retries on, as a server runs. Pacing by guess would
/// start at 10 s between requests here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_waits_for_the_window_the_host_names() {
    use crate::test_server::FixedWindow;
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(512 * 1024, 0);
    std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
    let window = FixedWindow {
        requests: 20,
        window: Duration::from_secs(2),
    };
    let server = RangeServer::start_with_window(dir.path().into(), Duration::ZERO, window);
    let mut config = config();
    config.retries.max_retry_count = 3;
    config.retries.rate_limit_pause = Duration::from_secs(10);
    let source = Arc::new(ByteSource::new(config));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let started = Instant::now();
    // 50 chunks that are apart, so each is a request of its own: three windows
    let reads = (0..50_u64).map(|i| {
        let (source, file) = (source.clone(), file.clone());
        let range = (8 * i + 2) * KIB..(8 * i + 3) * KIB;
        tokio::spawn(async move {
            source
                .read(&file, &[range], &source.budget())
                .await
                .map(|read| read.bytes)
        })
    });
    for (i, read) in futures::future::join_all(reads)
        .await
        .into_iter()
        .enumerate()
    {
        let from = (8 * i + 2) * 1024;
        assert_eq!(
            read.unwrap().unwrap()[0],
            bytes[from..from + 1024],
            "read {i}"
        );
    }
    let took = started.elapsed();
    let rejected = server.requests_answered_with_429();
    // the third window starts at 4 s
    assert!(
        took < Duration::from_secs(6),
        "{took:?}, {rejected} rejected"
    );
    // only the requests under way when a window closes; the store's retries send none
    assert!(rejected <= 2 * 8, "{took:?}, {rejected} rejected");
}

/// A request that waits for its turn at a rate limited host holds no byte budget: else it would
/// wait for a connection that requests hold which wait for the budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_holds_no_byte_budget_while_it_waits_for_a_connection() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(64 * 1024, 0);
    std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
    let limit = RateLimit {
        requests: NonZeroU32::new(20).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::new(2).unwrap(),
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    // the budget of one request, and fewer connections than requests
    let source = Arc::new(ByteSource::new(ByteSourceConfig {
        max_bytes_in_flight: std::num::NonZeroU64::new(KIB).unwrap(),
        connections_per_host: NonZeroUsize::new(2).unwrap(),
        // no retries in the store: each rate limit is paced
        retries: Retries {
            max_retry_count: 0,
            ..config().retries
        },
        ..config()
    }));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();

    let reads = (0..12_u64).map(|i| {
        let (source, file) = (source.clone(), file.clone());
        let range = (4 * i + 2) * KIB..(4 * i + 3) * KIB;
        tokio::spawn(async move {
            source
                .read(&file, &[range], &source.budget())
                .await
                .map(|read| read.bytes)
        })
    });
    let all = tokio::time::timeout(Duration::from_secs(8), futures::future::join_all(reads))
        .await
        .expect("the reads end");
    for (i, read) in all.into_iter().enumerate() {
        let from = (4 * i + 2) * 1024;
        assert_eq!(read.unwrap().unwrap()[0], bytes[from..from + 1024]);
    }
    assert!(server.requests_answered_with_429() > 0);
}

/// Once a host rate limits, its requests are paced: sent one after the other with a pause
/// between, not all again at once. The host then rejects few of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_paces_the_requests_of_a_rate_limited_host() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), content(256 * 1024, 0)).unwrap();
    let limit = RateLimit {
        requests: NonZeroU32::new(20).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::new(2).unwrap(),
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let mut config = config();
    // without the store's own retries, so that each rejected request is one of the source
    config.retries.max_retry_count = 0;
    let source = Arc::new(ByteSource::new(config));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();

    // 60 chunks that are apart, so each is a request of its own: 3 seconds at the host's rate
    let reads = (0..60_u64).map(|i| {
        let (source, file) = (source.clone(), file.clone());
        let range = (4 * i + 2) * KIB..(4 * i + 3) * KIB;
        tokio::spawn(async move {
            source
                .read(&file, &[range], &source.budget())
                .await
                .map(|_| ())
        })
    });
    for read in futures::future::join_all(reads).await {
        read.unwrap().unwrap();
    }
    let rejected = server.requests_answered_with_429();
    assert!(rejected > 0, "the host limited");
    assert!(rejected <= 30, "{rejected} of 60 requests were rejected");
}

/// `reads` reads of one KiB each that are apart, so each is a request of its own, from a file at
/// a host that allows `per_second` requests in bursts of 2. Returns the time they took and the
/// requests the host rejected.
async fn paced_reads(per_second: u32, reads: u64) -> (Duration, u64) {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), content(1024 * 1024, 0)).unwrap();
    let limit = RateLimit {
        requests: NonZeroU32::new(per_second).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::new(2).unwrap(),
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let mut config = config();
    // without the store's own retries, so that each rejected request is one of the source
    config.retries.max_retry_count = 0;
    config.retries.rate_limit_timeout = Duration::from_secs(120);
    let source = Arc::new(ByteSource::new(config));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let started = Instant::now();
    let all = (0..reads).map(|i| {
        let (source, file) = (source.clone(), file.clone());
        let range = (4 * i + 2) * KIB..(4 * i + 3) * KIB;
        tokio::spawn(async move {
            source
                .read(&file, &[range], &source.budget())
                .await
                .map(|_| ())
        })
    });
    for read in futures::future::join_all(all).await {
        read.unwrap().unwrap();
    }
    (started.elapsed(), server.requests_answered_with_429())
}

/// A host slower than the first pause: the requests that wait are slowed down with it, and do
/// not all go out at the first pause to be rejected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_slows_the_waiting_requests_down_to_a_slow_host() {
    // 8 s at the host's rate
    let (took, rejected) = paced_reads(5, 40).await;
    assert!(
        took < Duration::from_secs(12),
        "{took:?}, {rejected} rejected"
    );
}

/// A host faster than the first pause: the requests that wait are sped up with it, and do not
/// keep the first pause the host asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_speeds_the_waiting_requests_up_to_a_fast_host() {
    // 2 s at the host's rate
    let (took, rejected) = paced_reads(100, 200).await;
    assert!(
        took < Duration::from_secs(6),
        "{took:?}, {rejected} rejected"
    );
}

/// The downloads of reads that were dropped while they waited for their turn take no turn: a
/// read after them is sent at the next turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_sends_a_read_before_the_downloads_of_dropped_reads() {
    let (_dir, server, _bytes) = serve(Duration::ZERO);
    let mut config = config();
    config.retries.rate_limit_pause = Duration::from_millis(300);
    let source = Arc::new(ByteSource::new(config));
    let location = location(&server, "a.bin");
    let file = source.open(&location, FETCH).await.unwrap();
    let before = requests(&server);
    source.host(&location).limit_for_tests();

    let dropped: Vec<_> = (0..5_u64)
        .map(|i| {
            let (source, file) = (source.clone(), file.clone());
            let range = (4 * i + 2) * KIB..(4 * i + 3) * KIB;
            tokio::spawn(async move {
                source
                    .read(&file, &[range], &source.budget())
                    .await
                    .map(|_| ())
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(30)).await;
    for read in dropped {
        read.abort();
    }
    let started = Instant::now();
    source
        .read(&file, &[40 * KIB..41 * KIB], &source.budget())
        .await
        .unwrap();
    let took = started.elapsed();
    assert!(took < Duration::from_millis(900), "{took:?}");
    assert_eq!(
        requests(&server) - before,
        1,
        "only the live read's request"
    );
}

/// A download that was rate limited and whose read was then dropped takes no turn for its retry:
/// a read after it is sent at that turn, and the dropped download sends nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_takes_no_turn_for_a_download_nobody_waits_for_after_a_rate_limit() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), content(64 * 1024, 0)).unwrap();
    // one request at once, the next one 50 ms later: the open takes it, the first read is limited
    let limit = RateLimit {
        requests: NonZeroU32::new(20).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::MIN,
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let mut config = config();
    config.retries.max_retry_count = 0;
    config.retries.rate_limit_pause = Duration::from_millis(300);
    let source = Arc::new(ByteSource::new(config));
    let location = location(&server, "a.bin");
    let mut rate_limits = source.rate_limits(&location);
    let file = source.open(&location, FETCH).await.unwrap();

    let dropped = {
        let (source, file) = (source.clone(), file.clone());
        tokio::spawn(async move {
            source
                .read(&file, &[2 * KIB..3 * KIB], &source.budget())
                .await
                .map(|_| ())
        })
    };
    // the read was limited, and waits for its next turn
    rate_limits.changed().await.unwrap();
    assert_eq!(server.requests_answered_with_429(), 1);
    dropped.abort();
    let sent = || server.gets() + server.requests_answered_with_429();
    let before = sent();
    let started = Instant::now();
    source
        .read(&file, &[40 * KIB..41 * KIB], &source.budget())
        .await
        .unwrap();
    let took = started.elapsed();
    // its turn comes 300 ms after the rate limit, the dropped download's turn would take one more
    assert!(took < Duration::from_millis(450), "{took:?}");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(sent() - before, 1, "only the live read's request");
}

/// An open whose caller was dropped while it waited for its turn at a paced host takes none: an
/// open of another file after it is sent at that turn, and the dropped one sends nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_takes_no_turn_for_an_open_nobody_waits_for() {
    let (dir, server, _bytes) = serve(Duration::ZERO);
    for file in ["b.bin", "c.bin"] {
        std::fs::write(dir.path().join(file), content(64 * 1024, 1)).unwrap();
    }
    let mut config = config();
    config.retries.rate_limit_pause = Duration::from_millis(300);
    let source = Arc::new(ByteSource::new(config));
    source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);
    source.host(&location(&server, "a.bin")).limit_for_tests();

    let dropped = {
        let (source, location) = (source.clone(), location(&server, "b.bin"));
        tokio::spawn(async move { source.open(&location, FETCH).await.map(|_| ()) })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    dropped.abort();
    let started = Instant::now();
    source
        .open(&location(&server, "c.bin"), FETCH)
        .await
        .unwrap();
    let took = started.elapsed();
    // its turn comes 300 ms after the rate limit, the dropped open's turn would take one more
    assert!(took < Duration::from_millis(450), "{took:?}");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        requests(&server) - before,
        1,
        "only the live open's request"
    );
    assert!(source.open_waiters.is_empty());
}

/// A caller that joins the open of a file whose first caller was just dropped gets the file: also
/// when it comes as the request is given up for nobody waiting, at its turn or at its retry after
/// a rate limit. Rounds that start the caller around that moment, a little earlier or later each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_opens_a_file_for_a_caller_that_joins_an_abandoned_open() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    const PAUSE: Duration = Duration::from_millis(10);
    const ROUNDS: u32 = 150;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), content(64 * 1024, 0)).unwrap();
    std::fs::write(dir.path().join("b.bin"), content(64 * 1024, 1)).unwrap();
    // one request at once and the next one a pause later: `b` right after `a` is limited
    let limit = RateLimit {
        requests: NonZeroU32::new(100).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::MIN,
    };
    let limited = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let paced = RangeServer::start(dir.path().into(), Duration::ZERO);
    for (server, rate_limited) in [(&paced, false), (&limited, true)] {
        for round in 0..ROUNDS {
            // a new source for each round, so that each starts with the same pace and no cache
            let mut config = config();
            config.retries.max_retry_count = 0;
            config.retries.rate_limit_pause = PAUSE;
            let source = Arc::new(ByteSource::new(config));
            let b = location(server, "b.bin");
            let mut rate_limits = source.rate_limits(&b);
            let open = |source: Arc<ByteSource>, location: Location| {
                tokio::spawn(async move { source.open(&location, FETCH).await.map(|_| ()) })
            };
            source
                .open(&location(server, "a.bin"), FETCH)
                .await
                .unwrap();
            let before = server.gets();
            if !rate_limited {
                source.host(&b).limit_for_tests();
            }
            let paused = std::time::Instant::now();
            let dropped = open(source.clone(), b.clone());
            if rate_limited {
                // on a slow machine, `b` may come after the next free request and not be limited
                let _ =
                    tokio::time::timeout(Duration::from_millis(100), rate_limits.changed()).await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            dropped.abort();
            // from 2 ms before the dropped open's turn after `PAUSE` to 2 ms after it, finer than tokio's
            // timer
            let at = Duration::from_millis(8) + Duration::from_millis(4) * round / ROUNDS;
            std::thread::sleep(at.saturating_sub(paused.elapsed()));
            let joined = open(source.clone(), b.clone()).await.unwrap();
            assert!(
                joined.is_ok(),
                "round {round}, rate limited {rate_limited}: {joined:?}"
            );
            let gets = server.gets() - before;
            assert!(
                gets <= 1,
                "round {round}, rate limited {rate_limited}: {gets} requests"
            );
            assert!(source.open_waiters.is_empty(), "round {round}");
        }
    }
    assert!(limited.requests_answered_with_429() > 0, "the host limited");
}

/// A rate limited open whose caller is dropped during the pause sends its retry for a caller that
/// comes meanwhile, which gets the file and not the rate limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_retries_a_rate_limited_open_for_a_caller_that_comes_during_the_pause() {
    use crate::test_server::RateLimit;
    use std::num::NonZeroU32;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), content(64 * 1024, 0)).unwrap();
    std::fs::write(dir.path().join("b.bin"), content(64 * 1024, 1)).unwrap();
    // one request at once, the next one 50 ms later: the open of `a` takes it, `b` is limited
    let limit = RateLimit {
        requests: NonZeroU32::new(20).unwrap(),
        per: Duration::from_secs(1),
        burst: NonZeroU32::MIN,
    };
    let server = RangeServer::start_rate_limited(dir.path().into(), Duration::ZERO, limit);
    let mut config = config();
    config.retries.max_retry_count = 0;
    config.retries.rate_limit_pause = Duration::from_millis(300);
    let source = Arc::new(ByteSource::new(config));
    let mut rate_limits = source.rate_limits(&location(&server, "a.bin"));
    source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();

    let dropped = {
        let (source, location) = (source.clone(), location(&server, "b.bin"));
        tokio::spawn(async move { source.open(&location, FETCH).await.map(|_| ()) })
    };
    // the open was limited, and waits for its next turn
    rate_limits.changed().await.unwrap();
    assert_eq!(server.requests_answered_with_429(), 1);
    dropped.abort();
    source
        .open(&location(&server, "b.bin"), FETCH)
        .await
        .unwrap();
    assert_eq!(server.gets(), 2, "the open of `a` and the retry of `b`");
    assert!(source.open_waiters.is_empty());
}

/// `file` at `server` with the access key `key`, which tells the pacing of datasets apart. A web
/// server takes no keys; they only name who the requests are made as.
fn location_as(server: &RangeServer, file: &str, key: &str) -> Location {
    Location::parse(
        &server.url(file),
        StoreOptions {
            allow_http: true,
            access_key_id: Some(key.to_owned()),
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

/// The time a read with the key `two` takes right after a rate limit of the key `one` of the same
/// endpoint, with a pause of a second.
async fn read_after_a_rate_limit_of_another_key(pace_per: PacePer) -> Duration {
    let (_dir, server, _) = serve(Duration::ZERO);
    let mut config = config();
    config.retries.rate_limit_pause = Duration::from_secs(1);
    config.pace_per = pace_per;
    let source = ByteSource::new(config);
    let one = location_as(&server, "a.bin", "one");
    source.open(&one, FETCH).await.unwrap();
    let file = source
        .open(&location_as(&server, "a.bin", "two"), FETCH)
        .await
        .unwrap();
    source.host(&one).limit_for_tests();
    let started = Instant::now();
    source
        .read(&file, &[40 * KIB..41 * KIB], &source.budget())
        .await
        .unwrap();
    started.elapsed()
}

/// A rate limit of one access key paces only the requests made with it: a read with another key
/// of the same endpoint is sent at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_paces_the_requests_of_one_key_without_slowing_another() {
    let took = read_after_a_rate_limit_of_another_key(PacePer::Credentials).await;
    assert!(took < Duration::from_millis(500), "{took:?}");
}

/// Paced per endpoint, a rate limit of one key paces the requests of all keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_paces_all_keys_of_an_endpoint_together_when_set_so() {
    let took = read_after_a_rate_limit_of_another_key(PacePer::Endpoint).await;
    assert!(took >= Duration::from_millis(900), "{took:?}");
}

/// The keys of an endpoint share its connections, whichever way they are paced.
#[tokio::test]
async fn it_shares_the_connection_limit_of_an_endpoint_between_keys() {
    let (_dir, server, _) = serve(Duration::from_millis(200));
    let source = ByteSource::new(ByteSourceConfig {
        connections_per_host: NonZeroUsize::new(2).unwrap(),
        ..config()
    });
    let mut files = Vec::new();
    for key in ["one", "two"] {
        let location = location_as(&server, "a.bin", key);
        files.push(source.open(&location, FETCH).await.unwrap());
    }
    server.reset();
    // two requests of each key at once
    let reads = files.iter().flat_map(|file| {
        let source = &source;
        (1..=2_u64).map(move |i| async move {
            source
                .read(file, &[i * 8 * KIB..i * 8 * KIB + 100], &source.budget())
                .await
        })
    });
    for read in futures::future::join_all(reads).await {
        read.unwrap();
    }
    assert_eq!(requests(&server), 4);
    assert_eq!(server.peak_concurrent_requests(), 2);
}

/// A host without requests for its idle time is forgotten, with its connections and stores. The
/// caches go by the real clock: the idle time is long enough that a busy machine does not end it
/// before the first check, and the test waits for the forgetting instead of a fixed time.
#[tokio::test]
async fn it_forgets_hosts_that_were_idle() {
    let (_dir, server, _) = serve(Duration::ZERO);
    let source = ByteSource::new(ByteSourceConfig {
        idle_host: Duration::from_secs(2),
        ..config()
    });
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    source
        .read(&file, &[8 * KIB..9 * KIB], &source.budget())
        .await
        .unwrap();
    assert_eq!(source.known_hosts(), (1, 1, 1));
    let deadline = Instant::now() + Duration::from_secs(60);
    while source.known_hosts() != (0, 0, 0) {
        assert!(Instant::now() < deadline, "{:?}", source.known_hosts());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A request that stays rate limited fails once its time is over, as a rate limit. This also
/// pins the text of `object_store`'s errors that [`Error::rate_limit_status`] reads.
#[tokio::test]
async fn it_gives_up_on_a_rate_limit_after_its_time() {
    for status in [429, 503] {
        let mut config = config();
        config.retries.max_retry_count = 0;
        config.retries.rate_limit_timeout = Duration::from_millis(200);
        let started = Instant::now();
        let error = open_failing(status, 1.., config).await.unwrap_err();
        assert_eq!(error.rate_limit_status(), Some(status), "{error}");
        assert!(started.elapsed() >= Duration::from_millis(100), "it paused");
    }
}

/// Reads that start at the same moment on several threads, as the tiles of one query do: each
/// round, 16 reads of different chunks of one fetch block, which one request must serve.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn it_downloads_a_block_once_for_reads_that_start_together() {
    const BLOCK: u64 = 16 * KIB;
    let dir = tempfile::tempdir().unwrap();
    let bytes = content(1024 * 1024, 7);
    std::fs::write(dir.path().join("b.bin"), &bytes).unwrap();
    let server = RangeServer::start(dir.path().into(), Duration::from_millis(20));
    let source = Arc::new(ByteSource::new(config()));
    let fetch = Fetch {
        open_bytes: std::num::NonZeroU64::new(KIB).unwrap(),
        miss_bytes: BLOCK,
    };
    let file = source
        .open(&location(&server, "b.bin"), fetch)
        .await
        .unwrap();
    let before = requests(&server);

    let rounds = 1..41;
    for block in rounds.clone() {
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let reads: Vec<_> = (0..16)
            .map(|chunk| {
                let (source, file, barrier) = (source.clone(), file.clone(), barrier.clone());
                let range = block * BLOCK + chunk * KIB..block * BLOCK + (chunk + 1) * KIB;
                tokio::spawn(async move {
                    barrier.wait().await;
                    (
                        range.clone(),
                        source.read(&file, &[range], &source.budget()).await,
                    )
                })
            })
            .collect();
        for read in reads {
            let (range, result) = read.await.unwrap();
            assert_eq!(
                result.unwrap().bytes[0],
                bytes[to_usize(range.start)..to_usize(range.end)]
            );
        }
    }
    assert_eq!(requests(&server) - before, rounds.end - rounds.start);
}

/// With every connection busy, a download waits; reads of neighbouring chunks join it and it
/// becomes one request. A read of chunks further away gets its own.
#[tokio::test]
async fn it_joins_neighbouring_reads_while_they_wait_for_a_connection() {
    let (_dir, server, bytes) = serve(Duration::from_millis(200));
    let source = Arc::new(ByteSource::new(ByteSourceConfig {
        connections_per_host: NonZeroUsize::new(1).unwrap(),
        ..config()
    }));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);

    let read = |chunk: u64| {
        let (source, file) = (source.clone(), file.clone());
        tokio::spawn(async move {
            let range = chunk * KIB..(chunk + 1) * KIB;
            (
                range.clone(),
                source.read(&file, &[range], &source.budget()).await,
            )
        })
    };
    // the first takes the connection; 20, 21 and 19 wait and become one request, 40 another
    let mut reads = Vec::new();
    for chunk in [10, 20, 21, 19, 40] {
        reads.push(read(chunk));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut all = ReadStats::default();
    for read in reads {
        let (range, result) = read.await.unwrap();
        let RangesRead { bytes: read, stats } = result.unwrap();
        assert_eq!(read[0], bytes[to_usize(range.start)..to_usize(range.end)]);
        all += stats;
    }
    assert_eq!(requests(&server) - before, 3);
    assert_eq!(all.requests, 3);
    // 21 and 19 joined the request of 20: their bytes are not bytes of a request of their own
    assert_eq!((all.joined_requests, all.joined_bytes), (2, 2 * KIB));
    assert_eq!(all.bytes, 3 * KIB);
    assert_eq!(
        server.totals().1,
        (1 + 1 + 3 + 1) * KIB,
        "the open and three requests"
    );
}

/// A read that is dropped after its request was sent leaves the bytes in the cache; one that is
/// dropped while it waits for a connection sends no request.
#[tokio::test]
async fn it_finishes_a_sent_download_and_drops_a_waiting_one_without_readers() {
    let (_dir, server, bytes) = serve(Duration::from_millis(200));
    let source = Arc::new(ByteSource::new(ByteSourceConfig {
        connections_per_host: NonZeroUsize::new(1).unwrap(),
        ..config()
    }));
    let file = source
        .open(&location(&server, "a.bin"), FETCH)
        .await
        .unwrap();
    let before = requests(&server);

    let read = |chunk: u64| {
        let (source, file) = (source.clone(), file.clone());
        tokio::spawn(async move {
            source
                .read(&file, &[chunk * KIB..(chunk + 1) * KIB], &source.budget())
                .await
        })
    };
    let sent = read(7);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let waiting = read(30);
    tokio::time::sleep(Duration::from_millis(50)).await;
    sent.abort();
    waiting.abort();
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        requests(&server) - before,
        1,
        "only the request that was sent"
    );

    let RangesRead { bytes: read, stats } = source
        .read(&file, &[7 * KIB..8 * KIB], &source.budget())
        .await
        .unwrap();
    assert_eq!(read[0], bytes[7 * 1024..8 * 1024]);
    assert_eq!((stats.requests, stats.cached_chunks), (0, 1));
    assert!(
        source.in_flight.is_empty(),
        "nothing is left of the downloads"
    );
}

/// A file read ahead within a bound widens a miss inside it only; a miss outside it is fetched
/// without widening; a file without a bound widens to the aligned fetch size.
#[tokio::test]
async fn it_reads_ahead_only_within_the_bound_of_a_read() {
    let (_dir, server, bytes) = serve(Duration::ZERO);
    let fetch = Fetch {
        open_bytes: std::num::NonZeroU64::new(KIB).unwrap(),
        miss_bytes: 16 * KIB,
    };
    let read = |bounded: bool, range: Range<u64>| {
        let location = location(&server, "a.bin");
        let bytes = &bytes;
        async move {
            // a source of its own, so that nothing is cached
            let source = ByteSource::new(config());
            let file = source.open(&location, fetch).await.unwrap();
            let file = if bounded {
                file.reading_ahead_within(20 * KIB..30 * KIB)
            } else {
                file
            };
            let RangesRead { bytes: read, stats } = source
                .read(&file, std::slice::from_ref(&range), &source.budget())
                .await
                .unwrap();
            assert_eq!(read[0], bytes[to_usize(range.start)..to_usize(range.end)]);
            (stats.requests, stats.bytes)
        }
    };
    assert_eq!(
        read(false, 24 * KIB..25 * KIB).await,
        (1, 16 * KIB),
        "aligned window"
    );
    assert_eq!(
        read(true, 24 * KIB..25 * KIB).await,
        (1, 10 * KIB),
        "the bound"
    );
    assert_eq!(
        read(true, 40 * KIB..41 * KIB).await,
        (1, KIB),
        "outside the bound"
    );
    assert_eq!(
        read(true, 29 * KIB..31 * KIB).await,
        (1, 11 * KIB),
        "across its end"
    );
}

#[tokio::test]
async fn it_refuses_an_answer_of_another_length_than_asked_for() {
    use super::super::download::body;
    use object_store::{Attributes, GetResult, GetResultPayload, ObjectMeta};

    let location = Location::parse("https://example.org/a", StoreOptions::default()).unwrap();
    // an answer of two parts of 3 bytes
    let answer = || GetResult {
        payload: GetResultPayload::Stream(Box::pin(futures::stream::iter([
            Ok(Bytes::from_static(b"abc")),
            Ok(Bytes::from_static(b"def")),
        ]))),
        meta: ObjectMeta {
            location: "a".into(),
            last_modified: Default::default(),
            size: 6,
            e_tag: None,
            version: None,
        },
        range: 0..6,
        attributes: Attributes::default(),
        extensions: Default::default(),
    };
    assert_eq!(body(answer(), 6, &location).await.unwrap(), "abcdef");
    for expected in [5, 7] {
        let result = body(answer(), expected, &location).await;
        assert!(matches!(result, Err(Error::Transient { .. })), "{result:?}");
    }
}

/// Without keys, the S3 client would sign with what it finds on the machine.
#[tokio::test]
async fn it_refuses_s3_without_keys_and_without_unsigned_requests() {
    let source = ByteSource::new(config());
    let location = Location::parse("s3://bucket/a.tif", StoreOptions::default()).unwrap();
    let result = source.open(&location, FETCH).await;
    assert!(
        matches!(result, Err(Error::InvalidLocation { .. })),
        "{result:?}"
    );
}

/// The status of an answer is the first one in the error's text; the answer's body follows it.
#[test]
fn it_takes_the_status_of_a_rate_limit_and_not_one_in_the_body() {
    let error = |text: &str| {
        let source = object_store::Error::Generic {
            store: "HTTP",
            source: text.to_string().into(),
        };
        Error::from_store(
            &Location::parse("https://example.org/a", StoreOptions::default()).unwrap(),
            source,
        )
    };
    let status = |text: &str| error(text).rate_limit_status();
    assert_eq!(
        status("Server returned non-2xx status code: 429: slow down"),
        Some(429)
    );
    assert_eq!(status("non-2xx status code: 503: "), Some(503));
    assert_eq!(
        status("non-2xx status code: 500: upstream said status code: 429"),
        None
    );
    assert_eq!(status("timed out"), None);
    let shown = error("non-2xx status code: 400: <Token>secret</Token>").to_string();
    assert!(shown.ends_with("status code: 400"), "{shown}");
}

/// GDAL takes `AWS_S3_ENDPOINT` with or without a `/` at its end: path-style requests reach the
/// same object either way.
#[tokio::test]
async fn it_reads_s3_by_path_with_and_without_a_slash_after_the_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("bucket")).unwrap();
    let bytes = content(4 * 1024, 5);
    std::fs::write(dir.path().join("bucket/a.bin"), &bytes).unwrap();
    // unsigned requests only
    let server = RangeServer::start_s3(dir.path().into(), None);
    let with_slash = server.url("");
    let without = with_slash.trim_end_matches('/').to_string();
    for endpoint in [without, with_slash] {
        let options = StoreOptions {
            endpoint: Some(endpoint.clone()),
            region: Some("eu-central-1".to_string()),
            skip_signature: true,
            allow_http: true,
            ..StoreOptions::default()
        };
        let location = Location::parse("s3://bucket/a.bin", options).unwrap();
        let source = ByteSource::new(config());
        let file = source
            .open(&location, FETCH)
            .await
            .unwrap_or_else(|e| panic!("{endpoint}: {e}"));
        let RangesRead { bytes: read, .. } = source
            .read(&file, &[100..3000], &source.budget())
            .await
            .unwrap_or_else(|e| panic!("{endpoint}: {e}"));
        assert_eq!(read[0], bytes[100..3000], "{endpoint}");
    }
}
