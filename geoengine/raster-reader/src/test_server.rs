//! A local HTTP server for `/vsicurl/` that answers `HEAD` and `GET` with `Range: bytes=a-b` from
//! the files below one directory. It counts requests and bytes per path and can wait a fixed time
//! before each answer, so that local files behave like an object store. It also records the most
//! requests it served at the same time, to check connection limits. Answers carry an `ETag` from the
//! file's size and modification time, and `If-Match` is honoured, as an object store does. With a
//! [`RateLimit`] or a [`FixedWindow`], it answers requests beyond it with HTTP 429, like an object
//! store under load. It can answer a number of `GET`s with HTTP 500, like a store that fails for a
//! while.
//!
//! As S3 ([`RangeServer::start_s3`]), it serves `/<bucket>/<key>` in path style as the file
//! `<bucket>/<key>` below its directory, and answers only requests signed by one key id for one
//! region, or only unsigned ones. It checks that a signature is there, not the signature itself,
//! which would need the secret. Errors come as S3 sends them, with an XML body.

#![allow(
    clippy::missing_panics_doc,
    clippy::print_stdout,
    reason = "a helper of tests and benches: it panics where a test would, and a bench prints the coverage"
)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
/// What the server was asked for one path.
pub struct PathCounters {
    /// requests, `HEAD` included
    pub requests: AtomicU64,
    /// `GET` requests
    pub gets: AtomicU64,
    /// bytes sent
    pub bytes: AtomicU64,
    /// the first and last byte of each range sent
    pub ranges: Mutex<Vec<(u64, u64)>>,
}

/// A local HTTP server of the files of one directory, see the module.
pub struct RangeServer {
    port: u16,
    counters: Arc<Mutex<HashMap<String, Arc<PathCounters>>>>,
    concurrency: Arc<Concurrency>,
    limiter: Option<Arc<Limiter>>,
    failing: Arc<Failing>,
}

/// Who signs the requests to an S3 server: the key id and the region of the signature, or `None`
/// for unsigned requests.
pub type Signer = Option<(String, String)>;

/// The `GET`s still to answer with HTTP 500, and those answered so since the last reset.
#[derive(Default)]
struct Failing {
    left: AtomicU64,
    answered: AtomicU64,
}

impl Failing {
    /// Whether this request is answered with HTTP 500.
    fn take(&self) -> bool {
        let taken = self
            .left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if taken {
            self.answered.fetch_add(1, Ordering::SeqCst);
        }
        taken
    }
}

/// Requests being answered now, and the most at once since the last reset.
#[derive(Default)]
struct Concurrency {
    active: AtomicU64,
    peak: AtomicU64,
}

/// Counts one request as active while it lives.
struct Active<'a>(&'a Concurrency);

impl<'a> Active<'a> {
    fn new(concurrency: &'a Concurrency) -> Self {
        let now = concurrency.active.fetch_add(1, Ordering::SeqCst) + 1;
        concurrency.peak.fetch_max(now, Ordering::SeqCst);
        Self(concurrency)
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The requests a server answers at most: `requests` per `per` on average, and `burst` at once
/// after a pause. It answers the others with HTTP 429.
#[derive(Debug, Clone, Copy)]
pub struct RateLimit {
    /// requests answered per `per` on average
    pub requests: NonZeroU32,
    /// the time `requests` counts in
    pub per: Duration,
    /// requests answered at once after a pause
    pub burst: NonZeroU32,
}

impl RateLimit {
    /// The average time between two requests that the server answers.
    fn interval(&self) -> Duration {
        self.per / self.requests.get()
    }

    /// The time in which a server that answered no request may answer `burst` requests again.
    pub fn refill_time(&self) -> Duration {
        self.interval() * self.burst.get()
    }
}

/// A fixed window, as CODE-DE limits its S3 requests: at most `requests` in each `window`, counted
/// from the server's start. Its 429 answers say in `x-ratelimit-reset` the whole seconds until the
/// next window, as CODE-DE's do.
#[derive(Debug, Clone, Copy)]
pub struct FixedWindow {
    pub requests: u32,
    pub window: Duration,
}

/// The [`RateLimit`] of a server, shared by all its connections, as a generic cell rate
/// algorithm: lock-free, and without fractions of requests. Or its [`FixedWindow`], with the
/// window's number and the requests answered in it.
struct Limiter {
    limit: Option<RateLimit>,
    window: Option<(FixedWindow, Mutex<(u128, u32)>)>,
    /// The origin of `theoretical_arrival`.
    started: Instant,
    /// When, in nanoseconds since `started`, the server would be done with the requests it
    /// answered if they had come exactly one `interval` apart. A request is answered if this
    /// is at most `burst - 1` intervals ahead of now, so that a server that answered nothing for
    /// a while answers `burst` requests at once.
    theoretical_arrival: AtomicU64,
    /// The requests that the server answered with HTTP 429 since the last reset.
    requests_answered_with_429: AtomicU64,
}

impl Limiter {
    fn new(limit: Option<RateLimit>, window: Option<FixedWindow>) -> Self {
        Self {
            limit,
            window: window.map(|window| (window, Mutex::new((0, 0)))),
            started: Instant::now(),
            theoretical_arrival: AtomicU64::new(0),
            requests_answered_with_429: AtomicU64::new(0),
        }
    }

    /// Whether the server answers a request now; if not, the seconds it says to wait, if any.
    fn admit(&self) -> Result<(), Option<u64>> {
        let admitted = match (&self.limit, &self.window) {
            (Some(limit), _) => self.admit_rate(limit).then_some(()).ok_or(None),
            (None, Some((window, used))) => {
                let elapsed = self.started.elapsed();
                let slot = elapsed.as_nanos() / window.window.as_nanos();
                let mut used = used.lock().expect("window lock");
                if used.0 != slot {
                    *used = (slot, 0);
                }
                if used.1 < window.requests {
                    used.1 += 1;
                    Ok(())
                } else {
                    let end = window.window.as_secs_f64() * (slot + 1) as f64;
                    Err(Some((end - elapsed.as_secs_f64()).ceil() as u64))
                }
            }
            (None, None) => Ok(()),
        };
        if admitted.is_err() {
            self.requests_answered_with_429
                .fetch_add(1, Ordering::Relaxed);
        }
        admitted
    }

    fn admit_rate(&self, limit: &RateLimit) -> bool {
        let nanos = |duration: Duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let interval = nanos(limit.interval());
        let tolerance = interval.saturating_mul(u64::from(limit.burst.get() - 1));
        let now = nanos(self.started.elapsed());
        let mut arrival = self.theoretical_arrival.load(Ordering::Relaxed);
        loop {
            let from = arrival.max(now);
            if from - now > tolerance {
                return false;
            }
            match self.theoretical_arrival.compare_exchange_weak(
                arrival,
                from.saturating_add(interval),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(current) => arrival = current,
            }
        }
    }
}

impl RangeServer {
    /// Serves the files of `root` on a free local port, waiting `latency` before each answer.
    pub fn start(root: PathBuf, latency: Duration) -> Self {
        Self::start_with_limit(root, latency, None, None)
    }

    /// Serves the files of `root` as S3, see the module, to requests signed by `signer` only.
    pub fn start_s3(root: PathBuf, signer: Signer) -> Self {
        Self::start_with_limit(root, Duration::ZERO, None, Some(signer))
    }

    /// [`Self::start`] that answers the requests beyond `limit` with HTTP 429.
    pub fn start_rate_limited(root: PathBuf, latency: Duration, limit: RateLimit) -> Self {
        Self::start_with_limit(root, latency, Some(Limiter::new(Some(limit), None)), None)
    }

    /// [`Self::start`] that answers the requests beyond `window` with HTTP 429 and says when the
    /// next window starts.
    pub fn start_with_window(root: PathBuf, latency: Duration, window: FixedWindow) -> Self {
        Self::start_with_limit(root, latency, Some(Limiter::new(None, Some(window))), None)
    }

    fn start_with_limit(
        root: PathBuf,
        latency: Duration,
        limiter: Option<Limiter>,
        s3: Option<Signer>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free local port");
        let port = listener.local_addr().expect("a bound address").port();
        let counters: Arc<Mutex<HashMap<String, Arc<PathCounters>>>> = Arc::default();
        let concurrency: Arc<Concurrency> = Arc::default();

        let server_counters = counters.clone();
        let server_concurrency = concurrency.clone();
        let limiter = limiter.map(Arc::new);
        let server_limiter = limiter.clone();
        let failing: Arc<Failing> = Arc::default();
        let server_failing = failing.clone();
        let s3 = s3.map(Arc::new);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let root = root.clone();
                let counters = server_counters.clone();
                let concurrency = server_concurrency.clone();
                let limiter = server_limiter.clone();
                let failing = server_failing.clone();
                let s3 = s3.clone();
                std::thread::spawn(move || {
                    // a broken connection only ends this connection
                    let _ = serve_connection(
                        stream,
                        &root,
                        &counters,
                        &concurrency,
                        latency,
                        limiter.as_deref(),
                        &failing,
                        s3.as_deref(),
                    );
                });
            }
        });

        Self {
            port,
            counters,
            concurrency,
            limiter,
            failing,
        }
    }

    /// Answers the next `gets` `GET` requests, of any path, with HTTP 500.
    pub fn fail_next_gets(&self, gets: u64) {
        self.failing.left.store(gets, Ordering::SeqCst);
    }

    /// The requests answered with HTTP 500 since the last reset.
    pub fn requests_answered_with_500(&self) -> u64 {
        self.failing.answered.load(Ordering::SeqCst)
    }

    /// The HTTP URL of a file below the served directory (a path relative to it), for clients
    /// other than GDAL.
    pub fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}/{path}", self.port)
    }

    /// The most requests answered at the same time since the start or the last reset.
    pub fn peak_concurrent_requests(&self) -> u64 {
        self.concurrency.peak.load(Ordering::SeqCst)
    }

    /// The requests answered with HTTP 429 since the last reset.
    pub fn requests_answered_with_429(&self) -> u64 {
        self.limiter.as_ref().map_or(0, |limiter| {
            limiter.requests_answered_with_429.load(Ordering::Relaxed)
        })
    }

    /// The GDAL path of a file below the served directory (a path relative to it).
    pub fn vsicurl_path(&self, path: &str) -> String {
        format!("/vsicurl/http://127.0.0.1:{}/{path}", self.port)
    }

    /// Requests and bytes served for all paths since the last reset.
    pub fn totals(&self) -> (u64, u64) {
        self.counters
            .lock()
            .expect("counter lock")
            .values()
            .fold((0, 0), |(requests, bytes), c| {
                (
                    requests + c.requests.load(Ordering::Relaxed),
                    bytes + c.bytes.load(Ordering::Relaxed),
                )
            })
    }

    /// `GET` requests served for all paths since the last reset.
    pub fn gets(&self) -> u64 {
        self.counters
            .lock()
            .expect("counter lock")
            .values()
            .map(|c| c.gets.load(Ordering::Relaxed))
            .sum()
    }

    /// Prints the bytes served and the distinct bytes per file.
    pub fn print_coverage(&self, id: &str) {
        for (path, counter) in self.counters.lock().expect("counter lock").iter() {
            let mut ranges = counter.ranges.lock().expect("range lock").clone();
            ranges.sort_unstable();
            let served: u64 = ranges.iter().map(|(a, b)| b - a + 1).sum();
            let mut distinct = 0;
            let mut covered_to = 0;
            for (start, end) in &ranges {
                let from = (*start).max(covered_to);
                if *end + 1 > from {
                    distinct += *end + 1 - from;
                    covered_to = *end + 1;
                }
            }
            // GEOENGINE_BENCH_RANGE_LOG: a directory to write every served range to
            if let Some(dir) = std::env::var_os("GEOENGINE_BENCH_RANGE_LOG") {
                let name = format!("{}__{}.txt", id.replace('/', "_"), path.replace('/', "__"));
                let lines = ranges.iter().fold(String::new(), |mut lines, (a, b)| {
                    let _ = writeln!(lines, "{a} {b}");
                    lines
                });
                let _ = std::fs::write(std::path::Path::new(&dir).join(name), lines);
            }
            let mut lengths: Vec<u64> = ranges.iter().map(|(a, b)| b - a + 1).collect();
            lengths.sort_unstable();
            println!(
                "{id} COVERAGE {path}: {} GET, served {:.1} MB, distinct {:.1} MB, median GET {:.2} MB, largest {:.2} MB",
                ranges.len(),
                served as f64 / 1e6,
                distinct as f64 / 1e6,
                lengths.get(lengths.len() / 2).copied().unwrap_or(0) as f64 / 1e6,
                lengths.last().copied().unwrap_or(0) as f64 / 1e6,
            );
        }
    }

    /// Sets all counters back to zero.
    pub fn reset(&self) {
        self.counters.lock().expect("counter lock").clear();
        self.concurrency.peak.store(0, Ordering::SeqCst);
        self.failing.answered.store(0, Ordering::SeqCst);
        if let Some(limiter) = &self.limiter {
            limiter
                .requests_answered_with_429
                .store(0, Ordering::Relaxed);
        }
    }
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn serve_connection(
    stream: TcpStream,
    root: &std::path::Path,
    counters: &Mutex<HashMap<String, Arc<PathCounters>>>,
    concurrency: &Concurrency,
    latency: Duration,
    limiter: Option<&Limiter>,
    failing: &Failing,
    s3: Option<&Signer>,
) -> std::io::Result<()> {
    // the body follows the header at once, not after the client's delayed acknowledgement of it
    stream.set_nodelay(true)?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    while let Some(Request {
        method,
        path,
        range,
        if_match,
        signer,
    }) = read_request(&mut reader)?
    {
        // from the whole request to the last byte of the answer, as a client's connection limit counts
        let _active = Active::new(concurrency);
        if !latency.is_zero() {
            std::thread::sleep(latency);
        }
        if let Some(Err(reset)) = limiter.map(Limiter::admit) {
            let reset = reset.map_or(String::new(), |s| format!("x-ratelimit-reset: {s}\r\n"));
            write!(
                writer,
                "HTTP/1.1 429 Too Many Requests\r\n{reset}Content-Length: 0\r\n\r\n"
            )?;
            continue;
        }
        if method == "GET" && failing.take() {
            writer.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n")?;
            continue;
        }

        if s3.is_some_and(|expected| *expected != signer) {
            write_s3_error(&mut writer, "403 Forbidden", "AccessDenied")?;
            continue;
        }

        // only relative paths without `.` and `..`: nothing outside of `root` is served
        let file_path = root.join(&path);
        let inside_root = path
            .split('/')
            .all(|part| !matches!(part, "" | "." | "..") && !part.contains('\\'));
        let file = inside_root
            .then(|| std::fs::File::open(&file_path).ok())
            .flatten();
        let Some(mut file) = file else {
            if s3.is_some() {
                write_s3_error(&mut writer, "404 Not Found", "NoSuchKey")?;
            } else {
                writer.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
            }
            continue;
        };
        let metadata = file.metadata()?;
        let size = metadata.len();
        let modified = metadata
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let etag = format!("\"{size:x}-{modified:x}\"");

        let counter = counters
            .lock()
            .expect("counter lock")
            .entry(path)
            .or_default()
            .clone();
        counter.requests.fetch_add(1, Ordering::Relaxed);
        if method == "GET" {
            counter.gets.fetch_add(1, Ordering::Relaxed);
        }

        if if_match
            .as_deref()
            .is_some_and(|tag| tag != "*" && tag != etag)
        {
            writer.write_all(b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\n\r\n")?;
            continue;
        }

        if method == "HEAD" {
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n\r\n"
            )?;
            continue;
        }

        let (start, end) = match range {
            Some((start, end)) if start < size => (start, end.unwrap_or(size - 1).min(size - 1)),
            Some(_) => {
                write!(
                    writer,
                    "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{size}\r\nContent-Length: 0\r\n\r\n"
                )?;
                continue;
            }
            None => (0, size.saturating_sub(1)),
        };
        let length = if size == 0 { 0 } else { end - start + 1 };

        if range.is_some() {
            write!(
                writer,
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {length}\r\nContent-Range: bytes {start}-{end}/{size}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n\r\n"
            )?;
        } else {
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n\r\n"
            )?;
        }

        // counted before the body is sent, so a client that has read it sees the count
        counter.bytes.fetch_add(length, Ordering::Relaxed);
        if length > 0 {
            counter
                .ranges
                .lock()
                .expect("range lock")
                .push((start, end));
        }
        file.seek(SeekFrom::Start(start))?;
        std::io::copy(&mut (&mut file).take(length), &mut writer)?;
    }
    Ok(())
}

/// An S3 error answer with its XML body.
fn write_s3_error(writer: &mut impl Write, status: &str, code: &str) -> std::io::Result<()> {
    let body =
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code></Error>");
    let length = body.len();
    write!(
        writer,
        "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {length}\r\n\r\n{body}"
    )
}

/// What the server answers to in a request.
struct Request {
    method: String,
    path: String,
    range: Option<(u64, Option<u64>)>,
    if_match: Option<String>,
    signer: Signer,
}

/// The next request on a connection, or `None` when the client closed it.
fn read_request(reader: &mut impl BufRead) -> std::io::Result<Option<Request>> {
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(None);
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts
        .next()
        .unwrap_or_default()
        .trim_start_matches('/')
        .to_string();

    let mut request = Request {
        method,
        path,
        range: None,
        if_match: None,
        signer: None,
    };
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 {
            return Ok(None);
        }
        let header = header.trim_end();
        if header.is_empty() {
            return Ok(Some(request));
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.eq_ignore_ascii_case("range") {
                request.range = parse_range(value.trim());
            } else if name.eq_ignore_ascii_case("if-match") {
                request.if_match = Some(value.trim().to_string());
            } else if name.eq_ignore_ascii_case("authorization") {
                request.signer = parse_signer(value.trim());
            }
        }
    }
}

/// The key id and region of `AWS4-HMAC-SHA256 Credential=<key id>/<date>/<region>/s3/aws4_request,
/// SignedHeaders=..., Signature=...`, if it has a signature.
fn parse_signer(value: &str) -> Signer {
    let fields = value.strip_prefix("AWS4-HMAC-SHA256 ")?;
    let field = |name: &str| {
        fields
            .split(',')
            .find_map(|field| field.trim().strip_prefix(name))
            .filter(|value| !value.is_empty())
    };
    field("Signature=")?;
    let mut scope = field("Credential=")?.split('/');
    let key_id = scope.next()?.to_string();
    let region = scope.nth(1)?.to_string();
    Some((key_id, region))
}

/// Parses `bytes=a-b` or `bytes=a-`. Suffix and multi ranges, which GDAL does not send, are not
/// supported.
fn parse_range(value: &str) -> Option<(u64, Option<u64>)> {
    let (start, end) = value.strip_prefix("bytes=")?.split_once('-')?;
    let start = start.parse().ok()?;
    let end = if end.is_empty() {
        None
    } else {
        Some(end.parse().ok()?)
    };
    Some((start, end))
}

#[cfg(test)]
mod tests {
    use super::RangeServer;
    use std::io::{BufRead, Read, Write};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    /// Bytes `start..=end` of `file` from the server, with one raw HTTP/1.1 request.
    fn get_range(server: &RangeServer, file: &str, start: u64, end: u64) -> Vec<u8> {
        get_range_on(&mut connect(server), file, start, end)
    }

    fn connect(server: &RangeServer) -> std::io::BufReader<std::net::TcpStream> {
        let authority = server.url("").replace("http://", "").replace('/', "");
        std::io::BufReader::new(std::net::TcpStream::connect(authority).unwrap())
    }

    /// [`get_range`] on an open connection.
    fn get_range_on(
        reader: &mut std::io::BufReader<std::net::TcpStream>,
        file: &str,
        start: u64,
        end: u64,
    ) -> Vec<u8> {
        // one write, as HTTP clients send a request
        let request = format!(
            "GET /{file} HTTP/1.1\r\nHost: 127.0.0.1\r\nRange: bytes={start}-{end}\r\n\r\n"
        );
        reader.get_mut().write_all(request.as_bytes()).unwrap();
        // the server keeps the connection open, so the answer ends after its Content-Length
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        body
    }

    fn served_file() -> (tempfile::TempDir, Vec<u8>) {
        let dir = tempfile::tempdir().unwrap();
        let bytes: Vec<u8> = (0..10_000_u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(dir.path().join("a.bin"), &bytes).unwrap();
        (dir, bytes)
    }

    #[test]
    fn it_serves_byte_ranges_and_counts_them() {
        let (dir, bytes) = served_file();
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);

        assert_eq!(get_range(&server, "a.bin", 100, 199), bytes[100..200]);
        assert_eq!(server.totals(), (1, 100));
    }

    #[test]
    fn it_serves_paths_below_its_directory_only() {
        let (dir, bytes) = served_file();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub/b.bin"), &bytes).unwrap();
        let server = RangeServer::start(dir.path().join("sub"), Duration::ZERO);

        assert_eq!(get_range(&server, "b.bin", 0, 9), bytes[..10]);
        std::fs::create_dir(dir.path().join("sub/c")).unwrap();
        std::fs::write(dir.path().join("sub/c/d.bin"), &bytes).unwrap();
        assert_eq!(get_range(&server, "c/d.bin", 0, 9), bytes[..10]);
        // 404 answers have no body
        for outside in ["../a.bin", "c/../../a.bin", "c//d.bin", "./b.bin"] {
            assert!(get_range(&server, outside, 0, 9).is_empty(), "{outside}");
        }
    }

    /// The answers on a kept connection come at once: with Nagle's algorithm, the body would
    /// wait for the client's delayed acknowledgement of the header, 40 ms on Linux.
    #[test]
    fn it_answers_at_once_on_a_kept_connection() {
        let (dir, bytes) = served_file();
        let server = RangeServer::start(dir.path().into(), Duration::ZERO);
        let mut connection = connect(&server);

        let started = std::time::Instant::now();
        for _ in 0..20 {
            assert_eq!(get_range_on(&mut connection, "a.bin", 0, 99), bytes[..100]);
        }
        assert!(
            started.elapsed() < Duration::from_millis(400),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn it_reads_who_signed_an_s3_request() {
        let header = "AWS4-HMAC-SHA256 Credential=key/20261217/eu-central-1/s3/aws4_request, \
                      SignedHeaders=host;range;x-amz-date, Signature=abc";
        assert_eq!(
            super::parse_signer(header),
            Some(("key".to_string(), "eu-central-1".to_string()))
        );
        assert_eq!(super::parse_signer(&header.replace("abc", "")), None);
        assert_eq!(super::parse_signer("Bearer token"), None);
    }

    #[test]
    fn it_records_the_most_requests_served_at_once() {
        let (dir, _) = served_file();
        let server = RangeServer::start(dir.path().into(), Duration::from_millis(200));

        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| get_range(&server, "a.bin", 0, 9));
            }
        });
        assert_eq!(server.peak_concurrent_requests(), 4);

        // a request counts until the server's last write returns, which may be after the client
        // read the answer
        let idle = || {
            while server.concurrency.active.load(Ordering::SeqCst) > 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        };
        idle();
        server.reset();
        for _ in 0..2 {
            get_range(&server, "a.bin", 0, 9);
            idle();
        }
        assert_eq!(server.peak_concurrent_requests(), 1);
    }
}
