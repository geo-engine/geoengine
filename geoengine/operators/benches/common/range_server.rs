//! A local HTTP server for `/vsicurl/` that answers `HEAD` and `GET` with `Range: bytes=a-b` from
//! files of one directory. It counts requests and bytes per path and can wait a fixed time
//! before each answer, so that local files behave like an object store.

#![allow(clippy::print_stdout, reason = "the coverage is printed by a bench")]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
pub struct PathCounters {
    pub requests: AtomicU64,
    pub gets: AtomicU64,
    pub bytes: AtomicU64,
    pub ranges: Mutex<Vec<(u64, u64)>>,
}

pub struct RangeServer {
    port: u16,
    counters: Arc<Mutex<HashMap<String, Arc<PathCounters>>>>,
    not_found: Arc<AtomicU64>,
}

impl RangeServer {
    /// Serves the files of `root` on a free local port, waiting `latency` before each answer.
    pub fn start(root: PathBuf, latency: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free local port");
        let port = listener.local_addr().expect("a bound address").port();
        let counters: Arc<Mutex<HashMap<String, Arc<PathCounters>>>> = Arc::default();

        let server_counters = counters.clone();
        let not_found: Arc<AtomicU64> = Arc::default();
        let server_not_found = not_found.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let root = root.clone();
                let counters = server_counters.clone();
                let not_found = server_not_found.clone();
                std::thread::spawn(move || {
                    // a broken connection only ends this connection
                    let _ = serve_connection(stream, &root, &counters, &not_found, latency);
                });
            }
        });

        Self {
            port,
            counters,
            not_found,
        }
    }

    /// The GDAL path of a file in the served directory.
    pub fn vsicurl_path(&self, file_name: &str) -> String {
        format!("/vsicurl/http://127.0.0.1:{}/{file_name}", self.port)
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

    /// Requests for files that do not exist, since the start.
    pub fn not_found(&self) -> u64 {
        self.not_found.load(Ordering::Relaxed)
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
                let name = format!("{}__{path}.txt", id.replace('/', "_"));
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

    pub fn reset(&self) {
        self.counters.lock().expect("counter lock").clear();
    }
}

fn serve_connection(
    stream: TcpStream,
    root: &std::path::Path,
    counters: &Mutex<HashMap<String, Arc<PathCounters>>>,
    not_found: &AtomicU64,
    latency: Duration,
) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    loop {
        let mut request_line = String::new();
        if reader.read_line(&mut request_line)? == 0 {
            return Ok(());
        }
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or_default().to_string();
        let path = parts
            .next()
            .unwrap_or_default()
            .trim_start_matches('/')
            .to_string();

        let mut range = None;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header)? == 0 {
                return Ok(());
            }
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("range")
            {
                range = parse_range(value.trim());
            }
        }

        if !latency.is_zero() {
            std::thread::sleep(latency);
        }

        // paths below `root`, e.g. `bucket/key` as S3 asks for it, but nothing outside of it
        let file_path = root.join(&path);
        let file = (!path
            .split('/')
            .any(|part| part.is_empty() || part == ".." || part == "."))
        .then(|| std::fs::File::open(&file_path).ok())
        .flatten();
        let Some(mut file) = file else {
            not_found.fetch_add(1, Ordering::Relaxed);
            writer.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
            continue;
        };
        let size = file.metadata()?.len();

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

        if method == "HEAD" {
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nAccept-Ranges: bytes\r\n\r\n"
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
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {length}\r\nContent-Range: bytes {start}-{end}/{size}\r\nAccept-Ranges: bytes\r\n\r\n"
            )?;
        } else {
            write!(
                writer,
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nAccept-Ranges: bytes\r\n\r\n"
            )?;
        }

        file.seek(SeekFrom::Start(start))?;
        std::io::copy(&mut (&mut file).take(length), &mut writer)?;
        counter.bytes.fetch_add(length, Ordering::Relaxed);
        if length > 0 {
            counter
                .ranges
                .lock()
                .expect("range lock")
                .push((start, end));
        }
    }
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
