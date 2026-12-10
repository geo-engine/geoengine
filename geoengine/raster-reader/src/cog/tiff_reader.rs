//! The byte source as the reader of `async-tiff`, and its errors as ours.

use crate::bytes::{ByteSource, OpenFile, ReadStats};
use crate::error::Error;
use crate::to_usize;
use async_tiff::error::{AsyncTiffError, AsyncTiffResult};
use async_tiff::metadata::MetadataFetch;
use async_tiff::reader::AsyncFileReader;
use bytes::Bytes;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Our error of an `async-tiff` failure: ours as it was, if it came from the byte source.
pub(super) fn from_tiff(location: &str, error: AsyncTiffError) -> Error {
    let tiff = |source: AsyncTiffError| Error::Tiff {
        location: location.to_string(),
        source: Arc::new(source),
    };
    match error {
        // an error of the byte source, which the TIFF reader passed through
        AsyncTiffError::External(inner) => match inner.downcast::<Error>() {
            Ok(ours) => *ours,
            Err(other) => tiff(AsyncTiffError::External(other)),
        },
        other => tiff(other),
    }
}

/// The byte source as `async-tiff`'s reader, adding up what its reads cost.
#[derive(Clone)]
pub(super) struct TiffReader {
    source: Arc<ByteSource>,
    file: OpenFile,
    stats: Arc<Counters>,
}

/// What the reads of one `TiffReader` cost together.
#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    bytes: AtomicU64,
    joined_requests: AtomicU64,
    joined_bytes: AtomicU64,
    cached_chunks: AtomicU64,
    shared_chunks: AtomicU64,
}

impl std::fmt::Debug for TiffReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TiffReader")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl TiffReader {
    pub fn new(source: Arc<ByteSource>, file: OpenFile) -> Self {
        Self {
            source,
            file,
            stats: Arc::default(),
        }
    }

    pub fn stats(&self) -> ReadStats {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ReadStats {
            requests: get(&self.stats.requests),
            bytes: get(&self.stats.bytes),
            joined_requests: get(&self.stats.joined_requests),
            joined_bytes: get(&self.stats.joined_bytes),
            cached_chunks: get(&self.stats.cached_chunks),
            shared_chunks: get(&self.stats.shared_chunks),
        }
    }
}

#[async_trait::async_trait]
impl AsyncFileReader for TiffReader {
    async fn get_bytes(&self, range: Range<u64>) -> AsyncTiffResult<Bytes> {
        let mut bytes = self.get_byte_ranges(vec![range]).await?;
        Ok(bytes.pop().unwrap_or_default())
    }

    async fn get_byte_ranges(&self, ranges: Vec<Range<u64>>) -> AsyncTiffResult<Vec<Bytes>> {
        let (bytes, stats) = self
            .source
            .read(&self.file, &ranges)
            .await
            .map_err(|e| AsyncTiffError::External(Box::new(e)))?;
        let add = |counter: &AtomicU64, n: u64| counter.fetch_add(n, Ordering::Relaxed);
        add(&self.stats.requests, stats.requests);
        add(&self.stats.bytes, stats.bytes);
        add(&self.stats.joined_requests, stats.joined_requests);
        add(&self.stats.joined_bytes, stats.joined_bytes);
        add(&self.stats.cached_chunks, stats.cached_chunks);
        add(&self.stats.shared_chunks, stats.shared_chunks);
        Ok(bytes)
    }
}

/// The reader with the stretch of the file it read last kept in memory. `async-tiff` reads a
/// header in many small steps, e.g. each value of a tag: those within the stretch cost nothing,
/// and a step outside reads the stretch from there on.
#[derive(Debug)]
pub(super) struct Window {
    reader: TiffReader,
    /// the least a step reads
    length: u64,
    /// where the stretch starts in the file, and its bytes; one task reads a header, step by step
    stretch: Mutex<(u64, Bytes)>,
}

impl Window {
    pub fn new(reader: TiffReader, length: u64) -> Self {
        Self {
            reader,
            length,
            stretch: Mutex::default(),
        }
    }

    /// The bytes of `range` if the stretch holds them all.
    fn kept(&self, range: &Range<u64>) -> Option<Bytes> {
        // the stretch is plain data that each change leaves whole
        let stretch = self.stretch.lock().unwrap_or_else(PoisonError::into_inner);
        let from = usize::try_from(range.start.checked_sub(stretch.0)?).ok()?;
        let to = usize::try_from(range.end.checked_sub(stretch.0)?).ok()?;
        (from <= to && to <= stretch.1.len()).then(|| stretch.1.slice(from..to))
    }
}

#[async_trait::async_trait]
impl MetadataFetch for Window {
    async fn fetch(&self, range: Range<u64>) -> AsyncTiffResult<Bytes> {
        if let Some(bytes) = self.kept(&range) {
            return Ok(bytes);
        }
        let end = range.start.saturating_add(self.length);
        let end = end.min(self.reader.file.size()).max(range.end);
        let bytes = self.reader.get_bytes(range.start..end).await?;
        let asked = bytes.slice(..to_usize(range.end - range.start).min(bytes.len()));
        *self.stretch.lock().unwrap_or_else(PoisonError::into_inner) = (range.start, bytes);
        Ok(asked)
    }
}
