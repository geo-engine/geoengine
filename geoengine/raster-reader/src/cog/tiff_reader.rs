//! The byte source as the reader of `async-tiff`, and its errors as ours.

use crate::bytes::{ByteSource, OpenFile, RangeRead, RangesRead, ReadBudget, ReadStats};
use crate::error::Error;
use crate::to_usize;
use async_tiff::error::{AsyncTiffError, AsyncTiffResult};
use async_tiff::metadata::MetadataFetch;
use async_tiff::reader::AsyncFileReader;
use bytes::Bytes;
use std::ops::Range;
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
    /// of the read it serves, which may share it with the reader of another file
    budget: Arc<ReadBudget>,
    /// what its reads cost together; locked only to add or copy, never across an await
    stats: Arc<Mutex<ReadStats>>,
}

impl std::fmt::Debug for TiffReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TiffReader")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl TiffReader {
    pub fn new(source: Arc<ByteSource>, file: OpenFile, budget: Arc<ReadBudget>) -> Self {
        Self {
            source,
            file,
            budget,
            stats: Arc::default(),
        }
    }

    pub fn stats(&self) -> ReadStats {
        *self.stats.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait::async_trait]
impl AsyncFileReader for TiffReader {
    async fn get_bytes(&self, range: Range<u64>) -> AsyncTiffResult<Bytes> {
        let RangeRead { bytes, stats } = self
            .source
            .read_one(&self.file, range, &self.budget)
            .await
            .map_err(|e| AsyncTiffError::External(Box::new(e)))?;
        *self.stats.lock().unwrap_or_else(PoisonError::into_inner) += stats;
        Ok(bytes)
    }

    async fn get_byte_ranges(&self, ranges: Vec<Range<u64>>) -> AsyncTiffResult<Vec<Bytes>> {
        let RangesRead { bytes, stats } = self
            .source
            .read(&self.file, &ranges, &self.budget)
            .await
            .map_err(|e| AsyncTiffError::External(Box::new(e)))?;
        *self.stats.lock().unwrap_or_else(PoisonError::into_inner) += stats;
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
    /// Locked only to look into it or replace it, never across an await: `MetadataFetch` reads
    /// through `&self`. One task reads a header, step by step.
    stretch: Mutex<Stretch>,
}

/// A stretch of a file in memory.
#[derive(Debug, Default)]
struct Stretch {
    /// where it starts in the file
    start: u64,
    bytes: Bytes,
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
    fn cached_slice(&self, range: &Range<u64>) -> Option<Bytes> {
        // the stretch is plain data that each change leaves whole
        let stretch = self.stretch.lock().unwrap_or_else(PoisonError::into_inner);
        let from = usize::try_from(range.start.checked_sub(stretch.start)?).ok()?;
        let to = usize::try_from(range.end.checked_sub(stretch.start)?).ok()?;
        (from <= to && to <= stretch.bytes.len()).then(|| stretch.bytes.slice(from..to))
    }
}

#[async_trait::async_trait]
impl MetadataFetch for Window {
    async fn fetch(&self, range: Range<u64>) -> AsyncTiffResult<Bytes> {
        if let Some(bytes) = self.cached_slice(&range) {
            return Ok(bytes);
        }
        let end = range.start.saturating_add(self.length);
        let end = end.min(self.reader.file.size()).max(range.end);
        let bytes = self.reader.get_bytes(range.start..end).await?;
        let asked = bytes.slice(..to_usize(range.end - range.start).min(bytes.len()));
        *self.stretch.lock().unwrap_or_else(PoisonError::into_inner) = Stretch {
            start: range.start,
            bytes,
        };
        Ok(asked)
    }
}
