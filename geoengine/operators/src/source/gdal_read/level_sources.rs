//! Who reads a file for block reads: the GDAL workers, or the native reader for the files it
//! reads. The choice is made here, per file and before the read; the sources know nothing of
//! each other.
//!
//! Without workers, a file the native reader does not read fails with its reason.

use crate::source::gdal_worker_process::GdalDatasetParameters;
use crate::source::gdal_worker_process::reader::GdalPoolReader;
use crate::source::level_source::{HeaderCache, LevelRead, LevelReadError, RasterInfo};
use crate::source::native_read::{NativeRasterReader, Target};
use crate::source::read_status::ReadStatusListener;
use gdal::raster::GdalType;
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel};
use num::FromPrimitive;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// The sources of block reads, and what they share: the server's cache of the headers they
/// read, and who hears of the rate limited reads of the query.
#[derive(Clone)]
pub struct LevelSources {
    gdal: GdalPoolReader,
    native: Option<Arc<NativeRasterReader>>,
    headers: Arc<HeaderCache>,
    listener: Arc<dyn ReadStatusListener>,
}

impl LevelSources {
    /// Reads every file with the GDAL workers. `headers` is the server's cache of file headers,
    /// `listener` hears of the rate limited reads; both serve every source.
    pub fn new(
        gdal: GdalPoolReader,
        headers: Arc<HeaderCache>,
        listener: Arc<dyn ReadStatusListener>,
    ) -> Self {
        Self {
            gdal,
            native: None,
            headers,
            listener,
        }
    }

    /// Reads the files `native` reads with it, and only the others with the GDAL workers.
    #[must_use]
    pub fn with_native(mut self, native: Option<Arc<NativeRasterReader>>) -> Self {
        self.native = native;
        self
    }

    /// See [`GdalPoolReader::has_workers`].
    pub fn has_workers(&self) -> bool {
        self.gdal.has_workers()
    }

    /// The cache of headers by file, whoever read them.
    pub fn headers(&self) -> &HeaderCache {
        &self.headers
    }

    /// The native reader and `file` as it reads it, if `file` is one it reads.
    fn native_for(&self, file: &GdalDatasetParameters) -> Option<(&NativeRasterReader, Target)> {
        let native = self.native.as_deref()?;
        Some((native, native.target(file)?))
    }

    /// Without workers, the error of a file the native reader does not take: why it does not,
    /// where the workers' error would only say that there are none.
    fn workers_for(&self, file: &GdalDatasetParameters) -> Result<(), LevelReadError> {
        if self.gdal.has_workers() {
            return Ok(());
        }
        let reason = self
            .native
            .as_deref()
            .map_or("the server has no native raster reader", |native| {
                native.why_not(file)
            });
        Err(LevelReadError::not_read(
            file.file_path.display().to_string(),
            format!(
                "{reason}, and there are no GDAL workers ([gdal_process_pool] \
                 number_of_processes = 0) to read it instead"
            ),
        ))
    }

    /// The file's header; `None` if the file is missing and its dataset counts that as no data.
    pub async fn raster_info(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<Option<RasterInfo>, LevelReadError> {
        if let Some((native, target)) = self.native_for(file) {
            let listener = &*self.listener;
            let read = Box::pin(native.raster_info(&target, file));
            match native.reporting_rate_limits(&target, listener, read).await {
                Err(LevelReadError::NotRead { file, source }) if self.gdal.has_workers() => {
                    not_read(&file, &*source);
                }
                answer => return answer,
            }
        }
        self.workers_for(file)?;
        self.gdal_raster_info(file).await
    }

    /// The header as the GDAL workers read it, also of a file the native reader reads: GDAL
    /// reads georeferences it does not.
    pub async fn gdal_raster_info(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<Option<RasterInfo>, LevelReadError> {
        self.gdal.raster_info(file).await
    }

    /// The pixels `window` of the level `factor` times coarser than the full resolution, at
    /// native size and without resampling. `window` is in the level's pixels, in stored row
    /// order. `None` if the file is missing and its dataset counts that as no data.
    pub async fn read_level<T: Pixel + GdalType + FromPrimitive>(
        &self,
        file: &GdalDatasetParameters,
        factor: NonZeroUsize,
        window: GridBoundingBox2D,
    ) -> Result<LevelRead<T>, LevelReadError> {
        if let Some((native, target)) = self.native_for(file) {
            let listener = &*self.listener;
            // boxed: the futures of block reads that hold it stay small
            let read = Box::pin(native.read_level(&target, file, factor, window));
            match native.reporting_rate_limits(&target, listener, read).await {
                Err(LevelReadError::NotRead { file, source }) if self.gdal.has_workers() => {
                    not_read(&file, &*source);
                }
                answer => return answer,
            }
        }
        self.workers_for(file)?;
        self.gdal.read_level(file, factor, window).await
    }
}

fn not_read(file: &str, reason: &(dyn std::error::Error + 'static)) {
    tracing::debug!(file, reason, "read with the GDAL workers");
}
