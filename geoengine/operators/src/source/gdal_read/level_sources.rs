//! Who reads a file for block reads: the GDAL workers, or the native reader for the files it
//! reads. The choice is made here, per file, when the header is read: whoever read the header
//! reads every unit of the file with it ([`HeaderReader`]). The sources know nothing of each
//! other.
//!
//! Without workers, a file the native reader does not read fails with its reason.

use crate::source::gdal_worker_process::GdalDatasetParameters;
use crate::source::gdal_worker_process::reader::GdalPoolReader;
use crate::source::level_source::{
    HeaderCache, HeaderReader, LevelRead, LevelReadError, ReadHeader,
};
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
    pub(super) native: Option<Arc<NativeRasterReader>>,
    headers: Arc<HeaderCache>,
    listener: Arc<dyn ReadStatusListener>,
}

impl LevelSources {
    /// Reads the files `native` reads with it, and only the others with the GDAL workers.
    /// `headers` is the server's cache of file headers, `listener` hears of the rate limited
    /// reads; both serve every source.
    pub fn new(
        gdal: GdalPoolReader,
        native: Option<Arc<NativeRasterReader>>,
        headers: Arc<HeaderCache>,
        listener: Arc<dyn ReadStatusListener>,
    ) -> Self {
        Self {
            gdal,
            native,
            headers,
            listener,
        }
    }

    /// See [`GdalPoolReader::has_workers`].
    pub fn has_workers(&self) -> bool {
        self.gdal.has_workers()
    }

    /// The cache of headers by file, whoever read them.
    pub fn headers(&self) -> &HeaderCache {
        &self.headers
    }

    /// The native reader and `file` as it reads it, or why it does not read `file`.
    fn native_for(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<(&NativeRasterReader, Target), &'static str> {
        let native = self.native.as_deref();
        let native = native.ok_or("the server has no native raster reader")?;
        Ok((native, native.target(file)?))
    }

    /// Without workers, the error of a file the native reader does not take for `reason`, where
    /// the workers' error would only say that there are none.
    fn workers_for(
        &self,
        file: &GdalDatasetParameters,
        reason: &str,
    ) -> Result<(), LevelReadError> {
        if self.gdal.has_workers() {
            return Ok(());
        }
        Err(LevelReadError::not_read(
            file.file_path.display().to_string(),
            format!(
                "{reason}, and there are no GDAL workers ([gdal_process_pool] \
                 number_of_processes = 0) to read it instead"
            ),
        ))
    }

    /// The file's header, and who read it, who then reads its units; `None` if the file is
    /// missing and its dataset counts that as no data.
    pub async fn raster_info(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<Option<ReadHeader>, LevelReadError> {
        match self.native_for(file) {
            Ok((native, target)) => {
                let listener = &*self.listener;
                let read = Box::pin(native.raster_info(&target, file));
                match native.reporting_rate_limits(&target, listener, read).await {
                    Err(LevelReadError::NotRead { file, source }) if self.gdal.has_workers() => {
                        tracing::debug!(file, reason = &*source, "read with the GDAL workers");
                    }
                    answer => {
                        return answer.map(|info| {
                            info.map(|info| ReadHeader {
                                info,
                                reader: HeaderReader::Native(target),
                            })
                        });
                    }
                }
            }
            Err(reason) => self.workers_for(file, reason)?,
        }
        self.gdal_raster_info(file).await
    }

    /// The file's header as the GDAL workers read it, whoever reads the file otherwise.
    pub async fn gdal_raster_info(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<Option<ReadHeader>, LevelReadError> {
        let info = self.gdal.raster_info(file).await?;
        Ok(info.map(|info| ReadHeader {
            info,
            reader: HeaderReader::Gdal,
        }))
    }

    /// The pixels `window` of the level `factor` times coarser than the full resolution, at
    /// native size and without resampling, read by `reader`, who read the header that planned
    /// the read. `window` is in the level's pixels, in stored row order. `None` if the file is
    /// missing and its dataset counts that as no data.
    ///
    /// # Errors
    /// [`LevelReadError::NotRead`] if the native reader refuses the read after all; the caller
    /// then reads the header again with [`Self::gdal_raster_info`].
    pub async fn read_level<T: Pixel + GdalType + FromPrimitive>(
        &self,
        file: &GdalDatasetParameters,
        reader: &HeaderReader,
        factor: NonZeroUsize,
        window: GridBoundingBox2D,
    ) -> Result<LevelRead<T>, LevelReadError> {
        // a header the native reader read, in a cache shared with block reads without it
        if let (HeaderReader::Native(target), Some(native)) = (reader, self.native.as_deref()) {
            // turned down in a read of another dataset on the file since its header was read
            if native.has_turned_down(target) {
                return Err(LevelReadError::not_read(
                    file.file_path.display().to_string(),
                    "a file it turned down in an earlier read",
                ));
            }
            let listener = &*self.listener;
            // boxed: the futures of block reads that hold it stay small
            let read = Box::pin(native.read_level(target, file, factor, window));
            // a refusal goes to who planned the read: it reads the header again
            return native.reporting_rate_limits(target, listener, read).await;
        }
        self.gdal.read_level(file, factor, window).await
    }
}
