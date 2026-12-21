//! Who reads a file for block reads: the GDAL workers, or the native reader for the files it
//! reads. The choice is made here, per file, when the header is read: whoever read the header
//! reads every unit of the file with it ([`HeaderReader`]). The readers know nothing of each
//! other.
//!
//! Without workers, a file the native reader does not read fails with its reason.

use crate::source::gdal_worker_process::GdalDatasetParameters;
use crate::source::gdal_worker_process::reader::GdalPoolReader;
use crate::source::level_reader::{HeaderReader, LevelRead, LevelReadError, ReadHeader};
use crate::source::native_read::{NativeRasterReader, Target};
use crate::source::read_status::ReadStatusListener;
use gdal::raster::GdalType;
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel};
use geoengine_datatypes::spatial_reference::SpatialReferenceOption;
use num::FromPrimitive;
use rayon::ThreadPool;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Who reads a file for block reads.
enum Route<'a> {
    /// The native reader, which reads the file as `target`.
    Native {
        reader: &'a NativeRasterReader,
        target: Target,
    },
    /// The GDAL workers; `reason` says why the native reader does not read the file.
    Gdal { reason: &'static str },
}

/// The two level readers of block reads, the GDAL workers and the native reader, and who hears
/// of the rate limited reads of the query. A level reader reads any level of a raster file, the
/// full resolution or an overview, one window at a time; `LevelReaders` routes each file to one
/// of them.
#[derive(Clone)]
pub struct LevelReaders {
    gdal: GdalPoolReader,
    pub(super) native: Option<Arc<NativeRasterReader>>,
    listener: Arc<dyn ReadStatusListener>,
}

impl LevelReaders {
    /// Reads the files `native` reads with it, and only the others with the GDAL workers.
    /// `listener` hears of the rate limited reads of both.
    pub fn new(
        gdal: GdalPoolReader,
        native: Option<Arc<NativeRasterReader>>,
        listener: Arc<dyn ReadStatusListener>,
    ) -> Self {
        Self {
            gdal,
            native,
            listener,
        }
    }

    /// See [`GdalPoolReader::has_workers`].
    pub fn has_gdal_workers(&self) -> bool {
        self.gdal.has_workers()
    }

    /// Who reads `file`.
    fn route(&self, file: &GdalDatasetParameters) -> Route<'_> {
        let Some(reader) = self.native.as_deref() else {
            return Route::Gdal {
                reason: "the server has no native raster reader",
            };
        };
        match reader.target(file) {
            Ok(target) => Route::Native { reader, target },
            Err(reason) => Route::Gdal { reason },
        }
    }

    /// Call it when the native reader does not read `file`, for `reason`, before the GDAL workers
    /// read it. Without workers, it returns the error with `reason`, where the workers' error
    /// would only say that there are none.
    fn require_gdal_workers(
        &self,
        file: &GdalDatasetParameters,
        reason: &str,
    ) -> Result<(), LevelReadError> {
        if self.gdal.has_workers() {
            return Ok(());
        }
        Err(LevelReadError::declined(
            file,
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
        match self.route(file) {
            Route::Native {
                reader: native,
                target,
            } => {
                let listener = &*self.listener;
                let read = Box::pin(native.raster_info(&target, file));
                match native.reporting_rate_limits(&target, listener, read).await {
                    Err(LevelReadError::Declined { file, source }) if self.gdal.has_workers() => {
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
            Route::Gdal { reason } => self.require_gdal_workers(file, reason)?,
        }
        self.gdal_raster_info(file).await
    }

    /// [`Self::raster_info`] with the georeference as GDAL gives it: where the native reader read
    /// no CRS or no geo transform, the workers, if there are any, read the header for theirs. The
    /// native reader still reads the file's units.
    pub async fn raster_info_with_georeference(
        &self,
        file: &GdalDatasetParameters,
    ) -> Result<Option<ReadHeader>, LevelReadError> {
        let Some(mut header) = self.raster_info(file).await? else {
            return Ok(None);
        };
        let info = &header.info;
        let lacks_georeference = info.spatial_reference == SpatialReferenceOption::Unreferenced
            || info.geo_transform.is_none();
        if header.reader.is_native()
            && lacks_georeference
            && self.gdal.has_workers()
            && let Some(gdal) = self.gdal_raster_info(file).await?
        {
            header.info.spatial_reference = gdal.info.spatial_reference;
            header.info.geo_transform = gdal.info.geo_transform;
        }
        Ok(Some(header))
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
    /// the read; the native reader decodes in `thread_pool`. `window` is in the level's pixels,
    /// in stored row order. `None` if the file is missing and its dataset counts that as no data.
    ///
    /// # Errors
    /// [`LevelReadError::Declined`] if the native reader refuses the read after all; the caller
    /// then reads the header again with [`Self::gdal_raster_info`].
    pub async fn read_level<T: Pixel + GdalType + FromPrimitive>(
        &self,
        file: &GdalDatasetParameters,
        reader: &HeaderReader,
        factor: NonZeroUsize,
        window: GridBoundingBox2D,
        thread_pool: &Arc<ThreadPool>,
    ) -> Result<LevelRead<T>, LevelReadError> {
        // a header the native reader read, in a cache shared with block reads without it
        if let (HeaderReader::Native(target), Some(native)) = (reader, self.native.as_deref()) {
            // turned down in a read of another dataset on the file since its header was read
            if native.has_turned_down(target) {
                return Err(LevelReadError::declined(
                    file,
                    "a file it turned down in an earlier read",
                ));
            }
            let listener = &*self.listener;
            // boxed: the futures of block reads that hold it stay small
            let read = Box::pin(native.read_level(target, file, factor, window, thread_pool));
            // a refusal goes to who planned the read: it reads the header again
            return native.reporting_rate_limits(target, listener, read).await;
        }
        self.gdal.read_level(file, factor, window).await
    }
}
