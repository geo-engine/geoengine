use crate::cache::new_raster_cache::NewRasterCacheEnum;
use crate::source::level_source::HeaderCache;
use crate::source::native_read::NativeRasterReader;
use std::sync::Arc;

/// What a server keeps for reading raster files and shares between all its queries. The
/// application context creates it once and hands clones of it to its query contexts and database
/// handles, so that tiles and data connectors find what the other cached.
///
/// Not in here: the GDAL worker pool, which reads vector data too, and the read status listener,
/// which belongs to one query.
#[derive(Clone, Default)]
pub struct RasterIo {
    /// the headers of raster files, whoever read them: the GDAL workers or the native reader
    pub headers: Arc<HeaderCache>,
    /// reads remote rasters for block reads without the GDAL workers, if enabled
    pub native: Option<Arc<NativeRasterReader>>,
    /// the cache of the blocks of raster files and of the tiles of operators, if enabled
    pub raster_cache: Option<Arc<NewRasterCacheEnum>>,
}

impl RasterIo {
    /// Forgets all cached headers, bytes, blocks and tiles.
    pub fn clear(&self) {
        self.headers.clear();
        if let Some(native) = &self.native {
            native.clear();
        }
        if let Some(cache) = &self.raster_cache {
            cache.clear();
        }
    }
}

impl std::fmt::Debug for RasterIo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RasterIo")
            .field("native", &self.native.is_some())
            .field("raster_cache", &self.raster_cache.is_some())
            .finish_non_exhaustive()
    }
}
