use super::GdalDatasetParameters;
use crate::engine::RasterResultDescriptor;
use crate::source::gdal_read::TilePlan;
use crate::source::gdal_worker_process::GdalReadAccess;
use geoengine_datatypes::{
    primitives::{
        BoundingBox2D, CacheHint, CacheProvenance, CacheTtlSeconds, SpatialPartition2D,
        SpatialPartitioned, TimeInterval,
    },
    raster::TileInformation,
};
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Serialize, Deserialize, Debug, Clone, FromSql, ToSql, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GdalMultiBand {
    pub result_descriptor: RasterResultDescriptor,
    /// Dataset-level TTL fallback used when no tile-level TTL is provided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_ttl: Option<CacheTtlSeconds>,
}

#[derive(Debug, Clone)]
pub struct MultiBandGdalLoadingInfo {
    files: Vec<TileFile>,
    time_steps: Vec<TimeInterval>,
    /// Fallback TTL used when a tile does not provide its own TTL.
    cache_ttl: Option<CacheTtlSeconds>,
    pub(crate) read_access: Option<Arc<dyn GdalReadAccess>>,
    collection_provenance: CacheProvenance,
    search_cells: Vec<SearchCellProvenance>,
}

/// Dependencies established by a metadata search over one cell and time step.
#[derive(Debug, Clone)]
pub struct SearchCellProvenance {
    pub bounds: BoundingBox2D,
    pub time: TimeInterval,
    pub provenance: CacheProvenance,
    /// Whether this result may be retained by an operator cache.
    pub cacheable: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TileFile {
    pub time: TimeInterval,
    pub spatial_partition: SpatialPartition2D,
    pub band: u32,
    pub z_index: i64,
    pub params: GdalDatasetParameters,
}

impl MultiBandGdalLoadingInfo {
    pub fn new(
        time_steps: Vec<TimeInterval>,
        files: Vec<TileFile>,
        cache_ttl: Option<CacheTtlSeconds>,
    ) -> Self {
        debug_assert!(!time_steps.is_empty(), "time_steps must not be empty");

        debug_assert!(
            time_steps.windows(2).all(|w| w[0] < w[1]),
            "time_steps must be sorted and must not contain duplicates"
        );

        debug_assert!(
            time_steps.windows(2).all(|w| w[0].end() == w[1].start()),
            "time_steps must be gap-free: each step must start where the previous one ends"
        );

        #[cfg(debug_assertions)]
        {
            let mut groups: std::collections::HashMap<(TimeInterval, u32), Vec<&TileFile>> =
                std::collections::HashMap::new();

            for file in &files {
                groups.entry((file.time, file.band)).or_default().push(file);
            }

            for ((time, band), group) in &groups {
                debug_assert!(
                    group.windows(2).all(|w| w[0].z_index <= w[1].z_index),
                    "Files for time {time:?} and band {band} are not sorted by z_index",
                );
            }
        }

        Self {
            files,
            time_steps,
            cache_ttl,
            read_access: None,
            collection_provenance: CacheProvenance::default(),
            search_cells: Vec::new(),
        }
    }

    /// Binds physical reads to the access capability chosen for this request.
    #[must_use]
    pub fn with_read_access(mut self, access: Option<Arc<dyn GdalReadAccess>>) -> Self {
        self.read_access = access;
        self
    }

    /// Records collection and header-probe dependencies for source output tiles.
    #[must_use]
    pub fn with_search_provenance(
        mut self,
        collection: CacheProvenance,
        cells: Vec<SearchCellProvenance>,
    ) -> Self {
        self.collection_provenance = collection;
        self.search_cells = cells;
        self
    }

    /// Return a gap-free list of time steps for the current loading info and query time.
    pub fn time_steps(&self) -> &[TimeInterval] {
        &self.time_steps
    }

    /// Return all files necessary to load a single tile, sorted by z-index.
    /// Might be empty if no files are needed.
    /// Spatial coverage alone does not establish occlusion: higher-z files may
    /// contain no-data. The reader checks actual pixel validity before skipping files.
    pub fn tile_files(
        &self,
        time: TimeInterval,
        tile: TileInformation,
        band: u32,
    ) -> Vec<GdalDatasetParameters> {
        let tile_partition = tile.spatial_partition();

        self.files
            .iter()
            .filter(|file| {
                time.intersects(&file.time)
                    && file.spatial_partition.intersects(&tile_partition)
                    && file.band == band
            })
            .map(|file| file.params.clone())
            .collect()
    }

    pub fn cache_hint(&self, default_ttl: CacheTtlSeconds) -> CacheHint {
        self.cache_ttl.unwrap_or(default_ttl).into()
    }

    /// The plan of one output tile, with its files highest z-index first.
    pub fn tile_plan(
        &self,
        time: TimeInterval,
        tile: TileInformation,
        band: u32,
        default_ttl: CacheTtlSeconds,
    ) -> TilePlan {
        let mut files = self.tile_files(time, tile, band);
        files.reverse();
        let mut cache_hint = self.cache_hint(default_ttl);
        let mut provenance = self.collection_provenance;
        if let Some(access) = &self.read_access {
            for params in &files {
                provenance.merge(&access.file_provenance(params));
            }
        }
        let partition = tile.spatial_partition();
        for cell in self
            .search_cells
            .iter()
            .filter(|cell| cell.time.intersects(&time) && partition.intersects_bbox(&cell.bounds))
        {
            provenance.merge(&cell.provenance);
            if !cell.cacheable {
                cache_hint = CacheHint::no_cache();
            }
        }
        TilePlan {
            tile,
            time,
            band,
            files,
            cache_hint: cache_hint.with_provenance(provenance),
        }
    }
}
