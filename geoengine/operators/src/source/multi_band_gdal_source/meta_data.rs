use super::{
    LoadingInfoResolution, MultiBandGdalLoadingInfo, MultiBandGdalLoadingInfoQueryRectangle,
};
use crate::engine::{FootprintDetail, FootprintPurpose, RasterResultDescriptor};
use crate::error::Error;
use crate::util::Result;
use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use geoengine_datatypes::dataset::DataId;
use geoengine_datatypes::primitives::{
    BandSelection, CacheTtlSeconds, QueryRectangle, SpatialPartition2D, TimeInterval,
};
use std::fmt::Debug;

/// The meta data of a multi band GDAL dataset. It answers the three questions of its source, each
/// with the inputs it needs: the time steps of a time, the files to read, and where and when
/// there is data.
#[async_trait]
pub trait MultiBandGdalMetaData: Debug + Send + Sync {
    /// The result descriptor of the dataset.
    async fn result_descriptor(&self) -> Result<RasterResultDescriptor>;

    /// The gap-free time steps that intersect `time`, as a stream. A provider that computes its
    /// steps, like one with a regular time dimension, builds them as the caller reads them, so a
    /// caller that takes the first ones pays only for them.
    async fn time_steps(
        &self,
        time: TimeInterval,
    ) -> Result<BoxStream<'static, Result<TimeInterval>>>;

    /// The files to read `query` from, in parts, see [`MultiBandGdalLoadingInfo`].
    async fn loading_info(
        &self,
        query: MultiBandGdalLoadingInfoQueryRectangle,
    ) -> Result<MultiBandGdalLoadingInfo>;

    /// Where the time steps of `query` have data, in parts of steps in a row. By default the
    /// areas of the files of each step; a provider that can tell it cheaper overrides it.
    async fn footprints(
        &self,
        query: QueryRectangle<SpatialPartition2D, BandSelection>,
        _detail: FootprintDetail,
        _purpose: FootprintPurpose,
    ) -> Result<MultiBandGdalFootprints> {
        let bands = query.attributes().as_vec();
        let parts = self
            .loading_info(
                MultiBandGdalLoadingInfoQueryRectangle::with_query_rectangle(
                    query,
                    LoadingInfoResolution::Native,
                ),
            )
            .await?;
        Ok(parts.map_ok(move |part| part.footprints(&bands)).boxed())
    }

    /// A boxed copy, for `Clone` of `Box<dyn MultiBandGdalMetaData>`.
    fn box_clone(&self) -> Box<dyn MultiBandGdalMetaData>;
}

impl Clone for Box<dyn MultiBandGdalMetaData> {
    fn clone(&self) -> Self {
        self.box_clone()
    }
}

/// The answer to [`MultiBandGdalMetaData::footprints`]: in parts of time steps in a row, where
/// each step has data.
pub type MultiBandGdalFootprints = BoxStream<'static, Result<Vec<StepFootprint>>>;

/// Where a time step has data.
#[derive(Clone, Debug, PartialEq)]
pub struct StepFootprint {
    pub time: TimeInterval,
    pub area: StepArea,
    /// How long the answer holds, as the cache hint of the files it tells about; `None` for the
    /// default of the source. A tile skipped because of it may be cached only that long.
    pub cache_ttl: Option<CacheTtlSeconds>,
}

/// Where in a time step there is data.
#[derive(Clone, Debug, PartialEq)]
pub enum StepArea {
    /// There is data in the query, but the provider gives no areas, e.g. from a count of a catalog.
    DataWithoutAreas,
    /// Within these areas; none for a step without data.
    Areas(Vec<SpatialPartition2D>),
}

/// Gives the [`MultiBandGdalMetaData`] of a dataset. A provider without multi band GDAL datasets
/// implements it with the default.
#[async_trait]
pub trait MultiBandGdalMetaDataProvider {
    /// The meta data of the dataset `id`. By default [`Error::NotImplemented`].
    async fn multi_band_gdal_meta_data(
        &self,
        _id: &DataId,
    ) -> Result<Box<dyn MultiBandGdalMetaData>> {
        Err(Error::NotImplemented)
    }
}
