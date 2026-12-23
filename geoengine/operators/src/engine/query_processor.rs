use std::pin::Pin;
use std::task::{Context, Poll};

use super::footprint::Footprint;
use super::query::QueryContext;
use super::{RasterResultDescriptor, ResultDescriptor, VectorResultDescriptor};
use crate::processing::RasterTypeConversionQueryProcessor;
use crate::util::Result;
use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use geoengine_datatypes::collections::{
    DataCollection, MultiLineStringCollection, MultiPolygonCollection,
};
use geoengine_datatypes::plots::{PlotData, PlotOutputFormat};
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, BandSelection, BoundingBox2D, ColumnSelection, PlotQueryRectangle,
    QueryAttributeSelection, QueryRectangle, RasterQueryRectangle, TimeInterval,
    VectorQueryRectangle,
};
use geoengine_datatypes::raster::{DynamicRasterDataType, GridBoundingBox2D, Pixel};
use geoengine_datatypes::{collections::MultiPointCollection, raster::RasterTile2D};
use ouroboros::self_referencing;
use tracing::debug;

/// An instantiation of an operator that produces a stream of results for a query
#[async_trait]
pub trait QueryProcessor: Send + Sync {
    type Output;
    type SpatialBounds: Send + Sync;
    type Selection: QueryAttributeSelection;
    type ResultDescription: ResultDescriptor<
            QueryRectangleSpatialBounds = Self::SpatialBounds,
            QueryRectangleAttributeSelection = Self::Selection,
        >;
    /// inner logic of the processor
    async fn _query<'a>(
        &'a self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>>;

    async fn query<'a>(
        &'a self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.result_descriptor().validate_query(&query)?;

        #[allow(clippy::used_underscore_items)] // TODO: maybe rename?
        Ok(Box::pin(
            ctx.abort_registration()
                .wrap(self._query(query, ctx).await?),
        ))
    }

    fn result_descriptor(&self) -> &Self::ResultDescription;
}

/// Advanced methods for query processors
#[async_trait]
pub trait QueryProcessorExt: QueryProcessor {
    /// Query the processor and retrieve a stream of results.
    ///
    /// This stream owns the processor and the query context to provide a static lifetime.
    /// Thus, it can be stored in a struct.
    async fn query_into_owned_stream(
        self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>, // TODO: query by reference
        ctx: Box<dyn QueryContext>,
    ) -> Result<OwnedQueryResultStream<Self>>
    where
        Self: Sized + 'static,
    {
        Ok(
            OwnedQueryResultStream::try_new_async_send(self, ctx, |processor, ctx| {
                processor.query(query, ctx.as_ref())
            })
            .await?,
        )
    }

    /// [`Self::query_into_owned_stream`], boxed. The returned future is boxed too, so awaiting it
    /// inside another task keeps the processor's trait object type out of that task's `Send` inference.
    async fn query_into_owned_boxed_stream(
        self,
        query: QueryRectangle<Self::SpatialBounds, Self::Selection>,
        ctx: Box<dyn QueryContext>,
    ) -> Result<BoxStream<'static, Result<Self::Output>>>
    where
        Self: Sized + 'static,
        Self::Output: Send + 'static,
    {
        Ok(self.query_into_owned_stream(query, ctx).await?.boxed())
    }
}

impl<Q> QueryProcessorExt for Q where Q: QueryProcessor {}

/// An instantiation of a raster operator that produces a stream of raster results for a query
#[async_trait]
pub trait RasterQueryProcessor:
    QueryProcessor<
        Output = RasterTile2D<Self::RasterType>,
        SpatialBounds = GridBoundingBox2D,
        Selection = BandSelection,
        ResultDescription = RasterResultDescriptor,
    > + Sync
    + Send
{
    type RasterType: Pixel;

    async fn raster_query<'a>(
        &'a self,
        query: RasterQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<RasterTile2D<Self::RasterType>>>> {
        self.query(query, ctx).await
    }

    fn boxed(
        self,
    ) -> Box<
        dyn RasterQueryProcessor<
                RasterType = Self::RasterType,
                Output = RasterTile2D<Self::RasterType>,
                SpatialBounds = GridBoundingBox2D,
                Selection = BandSelection,
                ResultDescription = RasterResultDescriptor,
            >,
    >
    where
        Self: Sized + 'static,
    {
        Box::new(self)
    }

    fn raster_result_descriptor(&self) -> &RasterResultDescriptor {
        self.result_descriptor()
    }

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>>;

    async fn time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        let rdt = self.raster_result_descriptor().time;
        if let Some(regular_time) = rdt.dimension.unwrap_regular() {
            let iter = regular_time.intersecting_intervals(query)?.map(Result::Ok);
            return Ok(futures::StreamExt::boxed(futures::stream::iter(iter)));
        }

        debug!("Delegating time query to the query processors implementation",); // TODO: get operator name in debug output
        #[allow(clippy::used_underscore_items)] // TODO: maybe rename?
        Ok(Box::pin(
            ctx.abort_registration()
                .wrap(self._time_query(query, ctx).await?),
        ))
    }

    /// Inner logic of [`Self::footprint_query`]. It has no default, so that each processor
    /// decides: processors that only pass tiles through forward it to their source, others
    /// without a better answer give [`FootprintBounds::Unknown`] for each step with
    /// [`crate::engine::unknown_footprints`].
    ///
    /// The time steps are those of [`Self::time_query`], which stays the one place that says when
    /// a processor has time steps; this method adds where their data is. Each implementation has
    /// a test that compares the two and the tiles of the real query with the footprints (see
    /// `checked_footprints` in the footprint test helpers).
    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        _detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>>;

    /// For each time step of `query`, tells where the raster may contain data.
    ///
    /// Yields the same time steps as [`Self::time_query`], each exactly once and in time order.
    /// This is a stream and not a map, so that a long time range is never held in memory as a
    /// whole. A footprint is a superset: a step can
    /// be empty (no data), have boxes (data only inside of them) or be
    /// [`FootprintBounds::Unknown`] (data anywhere). The stream ends with
    /// [`crate::error::Error::QueryCanceled`] when the query is aborted, so a cut off stream
    /// never looks complete.
    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        #[allow(clippy::used_underscore_items)] // like `query` and `time_query`
        Ok(Box::pin(
            ctx.abort_registration()
                .wrap(self._footprint_query(query, detail, ctx).await?),
        ))
    }
}

pub type BoxRasterQueryProcessor<P> = Box<
    dyn RasterQueryProcessor<
            RasterType = P,
            Output = RasterTile2D<P>,
            SpatialBounds = GridBoundingBox2D,
            Selection = BandSelection,
            ResultDescription = RasterResultDescriptor,
        >,
>;

/// An instantiation of a vector operator that produces a stream of vector results for a query
#[async_trait]
pub trait VectorQueryProcessor: Sync + Send {
    type VectorType;
    async fn vector_query<'a>(
        &'a self,
        query: VectorQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::VectorType>>>;

    fn boxed(self) -> Box<dyn VectorQueryProcessor<VectorType = Self::VectorType>>
    where
        Self: Sized + 'static,
    {
        Box::new(self)
    }

    fn vector_result_descriptor(&self) -> &VectorResultDescriptor;
}

#[async_trait]
impl<S, VD> VectorQueryProcessor for S
where
    S: QueryProcessor<
            Output = VD,
            SpatialBounds = BoundingBox2D,
            Selection = ColumnSelection,
            ResultDescription = VectorResultDescriptor,
        > + Sync
        + Send,
{
    type VectorType = VD;

    async fn vector_query<'a>(
        &'a self,
        query: VectorQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::VectorType>>> {
        self.query(query, ctx).await
    }

    fn vector_result_descriptor(&self) -> &VectorResultDescriptor {
        self.result_descriptor()
    }
}

/// An instantiation of a plot operator that produces a stream of vector results for a query
#[async_trait]
pub trait PlotQueryProcessor: Sync + Send {
    type OutputFormat;

    fn plot_type(&self) -> &'static str;

    async fn plot_query<'a>(
        &'a self,
        query: PlotQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<Self::OutputFormat>;

    fn boxed(self) -> Box<dyn PlotQueryProcessor<OutputFormat = Self::OutputFormat>>
    where
        Self: Sized + 'static,
    {
        Box::new(self)
    }
}

// The boxes only delegate: they pass the queries on as they are, without the validation and the
// abort registration of the provided methods, which the processor inside adds itself.
// Otherwise, a box around a processor would validate the query before the processor inside can say
// to which operator an invalid query belongs (`ErrorContextProcessor`).

#[async_trait]
impl<T, S, U, R> QueryProcessor
    for Box<dyn QueryProcessor<Output = T, SpatialBounds = S, Selection = U, ResultDescription = R>>
where
    S: AxisAlignedRectangle + Send + Sync,
    U: QueryAttributeSelection,
    R: ResultDescriptor<QueryRectangleSpatialBounds = S, QueryRectangleAttributeSelection = U>,
{
    type Output = T;
    type SpatialBounds = S;
    type Selection = U;
    type ResultDescription = R;

    async fn _query<'a>(
        &'a self,
        query: QueryRectangle<S, U>, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().query(query, ctx).await
    }

    async fn query<'a>(
        &'a self,
        query: QueryRectangle<S, U>,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().query(query, ctx).await
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.as_ref().result_descriptor()
    }
}

#[async_trait]
impl<T> QueryProcessor for BoxRasterQueryProcessor<T>
where
    T: Pixel,
{
    type Output = RasterTile2D<T>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().raster_query(query, ctx).await
    }

    async fn query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().raster_query(query, ctx).await
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.as_ref().raster_result_descriptor()
    }
}

#[async_trait]
impl<T: Pixel> RasterQueryProcessor for BoxRasterQueryProcessor<T> {
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.as_ref().time_query(query, ctx).await
    }

    async fn time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.as_ref().time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        self.as_ref().footprint_query(query, detail, ctx).await
    }

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        self.as_ref().footprint_query(query, detail, ctx).await
    }
}

#[async_trait]
impl<V> QueryProcessor for Box<dyn VectorQueryProcessor<VectorType = V>>
where
    V: 'static,
{
    type Output = V;
    type SpatialBounds = BoundingBox2D;
    type Selection = ColumnSelection;
    type ResultDescription = VectorResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: VectorQueryRectangle, // TODO: query by reference
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().vector_query(query, ctx).await
    }

    async fn query<'a>(
        &'a self,
        query: VectorQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.as_ref().vector_query(query, ctx).await
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        self.as_ref().vector_result_descriptor()
    }
}

/// An enum to differentiate between outputs of raster processors
pub enum TypedRasterQueryProcessor {
    U8(BoxRasterQueryProcessor<u8>),
    U16(BoxRasterQueryProcessor<u16>),
    U32(BoxRasterQueryProcessor<u32>),
    U64(BoxRasterQueryProcessor<u64>),
    I8(BoxRasterQueryProcessor<i8>),
    I16(BoxRasterQueryProcessor<i16>),
    I32(BoxRasterQueryProcessor<i32>),
    I64(BoxRasterQueryProcessor<i64>),
    F32(BoxRasterQueryProcessor<f32>),
    F64(BoxRasterQueryProcessor<f64>),
}

impl DynamicRasterDataType for TypedRasterQueryProcessor {
    fn raster_data_type(&self) -> geoengine_datatypes::raster::RasterDataType {
        match self {
            Self::U8(_) => geoengine_datatypes::raster::RasterDataType::U8,
            Self::U16(_) => geoengine_datatypes::raster::RasterDataType::U16,
            Self::U32(_) => geoengine_datatypes::raster::RasterDataType::U32,
            Self::U64(_) => geoengine_datatypes::raster::RasterDataType::U64,
            Self::I8(_) => geoengine_datatypes::raster::RasterDataType::I8,
            Self::I16(_) => geoengine_datatypes::raster::RasterDataType::I16,
            Self::I32(_) => geoengine_datatypes::raster::RasterDataType::I32,
            Self::I64(_) => geoengine_datatypes::raster::RasterDataType::I64,
            Self::F32(_) => geoengine_datatypes::raster::RasterDataType::F32,
            Self::F64(_) => geoengine_datatypes::raster::RasterDataType::F64,
        }
    }
}

impl std::fmt::Debug for TypedRasterQueryProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let interals = "RasterQueryProcessor"; // TODO: implement debug for children
        match self {
            Self::U8(_) => f.debug_tuple("U8").field(&interals).finish(),
            Self::U16(_) => f.debug_tuple("U16").field(&interals).finish(),
            Self::U32(_) => f.debug_tuple("U32").field(&interals).finish(),
            Self::U64(_) => f.debug_tuple("U64").field(&interals).finish(),
            Self::I8(_) => f.debug_tuple("I8").field(&interals).finish(),
            Self::I16(_) => f.debug_tuple("I16").field(&interals).finish(),
            Self::I32(_) => f.debug_tuple("I32").field(&interals).finish(),
            Self::I64(_) => f.debug_tuple("I64").field(&interals).finish(),
            Self::F32(_) => f.debug_tuple("F32").field(&interals).finish(),
            Self::F64(_) => f.debug_tuple("F64").field(&interals).finish(),
        }
    }
}

impl TypedRasterQueryProcessor {
    pub fn get_u8(self) -> Option<BoxRasterQueryProcessor<u8>> {
        match self {
            Self::U8(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_u16(self) -> Option<BoxRasterQueryProcessor<u16>> {
        match self {
            Self::U16(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_u32(self) -> Option<BoxRasterQueryProcessor<u32>> {
        match self {
            Self::U32(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_u64(self) -> Option<BoxRasterQueryProcessor<u64>> {
        match self {
            Self::U64(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_i8(self) -> Option<BoxRasterQueryProcessor<i8>> {
        match self {
            Self::I8(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_i16(self) -> Option<BoxRasterQueryProcessor<i16>> {
        match self {
            Self::I16(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_i32(self) -> Option<BoxRasterQueryProcessor<i32>> {
        match self {
            Self::I32(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_i64(self) -> Option<BoxRasterQueryProcessor<i64>> {
        match self {
            Self::I64(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_f32(self) -> Option<BoxRasterQueryProcessor<f32>> {
        match self {
            Self::F32(r) => Some(r),
            _ => None,
        }
    }
    pub fn get_f64(self) -> Option<BoxRasterQueryProcessor<f64>> {
        match self {
            Self::F64(r) => Some(r),
            _ => None,
        }
    }

    pub fn into_u8(self) -> BoxRasterQueryProcessor<u8> {
        match self {
            Self::U8(r) => r,
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_u16(self) -> BoxRasterQueryProcessor<u16> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => r,
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_u32(self) -> BoxRasterQueryProcessor<u32> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => r,
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_u64(self) -> BoxRasterQueryProcessor<u64> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => r,
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_f32(self) -> BoxRasterQueryProcessor<f32> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => r,
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_i8(self) -> BoxRasterQueryProcessor<i8> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => r,
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_i16(self) -> BoxRasterQueryProcessor<i16> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => r,
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_i32(self) -> BoxRasterQueryProcessor<i32> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => r,
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_i64(self) -> BoxRasterQueryProcessor<i64> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => r,
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
        }
    }

    pub fn into_f64(self) -> BoxRasterQueryProcessor<f64> {
        match self {
            Self::U8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::U64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I8(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I16(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::I64(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F32(r) => RasterTypeConversionQueryProcessor::new(r).boxed(),
            Self::F64(r) => r,
        }
    }

    pub fn result_descriptor(&self) -> &RasterResultDescriptor {
        match self {
            Self::U8(r) => r.raster_result_descriptor(),
            Self::U16(r) => r.raster_result_descriptor(),
            Self::U32(r) => r.raster_result_descriptor(),
            Self::U64(r) => r.raster_result_descriptor(),
            Self::I8(r) => r.raster_result_descriptor(),
            Self::I16(r) => r.raster_result_descriptor(),
            Self::I32(r) => r.raster_result_descriptor(),
            Self::I64(r) => r.raster_result_descriptor(),
            Self::F32(r) => r.raster_result_descriptor(),
            Self::F64(r) => r.raster_result_descriptor(),
        }
    }
}

impl From<BoxRasterQueryProcessor<u8>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<u8>) -> Self {
        TypedRasterQueryProcessor::U8(value)
    }
}

impl From<BoxRasterQueryProcessor<i8>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<i8>) -> Self {
        TypedRasterQueryProcessor::I8(value)
    }
}

impl From<BoxRasterQueryProcessor<u16>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<u16>) -> Self {
        TypedRasterQueryProcessor::U16(value)
    }
}

impl From<BoxRasterQueryProcessor<i16>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<i16>) -> Self {
        TypedRasterQueryProcessor::I16(value)
    }
}

impl From<BoxRasterQueryProcessor<u32>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<u32>) -> Self {
        TypedRasterQueryProcessor::U32(value)
    }
}

impl From<BoxRasterQueryProcessor<i32>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<i32>) -> Self {
        TypedRasterQueryProcessor::I32(value)
    }
}

impl From<BoxRasterQueryProcessor<u64>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<u64>) -> Self {
        TypedRasterQueryProcessor::U64(value)
    }
}
impl From<BoxRasterQueryProcessor<i64>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<i64>) -> Self {
        TypedRasterQueryProcessor::I64(value)
    }
}
impl From<BoxRasterQueryProcessor<f32>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<f32>) -> Self {
        TypedRasterQueryProcessor::F32(value)
    }
}
impl From<BoxRasterQueryProcessor<f64>> for TypedRasterQueryProcessor {
    fn from(value: BoxRasterQueryProcessor<f64>) -> Self {
        TypedRasterQueryProcessor::F64(value)
    }
}

/// An enum that contains all possible query processor variants
pub enum TypedVectorQueryProcessor {
    Data(Box<dyn VectorQueryProcessor<VectorType = DataCollection>>),
    MultiPoint(Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>),
    MultiLineString(Box<dyn VectorQueryProcessor<VectorType = MultiLineStringCollection>>),
    MultiPolygon(Box<dyn VectorQueryProcessor<VectorType = MultiPolygonCollection>>),
}

impl TypedVectorQueryProcessor {
    pub fn data(self) -> Option<Box<dyn VectorQueryProcessor<VectorType = DataCollection>>> {
        if let TypedVectorQueryProcessor::Data(p) = self {
            Some(p)
        } else {
            None
        }
    }

    pub fn multi_point(
        self,
    ) -> Option<Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>> {
        if let TypedVectorQueryProcessor::MultiPoint(p) = self {
            Some(p)
        } else {
            None
        }
    }

    pub fn multi_line_string(
        self,
    ) -> Option<Box<dyn VectorQueryProcessor<VectorType = MultiLineStringCollection>>> {
        if let TypedVectorQueryProcessor::MultiLineString(p) = self {
            Some(p)
        } else {
            None
        }
    }

    pub fn multi_polygon(
        self,
    ) -> Option<Box<dyn VectorQueryProcessor<VectorType = MultiPolygonCollection>>> {
        if let TypedVectorQueryProcessor::MultiPolygon(p) = self {
            Some(p)
        } else {
            None
        }
    }
}

impl TypedVectorQueryProcessor {
    fn type_str(&self) -> &str {
        match self {
            TypedVectorQueryProcessor::Data(_) => "Data",
            TypedVectorQueryProcessor::MultiPoint(_) => "MultiPoint",
            TypedVectorQueryProcessor::MultiLineString(_) => "MultiLineString",
            TypedVectorQueryProcessor::MultiPolygon(_) => "MultiPolygon",
        }
    }
}

impl TryFrom<TypedVectorQueryProcessor>
    for Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>
{
    type Error = crate::error::Error;

    fn try_from(value: TypedVectorQueryProcessor) -> Result<Self, Self::Error> {
        if let TypedVectorQueryProcessor::MultiPoint(p) = value {
            Ok(p)
        } else {
            Err(crate::error::Error::InvalidVectorType {
                expected: "MultiPointCollection".to_string(),
                found: value.type_str().to_string(),
            })
        }
    }
}

impl TryFrom<TypedVectorQueryProcessor>
    for Box<dyn VectorQueryProcessor<VectorType = MultiLineStringCollection>>
{
    type Error = crate::error::Error;

    fn try_from(value: TypedVectorQueryProcessor) -> Result<Self, Self::Error> {
        if let TypedVectorQueryProcessor::MultiLineString(p) = value {
            Ok(p)
        } else {
            Err(crate::error::Error::InvalidVectorType {
                expected: "MultiLineStringCollection".to_string(),
                found: value.type_str().to_string(),
            })
        }
    }
}

impl TryFrom<TypedVectorQueryProcessor>
    for Box<dyn VectorQueryProcessor<VectorType = MultiPolygonCollection>>
{
    type Error = crate::error::Error;

    fn try_from(value: TypedVectorQueryProcessor) -> Result<Self, Self::Error> {
        if let TypedVectorQueryProcessor::MultiPolygon(p) = value {
            Ok(p)
        } else {
            Err(crate::error::Error::InvalidVectorType {
                expected: "MultiPolygonCollection".to_string(),
                found: value.type_str().to_string(),
            })
        }
    }
}

impl TryFrom<TypedVectorQueryProcessor>
    for Box<dyn VectorQueryProcessor<VectorType = DataCollection>>
{
    type Error = crate::error::Error;

    fn try_from(value: TypedVectorQueryProcessor) -> Result<Self, Self::Error> {
        if let TypedVectorQueryProcessor::Data(p) = value {
            Ok(p)
        } else {
            Err(crate::error::Error::InvalidVectorType {
                expected: "DataCollection".to_string(),
                found: value.type_str().to_string(),
            })
        }
    }
}

impl From<Box<dyn VectorQueryProcessor<VectorType = DataCollection>>>
    for TypedVectorQueryProcessor
{
    fn from(value: Box<dyn VectorQueryProcessor<VectorType = DataCollection>>) -> Self {
        TypedVectorQueryProcessor::Data(value)
    }
}

impl From<Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>>
    for TypedVectorQueryProcessor
{
    fn from(value: Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>) -> Self {
        TypedVectorQueryProcessor::MultiPoint(value)
    }
}

impl From<Box<dyn VectorQueryProcessor<VectorType = MultiLineStringCollection>>>
    for TypedVectorQueryProcessor
{
    fn from(value: Box<dyn VectorQueryProcessor<VectorType = MultiLineStringCollection>>) -> Self {
        TypedVectorQueryProcessor::MultiLineString(value)
    }
}

impl From<Box<dyn VectorQueryProcessor<VectorType = MultiPolygonCollection>>>
    for TypedVectorQueryProcessor
{
    fn from(value: Box<dyn VectorQueryProcessor<VectorType = MultiPolygonCollection>>) -> Self {
        TypedVectorQueryProcessor::MultiPolygon(value)
    }
}

/// An enum that contains all possible query processor variants
pub enum TypedPlotQueryProcessor {
    JsonPlain(Box<dyn PlotQueryProcessor<OutputFormat = serde_json::Value>>),
    JsonVega(Box<dyn PlotQueryProcessor<OutputFormat = PlotData>>),
    ImagePng(Box<dyn PlotQueryProcessor<OutputFormat = Vec<u8>>>),
}

impl From<&TypedPlotQueryProcessor> for PlotOutputFormat {
    fn from(typed_processor: &TypedPlotQueryProcessor) -> Self {
        match typed_processor {
            TypedPlotQueryProcessor::JsonPlain(_) => PlotOutputFormat::JsonPlain,
            TypedPlotQueryProcessor::JsonVega(_) => PlotOutputFormat::JsonVega,
            TypedPlotQueryProcessor::ImagePng(_) => PlotOutputFormat::ImagePng,
        }
    }
}

impl TypedPlotQueryProcessor {
    pub fn plot_type(&self) -> &'static str {
        match self {
            TypedPlotQueryProcessor::JsonPlain(p) => p.plot_type(),
            TypedPlotQueryProcessor::JsonVega(p) => p.plot_type(),
            TypedPlotQueryProcessor::ImagePng(p) => p.plot_type(),
        }
    }

    pub fn json_plain(
        self,
    ) -> Option<Box<dyn PlotQueryProcessor<OutputFormat = serde_json::Value>>> {
        if let TypedPlotQueryProcessor::JsonPlain(p) = self {
            Some(p)
        } else {
            None
        }
    }

    pub fn json_vega(self) -> Option<Box<dyn PlotQueryProcessor<OutputFormat = PlotData>>> {
        if let TypedPlotQueryProcessor::JsonVega(p) = self {
            Some(p)
        } else {
            None
        }
    }

    pub fn image_png(self) -> Option<Box<dyn PlotQueryProcessor<OutputFormat = Vec<u8>>>> {
        if let TypedPlotQueryProcessor::ImagePng(p) = self {
            Some(p)
        } else {
            None
        }
    }
}

/// Maps a `TypedVectorQueryProcessor` to another `TypedVectorQueryProcessor` by calling a function on its variant.
/// Call via `map_typed_query_processor!(input, processor => function)`.
#[macro_export]
macro_rules! map_typed_query_processor {
    ($input:expr, $processor:ident => $function_call:expr) => {
        map_typed_query_processor!(
            @variants $input, $processor => $function_call,
            Data, MultiPoint, MultiLineString, MultiPolygon
        )
    };

    (@variants $input:expr, $processor:ident => $function_call:expr, $($variant:tt),+) => {
        match $input {
            $(
                $crate::engine::TypedVectorQueryProcessor::$variant($processor) => {
                    $crate::engine::TypedVectorQueryProcessor::$variant($function_call)
                }
            )+
        }
    };
}

/// In the case that it is required to store a query stream in a struct with a static lifetime,
///  one can use this struct.
/// This struct owns the query processor and the query context and thus ensures that the query
/// has the lifetime dependencies it needs.
#[self_referencing]
pub struct OwnedQueryResultStream<Q>
where
    Q: QueryProcessor + 'static,
{
    processor: Q,
    ctx: Box<dyn QueryContext>,
    #[borrows(processor, ctx)]
    #[covariant]
    stream: BoxStream<'this, Result<Q::Output>>,
}

impl<Q> OwnedQueryResultStream<Q>
where
    Q: QueryProcessor + 'static,
{
    /// Stop/drop the current stream and return the query processor.
    pub fn into_query_processor(self) -> Q {
        self.into_heads().processor
    }
}

impl<Q> Stream for OwnedQueryResultStream<Q>
where
    Q: QueryProcessor + 'static,
{
    type Item = Result<Q::Output>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.with_stream_mut(|stream| Pin::new(stream).poll_next(cx))
    }
}
