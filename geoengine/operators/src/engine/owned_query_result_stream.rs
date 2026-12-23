#![expect(
    clippy::mem_forget,
    reason = "the generated code of `ouroboros` uses it"
)]

use super::{QueryContext, QueryProcessor};
use crate::util::Result;
use futures::Stream;
use futures::stream::BoxStream;
use geoengine_datatypes::primitives::QueryRectangle;
use ouroboros::self_referencing;
use std::pin::Pin;
use std::task::{Context, Poll};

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
    /// Query the `processor` and store it together with the stream of its results.
    pub(super) async fn query(
        processor: Q,
        query: QueryRectangle<Q::SpatialBounds, Q::Selection>,
        ctx: Box<dyn QueryContext>,
    ) -> Result<Self> {
        Self::try_new_async_send(processor, ctx, |processor, ctx| {
            processor.query(query, ctx.as_ref())
        })
        .await
    }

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
