use crate::engine::{ExecutionContext, QueryContext, VectorQueryProcessor, VectorResultDescriptor};
use crate::error::Error;
use crate::util::Result;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use geoengine_datatypes::collections::FeatureCollectionInfos;
use geoengine_datatypes::primitives::{
    BoundingBox2D, ColumnSelection, TimeInstance, TimeInterval, VectorQueryRectangle,
};
use std::collections::BTreeSet;

/// How many slice boundaries one scan of the vector input collects
pub const TIME_SCAN_BATCH_SIZE: usize = 1024;

/// The bounds of all features of a source, or the area of use of its spatial reference if they are unknown.
///
/// # Errors
/// Fails if neither of them is known.
pub fn feature_bounds(
    descriptor: &VectorResultDescriptor,
    context: &dyn ExecutionContext,
) -> Result<BoundingBox2D> {
    descriptor
        .bbox
        .or_else(|| {
            descriptor.spatial_reference.as_option().and_then(|srs| {
                context
                    .crs_metadata()
                    .lookup(srs)
                    .and_then(|metadata| metadata.area_of_use_projected::<BoundingBox2D>())
                    .ok()
            })
        })
        .ok_or(Error::NoSpatialBoundsAvailable)
}

/// Derives time slices from the times of the features of a vector input
pub struct FeatureTimeSlices<'a, C> {
    pub input: &'a dyn VectorQueryProcessor<VectorType = C>,
    /// The bounds of the input, used to scan all features for their times
    pub spatial_bounds: BoundingBox2D,
    /// How many slice boundaries one scan collects, must be positive
    pub batch_size: usize,
}

impl<C> Clone for FeatureTimeSlices<'_, C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C> Copy for FeatureTimeSlices<'_, C> {}

impl<'a, C> FeatureTimeSlices<'a, C>
where
    C: FeatureCollectionInfos + Send + 'static,
{
    /// The time slices between consecutive start and end times of all features.
    ///
    /// The vector stream is not sorted by time, so the next slice boundary is only known after
    /// reading all features.
    /// To keep the memory bounded, each scan of the input collects only the next
    /// `batch_size` boundaries and the input is scanned again for the following ones.
    pub fn slices(
        self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> BoxStream<'a, Result<TimeInterval>> {
        stream::try_unfold(
            Some(None),
            move |cursor: Option<Option<TimeInstance>>| async move {
                // `None`: done, `Some(None)`: first scan, `Some(Some(t))`: the next slice starts at `t`
                let Some(cursor) = cursor else {
                    return Ok::<_, Error>(None);
                };

                let (slice_start, scan) = match cursor {
                    None => {
                        // the first slice starts at the latest boundary at or before the query start
                        let scan = self
                            .scan_boundaries(
                                TimeInterval::default(),
                                query.start(),
                                Some(query.start()),
                                ctx,
                            )
                            .await?;
                        (scan.last_at_or_before.unwrap_or(TimeInstance::MIN), scan)
                    }
                    Some(start) => {
                        // only features that end after `start` have boundaries after it
                        let scan = self
                            .scan_boundaries(
                                TimeInterval::new_unchecked(start, TimeInstance::MAX),
                                start,
                                None,
                                ctx,
                            )
                            .await?;
                        (start, scan)
                    }
                };

                let exhausted = scan.next.len() < self.batch_size;

                let mut slices = Vec::with_capacity(scan.next.len() + 1);
                let mut start = slice_start;
                for &end in &scan.next {
                    slices.push(TimeInterval::new_unchecked(start, end));
                    start = end;
                }
                if exhausted {
                    slices.push(TimeInterval::new_unchecked(start, TimeInstance::MAX));
                }

                // the slices are contiguous, so all slices after the first one that does not intersect
                // the query are beyond the query
                let intersecting: Vec<TimeInterval> = slices
                    .into_iter()
                    .take_while(|slice| slice.intersects(&query))
                    .collect();

                let next_cursor = if exhausted
                    || !TimeInterval::new_unchecked(start, TimeInstance::MAX).intersects(&query)
                {
                    None
                } else {
                    Some(Some(start))
                };

                Ok(Some((
                    stream::iter(intersecting.into_iter().map(Ok)),
                    next_cursor,
                )))
            },
        )
        .try_flatten()
        .boxed()
    }

    /// Scans the features of `scan_time` for their start and end times.
    async fn scan_boundaries(
        self,
        scan_time: TimeInterval,
        after: TimeInstance,
        at_or_before: Option<TimeInstance>,
        ctx: &dyn QueryContext,
    ) -> Result<BoundaryScan> {
        let vector_query =
            VectorQueryRectangle::new(self.spatial_bounds, scan_time, ColumnSelection::all());
        let mut chunks = self.input.vector_query(vector_query, ctx).await?;

        let mut scan = BoundaryScan {
            last_at_or_before: None,
            next: BTreeSet::new(),
        };

        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            for time in chunk.time_intervals() {
                for boundary in [time.start(), time.end()] {
                    if boundary == TimeInstance::MIN || boundary == TimeInstance::MAX {
                        continue;
                    }

                    if let Some(at_or_before) = at_or_before
                        && boundary <= at_or_before
                    {
                        scan.last_at_or_before = scan.last_at_or_before.max(Some(boundary));
                    }

                    if boundary > after {
                        scan.insert_bounded(boundary, self.batch_size);
                    }
                }
            }
        }

        Ok(scan)
    }
}

/// The result of one scan for time slice boundaries
struct BoundaryScan {
    /// The latest boundary at or before the start of the query
    last_at_or_before: Option<TimeInstance>,
    /// The smallest boundaries after the cursor
    next: BTreeSet<TimeInstance>,
}

impl BoundaryScan {
    fn insert_bounded(&mut self, boundary: TimeInstance, max_len: usize) {
        if self.next.len() < max_len {
            self.next.insert(boundary);
        } else if self.next.last().is_some_and(|&last| boundary < last)
            && self.next.insert(boundary)
        {
            self.next.pop_last();
        }
    }
}
