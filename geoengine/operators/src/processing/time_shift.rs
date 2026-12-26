use crate::engine::{
    CanonicOperatorName, ExecutionContext, InitializedRasterOperator,
    InitializedSingleRasterOrVectorOperator, InitializedSources, InitializedVectorOperator,
    Operator, OperatorName, ProcessingGraphOperatorPath, QueryContext, QueryProcessor,
    RasterOperator, RasterQueryProcessor, RasterResultDescriptor, ResultDescriptor,
    SingleRasterOrVectorSource, TypedRasterOperator, TypedRasterQueryProcessor,
    TypedVectorOperator, TypedVectorQueryProcessor, VectorOperator, VectorQueryProcessor,
    VectorResultDescriptor,
};
use crate::optimization::OptimizationError;
use crate::util::Result;
use crate::util::input::RasterOrVectorOperator;
use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use geoengine_datatypes::collections::{
    FeatureCollection, FeatureCollectionInfos, FeatureCollectionModifications,
};
use geoengine_datatypes::error::BoxedResultExt;
use geoengine_datatypes::primitives::{
    ColumnSelection, Duration, Geometry, RasterQueryRectangle, SpatialResolution, TimeDimension,
    TimeGranularity, TimeInstance, TimeInterval,
};
use geoengine_datatypes::primitives::{TimeStep, VectorQueryRectangle};
use geoengine_datatypes::raster::{Pixel, RasterTile2D};
use geoengine_datatypes::util::arrow::ArrowTyped;
use geoengine_error::ErrorSource;
use geoengine_error::classified_error;
use serde::{Deserialize, Serialize};

/// Project the query rectangle to a new time interval.
pub type TimeShift = Operator<TimeShiftParams, SingleRasterOrVectorSource>;

impl OperatorName for TimeShift {
    const TYPE_NAME: &'static str = "TimeShift";
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum TimeShiftParams {
    /// Shift the query rectangle relative with a time step
    #[serde(rename_all = "camelCase")]
    Relative {
        granularity: TimeGranularity,
        value: i32,
    },
    /// Set the time interval to a fixed value
    #[serde(rename_all = "camelCase")]
    Absolute { time_interval: TimeInterval },
}

pub trait TimeShiftOperation: Send + Sync + Copy {
    type State: Send + Sync + Copy;

    fn shift(
        &self,
        time_interval: TimeInterval,
    ) -> Result<(TimeInterval, Self::State), TimeShiftError>;

    fn reverse_shift(
        &self,
        time_interval: TimeInterval,
        state: Self::State,
    ) -> Result<TimeInterval, TimeShiftError>;
}

#[derive(Debug, Clone, Copy)]
pub struct RelativeForwardShift {
    step: TimeStep,
}

impl TimeShiftOperation for RelativeForwardShift {
    type State = ();

    fn shift(
        &self,
        time_interval: TimeInterval,
    ) -> Result<(TimeInterval, Self::State), TimeShiftError> {
        let time_interval = time_interval + self.step;
        let time_interval = time_interval.boxed_context(error::TimeOverflow)?;
        Ok((time_interval, ()))
    }

    fn reverse_shift(
        &self,
        time_interval: TimeInterval,
        _state: Self::State,
    ) -> Result<TimeInterval, TimeShiftError> {
        let reversed_time_interval = time_interval - self.step;
        reversed_time_interval.boxed_context(error::TimeOverflow)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RelativeBackwardShift {
    step: TimeStep,
}

impl TimeShiftOperation for RelativeBackwardShift {
    type State = ();

    fn shift(
        &self,
        time_interval: TimeInterval,
    ) -> Result<(TimeInterval, Self::State), TimeShiftError> {
        let time_interval = time_interval - self.step;
        let time_interval = time_interval.boxed_context(error::TimeOverflow)?;
        Ok((time_interval, ()))
    }

    fn reverse_shift(
        &self,
        time_interval: TimeInterval,
        _state: Self::State,
    ) -> Result<TimeInterval, TimeShiftError> {
        let reversed_time_interval = time_interval + self.step;
        reversed_time_interval.boxed_context(error::TimeOverflow)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AbsoluteShift {
    time_interval: TimeInterval,
}

impl TimeShiftOperation for AbsoluteShift {
    type State = (Duration, Duration);

    fn shift(
        &self,
        time_interval: TimeInterval,
    ) -> Result<(TimeInterval, Self::State), TimeShiftError> {
        let time_start_difference = time_interval.start() - self.time_interval.start();
        let time_end_difference = time_interval.end() - self.time_interval.end();

        Ok((
            self.time_interval,
            (time_start_difference, time_end_difference),
        ))
    }

    fn reverse_shift(
        &self,
        time_interval: TimeInterval,
        (time_start_difference, time_end_difference): Self::State,
    ) -> Result<TimeInterval, TimeShiftError> {
        let t1 = time_interval.start() + time_start_difference.num_milliseconds();
        let t2 = time_interval.end() + time_end_difference.num_milliseconds();
        TimeInterval::new(t1, t2).boxed_context(error::FaultyTimeInterval { t1, t2 })
    }
}

#[classified_error(module = error, strict)]
pub enum TimeShiftError {
    #[error(internal, "Output type must match the type of the source")]
    UnmatchedOutput,
    #[error(
        invalid_input,
        caused_by,
        recover(geoengine_datatypes::error::Error),
        "Shifting the time led to an overflowing time interval"
    )]
    TimeOverflow { source: Box<dyn ErrorSource> },
    #[error(
        invalid_input,
        caused_by,
        recover(geoengine_datatypes::error::Error),
        "Shifting the time to a faulty time interval: {t1} / {t2}"
    )]
    FaultyTimeInterval {
        source: Box<dyn ErrorSource>,
        t1: TimeInstance,
        t2: TimeInstance,
    },
    #[error(
        internal,
        caused_by,
        recover(geoengine_datatypes::error::Error),
        "Modifying the timestamps of the feature collection failed"
    )]
    FeatureCollectionTimeModification { source: Box<dyn ErrorSource> },
}

#[async_trait]
impl VectorOperator for TimeShift {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedVectorOperator>> {
        let name = CanonicOperatorName::from(&self);

        let init_sources = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?;

        match (init_sources.source, self.params.clone()) {
            (
                InitializedSingleRasterOrVectorOperator::Vector(source),
                TimeShiftParams::Relative { granularity, value },
            ) if value.is_positive() => {
                let shift = RelativeForwardShift {
                    step: TimeStep {
                        granularity,
                        step: value.unsigned_abs(),
                    },
                };

                let result_descriptor = shift_result_descriptor(source.result_descriptor(), shift);

                Ok(Box::new(InitializedVectorTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (
                InitializedSingleRasterOrVectorOperator::Vector(source),
                TimeShiftParams::Relative { granularity, value },
            ) => {
                let shift = RelativeBackwardShift {
                    step: TimeStep {
                        granularity,
                        step: value.unsigned_abs(),
                    },
                };

                let result_descriptor = shift_result_descriptor(source.result_descriptor(), shift);

                Ok(Box::new(InitializedVectorTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (
                InitializedSingleRasterOrVectorOperator::Vector(source),
                TimeShiftParams::Absolute { time_interval },
            ) => {
                let shift = AbsoluteShift { time_interval };

                let result_descriptor = source
                    .result_descriptor()
                    .map_time(|time| time.map(|_| time_interval));

                Ok(Box::new(InitializedVectorTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (InitializedSingleRasterOrVectorOperator::Raster(_), _) => {
                Err(TimeShiftError::UnmatchedOutput.into())
            }
        }
    }

    span_fn!(TimeShift);
}

#[async_trait]
impl RasterOperator for TimeShift {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let name = CanonicOperatorName::from(&self);

        let init_sources = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?;

        match (init_sources.source, self.params.clone()) {
            (
                InitializedSingleRasterOrVectorOperator::Raster(source),
                TimeShiftParams::Relative { granularity, value },
            ) if value.is_positive() => {
                let shift = RelativeForwardShift {
                    step: TimeStep {
                        granularity,
                        step: value.unsigned_abs(),
                    },
                };

                let mut result_descriptor =
                    shift_result_descriptor(source.result_descriptor(), shift);
                result_descriptor.time.dimension =
                    shift_time_dimension(result_descriptor.time.dimension, shift, granularity);

                Ok(Box::new(InitializedRasterTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (
                InitializedSingleRasterOrVectorOperator::Raster(source),
                TimeShiftParams::Relative { granularity, value },
            ) => {
                let shift = RelativeBackwardShift {
                    step: TimeStep {
                        granularity,
                        step: value.unsigned_abs(),
                    },
                };

                let mut result_descriptor =
                    shift_result_descriptor(source.result_descriptor(), shift);
                result_descriptor.time.dimension =
                    shift_time_dimension(result_descriptor.time.dimension, shift, granularity);

                Ok(Box::new(InitializedRasterTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (
                InitializedSingleRasterOrVectorOperator::Raster(source),
                TimeShiftParams::Absolute { time_interval },
            ) => {
                let shift = AbsoluteShift { time_interval };

                let mut result_descriptor = source
                    .result_descriptor()
                    .map_time(|time| time.map(|_| time_interval));
                // where the steps of the result are depends on the query
                result_descriptor.time.dimension = TimeDimension::Irregular;

                Ok(Box::new(InitializedRasterTimeShift {
                    name,
                    path,
                    params: self.params.clone(),
                    source,
                    result_descriptor,
                    shift,
                }))
            }
            (InitializedSingleRasterOrVectorOperator::Vector(_), _) => {
                Err(TimeShiftError::UnmatchedOutput.into())
            }
        }
    }

    span_fn!(TimeShift);
}

/// The result has the opposite shift of the query.
fn shift_result_descriptor<R: ResultDescriptor, S: TimeShiftOperation<State = ()>>(
    result_descriptor: &R,
    shift: S,
) -> R {
    result_descriptor.map_time(|time| time.and_then(|time| shift.reverse_shift(time, ()).ok()))
}

/// The time steps of the result of a relative shift by a step of `granularity`. They are only
/// regular if the shift moves all steps of the source alike, e.g. not for days shifted by a month.
fn shift_time_dimension<S: TimeShiftOperation<State = ()>>(
    dimension: TimeDimension,
    shift: S,
    granularity: TimeGranularity,
) -> TimeDimension {
    let is_calendar = |granularity| {
        matches!(
            granularity,
            TimeGranularity::Months | TimeGranularity::Years
        )
    };

    dimension
        .unwrap_regular()
        .filter(|regular| is_calendar(regular.step.granularity) == is_calendar(granularity))
        .and_then(|regular| {
            let origin = TimeInterval::new_instant(regular.origin).ok()?;
            let origin = shift.reverse_shift(origin, ()).ok()?.start();
            Some(TimeDimension::new_regular(origin, regular.step))
        })
        .unwrap_or(TimeDimension::Irregular)
}

pub struct InitializedVectorTimeShift<Shift: TimeShiftOperation> {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: TimeShiftParams,
    source: Box<dyn InitializedVectorOperator>,
    result_descriptor: VectorResultDescriptor,
    shift: Shift,
}

pub struct InitializedRasterTimeShift<Shift: TimeShiftOperation> {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: TimeShiftParams,
    source: Box<dyn InitializedRasterOperator>,
    result_descriptor: RasterResultDescriptor,
    shift: Shift,
}

#[async_trait::async_trait]
impl<Shift: TimeShiftOperation + 'static> InitializedVectorOperator
    for InitializedVectorTimeShift<Shift>
{
    fn result_descriptor(&self) -> &VectorResultDescriptor {
        &self.result_descriptor
    }

    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        let source_processor = self.source.query_processor()?;

        Ok(
            call_on_generic_vector_processor!(source_processor, processor => VectorTimeShiftProcessor {
                processor,
                result_descriptor: self.result_descriptor.clone(),
                shift: self.shift,
            }.boxed().into()),
        )
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        TimeShift::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    async fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedVectorOperator, OptimizationError> {
        Ok(VectorOperator::typed(TimeShift {
            params: self.params.clone(),
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Vector(
                    self.source.optimize(target_resolution).await?,
                ),
            },
        }))
    }
}

#[async_trait::async_trait]
impl<Shift: TimeShiftOperation + 'static> InitializedRasterOperator
    for InitializedRasterTimeShift<Shift>
{
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let source_processor = self.source.query_processor()?;

        Ok(
            call_on_generic_raster_processor!(source_processor, processor => RasterTimeShiftProcessor {
                processor,
                result_descriptor: self.result_descriptor.clone(),
                shift: self.shift,
            }.boxed().into()),
        )
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        TimeShift::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    async fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        Ok(RasterOperator::typed(TimeShift {
            params: self.params.clone(),
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(
                    self.source.optimize(target_resolution).await?,
                ),
            },
        }))
    }
}

pub struct RasterTimeShiftProcessor<Q, P, Shift: TimeShiftOperation>
where
    Q: RasterQueryProcessor<RasterType = P>,
{
    processor: Q,
    result_descriptor: RasterResultDescriptor,
    shift: Shift,
}

pub struct VectorTimeShiftProcessor<Q, G, Shift: TimeShiftOperation>
where
    G: Geometry,
    Q: VectorQueryProcessor<VectorType = FeatureCollection<G>>,
{
    processor: Q,
    result_descriptor: VectorResultDescriptor,
    shift: Shift,
}

#[async_trait]
impl<Q, G, Shift> VectorQueryProcessor for VectorTimeShiftProcessor<Q, G, Shift>
where
    G: Geometry + ArrowTyped + 'static,
    Q: VectorQueryProcessor<VectorType = FeatureCollection<G>>,
    Shift: TimeShiftOperation + 'static,
{
    type VectorType = FeatureCollection<G>;

    async fn vector_query<'a>(
        &'a self,
        query: VectorQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::VectorType>>> {
        let (time_interval, state) = self.shift.shift(query.time_interval())?;

        let query = VectorQueryRectangle::new(
            query.spatial_bounds(),
            time_interval,
            ColumnSelection::all(),
        );
        let stream = self.processor.vector_query(query, ctx).await?;

        let stream = stream.then(move |collection| async move {
            let collection = collection?;
            let shift = self.shift;

            crate::util::spawn_blocking(move || {
                let time_intervals = collection
                    .time_intervals()
                    .iter()
                    .map(move |time| shift.reverse_shift(*time, state))
                    .collect::<Result<Vec<TimeInterval>, TimeShiftError>>()?;

                collection
                    .replace_time(&time_intervals)
                    .boxed_context(error::FeatureCollectionTimeModification)
                    .map_err(Into::into)
            })
            .await?
        });

        Ok(stream.boxed())
    }

    fn vector_result_descriptor(&self) -> &VectorResultDescriptor {
        &self.result_descriptor
    }
}

#[async_trait]
impl<Q, P, Shift> QueryProcessor for RasterTimeShiftProcessor<Q, P, Shift>
where
    Q: RasterQueryProcessor<RasterType = P>,
    P: Pixel,
    Shift: TimeShiftOperation,
{
    type Output = RasterTile2D<P>;
    type SpatialBounds = Q::SpatialBounds;
    type ResultDescription = RasterResultDescriptor;
    type Selection = Q::Selection;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let (time_interval, state) = self.shift.shift(query.time_interval())?;
        let query = query.select_time_interval(time_interval);
        let stream = self.processor.raster_query(query, ctx).await?;

        let stream = stream.map(move |raster| {
            // reverse time shift for results
            let mut raster = raster?;

            raster.time = self.shift.reverse_shift(raster.time, state)?;

            Ok(raster)
        });

        Ok(Box::pin(stream))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }
}

#[async_trait]
impl<Q, P, Shift> RasterQueryProcessor for RasterTimeShiftProcessor<Q, P, Shift>
where
    P: Pixel,
    Q: RasterQueryProcessor<RasterType = P>,
    Shift: TimeShiftOperation,
{
    type RasterType = P;

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        let (time_interval, state) = self.shift.shift(query)?;
        let stream = self.processor.time_query(time_interval, ctx).await?;

        let stream = stream
            .map(move |ti| {
                // reverse time shift for results
                ti.and_then(|t| self.shift.reverse_shift(t, state).map_err(Into::into)) // TODO: maybe we need a time_query error...
            })
            .boxed();

        Ok(stream)
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: crate::engine::FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<crate::engine::Footprint>>> {
        let (time_interval, state) = self.shift.shift(query.time_interval())?;
        let stream = self
            .processor
            .footprint_query(query.select_time_interval(time_interval), detail, ctx)
            .await?;

        Ok(stream
            .map(move |footprint| {
                footprint.and_then(|footprint| {
                    Ok(crate::engine::Footprint {
                        time: self.shift.reverse_shift(footprint.time, state)?,
                        bounds: footprint.bounds,
                    })
                })
            })
            .boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        engine::{
            MockExecutionContext, MultipleRasterSources, SingleRasterSource,
            StatisticsWrappingMockExecutionContext, TimeDescriptor,
            footprint_test_util::{source, tile_box, tile_in},
        },
        meta::quota::{QuotaCheck, QuotaTracking},
        mock::MockFeatureCollectionSource,
        processing::{
            Aggregation, Expression, ExpressionParams, RasterStacker, RasterStackerParams,
            TemporalRasterAggregation, TemporalRasterAggregationParameters,
        },
        source::{GdalSource, GdalSourceParameters},
        util::{gdal::add_ndvi_dataset, input::RasterOrVectorOperator, test::AsciiRasterTilesExt},
    };
    use futures::StreamExt;
    use geoengine_datatypes::{
        collections::{ChunksEqualIgnoringCacheHint, MultiPointCollection},
        dataset::NamedData,
        primitives::{
            BandSelection, BoundingBox2D, CacheHint, DateTime, MultiPoint, TimeGranularity,
        },
        raster::{
            Grid2D, GridBoundingBox2D, GridIndexAccess, GridShape2D, RasterDataType, RenameBands,
            TileSize,
        },
        util::test::{AsciiRasterTiles, TestDefault, assert_raster_tiles_eq_ascii},
    };
    use indoc::indoc;

    #[test]
    fn test_ser_de_absolute() {
        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(
                    GdalSource {
                        params: GdalSourceParameters::new(NamedData::with_system_name(
                            "test-raster",
                        )),
                    }
                    .typed(),
                ),
            },
            params: TimeShiftParams::Absolute {
                time_interval: TimeInterval::new_unchecked(
                    DateTime::new_utc(2011, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2012, 1, 1, 0, 0, 0),
                ),
            },
        };

        let serialized = serde_json::to_value(&time_shift).unwrap();

        assert_eq!(
            serialized,
            serde_json::json!({
                "params": {
                    "type": "absolute",
                    "timeInterval": {
                        "start": 1_293_840_000_000_i64,
                        "end": 1_325_376_000_000_i64
                    }
                },
                "sources": {
                    "source": {
                        "type": "GdalSource",
                        "params": {
                            "data": "test-raster",
                        }
                    }
                }
            })
        );

        let deserialized: TimeShift = serde_json::from_value(serialized).unwrap();

        assert_eq!(time_shift.params, deserialized.params);
    }

    #[test]
    fn test_ser_de_relative() {
        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(
                    GdalSource {
                        params: GdalSourceParameters::new(NamedData::with_system_name(
                            "test-raster",
                        )),
                    }
                    .typed(),
                ),
            },
            params: TimeShiftParams::Relative {
                granularity: TimeGranularity::Years,
                value: 1,
            },
        };

        let serialized = serde_json::to_value(&time_shift).unwrap();

        assert_eq!(
            serialized,
            serde_json::json!({
                "params": {
                    "type": "relative",
                    "granularity": "years",
                    "value": 1
                },
                "sources": {
                    "source": {
                        "type": "GdalSource",
                        "params": {
                            "data": "test-raster",
                        }
                    }
                }
            })
        );

        let deserialized: TimeShift = serde_json::from_value(serialized).unwrap();

        assert_eq!(time_shift.params, deserialized.params);
    }

    #[tokio::test]
    async fn test_absolute_vector_shift() {
        let execution_context = MockExecutionContext::test_default();
        let query_context = execution_context.mock_query_context_test_default();

        let source = MockFeatureCollectionSource::single(
            MultiPointCollection::from_data(
                MultiPoint::many(vec![(0., 0.), (1., 1.), (2., 2.)]).unwrap(),
                vec![
                    TimeInterval::new(
                        DateTime::new_utc(2009, 1, 1, 0, 0, 0),
                        DateTime::new_utc_with_millis(2010, 12, 31, 23, 59, 59, 999),
                    )
                    .unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2009, 6, 3, 0, 0, 0),
                        DateTime::new_utc(2010, 7, 14, 0, 0, 0),
                    )
                    .unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                        DateTime::new_utc_with_millis(2011, 3, 31, 23, 59, 59, 999),
                    )
                    .unwrap(),
                ],
                Default::default(),
                CacheHint::no_cache(),
            )
            .unwrap(),
        );

        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Vector(source.typed()),
            },
            params: TimeShiftParams::Absolute {
                time_interval: TimeInterval::new(
                    DateTime::new_utc(2009, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2009, 6, 1, 0, 0, 0),
                )
                .unwrap(),
            },
        };

        let query_processor = VectorOperator::typed(time_shift)
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let mut stream = query_processor
            .vector_query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new((0., 0.).into(), (2., 2.).into()).unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2009, 1, 1, 0, 0, 0),
                        DateTime::new_utc(2012, 1, 1, 0, 0, 0),
                    )
                    .unwrap(),
                    ColumnSelection::all(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(collection) = stream.next().await {
            result.push(collection.unwrap());
        }

        assert_eq!(result.len(), 1);

        let expected = MultiPointCollection::from_data(
            MultiPoint::many(vec![(0., 0.)]).unwrap(),
            vec![
                TimeInterval::new(
                    DateTime::new_utc(2009, 1, 1, 0, 0, 0),
                    DateTime::new_utc_with_millis(2013, 8, 1, 23, 59, 59, 999),
                )
                .unwrap(),
            ],
            Default::default(),
            CacheHint::no_cache(),
        )
        .unwrap();

        assert!(result[0].chunks_equal_ignoring_cache_hint(&expected));
    }

    #[tokio::test]
    async fn test_relative_vector_shift() {
        let execution_context = MockExecutionContext::test_default();
        let query_context = execution_context.mock_query_context_test_default();

        let source = MockFeatureCollectionSource::single(
            MultiPointCollection::from_data(
                MultiPoint::many(vec![(0., 0.), (1., 1.), (2., 2.)]).unwrap(),
                vec![
                    TimeInterval::new(
                        DateTime::new_utc(2009, 1, 1, 0, 0, 0),
                        DateTime::new_utc_with_millis(2010, 12, 31, 23, 59, 59, 999),
                    )
                    .unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2009, 6, 3, 0, 0, 0),
                        DateTime::new_utc(2010, 7, 14, 0, 0, 0),
                    )
                    .unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                        DateTime::new_utc_with_millis(2011, 3, 31, 23, 59, 59, 999),
                    )
                    .unwrap(),
                ],
                Default::default(),
                CacheHint::no_cache(),
            )
            .unwrap(),
        );

        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Vector(source.typed()),
            },
            params: TimeShiftParams::Relative {
                granularity: TimeGranularity::Years,
                value: -1,
            },
        };

        let query_processor = VectorOperator::typed(time_shift)
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let mut stream = query_processor
            .vector_query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new((0., 0.).into(), (2., 2.).into()).unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                        DateTime::new_utc(2011, 1, 1, 0, 0, 0),
                    )
                    .unwrap(),
                    ColumnSelection::all(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(collection) = stream.next().await {
            result.push(collection.unwrap());
        }

        assert_eq!(result.len(), 1);

        let expected = MultiPointCollection::from_data(
            MultiPoint::many(vec![(0., 0.), (1., 1.)]).unwrap(),
            vec![
                TimeInterval::new(
                    DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                    DateTime::new_utc_with_millis(2011, 12, 31, 23, 59, 59, 999),
                )
                .unwrap(),
                TimeInterval::new(
                    DateTime::new_utc(2010, 6, 3, 0, 0, 0),
                    DateTime::new_utc(2011, 7, 14, 0, 0, 0),
                )
                .unwrap(),
            ],
            Default::default(),
            CacheHint::no_cache(),
        )
        .unwrap();

        assert!(result[0].chunks_equal_ignoring_cache_hint(&expected));
    }

    #[tokio::test]
    async fn test_absolute_raster_shift() {
        // three years of 2×1 tiles, the value encodes the year and the tile column
        let raster = AsciiRasterTiles::new(indoc! {"
            [2010-01-01, 2011-01-01)
            +-------+-------+
            | 10 10 | 11 11 |
            | 10 10 | 11 11 |
            | 10 10 | 11 11 |
            +-------+-------+

            [2011-01-01, 2012-01-01)
            +-------+-------+
            | 20 20 | 21 21 |
            | 20 20 | 21 21 |
            | 20 20 | 21 21 |
            +-------+-------+

            [2012-01-01, 2013-01-01)
            +-------+-------+
            | 30 30 | 31 31 |
            | 30 30 | 31 31 |
            | 30 30 | 31 31 |
            +-------+-------+
            "})
        .tile_origin([-1, 0]);
        let mrs = raster.mock_raster_source::<u8>().typed();

        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(mrs),
            },
            params: TimeShiftParams::Absolute {
                time_interval: TimeInterval::new_unchecked(
                    DateTime::new_utc(2011, 1, 1, 0, 0, 0),
                    DateTime::new_utc(2012, 1, 1, 0, 0, 0),
                ),
            },
        };

        let execution_context =
            MockExecutionContext::new_with_tiling_spec(raster.tiling_specification());

        let query_context = execution_context.mock_query_context_test_default();

        let query_processor = RasterOperator::typed(time_shift)
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();

        let mut stream = query_processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 3]).unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                        DateTime::new_utc(2011, 1, 1, 0, 0, 0),
                    )
                    .unwrap(),
                    BandSelection::first(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(tile) = stream.next().await {
            result.push(tile.unwrap());
        }

        assert_raster_tiles_eq_ascii(
            &result,
            &AsciiRasterTiles::new(indoc! {"
                [2010-01-01, 2011-01-01)
                +-------+-------+
                | 20 20 | 21 21 |
                | 20 20 | 21 21 |
                | 20 20 | 21 21 |
                +-------+-------+
            "})
            .tile_origin([-1, 0]),
        );
    }

    #[tokio::test]
    async fn test_relative_raster_shift() {
        // three years of 2×1 tiles, the value encodes the year and the tile column
        let raster = AsciiRasterTiles::new(indoc! {"
            [2010-01-01, 2011-01-01)
            +-------+-------+
            | 10 10 | 11 11 |
            | 10 10 | 11 11 |
            | 10 10 | 11 11 |
            +-------+-------+

            [2011-01-01, 2012-01-01)
            +-------+-------+
            | 20 20 | 21 21 |
            | 20 20 | 21 21 |
            | 20 20 | 21 21 |
            +-------+-------+

            [2012-01-01, 2013-01-01)
            +-------+-------+
            | 30 30 | 31 31 |
            | 30 30 | 31 31 |
            | 30 30 | 31 31 |
            +-------+-------+
            "})
        .tile_origin([-1, 0]);
        let mrs = raster.mock_raster_source::<u8>().typed();

        let time_shift = TimeShift {
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(mrs),
            },
            params: TimeShiftParams::Relative {
                granularity: TimeGranularity::Years,
                value: 1,
            },
        };

        let execution_context =
            MockExecutionContext::new_with_tiling_spec(raster.tiling_specification());
        let query_context = execution_context.mock_query_context_test_default();

        let query_processor = RasterOperator::typed(time_shift)
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();

        let mut stream = query_processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 3]).unwrap(),
                    TimeInterval::new(
                        DateTime::new_utc(2010, 1, 1, 0, 0, 0),
                        DateTime::new_utc(2011, 1, 1, 0, 0, 0),
                    )
                    .unwrap(),
                    BandSelection::first(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(tile) = stream.next().await {
            result.push(tile.unwrap());
        }

        assert_raster_tiles_eq_ascii(
            &result,
            &AsciiRasterTiles::new(indoc! {"
                [2010-01-01, 2011-01-01)
                +-------+-------+
                | 20 20 | 21 21 |
                | 20 20 | 21 21 |
                | 20 20 | 21 21 |
                +-------+-------+
            "})
            .tile_origin([-1, 0]),
        );
    }

    #[tokio::test]
    async fn test_expression_on_shifted_raster() {
        let mut execution_context = MockExecutionContext::test_default();

        let ndvi_source = GdalSource {
            params: GdalSourceParameters::new(add_ndvi_dataset(&mut execution_context)),
        }
        .typed();

        let shifted_ndvi_source = RasterOperator::typed(TimeShift {
            params: TimeShiftParams::Relative {
                granularity: TimeGranularity::Months,
                value: -1,
            },
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(ndvi_source.clone()),
            },
        });

        let expression = Expression {
            params: ExpressionParams {
                expression: "A - B".to_string(),
                output_type: RasterDataType::F64,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![ndvi_source, shifted_ndvi_source],
                    },
                }
                .typed(),
            },
        }
        .typed();

        let query_processor = expression
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_f64()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let mut stream = query_processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(-90, 89, -180, 179).unwrap(), // Note: this is not the actual bounding box of the NDVI dataset. The pixel size is 0.1!
                    TimeInterval::new_instant(DateTime::new_utc(2014, 3, 1, 0, 0, 0)).unwrap(),
                    BandSelection::first(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(tile) = stream.next().await {
            result.push(tile.unwrap());
        }

        assert_eq!(result.len(), 4);
        assert_eq!(
            result[0].time,
            TimeInterval::new(
                DateTime::new_utc(2014, 3, 1, 0, 0, 0),
                DateTime::new_utc(2014, 4, 1, 0, 0, 0)
            )
            .unwrap()
        );
    }

    #[tokio::test]
    async fn test_expression_on_absolute_shifted_raster() {
        let mut execution_context = MockExecutionContext::test_default();

        let ndvi_source = GdalSource {
            params: GdalSourceParameters::new(add_ndvi_dataset(&mut execution_context)),
        }
        .typed();

        let shifted_ndvi_source = RasterOperator::typed(TimeShift {
            params: TimeShiftParams::Absolute {
                time_interval: TimeInterval::new_instant(DateTime::new_utc(2014, 5, 1, 0, 0, 0))
                    .unwrap(),
            },
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(ndvi_source),
            },
        });

        let query_processor = shifted_ndvi_source
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let mut stream = query_processor
            .raster_query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(-90, 89, -180, 179).unwrap(), // Note: this is not the actual bounding box of the NDVI dataset. The pixel size is 0.1!
                    TimeInterval::new_instant(DateTime::new_utc(2014, 3, 1, 0, 0, 0)).unwrap(),
                    BandSelection::first(),
                ),
                &query_context,
            )
            .await
            .unwrap();

        let mut result = Vec::new();
        while let Some(tile) = stream.next().await {
            result.push(tile.unwrap());
        }

        assert_eq!(result.len(), 4);
        assert_eq!(
            result[0].time,
            TimeInterval::new(
                DateTime::new_utc(2014, 3, 1, 0, 0, 0),
                DateTime::new_utc(2014, 4, 1, 0, 0, 0)
            )
            .unwrap()
        );
    }

    struct UnlimitedQuota;

    #[async_trait]
    impl QuotaCheck for UnlimitedQuota {
        async fn ensure_quota_available(&self) -> Result<()> {
            Ok(())
        }
    }

    fn day(day: u8, hour: u8) -> TimeInstance {
        DateTime::new_utc(2001, 1, day, hour, 0, 0).into()
    }

    /// Sums windows of two days over daily steps, the first one starting on January 1st at
    /// `start_hour` with the value 1, the next one with the value 2, and so on.
    async fn sums_of_two_days(
        start_hour: u8,
        shift_hours: Option<i32>,
        cache_raster_operators: bool,
    ) -> Vec<(TimeInterval, Option<u8>)> {
        let daily = (1..=7)
            .map(|d| RasterTile2D {
                grid_array: Grid2D::new_filled(GridShape2D::new_2d(2, 2), d).into(),
                ..tile_in(
                    TimeInterval::new_unchecked(day(d, start_hour), day(d + 1, start_hour)),
                    0,
                    0,
                    false,
                )
            })
            .collect();
        let mut raster = source(
            daily,
            1,
            TimeDescriptor::new_regular_with_origin_at_start(
                TimeInterval::new_unchecked(day(1, start_hour), day(8, start_hour)),
                TimeStep::days(1).unwrap(),
            ),
        );
        if let Some(value) = shift_hours {
            raster = RasterOperator::typed(TimeShift {
                params: TimeShiftParams::Relative {
                    granularity: TimeGranularity::Hours,
                    value,
                },
                sources: SingleRasterOrVectorSource {
                    source: raster.into(),
                },
            });
        }
        let aggregation = TemporalRasterAggregation {
            params: TemporalRasterAggregationParameters {
                aggregation: Aggregation::Sum {
                    ignore_no_data: true,
                },
                window: TimeStep::days(2).unwrap(),
                window_reference: Some(day(3, 0)),
                output_type: None,
            },
            sources: SingleRasterSource { raster },
        }
        .typed();

        let mut execution_context = StatisticsWrappingMockExecutionContext::test_default();
        execution_context.cache_raster_operators = cache_raster_operators;
        execution_context.inner.tiling_specification.tile_size = TileSize::new_unchecked(2, 2);
        let mut query_context = execution_context.inner.mock_query_context_test_default();
        query_context.quota_checker = Some(Box::new(UnlimitedQuota));
        query_context.quota_tracking = Some(QuotaTracking::new(
            tokio::sync::mpsc::unbounded_channel().0,
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
        ));

        aggregation
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap()
            .raster_query(
                RasterQueryRectangle::new(
                    tile_box(0),
                    TimeInterval::new_unchecked(day(3, 0), day(7, 0)),
                    BandSelection::first(),
                ),
                &query_context,
            )
            .await
            .unwrap()
            .map(|tile| {
                let tile = tile.unwrap();
                (tile.time, tile.get_at_grid_index([0, 0]).unwrap())
            })
            .collect()
            .await
    }

    #[tokio::test]
    async fn it_aggregates_only_the_shifted_steps_of_a_window() {
        for (start_hour, shift_hours, sums) in [
            (0, None, [3 + 4, 5 + 6]),
            // the result has the opposite shift: noon to noon becomes the same day...
            (12, Some(12), [3 + 4, 5 + 6]),
            // ... or the next one
            (12, Some(-12), [2 + 3, 4 + 5]),
        ] {
            for cache_raster_operators in [false, true] {
                assert_eq!(
                    sums_of_two_days(start_hour, shift_hours, cache_raster_operators).await,
                    [
                        (
                            TimeInterval::new_unchecked(day(3, 0), day(5, 0)),
                            Some(sums[0])
                        ),
                        (
                            TimeInterval::new_unchecked(day(5, 0), day(7, 0)),
                            Some(sums[1])
                        )
                    ],
                    "shift {shift_hours:?}, cache {cache_raster_operators}"
                );
            }
        }
    }

    #[tokio::test]
    async fn it_describes_the_time_of_the_shifted_raster() {
        let noon = day(2, 12);
        let relative = |granularity, value| TimeShiftParams::Relative { granularity, value };
        let bounds = |start, end| Some(TimeInterval::new_unchecked(start, end));
        let days = TimeStep::days(1).unwrap();
        let months = TimeStep::months(1).unwrap();

        for (step, params, expected) in [
            (
                days,
                relative(TimeGranularity::Hours, 12),
                TimeDescriptor::new_regular(bounds(day(2, 0), day(4, 0)), day(2, 0), days),
            ),
            (
                days,
                relative(TimeGranularity::Hours, -12),
                TimeDescriptor::new_regular(bounds(day(3, 0), day(5, 0)), day(3, 0), days),
            ),
            (
                months,
                relative(TimeGranularity::Years, 1),
                TimeDescriptor::new_regular(
                    bounds(
                        DateTime::new_utc(2000, 1, 2, 12, 0, 0).into(),
                        DateTime::new_utc(2000, 1, 4, 12, 0, 0).into(),
                    ),
                    DateTime::new_utc(2000, 1, 2, 12, 0, 0).into(),
                    months,
                ),
            ),
            // months differ in length, so the steps do not stay regular
            (
                days,
                relative(TimeGranularity::Months, -1),
                TimeDescriptor::new_irregular(bounds(
                    DateTime::new_utc(2001, 2, 2, 12, 0, 0).into(),
                    DateTime::new_utc(2001, 2, 4, 12, 0, 0).into(),
                )),
            ),
            (
                months,
                relative(TimeGranularity::Days, 1),
                TimeDescriptor::new_irregular(bounds(day(1, 12), day(3, 12))),
            ),
            (
                days,
                TimeShiftParams::Absolute {
                    time_interval: TimeInterval::new_unchecked(day(7, 0), day(8, 0)),
                },
                TimeDescriptor::new_irregular(bounds(day(7, 0), day(8, 0))),
            ),
        ] {
            let time = TimeDescriptor::new_regular(bounds(noon, day(4, 12)), noon, step);
            let shifted = RasterOperator::typed(TimeShift {
                params: params.clone(),
                sources: SingleRasterOrVectorSource {
                    source: source(vec![], 1, time).into(),
                },
            })
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &MockExecutionContext::test_default(),
            )
            .await
            .unwrap();

            assert_eq!(shifted.result_descriptor().time, expected, "{params:?}");
        }
    }

    #[test]
    fn shift_eternal() {
        let eternal = TimeInterval::default();

        let f_shift = RelativeForwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let (shifted, state) = f_shift.shift(eternal).unwrap();
        assert_eq!(shifted, eternal);
        let reverse_shifted = f_shift.reverse_shift(eternal, state).unwrap();
        assert_eq!(reverse_shifted, eternal);

        let b_shift = RelativeBackwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let (shifted, state) = b_shift.shift(eternal).unwrap();
        assert_eq!(shifted, eternal);

        let reverse_shifted = b_shift.reverse_shift(eternal, state).unwrap();
        assert_eq!(reverse_shifted, eternal);
    }

    #[test]
    fn shift_begin_of_time() {
        let time = TimeInterval::new_unchecked(TimeInstance::MIN, TimeInstance::EPOCH_START);

        let f_shift = RelativeForwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let expected_shift =
            TimeInterval::new_unchecked(TimeInstance::MIN, TimeInstance::EPOCH_START + 1_000);

        let (shifted, state) = f_shift.shift(time).unwrap();
        assert_eq!(shifted, expected_shift);

        let reverse_shifted = f_shift.reverse_shift(expected_shift, state).unwrap();
        assert_eq!(reverse_shifted, time);

        let f_shift = RelativeBackwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let expected_shift =
            TimeInterval::new_unchecked(TimeInstance::MIN, TimeInstance::EPOCH_START - 1_000);

        let (shifted, state) = f_shift.shift(time).unwrap();
        assert_eq!(shifted, expected_shift);

        let reverse_shifted = f_shift.reverse_shift(expected_shift, state).unwrap();
        assert_eq!(reverse_shifted, time);
    }

    #[test]
    fn shift_end_of_time() {
        let time = TimeInterval::new_unchecked(TimeInstance::EPOCH_START, TimeInstance::MAX);

        let f_shift = RelativeForwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let expected_shift =
            TimeInterval::new_unchecked(TimeInstance::EPOCH_START + 1_000, TimeInstance::MAX);

        let (shifted, state) = f_shift.shift(time).unwrap();
        assert_eq!(shifted, expected_shift);

        let reverse_shifted = f_shift.reverse_shift(expected_shift, state).unwrap();
        assert_eq!(reverse_shifted, time);

        let f_shift = RelativeBackwardShift {
            step: TimeStep {
                granularity: TimeGranularity::Seconds,
                step: 1,
            },
        };

        let expected_shift =
            TimeInterval::new_unchecked(TimeInstance::EPOCH_START - 1_000, TimeInstance::MAX);

        let (shifted, state) = f_shift.shift(time).unwrap();
        assert_eq!(shifted, expected_shift);

        let reverse_shifted = f_shift.reverse_shift(expected_shift, state).unwrap();
        assert_eq!(reverse_shifted, time);
    }
}

#[cfg(test)]
mod footprint_tests {
    use super::*;
    use crate::engine::footprint_test_util::*;

    #[tokio::test]
    async fn it_time_shift_answers_with_the_output_times() {
        let shifted = RasterOperator::typed(TimeShift {
            params: TimeShiftParams::Relative {
                granularity: TimeGranularity::Millis,
                value: 5,
            },
            sources: SingleRasterOrVectorSource {
                source: stack_inputs().remove(0).into(),
            },
        });

        // shifted by one step, the output step [0, 5) reads the empty input step [5, 10)
        let footprints = checked_footprints(shifted, &[0]).await;

        assert_eq!(footprints[0].time, TimeInterval::new_unchecked(0, 5));
        assert!(footprints[0].bounds.is_empty());
    }
}
