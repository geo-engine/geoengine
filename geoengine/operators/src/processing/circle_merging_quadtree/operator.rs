use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use geoengine_datatypes::collections::{
    BuilderProvider, FeatureCollectionInfos, GeoFeatureCollectionRowBuilder, MultiPointCollection,
    VectorDataType,
};
use geoengine_datatypes::primitives::{
    BoundingBox2D, FeatureDataType, FeatureDataValue, FiniteBoundingBox2D, Measurement, MultiPoint,
    MultiPointAccess, RegularTimeDimension, SpatialBounded, SpatialResolution, TimeGranularity,
    TimeInstance, TimeInterval, TimeStep, VectorQueryRectangle,
};
use geoengine_datatypes::primitives::{CacheHint, ColumnSelection};
use geoengine_datatypes::util::{NonNegativeFiniteF64, PositiveFiniteF64};
use serde::{Deserialize, Serialize};
use snafu::ensure;

use crate::adapters::FeatureCollectionStreamExt;
use crate::engine::{
    CanonicOperatorName, ExecutionContext, InitializedSources, InitializedVectorOperator, Operator,
    OperatorName, ProcessingGraphOperatorPath, QueryContext, QueryProcessor, SingleVectorSource,
    TypedVectorOperator, TypedVectorQueryProcessor, VectorColumnInfo, VectorOperator,
    VectorQueryProcessor, VectorResultDescriptor,
};
use crate::error::{self, Error};
use crate::optimization::OptimizationError;
use crate::processing::circle_merging_quadtree::circle_of_points::CircleOfPoints;
use crate::processing::circle_merging_quadtree::circle_radius_model::LogScaledRadius;
use crate::util::feature_time_slices::{FeatureTimeSlices, TIME_SCAN_BATCH_SIZE, feature_bounds};
use crate::util::{Result, spawn_blocking_with_thread_pool};

use super::aggregates::{
    AttributeAggregate, AttributeAggregateType, AttributeColumn, PointAttributes,
};
use super::circle_radius_model::CircleRadiusModel;
use super::grid::Grid;
use super::quadtree::{CircleMergingQuadtree, MAX_ITEMS_PER_NODE};

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct VisualPointClusteringParams {
    pub min_radius_px: PositiveFiniteF64,
    pub delta_px: NonNegativeFiniteF64,
    pub resolution: PositiveFiniteF64,
    pub radius_column: String,
    pub count_column: String,
    // sorted, because the id of a processing graph and the canonic name depend on the order
    pub column_aggregates: BTreeMap<String, AttributeAggregateDef>,
    /// Which points are clustered together
    // not serialized by default, so that the canonic name of existing graphs stays the same
    #[serde(default, skip_serializing_if = "is_default")]
    pub time: ClusteringTime,
    /// The time of the circles
    #[serde(default, skip_serializing_if = "is_default")]
    pub circle_time: CircleTime,
}

/// Which points are clustered together, depending on their times.
///
/// Except for [`Self::QueryInterval`], the points form time slices that do not depend on the query.
/// A query clusters all points of each slice it intersects, even if it covers only a part of the slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClusteringTime {
    /// All points that intersect the query time.
    ///
    /// The circles then depend on the query, so they are not cached.
    #[default]
    QueryInterval,
    /// Regular time slices of length `step`, aligned to `reference` (default: Unix epoch).
    /// Each slice contains all points whose time interval intersects it.
    Regular {
        step: TimeStep,
        reference: Option<TimeInstance>,
    },
    /// All points, regardless of their times, in one slice that is valid forever
    AllFeatures,
    /// Every start and end time of a point is a slice boundary
    FeatureTimes,
}

/// The time of a circle
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum CircleTime {
    /// From the start of the first to the end of the last of its points, limited to the time slice
    #[default]
    Points,
    /// The whole time slice
    Slice,
}

/// Whether a parameter can be left out in the serialization
fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct AttributeAggregateDef {
    pub column_name: String,
    pub aggregate_type: AttributeAggregateType,
    // if measurement is unset, it will be taken from the source result descriptor
    pub measurement: Option<Measurement>,
}

pub type VisualPointClustering = Operator<VisualPointClusteringParams, SingleVectorSource>;

impl OperatorName for VisualPointClustering {
    const TYPE_NAME: &'static str = "VisualPointClustering";
}

#[async_trait]
impl VectorOperator for VisualPointClustering {
    async fn _initialize(
        mut self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn ExecutionContext,
    ) -> Result<Box<dyn InitializedVectorOperator>> {
        ensure!(!self.params.radius_column.is_empty(), error::EmptyInput);
        ensure!(
            self.params.count_column != self.params.radius_column,
            error::DuplicateOutputColumns
        );

        let name = CanonicOperatorName::from(&self);

        let radius_model = LogScaledRadius::new(self.params.min_radius_px, self.params.delta_px);

        let initialized_sources = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?;
        let vector_source = initialized_sources.vector;

        ensure!(
            vector_source.result_descriptor().data_type == VectorDataType::MultiPoint,
            error::InvalidType {
                expected: VectorDataType::MultiPoint.to_string(),
                found: vector_source.result_descriptor().data_type.to_string(),
            }
        );

        // check that all input columns exist
        for column_name in self.params.column_aggregates.keys() {
            let column_name_exists = vector_source
                .result_descriptor()
                .columns
                .contains_key(column_name);

            ensure!(
                column_name_exists,
                error::MissingInputColumn {
                    name: column_name.clone()
                }
            );
        }

        // check that there are no duplicates in the output columns
        let output_names: HashSet<&String> = self
            .params
            .column_aggregates
            .values()
            .map(|def| &def.column_name)
            .collect();
        ensure!(
            output_names.len() == self.params.column_aggregates.len(),
            error::DuplicateOutputColumns
        );

        // create schema for [`ResultDescriptor`]
        let mut new_columns: HashMap<String, VectorColumnInfo> =
            HashMap::with_capacity(self.params.column_aggregates.len());
        for (source_column, attribute_aggregate_def) in &mut self.params.column_aggregates {
            if attribute_aggregate_def.measurement.is_none() {
                // take it from source measurement

                attribute_aggregate_def.measurement = vector_source
                    .result_descriptor()
                    .column_measurement(source_column)
                    .cloned();
            }

            let data_type = match attribute_aggregate_def.aggregate_type {
                AttributeAggregateType::MeanNumber => FeatureDataType::Float,
                AttributeAggregateType::StringSample => FeatureDataType::Text,
                AttributeAggregateType::Null => {
                    return Err(Error::InvalidType {
                        expected: "not null".to_string(),
                        found: "null".to_string(),
                    });
                }
            };

            new_columns.insert(
                attribute_aggregate_def.column_name.clone(),
                VectorColumnInfo {
                    data_type,
                    measurement: attribute_aggregate_def.measurement.clone().into(),
                },
            );
        }

        // check that output schema does not interfere with count and radius columns
        ensure!(
            !new_columns.contains_key(&self.params.radius_column)
                && !new_columns.contains_key(&self.params.count_column),
            error::DuplicateOutputColumns
        );

        let in_desc = vector_source.result_descriptor();
        let time_slicing = TimeSlicing::new(&self.params, in_desc, context)?;

        Ok(InitializedVisualPointClustering {
            name,
            path,
            params: self.params.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: in_desc.spatial_reference,
                columns: new_columns,
                time: time_slicing.circle_bounds(in_desc.time, self.params.circle_time)?,
                bbox: in_desc.bbox,
            },
            vector_source,
            time_slicing,
            radius_model,
            radius_column: self.params.radius_column,
            count_column: self.params.count_column,
            attribute_mapping: self.params.column_aggregates,
            resolution: self.params.resolution,
        }
        .boxed())
    }

    span_fn!(VisualPointClustering);
}

pub struct InitializedVisualPointClustering {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    params: VisualPointClusteringParams,
    result_descriptor: VectorResultDescriptor,
    vector_source: Box<dyn InitializedVectorOperator>,
    time_slicing: TimeSlicing,
    radius_model: LogScaledRadius,
    radius_column: String,
    count_column: String,
    attribute_mapping: BTreeMap<String, AttributeAggregateDef>,
    resolution: PositiveFiniteF64,
}

#[async_trait::async_trait]
impl InitializedVectorOperator for InitializedVisualPointClustering {
    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        match self.vector_source.query_processor()? {
            TypedVectorQueryProcessor::MultiPoint(source) => {
                Ok(TypedVectorQueryProcessor::MultiPoint(
                    VisualPointClusteringProcessor::new(source, self).boxed(),
                ))
            }
            TypedVectorQueryProcessor::MultiLineString(_) => Err(error::Error::InvalidVectorType {
                expected: "MultiPoint".to_owned(),
                found: "MultiLineString".to_owned(),
            }),
            TypedVectorQueryProcessor::MultiPolygon(_) => Err(error::Error::InvalidVectorType {
                expected: "MultiPoint".to_owned(),
                found: "MultiPolygon".to_owned(),
            }),
            TypedVectorQueryProcessor::Data(_) => Err(error::Error::InvalidVectorType {
                expected: "MultiPoint".to_owned(),
                found: "Data".to_owned(),
            }),
        }
    }

    fn result_descriptor(&self) -> &VectorResultDescriptor {
        &self.result_descriptor
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        VisualPointClustering::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    async fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedVectorOperator, OptimizationError> {
        Ok(VisualPointClustering {
            params: self.params.clone(),
            sources: SingleVectorSource {
                vector: self.vector_source.optimize(target_resolution).await?,
            },
        }
        .typed())
    }
}

/// The [`ClusteringTime`] with all that is needed to calculate its time slices
#[derive(Debug, Clone, Copy)]
enum TimeSlicing {
    QueryInterval,
    Regular(RegularTimeDimension),
    AllFeatures,
    FeatureTimes {
        /// The bounds of the source, used to scan all points for their times
        spatial_bounds: BoundingBox2D,
    },
}

impl TimeSlicing {
    fn new(
        params: &VisualPointClusteringParams,
        source: &VectorResultDescriptor,
        context: &dyn ExecutionContext,
    ) -> Result<Self> {
        Ok(match params.time {
            ClusteringTime::QueryInterval => {
                ensure!(
                    params.circle_time == CircleTime::Points,
                    error::InvalidOperatorSpec {
                        reason: "The time mode `queryInterval` has no time slices, so the circles cannot get their time"
                            .to_string(),
                    }
                );
                Self::QueryInterval
            }
            ClusteringTime::Regular { step, reference } => {
                ensure!(
                    step.step > 0,
                    error::InvalidOperatorSpec {
                        reason: "The step of the time slices must be positive".to_string(),
                    }
                );
                let reference = reference.unwrap_or(TimeInstance::EPOCH_START);
                ensure!(
                    exists_in_every_step(reference, step),
                    error::InvalidOperatorSpec {
                        reason: "The reference of time slices of months or years must be on day 1 to 28, since not all months have the other days"
                            .to_string(),
                    }
                );
                Self::Regular(RegularTimeDimension::new(reference, step))
            }
            ClusteringTime::AllFeatures => Self::AllFeatures,
            ClusteringTime::FeatureTimes => Self::FeatureTimes {
                spatial_bounds: feature_bounds(source, context)?,
            },
        })
    }

    /// The time bounds of the circles for the time bounds of the source
    fn circle_bounds(
        self,
        source_bounds: Option<TimeInterval>,
        circle_time: CircleTime,
    ) -> Result<Option<TimeInterval>> {
        match (circle_time, self) {
            (CircleTime::Points, _) | (CircleTime::Slice, Self::QueryInterval) => Ok(source_bounds),
            // the last slice has an open end if the last point is an instant
            (CircleTime::Slice, Self::FeatureTimes { .. }) => Ok(source_bounds
                .map(|bounds| TimeInterval::new_unchecked(bounds.start(), TimeInstance::MAX))),
            (CircleTime::Slice, Self::Regular(dimension)) => source_bounds
                .map(|bounds| {
                    // a side stays open if its slice exceeds the times that can be represented
                    let start = dimension
                        .snap_prev(bounds.start())
                        .unwrap_or(TimeInstance::MIN);
                    // includes the slice that starts at the end, since it can contain an instant
                    let end = dimension
                        .snap_prev(bounds.end())
                        .and_then(|last_slice_start| last_slice_start + dimension.step)
                        .unwrap_or(TimeInstance::MAX);
                    TimeInterval::new(start, end)
                })
                .transpose()
                .map_err(Into::into),
            (CircleTime::Slice, Self::AllFeatures) => Ok(Some(TimeInterval::default())),
        }
    }
}

/// Whether the day of the `reference` exists in every month in which a step can start
fn exists_in_every_step(reference: TimeInstance, step: TimeStep) -> bool {
    const LAST_COMMON_DAY: u8 = 28;

    match step.granularity {
        TimeGranularity::Months | TimeGranularity::Years => reference
            .as_date_time()
            .is_some_and(|date_time| date_time.day() <= LAST_COMMON_DAY),
        TimeGranularity::Millis
        | TimeGranularity::Seconds
        | TimeGranularity::Minutes
        | TimeGranularity::Hours
        | TimeGranularity::Days => true,
    }
}

pub struct VisualPointClusteringProcessor {
    source: Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>,
    time_slicing: TimeSlicing,
    circle_time: CircleTime,
    radius_model: LogScaledRadius,
    radius_column: String,
    count_column: String,
    result_descriptor: VectorResultDescriptor,
    aggregate_columns: Arc<[AggregateColumn]>,
    resolution: PositiveFiniteF64,
}

/// A column of the source and how it is aggregated in a column of the output
#[derive(Debug, Clone)]
struct AggregateColumn {
    source: String,
    target: String,
    aggregate_type: AttributeAggregateType,
}

impl VisualPointClusteringProcessor {
    fn new(
        source: Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>,
        operator: &InitializedVisualPointClustering,
    ) -> Self {
        Self {
            source,
            time_slicing: operator.time_slicing,
            circle_time: operator.params.circle_time,
            radius_model: operator.radius_model,
            radius_column: operator.radius_column.clone(),
            count_column: operator.count_column.clone(),
            result_descriptor: operator.result_descriptor.clone(),
            aggregate_columns: operator
                .attribute_mapping
                .iter()
                .map(|(source, definition)| AggregateColumn {
                    source: source.clone(),
                    target: definition.column_name.clone(),
                    aggregate_type: definition.aggregate_type,
                })
                .collect(),
            resolution: operator.resolution,
        }
    }

    /// Clusters all points of a time slice and returns the circles that intersect the query time.
    async fn cluster_slice(
        &self,
        slice_query: VectorQueryRectangle,
        query_bounds: FiniteBoundingBox2D,
        query_time: TimeInterval,
        ctx: &dyn QueryContext,
    ) -> Result<MultiPointCollection> {
        let slice = match self.time_slicing {
            TimeSlicing::QueryInterval => None,
            TimeSlicing::Regular(_)
            | TimeSlicing::AllFeatures
            | TimeSlicing::FeatureTimes { .. } => Some(slice_query.time_interval()),
        };
        let scaled_radius_model = self.radius_model.with_scaled_radii(self.resolution)?;

        let mut state = GridState {
            grid: Grid::new(query_bounds, scaled_radius_model)?,
            slice,
            cache_hint: if slice.is_some() {
                CacheHint::max_duration()
            } else {
                // a part of the query time can have other circles
                CacheHint::no_cache()
            },
        };

        let mut chunks = self.source.query(slice_query, ctx).await?;

        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            let aggregate_columns = self.aggregate_columns.clone();

            state = spawn_blocking_with_thread_pool(ctx.thread_pool().clone(), move || {
                state.insert_chunk(&chunk, &aggregate_columns, query_bounds);
                state
            })
            .await?;
        }

        let circle_time = self.circle_time;
        let aggregate_columns = self.aggregate_columns.clone();
        let radius_column = self.radius_column.clone();
        let count_column = self.count_column.clone();
        let resolution = self.resolution;
        let column_types = self
            .result_descriptor
            .columns
            .iter()
            .map(|(name, column_info)| (name.clone(), column_info.data_type))
            .collect();

        spawn_blocking_with_thread_pool(ctx.thread_pool().clone(), move || {
            let cache_hint = state.cache_hint;

            let circles = state
                .merge_overlapping_circles(query_bounds)
                .into_iter()
                .filter_map(|mut circle| {
                    let Some(slice) = slice else {
                        return Some(circle);
                    };

                    circle.time_aggregate = match circle_time {
                        // a point can be valid in several slices, but each of them has its own circles
                        CircleTime::Points => circle.time_aggregate.intersect(&slice)?,
                        CircleTime::Slice => slice,
                    };

                    circle
                        .time_aggregate
                        .intersects(&query_time)
                        .then_some(circle)
                });

            Self::create_point_collection(
                circles,
                &aggregate_columns,
                &radius_column,
                &count_column,
                &column_types,
                cache_hint,
                resolution,
            )
        })
        .await?
    }

    fn create_point_collection(
        circles_of_points: impl Iterator<Item = CircleOfPoints>,
        aggregate_columns: &[AggregateColumn],
        radius_column: &str,
        count_column: &str,
        columns: &HashMap<String, FeatureDataType>,
        cache_hint: CacheHint,
        resolution: PositiveFiniteF64,
    ) -> Result<MultiPointCollection> {
        let mut builder = MultiPointCollection::builder();

        for (column, &data_type) in columns {
            builder.add_column(column.clone(), data_type)?;
        }

        builder.add_column(radius_column.to_string(), FeatureDataType::Float)?;
        builder.add_column(count_column.to_string(), FeatureDataType::Int)?;

        let mut builder = builder.finish_header();

        for circle_of_points in circles_of_points {
            builder.push_geometry(MultiPoint::new(vec![
                circle_of_points.circle.center().into(),
            ])?);
            builder.push_time_interval(circle_of_points.time_aggregate);

            builder.push_data(
                radius_column,
                FeatureDataValue::Float(circle_of_points.circle.radius().get() / resolution.get()),
            )?;
            builder.push_data(
                count_column,
                FeatureDataValue::Int(circle_of_points.number_of_points() as i64),
            )?;

            for (AggregateColumn { target: column, .. }, aggregate) in aggregate_columns
                .iter()
                .zip(circle_of_points.attribute_aggregates)
            {
                match aggregate {
                    AttributeAggregate::MeanNumber(mean_aggregator) => {
                        builder.push_data(column, FeatureDataValue::Float(mean_aggregator.mean))?;
                    }
                    AttributeAggregate::StringSample(string_sampler) => {
                        builder.push_data(
                            column,
                            FeatureDataValue::Text(string_sampler.texts().join(", ")),
                        )?;
                    }
                    AttributeAggregate::Null => {
                        builder.push_null(column)?;
                    }
                }
            }

            builder.finish_row();
        }

        builder.cache_hint(cache_hint);

        builder.build().map_err(Into::into)
    }
}

/// The points of all chunks so far, merged by grid cell
struct GridState {
    grid: Grid<LogScaledRadius>,
    /// Only points that intersect the time slice are clustered, or all if there are no slices
    slice: Option<TimeInterval>,
    cache_hint: CacheHint,
}

impl GridState {
    fn insert_chunk(
        &mut self,
        chunk: &MultiPointCollection,
        aggregate_columns: &[AggregateColumn],
        query_bounds: FiniteBoundingBox2D,
    ) {
        let columns: Vec<AttributeColumn> = aggregate_columns
            .iter()
            .map(|column| AttributeColumn {
                data: chunk.data(&column.source).ok(),
                aggregate_type: column.aggregate_type,
            })
            .collect();

        for feature in chunk {
            if self
                .slice
                .is_some_and(|slice| !feature.time_interval.intersects(&slice))
            {
                continue;
            }

            let attributes = PointAttributes {
                columns: &columns,
                row: feature.index(),
            };

            // each point of a multi-point counts on its own, including its attribute values
            for coordinate in feature.geometry.points() {
                // a multi-point that intersects the query can have points outside of it
                if let Some(coordinate) = query_bounds.coordinate_inside(*coordinate) {
                    self.grid
                        .insert(coordinate, feature.time_interval, attributes);
                }
            }
        }

        self.cache_hint.merge_with(&chunk.cache_hint);
    }

    /// Merges the circles of different grid cells until none of them overlap.
    fn merge_overlapping_circles(
        self,
        query_bounds: FiniteBoundingBox2D,
    ) -> CircleMergingQuadtree<LogScaledRadius> {
        let mut quadtree =
            CircleMergingQuadtree::new(query_bounds, *self.grid.radius_model(), MAX_ITEMS_PER_NODE);

        for circle_of_points in self.grid.drain() {
            quadtree.insert_circle(circle_of_points);
        }

        quadtree
    }
}

#[async_trait]
impl QueryProcessor for VisualPointClusteringProcessor {
    type Output = MultiPointCollection;
    type SpatialBounds = BoundingBox2D;
    type Selection = ColumnSelection;
    type ResultDescription = VectorResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: VectorQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        let query_bounds = FiniteBoundingBox2D::try_from(query.spatial_bounds().spatial_bounds())?;
        let query_time = query.time_interval();

        // the circles of one slice are aggregated into one collection
        let slices = match self.time_slicing {
            TimeSlicing::QueryInterval => stream::once(async move { Ok(query_time) }).boxed(),
            TimeSlicing::Regular(dimension) => {
                stream::iter(dimension.intersecting_intervals(query_time)?.map(Ok)).boxed()
            }
            TimeSlicing::AllFeatures => stream::once(async { Ok(TimeInterval::default()) }).boxed(),
            TimeSlicing::FeatureTimes { spatial_bounds } => FeatureTimeSlices {
                input: self.source.as_ref(),
                spatial_bounds,
                batch_size: TIME_SCAN_BATCH_SIZE,
            }
            .slices(query_time, ctx),
        };

        let circles = slices.and_then(move |slice| {
            let slice_query =
                VectorQueryRectangle::new(query.spatial_bounds(), slice, *query.attributes());
            self.cluster_slice(slice_query, query_bounds, query_time, ctx)
        });

        Ok(circles.merge_chunks(ctx.chunk_byte_size().into()).boxed())
    }

    fn result_descriptor(&self) -> &VectorResultDescriptor {
        &self.result_descriptor
    }
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::collections::ChunksEqualIgnoringCacheHint;
    use geoengine_datatypes::collections::GeometryCollection;
    use geoengine_datatypes::primitives::BoundingBox2D;
    use geoengine_datatypes::primitives::CacheHint;
    use geoengine_datatypes::primitives::Coordinate2D;
    use geoengine_datatypes::primitives::DateTime;
    use geoengine_datatypes::primitives::FeatureData;
    use geoengine_datatypes::primitives::FeatureDataRef;
    use geoengine_datatypes::util::test::TestDefault;
    use rand::{RngExt, SeedableRng, rngs::SmallRng};

    use crate::{engine::MockExecutionContext, mock::MockFeatureCollectionSource};

    use super::*;

    #[tokio::test]
    async fn simple_test() {
        let mut coordinates = vec![(0.0, 0.1); 9];
        coordinates.extend_from_slice(&[(50.0, 50.1)]);

        let input = MultiPointCollection::from_data(
            MultiPoint::many(coordinates).unwrap(),
            vec![TimeInterval::default(); 10],
            HashMap::default(),
            CacheHint::no_cache(),
        )
        .unwrap();

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                column_aggregates: Default::default(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        };

        let execution_context = MockExecutionContext::test_default();

        let initialized_operator = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        let query_processor = initialized_operator
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let query = query_processor.query(qrect, &query_context).await.unwrap();

        let result: Vec<MultiPointCollection> = query.map(Result::unwrap).collect().await;

        assert_eq!(result.len(), 1);
        assert!(
            &result[0].chunks_equal_ignoring_cache_hint(
                &MultiPointCollection::from_slices(
                    &[(50.0, 50.1), (0.0, 0.1)],
                    &[TimeInterval::default(); 2],
                    &[
                        ("count", FeatureData::Int(vec![1, 9])),
                        (
                            "radius",
                            FeatureData::Float(vec![8., 10.197_224_577_336_218])
                        )
                    ],
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn it_ignores_points_outside_of_the_query() {
        // the first feature intersects the query but also has a point outside of it
        let input = MultiPointCollection::from_data(
            MultiPoint::many(vec![vec![(0.0, 0.1), (500.0, 0.1)], vec![(50.0, 50.1)]]).unwrap(),
            vec![TimeInterval::default(); 2],
            HashMap::default(),
            CacheHint::no_cache(),
        )
        .unwrap();

        let execution_context = MockExecutionContext::test_default();

        let query_processor = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                column_aggregates: Default::default(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        }
        .typed()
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

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let result: Vec<MultiPointCollection> = query_processor
            .query(qrect, &query_context)
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await;

        assert_eq!(result.len(), 1);
        let mut coordinates = result[0].coordinates().to_vec();
        coordinates.sort_by(|a, b| a.x.total_cmp(&b.x));
        assert_eq!(coordinates, [(0.0, 0.1).into(), (50.0, 50.1).into()]);
    }

    /// Clusters the chunks and returns the center, radius and count of each circle
    async fn cluster_chunks(
        chunks: Vec<MultiPointCollection>,
        column_aggregates: BTreeMap<String, AttributeAggregateDef>,
    ) -> Vec<(Coordinate2D, FeatureDataValue, FeatureDataValue)> {
        let execution_context = MockExecutionContext::test_default();

        let query_processor = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                column_aggregates,
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::multiple(chunks).typed(),
            },
        }
        .typed()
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

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        query_processor
            .query(qrect, &query_context)
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<MultiPointCollection>>()
            .await
            .iter()
            .flat_map(|collection| {
                let radii = collection.data("radius").unwrap();
                let counts = collection.data("count").unwrap();

                collection
                    .coordinates()
                    .iter()
                    .enumerate()
                    .map(|(i, center)| (*center, radii.get_unchecked(i), counts.get_unchecked(i)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// E.g., a raster vector join adds a column and can change the chunks.
    #[tokio::test]
    async fn it_creates_the_same_circles_for_other_chunks_and_attributes() {
        const NUMBER_OF_POINTS: usize = 2_000;

        let mut rng = SmallRng::seed_from_u64(42);
        let points: Vec<(f64, f64)> = (0..NUMBER_OF_POINTS)
            .map(|_| (rng.random_range(-40.0..40.), rng.random_range(-20.0..20.)))
            .collect();

        let single_chunk = MultiPointCollection::from_slices(
            &points,
            &vec![TimeInterval::default(); NUMBER_OF_POINTS],
            &[] as &[(&str, FeatureData)],
        )
        .unwrap();

        let chunks_with_attribute = points
            .chunks(300)
            .map(|points| {
                MultiPointCollection::from_slices(
                    points,
                    &vec![TimeInterval::default(); points.len()],
                    &[(
                        "foo",
                        FeatureData::Float((0..points.len()).map(|i| i as f64).collect()),
                    )],
                )
                .unwrap()
            })
            .collect();

        let expected = cluster_chunks(vec![single_chunk], BTreeMap::new()).await;
        let circles = cluster_chunks(
            chunks_with_attribute,
            BTreeMap::from([(
                "foo".to_string(),
                AttributeAggregateDef {
                    column_name: "bar".to_string(),
                    aggregate_type: AttributeAggregateType::MeanNumber,
                    measurement: None,
                },
            )]),
        )
        .await;

        assert!(expected.len() > 1 && expected.len() < NUMBER_OF_POINTS);
        assert_eq!(circles, expected);
    }

    #[tokio::test]
    async fn it_rejects_infinite_query_bounds() {
        let execution_context = MockExecutionContext::test_default();
        let input = MultiPointCollection::from_slices(
            &[(0.0, 0.1), (50.0, 50.1)],
            &[TimeInterval::default(); 2],
            &[] as &[(&str, FeatureData)],
        )
        .unwrap();

        let query_processor = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                column_aggregates: BTreeMap::new(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        }
        .typed()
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

        let query_context = execution_context.mock_query_context_test_default();
        let result = query_processor
            .query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new(
                        (f64::NEG_INFINITY, f64::NEG_INFINITY).into(),
                        (f64::INFINITY, f64::INFINITY).into(),
                    )
                    .unwrap(),
                    TimeInterval::default(),
                    ColumnSelection::all(),
                ),
                &query_context,
            )
            .await;

        assert!(matches!(result, Err(Error::InvalidNumber { .. })));
    }

    #[tokio::test]
    async fn it_takes_the_measurement_from_the_source_column() {
        let measurement = Measurement::continuous("temperature".to_string(), None);

        let input = MultiPointCollection::from_slices(
            &[(0.0, 0.1)],
            &[TimeInterval::default()],
            &[("foo", FeatureData::Float(vec![1.]))],
        )
        .unwrap();

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
                column_aggregates: BTreeMap::from([(
                    "foo".to_string(),
                    AttributeAggregateDef {
                        column_name: "bar".to_string(),
                        aggregate_type: AttributeAggregateType::MeanNumber,
                        measurement: None,
                    },
                )]),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::with_collections_and_measurements(
                    vec![input],
                    HashMap::from([("foo".to_string(), measurement.clone())]),
                )
                .typed(),
            },
        }
        .typed()
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &MockExecutionContext::test_default(),
        )
        .await
        .unwrap();

        assert_eq!(
            operator.result_descriptor().column_measurement("bar"),
            Some(&measurement)
        );
    }

    #[tokio::test]
    async fn simple_test_with_aggregate() {
        let mut coordinates = vec![(0.0, 0.1); 9];
        coordinates.extend_from_slice(&[(50.0, 50.1)]);

        let input = MultiPointCollection::from_slices(
            &MultiPoint::many(coordinates).unwrap(),
            &[TimeInterval::default(); 10],
            &[(
                "foo",
                FeatureData::Float(vec![1., 2., 3., 4., 5., 6., 7., 8., 9., 10.]),
            )],
        )
        .unwrap();

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
                column_aggregates: [(
                    "foo".to_string(),
                    AttributeAggregateDef {
                        column_name: "bar".to_string(),
                        aggregate_type: AttributeAggregateType::MeanNumber,
                        measurement: None,
                    },
                )]
                .iter()
                .cloned()
                .collect(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        };

        let execution_context = MockExecutionContext::test_default();

        let initialized_operator = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        let query_processor = initialized_operator
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let query = query_processor.query(qrect, &query_context).await.unwrap();

        let result: Vec<MultiPointCollection> = query.map(Result::unwrap).collect().await;

        assert_eq!(result.len(), 1);
        assert!(
            &result[0].chunks_equal_ignoring_cache_hint(
                &MultiPointCollection::from_slices(
                    &[(50.0, 50.1), (0.0, 0.1)],
                    &[TimeInterval::default(); 2],
                    &[
                        ("count", FeatureData::Int(vec![1, 9])),
                        (
                            "radius",
                            FeatureData::Float(vec![8., 10.197_224_577_336_218])
                        ),
                        ("bar", FeatureData::Float(vec![10., 5.]))
                    ],
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn aggregate_of_null() {
        let mut coordinates = vec![(0.0, 0.1); 2];
        coordinates.extend_from_slice(&[(50.0, 50.1); 2]);

        let input = MultiPointCollection::from_slices(
            &MultiPoint::many(coordinates).unwrap(),
            &[TimeInterval::default(); 4],
            &[(
                "foo",
                FeatureData::NullableInt(vec![Some(1), None, None, None]),
            )],
        )
        .unwrap();

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
                column_aggregates: [(
                    "foo".to_string(),
                    AttributeAggregateDef {
                        column_name: "foo".to_string(),
                        aggregate_type: AttributeAggregateType::MeanNumber,
                        measurement: None,
                    },
                )]
                .iter()
                .cloned()
                .collect(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        };

        let execution_context = MockExecutionContext::test_default();

        let initialized_operator = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        let query_processor = initialized_operator
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let query = query_processor.query(qrect, &query_context).await.unwrap();

        let result: Vec<MultiPointCollection> = query.map(Result::unwrap).collect().await;

        assert_eq!(result.len(), 1);
        assert!(
            result[0].chunks_equal_ignoring_cache_hint(
                &MultiPointCollection::from_slices(
                    &[(50.0, 50.1), (0.0, 0.1)],
                    &[TimeInterval::default(); 2],
                    &[
                        ("count", FeatureData::Int(vec![2, 2])),
                        (
                            "radius",
                            FeatureData::Float(vec![8.693_147_180_559_945, 8.693_147_180_559_945])
                        ),
                        ("foo", FeatureData::NullableFloat(vec![None, Some(1.)]))
                    ],
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn text_aggregate() {
        let mut coordinates = vec![(0.0, 0.1); 2];
        coordinates.extend_from_slice(&[(50.0, 50.1); 2]);
        coordinates.extend_from_slice(&[(25.0, 25.1); 2]);

        let input = MultiPointCollection::from_slices(
            &MultiPoint::many(coordinates).unwrap(),
            &[TimeInterval::default(); 6],
            &[(
                "text",
                FeatureData::NullableText(vec![
                    Some("foo".to_string()),
                    Some("bar".to_string()),
                    Some("foo".to_string()),
                    None,
                    None,
                    None,
                ]),
            )],
        )
        .unwrap();

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                time: ClusteringTime::default(),
                circle_time: CircleTime::default(),
                column_aggregates: [(
                    "text".to_string(),
                    AttributeAggregateDef {
                        column_name: "text".to_string(),
                        aggregate_type: AttributeAggregateType::StringSample,
                        measurement: None,
                    },
                )]
                .iter()
                .cloned()
                .collect(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        };

        let execution_context = MockExecutionContext::test_default();

        let initialized_operator = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        let query_processor = initialized_operator
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let query = query_processor.query(qrect, &query_context).await.unwrap();

        let result: Vec<MultiPointCollection> = query.map(Result::unwrap).collect().await;

        assert_eq!(result.len(), 1);
        assert!(
            result[0].chunks_equal_ignoring_cache_hint(
                &MultiPointCollection::from_slices(
                    &[(50.0, 50.1), (0.0, 0.1), (25.0, 25.1)],
                    &[TimeInterval::default(); 3],
                    &[
                        ("count", FeatureData::Int(vec![2, 2, 2])),
                        (
                            "radius",
                            FeatureData::Float(vec![
                                8.693_147_180_559_945,
                                8.693_147_180_559_945,
                                8.693_147_180_559_945
                            ])
                        ),
                        (
                            "text",
                            FeatureData::NullableText(vec![
                                Some("foo".to_string()),
                                Some("foo, bar".to_string()),
                                None
                            ])
                        )
                    ],
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn it_attaches_cache_hint() {
        let mut coordinates = vec![(0.0, 0.1); 2];
        coordinates.extend_from_slice(&[(50.0, 50.1); 2]);
        coordinates.extend_from_slice(&[(25.0, 25.1); 2]);

        let mut input = MultiPointCollection::from_slices(
            &MultiPoint::many(coordinates).unwrap(),
            &[TimeInterval::default(); 6],
            &[(
                "text",
                FeatureData::NullableText(vec![
                    Some("foo".to_string()),
                    Some("bar".to_string()),
                    Some("foo".to_string()),
                    None,
                    None,
                    None,
                ]),
            )],
        )
        .unwrap();

        let cache_hint = CacheHint::seconds(1234);

        input.cache_hint = cache_hint;

        let operator = VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                time: ClusteringTime::AllFeatures,
                circle_time: CircleTime::default(),
                column_aggregates: [(
                    "text".to_string(),
                    AttributeAggregateDef {
                        column_name: "text".to_string(),
                        aggregate_type: AttributeAggregateType::StringSample,
                        measurement: None,
                    },
                )]
                .iter()
                .cloned()
                .collect(),
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        };

        let execution_context = MockExecutionContext::test_default();

        let initialized_operator = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        let query_processor = initialized_operator
            .query_processor()
            .unwrap()
            .multi_point()
            .unwrap();

        let query_context = execution_context.mock_query_context_test_default();

        let qrect = VectorQueryRectangle::new(
            BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
            TimeInterval::default(),
            ColumnSelection::all(),
        );

        let query = query_processor.query(qrect, &query_context).await.unwrap();

        let result: Vec<MultiPointCollection> = query.map(Result::unwrap).collect().await;

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].cache_hint.expires(), cache_hint.expires());
    }

    #[tokio::test]
    async fn it_does_not_cache_circles_that_depend_on_the_query_time() {
        let execution_context = MockExecutionContext::test_default();
        let query_context = execution_context.mock_query_context_test_default();

        for (time, is_expired) in [
            (ClusteringTime::QueryInterval, true),
            (slices_of_10_ms(), false),
        ] {
            let circles: Vec<MultiPointCollection> =
                clustering_of(&[(0., interval(0, 1))], time, CircleTime::Points)
                    .typed()
                    .initialize(
                        ProcessingGraphOperatorPath::initialize_root(),
                        &execution_context,
                    )
                    .await
                    .unwrap()
                    .query_processor()
                    .unwrap()
                    .multi_point()
                    .unwrap()
                    .query(
                        VectorQueryRectangle::new(
                            BoundingBox2D::new((-1., -1.).into(), (1., 1.).into()).unwrap(),
                            interval(0, 10),
                            ColumnSelection::all(),
                        ),
                        &query_context,
                    )
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();

            assert_eq!(circles.len(), 1);
            assert_eq!(circles[0].cache_hint.is_expired(), is_expired, "{time:?}");
        }
    }

    fn interval(start: i64, end: i64) -> TimeInterval {
        TimeInterval::new(start, end).unwrap()
    }

    /// Regular slices of 10 ms: [0, 10), [10, 20), …
    fn slices_of_10_ms() -> ClusteringTime {
        ClusteringTime::Regular {
            step: TimeStep {
                granularity: TimeGranularity::Millis,
                step: 10,
            },
            reference: None,
        }
    }

    fn clustering_of(
        points: &[(f64, TimeInterval)],
        time: ClusteringTime,
        circle_time: CircleTime,
    ) -> VisualPointClustering {
        let input = MultiPointCollection::from_data(
            MultiPoint::many(points.iter().map(|&(x, _)| (x, 0.1)).collect::<Vec<_>>()).unwrap(),
            points.iter().map(|&(_, time)| time).collect(),
            HashMap::default(),
            CacheHint::max_duration(),
        )
        .unwrap();

        VisualPointClustering {
            params: VisualPointClusteringParams {
                min_radius_px: PositiveFiniteF64::new_unchecked(8.),
                delta_px: NonNegativeFiniteF64::ONE,
                resolution: PositiveFiniteF64::new_unchecked(0.1),
                radius_column: "radius".to_string(),
                count_column: "count".to_string(),
                column_aggregates: BTreeMap::new(),
                time,
                circle_time,
            },
            sources: SingleVectorSource {
                vector: MockFeatureCollectionSource::single(input).typed(),
            },
        }
    }

    /// The x coordinate, number of points and time of each circle, sorted by start time and coordinate
    async fn circles_of(
        operator: VisualPointClustering,
        query_time: TimeInterval,
    ) -> Vec<(f64, i64, TimeInterval)> {
        let execution_context = MockExecutionContext::test_default();
        let processor = operator
            .typed()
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
        let query_context = execution_context.mock_query_context_test_default();
        let collections: Vec<MultiPointCollection> = processor
            .query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new((-180., -90.).into(), (180., 90.).into()).unwrap(),
                    query_time,
                    ColumnSelection::all(),
                ),
                &query_context,
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let mut circles = Vec::new();
        for collection in &collections {
            let FeatureDataRef::Int(counts) = collection.data("count").unwrap() else {
                panic!("the count must be an integer");
            };
            for (feature, &count) in collection.into_iter().zip(counts.as_ref()) {
                circles.push((feature.geometry.points()[0].x, count, feature.time_interval));
            }
        }
        circles.sort_by(|a, b| (a.2.start(), a.0).partial_cmp(&(b.2.start(), b.0)).unwrap());
        circles
    }

    #[tokio::test]
    async fn it_clusters_whole_slices_for_a_part_of_them() {
        let points = [
            (0., interval(1, 2)),
            (0., interval(5, 6)),
            (0., interval(8, 9)),
            (50., interval(4, 5)),
        ];

        for (time, slice) in [
            (slices_of_10_ms(), interval(0, 10)),
            (ClusteringTime::AllFeatures, TimeInterval::default()),
        ] {
            for query_time in [interval(0, 10), interval(3, 4), interval(7, 7)] {
                assert_eq!(
                    circles_of(clustering_of(&points, time, CircleTime::Slice), query_time).await,
                    vec![(0., 3, slice), (50., 1, slice)],
                    "{time:?} {query_time}"
                );
            }

            // the circle still has all points, but the other one is not valid at the query time
            assert_eq!(
                circles_of(
                    clustering_of(&points, time, CircleTime::Points),
                    interval(7, 7)
                )
                .await,
                vec![(0., 3, interval(1, 9))],
                "{time:?}"
            );
        }
    }

    #[tokio::test]
    async fn it_counts_points_in_each_slice_they_are_valid_in() {
        let points = [
            (0., interval(5, 15)),
            // ends at the slice boundary, so it is not valid in the second slice
            (0., interval(2, 10)),
            // starts at the slice boundary
            (0., interval(10, 10)),
        ];

        assert_eq!(
            circles_of(
                clustering_of(&points, slices_of_10_ms(), CircleTime::Points),
                interval(0, 20)
            )
            .await,
            vec![(0., 2, interval(2, 10)), (0., 2, interval(10, 15))]
        );
        assert_eq!(
            circles_of(
                clustering_of(&points, slices_of_10_ms(), CircleTime::Slice),
                interval(0, 20)
            )
            .await,
            vec![(0., 2, interval(0, 10)), (0., 2, interval(10, 20))]
        );
    }

    #[tokio::test]
    async fn it_returns_the_same_circles_for_one_query_per_slice() {
        let mut rng = SmallRng::seed_from_u64(42);
        let points: Vec<(f64, TimeInterval)> = (0..500)
            .map(|_| {
                let start = rng.random_range(0..50);
                let end = start + rng.random_range(0..20);
                (rng.random_range(-20.0..20.), interval(start, end))
            })
            .collect();

        for circle_time in [CircleTime::Points, CircleTime::Slice] {
            let operator = clustering_of(&points, slices_of_10_ms(), circle_time);
            let all = circles_of(operator.clone(), interval(0, 70)).await;

            let mut one_by_one = Vec::new();
            for start in (0..70).step_by(10) {
                one_by_one.extend(circles_of(operator.clone(), interval(start, start + 10)).await);
            }

            assert!(all.len() > 7);
            assert_eq!(all, one_by_one);
        }
    }

    #[tokio::test]
    async fn it_slices_at_the_times_of_the_points() {
        let points = [(0., interval(0, 10)), (0., interval(5, 20))];

        assert_eq!(
            circles_of(
                clustering_of(&points, ClusteringTime::FeatureTimes, CircleTime::Slice),
                TimeInterval::default()
            )
            .await,
            vec![
                (0., 1, interval(0, 5)),
                (0., 2, interval(5, 10)),
                (0., 1, interval(10, 20))
            ]
        );
        assert_eq!(
            circles_of(
                clustering_of(&points, ClusteringTime::FeatureTimes, CircleTime::Points),
                interval(6, 7)
            )
            .await,
            vec![(0., 2, interval(5, 10))]
        );
    }

    #[tokio::test]
    async fn it_clusters_the_query_time_by_default() {
        let points = [
            (0., interval(1, 2)),
            (0., interval(5, 15)),
            (0., interval(30, 40)),
        ];
        let operator = clustering_of(&points, ClusteringTime::default(), CircleTime::default());

        assert_eq!(
            circles_of(operator.clone(), interval(0, 10)).await,
            vec![(0., 2, interval(1, 15))]
        );
        assert_eq!(
            circles_of(operator, interval(4, 10)).await,
            vec![(0., 1, interval(5, 15))]
        );
    }

    #[tokio::test]
    async fn it_finds_circles_before_the_reference_of_the_slices() {
        let day = 24 * 60 * 60 * 1000;
        let points = [(0., interval(-10 * day, -9 * day))];
        let slices_of_a_day = ClusteringTime::Regular {
            step: TimeStep {
                granularity: TimeGranularity::Days,
                step: 1,
            },
            reference: None,
        };
        let noon = interval(-10 * day + day / 2, -10 * day + day / 2);

        assert_eq!(
            circles_of(
                clustering_of(&points, slices_of_a_day, CircleTime::Points),
                noon
            )
            .await,
            vec![(0., 1, interval(-10 * day, -9 * day))]
        );
    }

    #[test]
    fn it_does_not_change_the_json_of_graphs_without_time() {
        let json = serde_json::json!({
            "minRadiusPx": 8.0,
            "deltaPx": 1.0,
            "resolution": 0.1,
            "radiusColumn": "radius",
            "countColumn": "count",
            "columnAggregates": {},
        });

        let params: VisualPointClusteringParams = serde_json::from_value(json.clone()).unwrap();

        assert_eq!(params.time, ClusteringTime::QueryInterval);
        assert_eq!(params.circle_time, CircleTime::Points);
        assert_eq!(serde_json::to_value(params).unwrap(), json);
    }

    #[test]
    fn it_keeps_open_time_bounds_for_regular_slices() {
        let slices_of_one = |granularity| {
            TimeSlicing::Regular(RegularTimeDimension::new_with_epoch_origin(TimeStep {
                granularity,
                step: 1,
            }))
        };
        let months = slices_of_one(TimeGranularity::Months);
        let day = |month, day| TimeInstance::from(DateTime::new_utc(2014, month, day, 0, 0, 0));
        let circle_bounds = |start, end| {
            months
                .circle_bounds(
                    Some(TimeInterval::new(start, end).unwrap()),
                    CircleTime::Slice,
                )
                .unwrap()
                .unwrap()
        };

        assert_eq!(
            circle_bounds(TimeInstance::MIN, TimeInstance::MAX),
            TimeInterval::default()
        );
        assert_eq!(
            circle_bounds(day(1, 5), TimeInstance::MAX),
            TimeInterval::new(day(1, 1), TimeInstance::MAX).unwrap()
        );
        assert_eq!(
            circle_bounds(day(1, 5), day(2, 3)),
            TimeInterval::new(day(1, 1), day(3, 1)).unwrap()
        );
        assert_eq!(
            circle_bounds(day(1, 1), day(1, 1)),
            TimeInterval::new(day(1, 1), day(2, 1)).unwrap()
        );
        // the last point can be an instant at the start of February
        assert_eq!(
            circle_bounds(day(1, 1), day(2, 1)),
            TimeInterval::new(day(1, 1), day(3, 1)).unwrap()
        );

        for granularity in [TimeGranularity::Hours, TimeGranularity::Days] {
            assert_eq!(
                slices_of_one(granularity)
                    .circle_bounds(Some(TimeInterval::default()), CircleTime::Slice)
                    .unwrap(),
                Some(TimeInterval::default())
            );
        }
    }

    #[test]
    fn it_serializes_the_column_aggregates_in_a_fixed_order() {
        let aggregate = r#"{"columnName":"x","aggregateType":"meanNumber","measurement":null}"#;
        let json_of = |columns: [&str; 5]| {
            let aggregates = columns.map(|column| format!(r#""{column}":{aggregate}"#));
            format!(
                r#"{{"minRadiusPx":8.0,"deltaPx":1.0,"resolution":0.1,"radiusColumn":"radius","countColumn":"count","columnAggregates":{{{}}}}}"#,
                aggregates.join(",")
            )
        };

        let params: VisualPointClusteringParams =
            serde_json::from_str(&json_of(["d", "a", "e", "c", "b"])).unwrap();

        assert_eq!(
            serde_json::to_string(&params).unwrap(),
            json_of(["a", "b", "c", "d", "e"])
        );
    }

    #[tokio::test]
    async fn it_rejects_invalid_time_parameters() {
        let steps_of_zero = ClusteringTime::Regular {
            step: TimeStep {
                granularity: TimeGranularity::Days,
                step: 0,
            },
            reference: None,
        };
        let months_from_day_31 = ClusteringTime::Regular {
            step: TimeStep {
                granularity: TimeGranularity::Months,
                step: 1,
            },
            reference: Some(DateTime::new_utc(2020, 1, 31, 0, 0, 0).into()),
        };

        for (time, circle_time) in [
            (ClusteringTime::QueryInterval, CircleTime::Slice),
            (steps_of_zero, CircleTime::Points),
            (months_from_day_31, CircleTime::Points),
        ] {
            let result = clustering_of(&[(0., interval(0, 1))], time, circle_time)
                .typed()
                .initialize(
                    ProcessingGraphOperatorPath::initialize_root(),
                    &MockExecutionContext::test_default(),
                )
                .await;

            assert!(
                matches!(result, Err(Error::InvalidOperatorSpec { .. })),
                "{time:?} {circle_time:?}"
            );
        }
    }
}
