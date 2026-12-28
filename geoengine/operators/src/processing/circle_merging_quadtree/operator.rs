use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use geoengine_datatypes::collections::{
    BuilderProvider, FeatureCollectionInfos, GeoFeatureCollectionRowBuilder, MultiPointCollection,
    VectorDataType,
};
use geoengine_datatypes::primitives::{
    BoundingBox2D, FeatureDataType, FeatureDataValue, FiniteBoundingBox2D, Measurement, MultiPoint,
    MultiPointAccess, SpatialBounded, SpatialResolution, VectorQueryRectangle,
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
    pub column_aggregates: HashMap<String, AttributeAggregateDef>,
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
#[allow(clippy::too_many_lines)]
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

        Ok(InitializedVisualPointClustering {
            name,
            path,
            params: self.params.clone(),
            result_descriptor: VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: in_desc.spatial_reference,
                columns: new_columns,
                time: in_desc.time,
                bbox: in_desc.bbox,
            },
            vector_source,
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
    radius_model: LogScaledRadius,
    radius_column: String,
    count_column: String,
    attribute_mapping: HashMap<String, AttributeAggregateDef>,
    resolution: PositiveFiniteF64,
}

#[async_trait::async_trait]
impl InitializedVectorOperator for InitializedVisualPointClustering {
    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        match self.vector_source.query_processor()? {
            TypedVectorQueryProcessor::MultiPoint(source) => {
                Ok(TypedVectorQueryProcessor::MultiPoint(
                    VisualPointClusteringProcessor::new(
                        source,
                        self.radius_model,
                        self.radius_column.clone(),
                        self.count_column.clone(),
                        self.result_descriptor.clone(),
                        &self.attribute_mapping,
                        self.resolution,
                    )
                    .boxed(),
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

pub struct VisualPointClusteringProcessor {
    source: Box<dyn VectorQueryProcessor<VectorType = MultiPointCollection>>,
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
        radius_model: LogScaledRadius,
        radius_column: String,
        count_column: String,
        result_descriptor: VectorResultDescriptor,
        attribute_mapping: &HashMap<String, AttributeAggregateDef>,
        resolution: PositiveFiniteF64,
    ) -> Self {
        Self {
            source,
            radius_model,
            radius_column,
            count_column,
            result_descriptor,
            aggregate_columns: attribute_mapping
                .iter()
                .map(|(source, definition)| AggregateColumn {
                    source: source.clone(),
                    target: definition.column_name.clone(),
                    aggregate_type: definition.aggregate_type,
                })
                .collect(),
            resolution,
        }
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
        // we aggregate all points into one collection

        let scaled_radius_model = self.radius_model.with_scaled_radii(self.resolution)?;
        let query_bounds = FiniteBoundingBox2D::try_from(query.spatial_bounds().spatial_bounds())?;

        let grid = Grid::new(query_bounds, scaled_radius_model)?;

        let mut chunks = self.source.query(query, ctx).await?;

        let clustering = async move {
            let mut state = GridState {
                grid,
                cache_hint: CacheHint::max_duration(),
            };

            while let Some(chunk) = chunks.next().await {
                let chunk = chunk?;
                let aggregate_columns = self.aggregate_columns.clone();

                state = spawn_blocking_with_thread_pool(ctx.thread_pool().clone(), move || {
                    state.insert_chunk(&chunk, &aggregate_columns, query_bounds);
                    state
                })
                .await?;
            }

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

                Self::create_point_collection(
                    state.merge_overlapping_circles(query_bounds).into_iter(),
                    &aggregate_columns,
                    &radius_column,
                    &count_column,
                    &column_types,
                    cache_hint,
                    resolution,
                )
            })
            .await?
        };

        let stream = futures::stream::once(clustering);

        Ok(stream.merge_chunks(ctx.chunk_byte_size().into()).boxed())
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
    use geoengine_datatypes::primitives::FeatureData;
    use geoengine_datatypes::primitives::TimeInterval;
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
        column_aggregates: HashMap<String, AttributeAggregateDef>,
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

        let expected = cluster_chunks(vec![single_chunk], HashMap::new()).await;
        let circles = cluster_chunks(
            chunks_with_attribute,
            HashMap::from([(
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
                column_aggregates: HashMap::new(),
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
                column_aggregates: HashMap::from([(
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
}
