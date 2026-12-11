use crate::engine::{
    BoxRasterQueryProcessor, CanonicOperatorName, CreateSpan, Footprint, FootprintBounds,
    InitializedRasterOperator, OperatorData, OperatorName, ProcessingGraphOperatorPath,
    QueryProcessor, RasterOperator, RasterQueryProcessor, RasterResultDescriptor,
    SingleRasterSource, SourceOperator, TypedRasterOperator, TypedRasterQueryProcessor,
};
use crate::optimization::{OptimizableOperator, OptimizationError};
use crate::processing::{
    Downsampling, DownsamplingMethod, DownsamplingParams, DownsamplingResolution,
};
use crate::util::Result;
use async_trait::async_trait;
use futures::TryStreamExt;
use futures::{stream, stream::StreamExt};
use geoengine_datatypes::dataset::NamedData;
use geoengine_datatypes::primitives::{
    BandSelection, CacheHint, RasterQueryRectangle, RegularTimeDimension, SpatialResolution,
    TimeFilledItem, TimeInstance, TimeInterval, TryIrregularTimeFillIterExt,
    TryRegularTimeFillIterExt,
};
use geoengine_datatypes::raster::{
    GridBoundingBox2D, GridIntersection, GridOrEmpty, Pixel, RasterTile2D,
    TileIdxBandCrossProductIter, TileSize, TilingSpecification,
};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use snafu::Snafu;

#[derive(Debug, Snafu)]
pub enum MockRasterSourceError {
    #[snafu(display(
        "A tile has a shape [y: {}, x: {}] which does not match the tiling specifications tile shape [y: {}, x: {}].",
        tile_size.axis_size_y(),
        tile_size.axis_size_x(),
        tiling_specification.axis_size_y(),
        tiling_specification.axis_size_x(),
    ))]
    TileSizeDiffersFromTilingSpecification {
        tiling_specification: TileSize,
        tile_size: TileSize,
    },
    #[snafu(display(
        "A tile has a time interval of {} with len {} which is not valid in the specified regular dimension {:?}",
        tile_time,
        tile_time.duration_ms(),
        time_dim
    ))]
    InvalidTimeIntervalInRegularDim {
        tile_time: TimeInterval,
        time_dim: RegularTimeDimension,
    },
}

#[derive(Debug, Clone)]
pub struct MockRasterSourceProcessor<T>
where
    T: Pixel,
{
    pub result_descriptor: RasterResultDescriptor,
    pub data: Vec<RasterTile2D<T>>,
    pub tiling_specification: TilingSpecification,
}

impl<T> MockRasterSourceProcessor<T>
where
    T: Pixel,
{
    fn new_unchecked(
        result_descriptor: RasterResultDescriptor,
        data: Vec<RasterTile2D<T>>,
        tiling_specification: TilingSpecification,
    ) -> Self {
        // use expect here since the mock source should not be used in production and this provides valuable debug information
        Self::try_new(result_descriptor, data, tiling_specification)
            .expect("can initialize from inputs")
    }

    fn try_new(
        result_descriptor: RasterResultDescriptor,
        data: Vec<RasterTile2D<T>>,
        tiling_specification: TilingSpecification,
    ) -> Result<Self, MockRasterSourceError> {
        if let Some(tile_shape) =
            first_tile_shape_not_matching_tiling_spec(&data, tiling_specification)
        {
            return Err(
                MockRasterSourceError::TileSizeDiffersFromTilingSpecification {
                    tiling_specification: tiling_specification.tile_size,
                    tile_size: tile_shape,
                },
            );
        }

        if let Some(regular) = result_descriptor.time.dimension.unwrap_regular() {
            for x in &data {
                if !regular.valid_interval(x.time) {
                    return Err(MockRasterSourceError::InvalidTimeIntervalInRegularDim {
                        tile_time: x.time,
                        time_dim: regular,
                    });
                }
            }
        }

        Ok(Self {
            result_descriptor,
            data,
            tiling_specification,
        })
    }
}

fn first_tile_shape_not_matching_tiling_spec<T>(
    tiles: &[RasterTile2D<T>],
    tiling_spec: TilingSpecification,
) -> Option<TileSize>
where
    T: Pixel,
{
    for tile in tiles {
        // The tiling specification describes the *core*. A tile that carries an
        // overlap halo stores `overlap + core + overlap` pixels, so compare
        // against the core size rather than the stored grid.
        let [core_y, core_x] = tile.core_axis_size();
        if TileSize::new_unchecked(core_y, core_x) != tiling_spec.tile_size {
            return Some(TileSize::new_unchecked(core_y, core_x));
        }
    }

    None
}

#[async_trait]
impl<T> QueryProcessor for MockRasterSourceProcessor<T>
where
    T: Pixel,
{
    type Output = RasterTile2D<T>;
    type ResultDescription = RasterResultDescriptor;
    type Selection = BandSelection;
    type SpatialBounds = GridBoundingBox2D;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<futures::stream::BoxStream<crate::util::Result<Self::Output>>> {
        let tiling_strat = self
            .result_descriptor
            .tiling_grid_definition()
            .tiling_strategy();

        let tiling_bounds = tiling_strat
            .global_pixel_grid_bounds_to_tile_grid_bounds(query.spatial_bounds())
            .grid_bounds();

        let times = self.time_query(query.time_interval(), ctx).await?;

        let ttb = times
            .map_ok(move |time| {
                stream::iter(
                    TileIdxBandCrossProductIter::with_grid_bounds_and_selection(
                        tiling_bounds,
                        query.attributes().clone(),
                    )
                    .map(move |tile_band| {
                        crate::util::Result::<_, crate::error::Error>::Ok((time, tile_band))
                    }),
                )
            })
            .try_flatten();

        let tile_stream = ttb.map_ok(move |(time, (tile, band))| {
            self.data
                .iter()
                .find(|data| data.band == band && data.tile_position == tile && data.time == time)
                .cloned()
                .unwrap_or_else(|| {
                    RasterTile2D::new(
                        time,
                        tile,
                        band,
                        tiling_strat.geo_transform,
                        GridOrEmpty::new_empty_shape(tiling_strat.tile_size.grid_shape()),
                        CacheHint::no_cache(),
                    )
                })
        });

        Ok(tile_stream.boxed())
    }

    fn result_descriptor(&self) -> &Self::ResultDescription {
        &self.result_descriptor
    }
}

#[async_trait]
impl<T> RasterQueryProcessor for MockRasterSourceProcessor<T>
where
    T: Pixel,
{
    type RasterType = T;

    async fn _time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        _ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<stream::BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        let unique_times: Vec<TimeInterval> = self
            .data
            .iter()
            .map(|tile| &tile.time)
            .unique_by(|t| *t)
            .copied()
            .collect();

        let intersecting_times: Vec<TimeInterval> = unique_times
            .iter()
            .filter(|t| t.intersects(&query.time()))
            .copied()
            .collect();

        let times = match self.result_descriptor.time.dimension {
            geoengine_datatypes::primitives::TimeDimension::Irregular => {
                let r_start = if let Some(first) = intersecting_times.first() {
                    if first.start() <= query.time().start() {
                        first.start()
                    } else {
                        let before = unique_times
                            .iter()
                            .rfind(|t| t.end() <= query.time().start());
                        before.map_or(
                            TimeInstance::MIN,
                            geoengine_datatypes::primitives::TimeInterval::end,
                        )
                    }
                } else {
                    TimeInstance::MIN
                };

                let r_end = if let Some(last) = intersecting_times.last() {
                    if last.end() >= query.time().end() {
                        last.end()
                    } else {
                        let follow = unique_times
                            .iter()
                            .filter(|t| t.start() >= query.time().end())
                            .nth(0);
                        follow.map_or(
                            TimeInstance::MAX,
                            geoengine_datatypes::primitives::TimeInterval::start,
                        )
                    }
                } else {
                    TimeInstance::MAX
                };

                let fill_range = TimeInterval::new(r_start, r_end)?;

                let times = intersecting_times
                    .into_iter()
                    .map(Result::Ok)
                    .try_time_irregular_range_fill(fill_range); // Fills min max
                stream::iter(times).boxed()
            }
            geoengine_datatypes::primitives::TimeDimension::Regular(regular_dim) => {
                let times = intersecting_times
                    .into_iter()
                    .map(Result::Ok)
                    .try_time_regular_range_fill(regular_dim, query.time());
                stream::iter(times).boxed()
            }
        };

        Ok(times)
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        _detail: crate::engine::FootprintDetail,
        ctx: &'a dyn crate::engine::QueryContext,
    ) -> Result<stream::BoxStream<'a, Result<Footprint>>> {
        let time_steps: Vec<TimeInterval> = self
            .time_query(query.time_interval(), ctx)
            .await?
            .try_collect()
            .await?;

        let footprints = time_steps
            .into_iter()
            .map(|time| {
                let boxes = self
                    .data
                    .iter()
                    .filter(|tile| {
                        tile.time == time
                            && !tile.is_empty()
                            && query.attributes().as_slice().contains(&tile.band)
                    })
                    .filter_map(|tile| {
                        // data can be in the overlap too
                        tile.tile_information()
                            .total_pixel_bounds()
                            .intersection(&query.spatial_bounds())
                    });

                Ok(Footprint {
                    time,
                    bounds: FootprintBounds::from_boxes(
                        boxes,
                        ctx.footprint_boxes_per_step_limit(),
                    ),
                })
            })
            .collect::<Vec<_>>();

        Ok(stream::iter(footprints).boxed())
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MockRasterSourceParams<T: Pixel> {
    pub data: Vec<RasterTile2D<T>>,
    pub result_descriptor: RasterResultDescriptor,
}

pub type MockRasterSource<T> = SourceOperator<MockRasterSourceParams<T>>;

impl<T: Pixel> OperatorData for MockRasterSource<T> {
    fn data_names_collect(&self, _data_names: &mut Vec<NamedData>) {}
}

/// Each pixel type has its own variant in [`crate::engine::TypedRasterOperator`].
#[async_trait]
impl<T: Pixel + Serialize> RasterOperator for MockRasterSource<T>
where
    TypedRasterQueryProcessor: From<BoxRasterQueryProcessor<T>>,
    MockRasterSource<T>: Into<TypedRasterOperator>,
{
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn crate::engine::ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let name = CanonicOperatorName::from(&self);

        let data = self.params.data;
        let tiling_specification = context.tiling_specification();

        if let Some(tile_shape) =
            first_tile_shape_not_matching_tiling_spec(&data, tiling_specification)
        {
            return Err(
                MockRasterSourceError::TileSizeDiffersFromTilingSpecification {
                    tiling_specification: tiling_specification.tile_size,
                    tile_size: tile_shape,
                }
                .into(),
            );
        }

        let mut result_descriptor = self.params.result_descriptor;
        result_descriptor.spatial_grid.tile_size = tiling_specification.tile_size;

        Ok(InitializedMockRasterSource {
            name,
            path,
            result_descriptor,
            data,
            tiling_specification,
        }
        .boxed())
    }

    // `span_fn!` cannot be used in generic impls, since the span metadata is static
    fn span(&self) -> CreateSpan {
        |path, query_counter| {
            tracing::span!(
                tracing::Level::TRACE,
                "MockRasterSource",
                path = %path,
                query_counter = %query_counter,
            )
        }
    }
}

impl<T: Pixel> OperatorName for MockRasterSource<T> {
    const TYPE_NAME: &'static str = "MockRasterSource";
}

pub struct InitializedMockRasterSource<T: Pixel> {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    result_descriptor: RasterResultDescriptor,
    data: Vec<RasterTile2D<T>>,
    tiling_specification: TilingSpecification,
}

impl<T: Pixel> InitializedRasterOperator for InitializedMockRasterSource<T>
where
    TypedRasterQueryProcessor: From<BoxRasterQueryProcessor<T>>,
    MockRasterSource<T>: Into<TypedRasterOperator>,
{
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let processor = TypedRasterQueryProcessor::from(
            MockRasterSourceProcessor::new_unchecked(
                self.result_descriptor.clone(),
                self.data.clone(),
                self.tiling_specification,
            )
            .boxed(),
        );

        Ok(processor)
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        MockRasterSource::<u8>::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        target_resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.ensure_resolution_is_compatible_for_optimization(target_resolution)?;

        let source: TypedRasterOperator = MockRasterSource {
            params: MockRasterSourceParams {
                data: self.data.clone(),
                result_descriptor: self.result_descriptor.clone(),
            },
        }
        .into();

        if target_resolution > self.result_descriptor.spatial_grid.spatial_resolution() {
            return Ok(Downsampling {
                params: DownsamplingParams {
                    sampling_method: DownsamplingMethod::NearestNeighbor,
                    output_resolution: DownsamplingResolution::Resolution(target_resolution),
                    output_origin_reference: None,
                },
                sources: SingleRasterSource { raster: source },
            }
            .typed());
        }

        Ok(source)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        MockExecutionContext, QueryProcessor, RasterBandDescriptors, SpatialGridDescriptor,
        TimeDescriptor,
    };
    use geoengine_datatypes::primitives::{
        BandSelection, CacheHint, TimeInstance, TimeInterval, TimeStep,
    };
    use geoengine_datatypes::raster::{
        BoundedGrid, GeoTransform, Grid, Grid2D, GridBoundingBox2D, GridShape2D, MaskedGrid,
        RasterDataType, RasterProperties, TileIdx, TileInformation, TileOverlap, TileSize,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn serde() {
        let raster =
            MaskedGrid::from(Grid2D::new([3, 2].into(), vec![1_u8, 2, 3, 4, 5, 6]).unwrap());

        let cache_hint = CacheHint::no_cache();
        let raster_tile = RasterTile2D::new_with_tile_info(
            TimeInterval::default(),
            TileInformation {
                overlap: TileOverlap::zero(),
                global_geo_transform: TestDefault::test_default(),
                tile_position: TileIdx::new_y_x(0, 0),
                tile_size: TileSize::new_unchecked(3, 2),
            },
            0,
            raster.into(),
            cache_hint,
        );

        let mrs = MockRasterSource {
            params: MockRasterSourceParams {
                data: vec![raster_tile],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_unchecked((0., 0.).into(), 1., -1.),
                        GridShape2D::new_2d(3, 2).bounding_box(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let serialized = serde_json::to_value(&mrs).unwrap();

        let spec = serde_json::json!({
            "type": "MockRasterSourceu8",
            "params": {
                "data": [{
                    "time": {
                        "start": -8_334_601_228_800_000_i64,
                        "end": 8_210_266_876_799_999_i64
                    },
                    "tilePosition": [0, 0],
                    "overlap": {
                        "y": 0,
                        "x": 0
                    },
                    "band": 0,
                    "globalGeoTransform": {
                        "originCoordinate": {
                            "x": 0.0,
                            "y": 0.0
                        },
                        "xPixelSize": 1.0,
                        "yPixelSize": -1.0
                    },
                    "gridArray": {
                        "type": "grid",
                        "innerGrid" : {
                            "shape": {
                                "shapeArray": [3, 2]
                            },
                            "data": [1, 2, 3, 4, 5, 6],
                        },
                        "validityMask": {
                            "shape": {
                                "shapeArray": [3, 2]
                            },
                            "data": [true, true, true, true, true, true],
                        }
                    },
                    "properties":{
                        "scale":null,
                        "offset":null,
                        "description":null,
                        "propertiesMap": []
                    },
                    "cacheHint": cache_hint,
                }],
                "resultDescriptor": {
                    "dataType": "U8",
                    "spatialReference": "EPSG:4326",
                    "time": {"bounds": {"start": -8_334_601_228_800_000_i64, "end": 8_210_266_876_799_999_i64}, "dimension": "irregular"} ,
                        "spatialGrid": {
                            "spatialGrid": {
                            "geoTransform": {
                                "originCoordinate": {
                                    "x": 0.0,
                                    "y": 0.0
                                },
                                "xPixelSize": 1.0,
                                "yPixelSize": -1.0
                            },
                            "gridBounds": {
                                "max": [2, 1],
                                "min": [0, 0]
                            }
                        },
                        "state": "source",
                        "tileSize": {"shapeArray": [256, 256]},
                        "overlap": {"y": 0, "x": 0},
                    },
                    "bands": [
                        {
                            "name": "band",
                            "measurement":  {
                                "type": "unitless"
                            }
                        }
                    ],
                }
            }
        });
        assert_eq!(serialized, spec);

        let deserialized: TypedRasterOperator = serde_json::from_value(serialized).unwrap();

        let tile_size = TileSize::new_unchecked(3, 2);
        let tiling_specification = TilingSpecification::new(tile_size);

        let execution_context = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let initialized = deserialized
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await
            .unwrap();

        match initialized.query_processor().unwrap() {
            crate::engine::TypedRasterQueryProcessor::U8(..) => {}
            _ => panic!("wrong raster type"),
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn query_interval_larger_then_data_range() {
        let raster_source = MockRasterSource {
            params: MockRasterSourceParams::<u8> {
                data: vec![
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(1, 2),
                        tile_position: TileIdx::new_y_x(-1, 0),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![1, 2, 3, 4, 5, 6])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(1, 2),
                        tile_position: TileIdx::new_y_x(-1, 1),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![7, 8, 9, 10, 11, 12])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(2, 3),
                        tile_position: TileIdx::new_y_x(-1, 0),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![13, 14, 15, 16, 17, 18])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(2, 3),
                        tile_position: TileIdx::new_y_x(-1, 1),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![19, 20, 21, 22, 23, 24])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                ],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_regular_with_epoch(
                        // This is a regular TimeDescriptor!
                        Some(TimeInterval::new_unchecked(1, 3)),
                        TimeStep::millis(1).unwrap(),
                    ),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_unchecked((0., -3.).into(), 1., -1.),
                        GridShape2D::new_2d(3, 4).bounding_box(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let execution_context = MockExecutionContext::new_with_tiling_spec(
            TilingSpecification::new(TileSize::new_unchecked(3, 2)),
        );

        let query_processor = raster_source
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

        let query_ctx = execution_context.mock_query_context_test_default();

        // QUERY 1

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
            TimeInterval::new_unchecked(0, 4),
            BandSelection::first(),
        );

        let result_stream = query_processor.query(query_rect, &query_ctx).await.unwrap();

        let result = result_stream.map(Result::unwrap).collect::<Vec<_>>().await;

        assert_eq!(
            result.iter().map(|tile| tile.time).collect::<Vec<_>>(),
            [
                TimeInterval::new_unchecked(0, 1),
                TimeInterval::new_unchecked(0, 1),
                TimeInterval::new_unchecked(1, 2),
                TimeInterval::new_unchecked(1, 2),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(3, 4),
                TimeInterval::new_unchecked(3, 4),
            ]
        );

        // QUERY 2

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
            TimeInterval::new_unchecked(2, 4),
            BandSelection::first(),
        );

        let result_stream = query_processor.query(query_rect, &query_ctx).await.unwrap();

        let result = result_stream.map(Result::unwrap).collect::<Vec<_>>().await;

        assert_eq!(
            result.iter().map(|tile| tile.time).collect::<Vec<_>>(),
            [
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(3, 4),
                TimeInterval::new_unchecked(3, 4),
            ]
        );
    }

    #[allow(clippy::too_many_lines)]
    #[tokio::test]
    async fn query_interval_larger_then_data_range_irregular() {
        let raster_source = MockRasterSource {
            params: MockRasterSourceParams::<u8> {
                data: vec![
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(1, 2),
                        tile_position: TileIdx::new_y_x(-1, 0),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![1, 2, 3, 4, 5, 6])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(1, 2),
                        tile_position: TileIdx::new_y_x(-1, 1),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![7, 8, 9, 10, 11, 12])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(2, 3),
                        tile_position: TileIdx::new_y_x(-1, 0),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![13, 14, 15, 16, 17, 18])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                    RasterTile2D {
                        time: TimeInterval::new_unchecked(2, 3),
                        tile_position: TileIdx::new_y_x(-1, 1),
                        band: 0,
                        global_geo_transform: TestDefault::test_default(),
                        grid_array: Grid::new([3, 2].into(), vec![19, 20, 21, 22, 23, 24])
                            .unwrap()
                            .into(),
                        properties: RasterProperties::default(),
                        cache_hint: CacheHint::no_cache(),
                        overlap: TileOverlap::zero(),
                    },
                ],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(None),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new_unchecked((0., -3.).into(), 1., -1.),
                        GridShape2D::new_2d(3, 4).bounding_box(),
                        TileSize::new_unchecked(256, 256),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();

        let execution_context = MockExecutionContext::new_with_tiling_spec(
            TilingSpecification::new(TileSize::new_unchecked(3, 2)),
        );

        let query_processor = raster_source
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

        let query_ctx = execution_context.mock_query_context_test_default();

        // QUERY 1

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
            TimeInterval::new_unchecked(0, 4),
            BandSelection::first(),
        );

        let result_stream = query_processor.query(query_rect, &query_ctx).await.unwrap();

        let result = result_stream.map(Result::unwrap).collect::<Vec<_>>().await;

        assert_eq!(
            result.iter().map(|tile| tile.time).collect::<Vec<_>>(),
            [
                TimeInterval::new_unchecked(TimeInstance::MIN, 1),
                TimeInterval::new_unchecked(TimeInstance::MIN, 1),
                TimeInterval::new_unchecked(1, 2),
                TimeInterval::new_unchecked(1, 2),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(3, TimeInstance::MAX),
                TimeInterval::new_unchecked(3, TimeInstance::MAX),
            ]
        );

        // QUERY 2

        let query_rect = RasterQueryRectangle::new(
            GridBoundingBox2D::new([-2, 0], [-1, 3]).unwrap(),
            TimeInterval::new_unchecked(2, 4),
            BandSelection::first(),
        );

        let result_stream = query_processor.query(query_rect, &query_ctx).await.unwrap();

        let result = result_stream.map(Result::unwrap).collect::<Vec<_>>().await;

        assert_eq!(
            result.iter().map(|tile| tile.time).collect::<Vec<_>>(),
            [
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(2, 3),
                TimeInterval::new_unchecked(3, TimeInstance::MAX),
                TimeInterval::new_unchecked(3, TimeInstance::MAX),
            ]
        );
    }
}

#[cfg(test)]
mod footprint_tests {
    use crate::engine::footprint_test_util::*;

    #[tokio::test]
    async fn it_has_boxes_only_for_the_tiles_with_data_of_the_selected_bands() {
        // band 0 has data in tile 0 at the first step, band 1 in tile 1 at both steps
        let first = checked_footprints(two_band_source(), &[0]).await;
        assert_eq!(
            step_boxes(&first),
            [[tile_box(0)].as_slice(), [].as_slice()]
        );

        let both = checked_footprints(two_band_source(), &[0, 1]).await;
        assert_eq!(
            step_boxes(&both),
            [
                [tile_box(0), tile_box(1)].as_slice(),
                [tile_box(1)].as_slice()
            ]
        );
    }
}
