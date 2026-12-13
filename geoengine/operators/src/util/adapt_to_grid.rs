use crate::engine::{
    CanonicOperatorName, ExecutionContext, InitializedRasterOperator, OperatorName as _,
    ProcessingGraphOperatorPath, RasterOperator, RasterResultDescriptor, ResultDescriptor,
    TypedRasterOperator,
};
use crate::error;
use crate::processing::{
    InitializedWarp, Warp, WarpDownsampling, WarpOrigin, WarpParams, WarpUpsampling,
    source_at_overview_level, warped_spatial_grid,
};
use crate::util::Result;
use geoengine_datatypes::operations::image::{Colorizer, RasterColorizer};
use geoengine_datatypes::primitives::{Coordinate2D, SpatialResolution};
use geoengine_datatypes::spatial_reference::SpatialReference;

/// How a `Warp` computes the output pixels: [`WarpParams::downsampling`] and
/// [`WarpParams::upsampling`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WarpMethods {
    pub downsampling: WarpDownsampling,
    pub upsampling: WarpUpsampling,
}

impl WarpMethods {
    /// Nearest neighbour, e.g. for data that is downloaded rather than rendered
    pub const NEAREST: Self = Self {
        downsampling: WarpDownsampling::Nearest,
        upsampling: WarpUpsampling::Nearest,
    };

    /// For classes: the most common class of the covered pixels, and no interpolation between classes
    pub const CLASSES: Self = Self {
        downsampling: WarpDownsampling::Mode,
        upsampling: WarpUpsampling::Nearest,
    };

    /// For continuous values: the average of the covered pixels, and bilinear interpolation
    pub const CONTINUOUS: Self = Self {
        downsampling: WarpDownsampling::Average,
        upsampling: WarpUpsampling::Bilinear,
    };

    /// The methods for rendering a raster with `colorizer`: classes for a palette, continuous
    /// values for gradients and RGB composites. A raster without a given colorizer is rendered with
    /// [`default_raster_colorizer`](crate::util::raster_stream_to_png::default_raster_colorizer),
    /// a palette for a classification.
    pub fn for_symbology(colorizer: &RasterColorizer) -> Self {
        match colorizer {
            RasterColorizer::SingleBand {
                band_colorizer: Colorizer::Palette { .. },
                ..
            } => Self::CLASSES,
            RasterColorizer::SingleBand {
                band_colorizer:
                    Colorizer::LinearGradient { .. } | Colorizer::LogarithmicGradient { .. },
                ..
            }
            | RasterColorizer::MultiBand { .. } => Self::CONTINUOUS,
        }
    }
}

/// The grid that [`AdaptToGrid::adapt_to_grid`] puts an operator onto
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TargetGrid {
    pub spatial_reference: SpatialReference,
    /// `None` keeps the resolution of the operator, reprojected if `spatial_reference` differs
    pub resolution: Option<SpatialResolution>,
    /// `None` keeps the origin of the operator's grid, reprojected if `spatial_reference` differs
    pub origin: Option<Coordinate2D>,
}

pub struct AdaptToGrid {
    pub operator: TypedRasterOperator,
    pub initialized_operator: Box<dyn InitializedRasterOperator>,
    pub result_descriptor: RasterResultDescriptor,
}

impl AdaptToGrid {
    pub fn new_create_result_descriptor(
        operator: TypedRasterOperator,
        initialized: Box<dyn InitializedRasterOperator>,
    ) -> Self {
        let result_descriptor = initialized.result_descriptor().clone();
        Self::new(operator, initialized, result_descriptor)
    }

    pub fn new(
        operator: TypedRasterOperator,
        initialized: Box<dyn InitializedRasterOperator>,
        result_descriptor: RasterResultDescriptor,
    ) -> Self {
        Self {
            operator,
            initialized_operator: initialized,
            result_descriptor,
        }
    }

    /// Puts the operator onto the `target` grid, in one `Warp` that computes the output pixels
    /// with `methods`.
    /// If the output is coarser than the operator, the operator is optimized to an overview level
    /// first, so that it computes no more pixels than the output needs.
    pub async fn adapt_to_grid(
        self,
        target: TargetGrid,
        methods: WarpMethods,
        exe_ctx: &dyn ExecutionContext,
    ) -> Result<Self> {
        let TargetGrid {
            spatial_reference: target_sref,
            resolution: target_spatial_resolution,
            origin: target_origin_reference,
        } = target;

        let result_sref = self
            .result_descriptor
            .spatial_reference()
            .as_option()
            .ok_or(error::Error::SpatialReferenceMustNotBeUnreferenced)?;

        let params = WarpParams {
            target_spatial_reference: (target_sref != result_sref).then_some(target_sref),
            output_resolution: target_spatial_resolution,
            output_origin_reference: target_origin_reference,
            downsampling: methods.downsampling,
            upsampling: methods.upsampling,
            ..WarpParams::default()
        };

        let target_spatial_grid = warped_spatial_grid(&self.result_descriptor, &params)?;
        if target_sref == result_sref
            && self
                .result_descriptor
                .spatial_grid_descriptor()
                .is_compatible_grid(&target_spatial_grid)
        {
            // TODO: resample if origin is not aligned to query?
            return Ok(self);
        }

        tracing::debug!(
            "Target srs: {target_sref}, res: {target_spatial_resolution:?}, origin: {target_origin_reference:?}, processing graph srs: {result_sref}, res: {:?} --> injecting warp",
            self.result_descriptor
                .spatial_grid_descriptor()
                .spatial_resolution()
        );

        // compute on an overview level if the output is coarser
        let source = match Self::initialized_at_overview_level(
            self.initialized_operator.as_ref(),
            &params,
            exe_ctx,
        )
        .await?
        {
            Some((optimized, initialized)) => {
                let result_descriptor = initialized.result_descriptor().clone();
                let optimized = Self::new(optimized, initialized, result_descriptor);

                // the target resolution is an overview level, so the optimized operator is the result
                if target_sref == result_sref
                    && optimized
                        .result_descriptor
                        .spatial_grid_descriptor()
                        .is_compatible_grid(&target_spatial_grid)
                {
                    return Ok(optimized);
                }
                optimized
            }
            None => self,
        };

        // the source is initialized already, so the `Warp` is built around it instead of initializing the graph again
        let out_grid =
            warped_spatial_grid(source.initialized_operator.result_descriptor(), &params)?;
        let warp = Warp {
            params,
            sources: source.operator.into(),
        };
        let span = warp.span();
        // the output has the tile size of the services, whatever the input's is; the caches keep
        // its tiles apart from those of the same `Warp` in a graph by their tile size
        let tile_size = exe_ctx.tiling_specification().tile_size;
        let initialized = exe_ctx.wrap_initialized_raster_operator(
            InitializedWarp::with_output_grid(
                WarpOrigin {
                    name: CanonicOperatorName::from(&warp),
                    path: ProcessingGraphOperatorPath::initialize_root(),
                    operator_name: Warp::TYPE_NAME,
                    always_reproject: false,
                },
                source.initialized_operator,
                params,
                out_grid.with_tile_size(tile_size),
                exe_ctx,
            )?
            .boxed(),
            span,
        );
        let result_descriptor = initialized.result_descriptor().clone();
        Ok(Self::new(warp.typed(), initialized, result_descriptor))
    }

    /// The operator optimized to the overview level of `params`, initialized.
    /// If its inputs are not pixel-aligned at that level, or the level does not exist, the next
    /// finer level is tried.
    /// `None` if there is no coarser overview level, the operator cannot be optimized, or no level
    /// initializes: the unoptimized operator is valid and produces the same output grid, only at a
    /// higher cost.
    ///
    /// # Errors
    /// Any other error of initializing the optimized operator, e.g. missing data.
    async fn initialized_at_overview_level(
        operator: &dyn InitializedRasterOperator,
        params: &WarpParams,
        exe_ctx: &dyn ExecutionContext,
    ) -> Result<Option<(TypedRasterOperator, Box<dyn InitializedRasterOperator>)>> {
        let mut params = *params;
        let mut failed = false;
        loop {
            let optimized = match source_at_overview_level(operator, &params) {
                Ok(optimized) => optimized,
                Err(error) => {
                    tracing::warn!(%error, "optimizing to an overview level failed, reading the full resolution");
                    return Ok(None);
                }
            };
            let Some(optimized) = optimized else {
                if failed {
                    tracing::warn!("no overview level initialized, reading the full resolution");
                }
                return Ok(None);
            };
            match optimized
                .clone()
                .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
                .await
            {
                Ok(initialized) => {
                    if failed {
                        tracing::warn!(
                            resolution = ?initialized.result_descriptor().spatial_grid.spatial_resolution(),
                            "reading a finer overview level"
                        );
                    }
                    return Ok(Some((optimized, initialized)));
                }
                Err(
                    error @ (error::Error::RasterStackerInputsNotOnOneGrid { .. }
                    | error::Error::OverviewLevelNotAvailable { .. }),
                ) => {
                    tracing::warn!(%error, resolution = ?params.output_resolution, "initializing the operator on an overview level failed, trying the next finer level");
                    failed = true;
                    // half the level; at full resolution `source_at_overview_level` gives `None`
                    params.output_resolution = params
                        .output_resolution
                        .and_then(|resolution| (resolution / 2.).ok());
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::SingleRasterSource;
    use crate::engine::{
        MockExecutionContext, RasterBandDescriptors, SpatialGridDescriptor, TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::processing::{Expression, ExpressionParams};
    use crate::processing::{ReTile, ReTileParams};
    use crate::source::{GdalSource, GdalSourceParameters};
    use crate::util::gdal::add_ndvi_dataset;
    use geoengine_datatypes::primitives::TimeInterval;
    use geoengine_datatypes::raster::{GeoTransform, GridBoundingBox2D, RasterDataType, TileSize};
    use geoengine_datatypes::util::test::TestDefault;

    async fn adapt_to_resolution(target_resolution: SpatialResolution) -> TypedRasterOperator {
        let exe_ctx = MockExecutionContext::test_default();
        let source = MockRasterSource::<u8> {
            params: MockRasterSourceParams {
                data: vec![],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
                        GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                        TileSize::default_512(),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        let initialized = source
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let wrapped = AdaptToGrid::new_create_result_descriptor(source, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: SpatialReference::epsg_4326(),
                    resolution: Some(target_resolution),
                    origin: None,
                },
                WarpMethods::NEAREST,
                &exe_ctx,
            )
            .await
            .unwrap();

        assert_eq!(
            wrapped
                .result_descriptor
                .spatial_grid_descriptor()
                .spatial_resolution(),
            target_resolution
        );

        wrapped.operator
    }

    /// Adapts a raster with tiles of twice the service tile size to `resolution`.
    async fn adapt_large_tiles(resolution: Option<SpatialResolution>) -> AdaptToGrid {
        let exe_ctx = MockExecutionContext::test_default();
        let service_tile_size = exe_ctx.tiling_specification().tile_size;
        let source = MockRasterSource::<u8> {
            params: MockRasterSourceParams {
                data: vec![],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
                        GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                        service_tile_size,
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        // the mock source always has the service tile size
        let source = ReTile {
            params: ReTileParams {
                tile_size: Some(TileSize::new_unchecked(
                    2 * service_tile_size.axis_size_y(),
                    2 * service_tile_size.axis_size_x(),
                )),
                tile_origin: None,
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed();
        let initialized = source
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let wrapped = AdaptToGrid::new_create_result_descriptor(source, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: SpatialReference::epsg_4326(),
                    resolution,
                    origin: None,
                },
                WarpMethods::NEAREST,
                &exe_ctx,
            )
            .await
            .unwrap();

        assert_eq!(
            wrapped
                .result_descriptor
                .spatial_grid_descriptor()
                .tile_size(),
            service_tile_size
        );
        assert_eq!(
            wrapped
                .initialized_operator
                .result_descriptor()
                .spatial_grid_descriptor()
                .tile_size(),
            service_tile_size
        );
        wrapped
    }

    /// The source of the `ReTile` that `operator` should be
    fn retiled(operator: &TypedRasterOperator) -> &TypedRasterOperator {
        let TypedRasterOperator::ReTile(retile) = operator else {
            panic!("the operator should be re-tiled, was {operator:?}");
        };
        &retile.sources.raster
    }

    #[tokio::test]
    async fn it_warps_large_tiles_to_the_service_tile_size_without_a_retile() {
        let wrapped = adapt_large_tiles(Some(SpatialResolution::new_unchecked(0.5, 0.5))).await;

        let TypedRasterOperator::Warp(warp) = &wrapped.operator else {
            panic!("the operator should be warped, was {:?}", wrapped.operator);
        };
        // the caches keep its tiles apart from those of the same `Warp` in a graph by their tile size
        assert_eq!(
            wrapped.initialized_operator.canonic_name(),
            CanonicOperatorName::from(warp.as_ref())
        );
        assert!(matches!(
            retiled(&warp.sources.raster),
            TypedRasterOperator::MockRasterSourceu8(_)
        ));
    }

    /// one `Warp` directly on the source, without an overview level of the source
    fn assert_single_warp(operator: &TypedRasterOperator) {
        let TypedRasterOperator::Warp(warp) = operator else {
            panic!("the operator should be warped, was {operator:?}");
        };
        assert!(matches!(
            warp.sources.raster,
            TypedRasterOperator::MockRasterSourceu8(_)
        ));
    }

    #[tokio::test]
    async fn it_resamples_to_a_resolution_that_is_coarser_in_one_axis_and_finer_in_the_other() {
        let operator = adapt_to_resolution(SpatialResolution::new_unchecked(2., 0.5)).await;

        assert_single_warp(&operator);
    }

    #[tokio::test]
    async fn it_resamples_to_a_resolution_that_is_coarser_in_one_axis() {
        let operator = adapt_to_resolution(SpatialResolution::new_unchecked(3., 1.)).await;

        assert_single_warp(&operator);
    }

    #[tokio::test]
    async fn it_resamples_to_a_finer_resolution() {
        let operator = adapt_to_resolution(SpatialResolution::new_unchecked(0.5, 0.5)).await;

        assert_single_warp(&operator);
    }

    fn single_band(band_colorizer: Colorizer) -> RasterColorizer {
        RasterColorizer::SingleBand {
            band: 0,
            band_colorizer,
        }
    }

    #[test]
    fn it_chooses_the_methods_for_the_symbology() {
        use geoengine_datatypes::operations::image::{RgbParams, RgbaColor};
        use geoengine_datatypes::util::test::TestDefault;

        let palette = single_band(
            Colorizer::palette(
                [(1.0.try_into().unwrap(), RgbaColor::white())].into(),
                RgbaColor::transparent(),
                RgbaColor::black(),
            )
            .unwrap(),
        );
        let linear = single_band(Colorizer::test_default());
        let logarithmic = single_band(
            Colorizer::logarithmic_gradient(
                vec![
                    (1.0, RgbaColor::black()).try_into().unwrap(),
                    (100.0, RgbaColor::white()).try_into().unwrap(),
                ],
                RgbaColor::transparent(),
                RgbaColor::white(),
                RgbaColor::black(),
            )
            .unwrap(),
        );
        let rgb = RasterColorizer::MultiBand {
            red_band: 0,
            green_band: 0,
            blue_band: 0,
            rgb_params: RgbParams {
                red_min: 0.,
                red_max: 255.,
                red_scale: 1.,
                green_min: 0.,
                green_max: 255.,
                green_scale: 1.,
                blue_min: 0.,
                blue_max: 255.,
                blue_scale: 1.,
                no_data_color: RgbaColor::transparent(),
            },
        };

        assert_eq!(WarpMethods::for_symbology(&palette), WarpMethods::CLASSES);
        for colorizer in [&linear, &logarithmic, &rgb] {
            assert_eq!(
                WarpMethods::for_symbology(colorizer),
                WarpMethods::CONTINUOUS
            );
        }
    }

    #[tokio::test]
    async fn it_warps_with_the_methods() {
        let exe_ctx = MockExecutionContext::test_default();
        let source = MockRasterSource::<u8> {
            params: MockRasterSourceParams {
                data: vec![],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::U8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
                        GridBoundingBox2D::new_min_max(0, 7, 0, 7).unwrap(),
                        TileSize::default_512(),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed();
        let initialized = source
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();

        let wrapped = AdaptToGrid::new_create_result_descriptor(source, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: SpatialReference::epsg_4326(),
                    resolution: Some(SpatialResolution::new_unchecked(1.5, 1.5)),
                    origin: None,
                },
                WarpMethods::CLASSES,
                &exe_ctx,
            )
            .await
            .unwrap();

        let TypedRasterOperator::Warp(warp) = wrapped.operator else {
            panic!("the operator should be warped");
        };
        assert_eq!(warp.params.downsampling, WarpDownsampling::Mode);
        assert_eq!(warp.params.upsampling, WarpUpsampling::Nearest);
    }

    /// The NDVI of 0.1° in EPSG:4326 with overviews
    fn ndvi(exe_ctx: &mut MockExecutionContext) -> TypedRasterOperator {
        GdalSource {
            params: GdalSourceParameters::new(add_ndvi_dataset(exe_ctx)),
        }
        .typed()
    }

    /// The NDVI, moved by `pixels` to the west
    fn ndvi_west(exe_ctx: &mut MockExecutionContext, pixels: u32) -> TypedRasterOperator {
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::util::Identifier;

        let origin = Coordinate2D::new(-180. - 0.1 * f64::from(pixels), 90.);
        let mut meta_data = crate::util::gdal::create_ndvi_meta_data();
        meta_data.params.geo_transform.origin_coordinate = origin;
        let spatial_grid = &mut meta_data.result_descriptor.spatial_grid;
        *spatial_grid = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new(origin, 0.1, -0.1).unwrap(),
            spatial_grid.spatial_grid_definition().grid_bounds(),
            spatial_grid.tile_size(),
        );
        let id: DataId = DatasetId::new().into();
        let name = NamedData::with_system_name(format!("ndvi_{pixels}_pixels_west"));
        exe_ctx.add_meta_data(id, name.clone(), Box::new(meta_data));
        GdalSource {
            params: GdalSourceParameters::new(name),
        }
        .typed()
    }

    /// Sources on one pixel grid have the same tiles, whatever the origins of their files, so a
    /// stacker over them re-tiles none of them.
    #[tokio::test]
    async fn it_stacks_sources_on_one_pixel_grid_without_re_tiling() {
        use crate::engine::MultipleRasterSources;
        use crate::processing::{RasterStacker, RasterStackerParams};
        use geoengine_datatypes::raster::RenameBands;

        let mut exe_ctx = MockExecutionContext::test_default();
        let sources = vec![ndvi(&mut exe_ctx), ndvi_west(&mut exe_ctx, 1)];
        let mut descriptors = vec![];
        for source in &sources {
            let initialized = source
                .clone()
                .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
                .await
                .unwrap();
            descriptors.push(initialized.result_descriptor().spatial_grid);
        }
        let stacker = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources { rasters: sources },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();

        // the stacker re-tiles exactly the sources whose tiling differs from its output's
        for descriptor in descriptors {
            assert!(descriptor.has_same_tiling(&stacker.result_descriptor().spatial_grid));
        }
    }

    /// At 2× the resolution, the overview levels of inputs shifted by one pixel are not
    /// pixel-aligned, so the optimized stacker cannot be initialized.
    #[tokio::test]
    async fn it_warps_the_unoptimized_graph_if_the_optimized_graph_fails() {
        use crate::engine::MultipleRasterSources;
        use crate::processing::{RasterStacker, RasterStackerParams};
        use geoengine_datatypes::raster::RenameBands;

        let mut exe_ctx = MockExecutionContext::test_default();
        let graph = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![ndvi(&mut exe_ctx), ndvi_west(&mut exe_ctx, 1)],
            },
        }
        .typed();

        let wrapped = adapt_graph(
            graph,
            SpatialResolution::new_unchecked(0.2, 0.2),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        assert_eq!(
            wrapped.result_descriptor.spatial_grid.spatial_resolution(),
            SpatialResolution::new_unchecked(0.2, 0.2)
        );
        let TypedRasterOperator::Warp(warp) = &wrapped.operator else {
            panic!("the operator should be warped, was {:?}", wrapped.operator);
        };
        let TypedRasterOperator::RasterStacker(stacker) = &warp.sources.raster else {
            panic!(
                "the warp should read the stacker, was {:?}",
                warp.sources.raster
            );
        };
        for source in &stacker.sources.rasters {
            assert!(
                matches!(source, TypedRasterOperator::GdalSource(gdal) if gdal.params.overview_level.is_none()),
                "the stacker should read the full resolution, was {source:?}"
            );
        }
    }

    /// At 4× the resolution, inputs shifted by two pixels are half a pixel apart, at 2× they are
    /// one pixel apart: the optimized stacker reads the finer level instead of the full resolution.
    #[tokio::test]
    async fn it_reads_a_finer_overview_level_if_the_optimized_graph_fails() {
        use crate::engine::MultipleRasterSources;
        use crate::processing::{RasterStacker, RasterStackerParams};
        use geoengine_datatypes::raster::RenameBands;

        let mut exe_ctx = MockExecutionContext::test_default();
        let graph = RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: MultipleRasterSources {
                rasters: vec![ndvi(&mut exe_ctx), ndvi_west(&mut exe_ctx, 2)],
            },
        }
        .typed();

        let wrapped = adapt_graph(
            graph,
            SpatialResolution::new_unchecked(0.4, 0.4),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        assert_eq!(
            wrapped.result_descriptor.spatial_grid.spatial_resolution(),
            SpatialResolution::new_unchecked(0.4, 0.4)
        );
        let TypedRasterOperator::Warp(warp) = &wrapped.operator else {
            panic!("the operator should be warped, was {:?}", wrapped.operator);
        };
        let TypedRasterOperator::RasterStacker(stacker) = &warp.sources.raster else {
            panic!(
                "the warp should read the stacker, was {:?}",
                warp.sources.raster
            );
        };
        for source in &stacker.sources.rasters {
            assert!(
                matches!(source, TypedRasterOperator::GdalSource(gdal) if gdal.params.overview_level.map(std::num::NonZeroU32::get) == Some(2)),
                "the stacker should read overview level 2, was {source:?}"
            );
        }
    }

    /// Only a grid that does not line up on an overview level falls back to the next finer one.
    #[tokio::test]
    async fn it_returns_other_errors_of_the_optimized_graph() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = ndvi(&mut exe_ctx);
        let initialized = ndvi
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        // the optimized source cannot find its data any more
        exe_ctx.named_data.clear();

        let result = AdaptToGrid::new_create_result_descriptor(ndvi, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: SpatialReference::epsg_4326(),
                    resolution: Some(SpatialResolution::new_unchecked(0.8, 0.8)),
                    origin: None,
                },
                WarpMethods::CONTINUOUS,
                &exe_ctx,
            )
            .await;

        assert!(result.is_err(), "the error should be returned");
    }

    fn warp(source: TypedRasterOperator, params: WarpParams) -> TypedRasterOperator {
        Warp {
            params,
            sources: SingleRasterSource { raster: source },
        }
        .typed()
    }

    fn resample(resolution: f64) -> WarpParams {
        WarpParams {
            output_resolution: Some(SpatialResolution::new_unchecked(resolution, resolution)),
            ..WarpParams::default()
        }
    }

    fn identity(source: TypedRasterOperator) -> TypedRasterOperator {
        Expression {
            params: ExpressionParams {
                expression: "A".to_string(),
                output_type: RasterDataType::U8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource { raster: source },
        }
        .typed()
    }

    /// Wraps `operator` as WMS and OGC API Tiles do, for an output of `resolution` in `srs`.
    async fn adapt_graph(
        operator: TypedRasterOperator,
        resolution: SpatialResolution,
        srs: SpatialReference,
        exe_ctx: &MockExecutionContext,
    ) -> AdaptToGrid {
        let initialized = operator
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
            .await
            .unwrap();
        AdaptToGrid::new_create_result_descriptor(operator, initialized)
            .adapt_to_grid(
                TargetGrid {
                    spatial_reference: srs,
                    resolution: Some(resolution),
                    origin: None,
                },
                WarpMethods::CONTINUOUS,
                exe_ctx,
            )
            .await
            .unwrap()
    }

    /// The single child of `operator`, for the operators of these tests
    fn child(operator: &TypedRasterOperator) -> Option<&TypedRasterOperator> {
        match operator {
            TypedRasterOperator::Warp(warp) => Some(&warp.sources.raster),
            TypedRasterOperator::Expression(expression) => Some(&expression.sources.raster),
            _ => None,
        }
    }

    /// The operators from `operator` down to its leaf
    fn path(operator: &TypedRasterOperator) -> Vec<&TypedRasterOperator> {
        std::iter::successors(Some(operator), |operator| child(operator)).collect()
    }

    fn warps(operator: &TypedRasterOperator) -> Vec<&WarpParams> {
        path(operator)
            .into_iter()
            .filter_map(|operator| match operator {
                TypedRasterOperator::Warp(warp) => Some(&warp.params),
                _ => None,
            })
            .collect()
    }

    fn overview_level(operator: &TypedRasterOperator) -> Option<u32> {
        match path(operator).last() {
            Some(TypedRasterOperator::GdalSource(gdal)) => {
                gdal.params.overview_level.map(std::num::NonZeroU32::get)
            }
            leaf => panic!("the leaf should be a GDAL source, was {leaf:?}"),
        }
    }

    /// Queries the first tile of `wrapped` at the first time step of the NDVI.
    async fn query_first_tile(
        wrapped: AdaptToGrid,
        exe_ctx: &MockExecutionContext,
    ) -> geoengine_datatypes::raster::RasterTile2D<u8> {
        use futures::StreamExt;
        use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle};

        let tiling = wrapped.result_descriptor.tiling_grid_definition();
        let first_tile = tiling
            .generate_data_tiling_strategy()
            .tile_information_iterator_from_pixel_bounds(tiling.tiling_grid_bounds())
            .next()
            .unwrap();
        let processor = wrapped
            .initialized_operator
            .query_processor()
            .unwrap()
            .get_u8()
            .unwrap();
        let query_ctx = exe_ctx.mock_query_context_test_default();
        let tiles: Vec<_> = processor
            .query(
                RasterQueryRectangle::new(
                    first_tile.global_pixel_bounds(),
                    TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_001),
                    BandSelection::first(),
                ),
                &query_ctx,
            )
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(tiles.len(), 1);
        tiles.into_iter().next().unwrap()
    }

    /// A source read in tiles of 1024 at its own resolution, an overview level and a finer one:
    /// without a `Warp` the tiles have the size of the descriptor, the source's; with one, the
    /// service tile size.
    #[tokio::test]
    async fn it_emits_the_tile_size_of_its_descriptor_for_a_source_of_another_tile_size() {
        use futures::StreamExt;
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle};
        use geoengine_datatypes::raster::{GridBounds, GridSize};
        use geoengine_datatypes::util::Identifier;

        let mut exe_ctx = MockExecutionContext::test_default();
        let service_tile_size = exe_ctx.tiling_specification().tile_size;
        let large = TileSize::new_unchecked(1024, 1024);
        let mut meta_data = crate::util::gdal::create_ndvi_meta_data();
        meta_data.tile_size = Some(large);
        let id: DataId = DatasetId::new().into();
        let name = NamedData::with_system_name("ndvi_1024");
        exe_ctx.add_meta_data(id, name.clone(), Box::new(meta_data));
        let source = GdalSource {
            params: GdalSourceParameters::new(name),
        }
        .typed();

        for (resolution, warped, tile_size) in [
            (0.1, false, large),
            (0.2, false, large),
            (0.05, true, service_tile_size),
        ] {
            let wrapped = adapt_graph(
                source.clone(),
                SpatialResolution::new_unchecked(resolution, resolution),
                SpatialReference::epsg_4326(),
                &exe_ctx,
            )
            .await;
            assert_eq!(
                !warps(&wrapped.operator).is_empty(),
                warped,
                "{resolution}: {:?}",
                wrapped.operator
            );
            assert_eq!(
                wrapped.result_descriptor.spatial_grid.tile_size(),
                tile_size,
                "{resolution}"
            );

            let start = wrapped
                .result_descriptor
                .tiling_grid_definition()
                .tiling_grid_bounds()
                .min_index();
            let processor = wrapped
                .initialized_operator
                .query_processor()
                .unwrap()
                .get_u8()
                .unwrap();
            let query_ctx = exe_ctx.mock_query_context_test_default();
            let tiles: Vec<_> = processor
                .query(
                    RasterQueryRectangle::new(
                        GridBoundingBox2D::new(start, start + [1099, 1099]).unwrap(),
                        TimeInterval::new_unchecked(1_396_310_400_000, 1_396_310_400_001),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .map(Result::unwrap)
                .collect()
                .await;

            assert!(tiles.iter().any(|tile| !tile.is_empty()), "{resolution}");
            for tile in &tiles {
                assert_eq!(tile.tile_information().tile_size, tile_size, "{resolution}");
                assert_eq!(
                    [
                        tile.grid_array.shape_ref().axis_size_y(),
                        tile.grid_array.shape_ref().axis_size_x()
                    ],
                    [tile_size.axis_size_y(), tile_size.axis_size_x()],
                    "{resolution}"
                );
            }
        }
    }

    /// A dataset tiled from its upper left corner: its tiles start there at its own resolution
    /// and on overview levels, also behind a `ReTile`; a `Warp` onto a finer grid starts its tiles
    /// near (0, 0).
    #[tokio::test]
    async fn it_starts_the_tiles_of_a_dataset_at_its_tile_origin_on_overview_levels() {
        use futures::StreamExt;
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle};
        use geoengine_datatypes::raster::GridIdx2D;
        use geoengine_datatypes::util::Identifier;

        let corner = Coordinate2D::new(-180., 90.);
        let mut exe_ctx = MockExecutionContext::test_default();
        let mut meta_data = crate::util::gdal::create_ndvi_meta_data();
        meta_data.tile_origin = Some(corner);
        let id: DataId = DatasetId::new().into();
        let name = NamedData::with_system_name("ndvi_anchored");
        exe_ctx.add_meta_data(id, name.clone(), Box::new(meta_data));
        let source = ReTile {
            params: ReTileParams {
                tile_size: Some(TileSize::new_unchecked(1024, 1024)),
                tile_origin: None,
            },
            sources: SingleRasterSource {
                raster: GdalSource {
                    params: GdalSourceParameters::new(name),
                }
                .typed(),
            },
        }
        .typed();

        for (resolution, tile_origin) in [
            (0.1, Some(corner)),
            (0.2, Some(corner)),
            (0.4, Some(corner)),
            (0.05, None),
        ] {
            let wrapped = adapt_graph(
                source.clone(),
                SpatialResolution::new_unchecked(resolution, resolution),
                SpatialReference::epsg_4326(),
                &exe_ctx,
            )
            .await;
            assert_eq!(
                wrapped.result_descriptor.spatial_grid.tile_origin(),
                tile_origin,
                "{resolution}"
            );
            if tile_origin.is_none() {
                continue;
            }

            let processor = wrapped
                .initialized_operator
                .query_processor()
                .unwrap()
                .get_u8()
                .unwrap();
            let query_ctx = exe_ctx.mock_query_context_test_default();
            let first = processor
                .query(
                    RasterQueryRectangle::new(
                        GridBoundingBox2D::new([0, 0], [9, 9]).unwrap(),
                        TimeInterval::new_unchecked(1_396_310_400_000, 1_396_310_400_001),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .next()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                first.tile_information().global_upper_left_pixel_idx(),
                GridIdx2D::new([0, 0]),
                "{resolution}"
            );
            let upper_left = first.global_geo_transform.origin_coordinate;
            assert!(
                (upper_left.x - corner.x).abs() < 1e-9 && (upper_left.y - corner.y).abs() < 1e-9,
                "{resolution}: {upper_left:?}"
            );
        }
    }

    /// The tile origin only moves where tiles are cut, never data: at full resolution and on the
    /// overview levels 2 and 4, the pixels of the NDVI are the same with tiles starting at its
    /// corner, 3 pixels off it (a tie on level 2) or near (0, 0).
    #[tokio::test]
    async fn it_reads_the_same_pixels_on_overview_levels_whatever_the_tile_origin() {
        use futures::TryStreamExt;
        use geoengine_datatypes::dataset::{DataId, DatasetId, NamedData};
        use geoengine_datatypes::primitives::{BandSelection, RasterQueryRectangle};
        use geoengine_datatypes::raster::{
            BoundedGrid, GridBounds, GridContains, GridIdx2D, GridIndexAccess, GridSize,
        };
        use geoengine_datatypes::util::Identifier;
        use std::collections::BTreeMap;

        let mut exe_ctx = MockExecutionContext::test_default();
        let mut sources = vec![];
        for (name, tile_origin) in [
            ("ndvi_plain", None),
            ("ndvi_corner", Some(Coordinate2D::new(-180., 90.))),
            ("ndvi_off", Some(Coordinate2D::new(-179.7, 89.7))),
        ] {
            let mut meta_data = crate::util::gdal::create_ndvi_meta_data();
            meta_data.tile_origin = tile_origin;
            let id: DataId = DatasetId::new().into();
            let name = NamedData::with_system_name(name);
            exe_ctx.add_meta_data(id, name.clone(), Box::new(meta_data));
            sources.push(
                GdalSource {
                    params: GdalSourceParameters::new(name),
                }
                .typed(),
            );
        }
        let query_ctx = exe_ctx.mock_query_context_test_default();

        for resolution in [0.1, 0.2, 0.4] {
            let mut pixels = vec![];
            for source in &sources {
                let wrapped = adapt_graph(
                    source.clone(),
                    SpatialResolution::new_unchecked(resolution, resolution),
                    SpatialReference::epsg_4326(),
                    &exe_ctx,
                )
                .await;
                assert!(warps(&wrapped.operator).is_empty(), "{resolution}");
                // (0°, 60°) to (51.2°, 8.8°), on the pixel edges of every level
                let tiling = wrapped
                    .result_descriptor
                    .tiling_grid_definition()
                    .tiling_geo_transform();
                let upper_left = tiling.nearest_pixel_edge(Coordinate2D::new(0., 60.));
                let lower_right = tiling.nearest_pixel_edge(Coordinate2D::new(51.2, 8.8));
                let bounds =
                    GridBoundingBox2D::new(upper_left, lower_right - GridIdx2D::new([1, 1]))
                        .unwrap();
                let tiles: Vec<_> = wrapped
                    .initialized_operator
                    .query_processor()
                    .unwrap()
                    .get_u8()
                    .unwrap()
                    .query(
                        RasterQueryRectangle::new(
                            bounds,
                            TimeInterval::new_unchecked(1_396_310_400_000, 1_396_310_400_001),
                            BandSelection::first(),
                        ),
                        &query_ctx,
                    )
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();

                // each pixel by its index from (-180°, 90°), the corner of the NDVI
                let mut values = BTreeMap::<_, Option<u8>>::new();
                for tile in &tiles {
                    let start = tile.bounding_box().min_index();
                    let [height, width] =
                        [tile.grid_array.axis_size_y(), tile.grid_array.axis_size_x()];
                    let local = (0..height as isize)
                        .flat_map(|y| (0..width as isize).map(move |x| GridIdx2D::new([y, x])));
                    for local in local.filter(|&local| bounds.contains(&(start + local))) {
                        let center = tile
                            .global_geo_transform
                            .grid_idx_to_pixel_center_coordinate_2d(start + local);
                        let key = (
                            ((90. - center.y) / resolution).floor() as isize,
                            ((center.x + 180.) / resolution).floor() as isize,
                        );
                        values.insert(key, tile.get_at_grid_index(local).unwrap());
                    }
                }
                pixels.push(values);
            }
            assert!(pixels[0].values().any(Option::is_some), "{resolution}");
            assert_eq!(
                pixels[0].len(),
                512 * 512 / (resolution / 0.1).powi(2) as usize,
                "{resolution}"
            );
            assert!(pixels[1] == pixels[0], "{resolution}: corner");
            assert!(pixels[2] == pixels[0], "{resolution}: 3 pixels off");
        }
    }

    #[tokio::test]
    async fn it_rewrites_the_resolution_of_a_warp_in_the_graph_for_overviews() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = ndvi(&mut exe_ctx);
        let graph = identity(warp(ndvi, resample(0.2)));

        let wrapped = adapt_graph(
            graph,
            SpatialResolution::new_unchecked(0.8, 0.8),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        assert_eq!(
            wrapped.result_descriptor.spatial_grid.spatial_resolution(),
            SpatialResolution::new_unchecked(0.8, 0.8)
        );
        assert!(warps(&wrapped.operator).iter().all(|params| {
            params.output_resolution == Some(SpatialResolution::new_unchecked(0.8, 0.8))
        }));
        assert_eq!(overview_level(&wrapped.operator), Some(8));

        let tile = query_first_tile(wrapped, &exe_ctx).await;
        assert!(!tile.is_empty());
    }

    fn max_warp(source: TypedRasterOperator, resolution: f64) -> TypedRasterOperator {
        warp(
            source,
            WarpParams {
                downsampling: WarpDownsampling::Max,
                ..resample(resolution)
            },
        )
    }

    #[tokio::test]
    async fn it_keeps_the_kernel_of_a_warp_between_overview_levels() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = ndvi(&mut exe_ctx);

        // 0.3° × 4 = 1.2° lies between the overview levels of 0.8° and 1.6°
        let wrapped = adapt_graph(
            max_warp(ndvi, 0.3),
            SpatialResolution::new_unchecked(1.2, 1.2),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        let warps = warps(&wrapped.operator);
        assert_eq!(warps.len(), 1, "the warp of the graph stays, no other one");
        assert_eq!(warps[0].downsampling, WarpDownsampling::Max);
        assert_eq!(
            warps[0].output_resolution,
            Some(SpatialResolution::new_unchecked(1.2, 1.2))
        );
        assert_eq!(overview_level(&wrapped.operator), Some(8));
    }

    #[tokio::test]
    async fn it_drops_a_warp_with_a_kernel_on_an_overview_level() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = ndvi(&mut exe_ctx);

        let wrapped = adapt_graph(
            max_warp(ndvi, 0.2),
            SpatialResolution::new_unchecked(0.8, 0.8),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        // the overview level of 0.8° is the output: always overviews, regardless of the kernel
        assert!(
            warps(&wrapped.operator).is_empty(),
            "nothing to warp, was {:?}",
            wrapped.operator
        );
        assert_eq!(overview_level(&wrapped.operator), Some(8));
    }

    #[tokio::test]
    async fn it_rewrites_the_resolution_of_nested_warps_for_overviews() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = ndvi(&mut exe_ctx);
        let graph = warp(warp(ndvi, resample(0.2)), resample(0.4));

        let wrapped = adapt_graph(
            graph,
            SpatialResolution::new_unchecked(1.6, 1.6),
            SpatialReference::epsg_4326(),
            &exe_ctx,
        )
        .await;

        assert_eq!(
            wrapped.result_descriptor.spatial_grid.spatial_resolution(),
            SpatialResolution::new_unchecked(1.6, 1.6)
        );
        assert_eq!(overview_level(&wrapped.operator), Some(16));

        let tile = query_first_tile(wrapped, &exe_ctx).await;
        assert!(!tile.is_empty());
    }

    #[tokio::test]
    async fn it_rewrites_the_resolution_of_a_reprojecting_warp_in_the_graph_for_overviews() {
        let mut exe_ctx = MockExecutionContext::test_default();
        let ndvi = GdalSource {
            params: GdalSourceParameters::new(
                crate::util::gdal::add_ndvi_dataset_cropped_to_valid_webmercator_bounds(
                    &mut exe_ctx,
                ),
            ),
        }
        .typed();
        let web_mercator = SpatialReference::new(
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg,
            3857,
        );
        let graph = identity(warp(
            ndvi,
            WarpParams {
                target_spatial_reference: Some(web_mercator),
                ..WarpParams::default()
            },
        ));
        let initialized = graph
            .clone()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
            .await
            .unwrap();
        let native = initialized
            .result_descriptor()
            .spatial_grid
            .spatial_resolution();
        let origin = initialized
            .result_descriptor()
            .spatial_grid
            .geo_transform()
            .origin_coordinate;
        let target = (native * 8.).unwrap();

        let wrapped = adapt_graph(graph, target, web_mercator, &exe_ctx).await;

        assert_eq!(
            wrapped.result_descriptor.spatial_grid.spatial_resolution(),
            target
        );
        assert_eq!(
            wrapped
                .result_descriptor
                .spatial_grid
                .geo_transform()
                .origin_coordinate,
            origin,
            "the output keeps the alignment of the warp"
        );
        assert!(
            overview_level(&wrapped.operator).is_some_and(|level| level >= 4),
            "the source should read an overview, was {:?}",
            wrapped.operator
        );

        let tile = query_first_tile(wrapped, &exe_ctx).await;
        assert!(!tile.is_empty());
    }
}
