use super::{
    RasterExpressionError,
    raster_query_processor::{ExpressionInput, ExpressionQueryProcessor},
};
use crate::{
    engine::{
        CanonicOperatorName, InitializedRasterOperator, InitializedSources, Operator, OperatorName,
        ProcessingGraphOperatorPath, RasterBandDescriptor, RasterBandDescriptors, RasterOperator,
        RasterQueryProcessor, RasterResultDescriptor, SingleRasterSource, TypedRasterOperator,
        TypedRasterQueryProcessor,
    },
    error::InvalidNumberOfExpressionInputBands,
    optimization::{OptimizableOperator, OptimizationError},
    processing::expression::canonicalize_name,
    util::Result,
};
use async_trait::async_trait;
use geoengine_datatypes::{primitives::SpatialResolution, raster::RasterDataType};
use geoengine_expression::{
    DataType, ExpressionParser, LinkedExpression, Parameter, is_valid_variable_name,
};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::{collections::BTreeSet, sync::Arc};

/// Parameters for the `Expression` operator.
/// * The `expression` must only contain simple arithmetic
///   calculations.
///   It refers to the input bands by their names, see [`band_variables`].
/// * `output_type` is the data type of the produced raster tiles.
/// * `output_no_data_value` is the no data value of the output raster
/// * `output_measurement` is the measurement description of the output
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ExpressionParams {
    pub expression: String,
    pub output_type: RasterDataType,
    pub output_band: Option<RasterBandDescriptor>,
    pub map_no_data: bool,
}
/// The `Expression` operator calculates an expression for all pixels of the input rasters bands and
/// produces raster tiles of a given output type
pub type Expression = Operator<ExpressionParams, SingleRasterSource>;

/// Create a parameter name from an index.
/// Starts with `A`.
///
/// ## Note
///
/// This function only makes sense for indices between 0 and 25.
///
fn index_to_parameter(index: usize) -> String {
    let index = index as u32;
    let start_index = 'A' as u32;

    let parameter = char::from_u32(start_index + index).unwrap_or_default();

    parameter.to_string()
}

/// The variables of the input bands of an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
struct BandVariables {
    /// One parameter name per band, in band order.
    parameters: Vec<String>,
    /// Deprecated letters as `(alias, parameter)` pairs.
    aliases: Vec<(String, String)>,
    /// Band names that the expression uses, but that are interpreted as letters of other bands.
    ambiguous: Vec<String>,
}

/// Determines the variable names of the bands for an expression with the given free variables.
///
/// * A band is referred to by its canonicalized name if it is a valid variable name and unique among the bands.
///   Otherwise, it is referred to by its letter (`A` for the first band, `B` for the second, …).
/// * The letters are deprecated aliases for the bands.
/// * If a band name is the letter of another band, it depends on the expression which band is meant:
///   If the expression uses band names that are not letters, the band names win.
///   Otherwise, the letters win, since old expressions could only use letters.
fn band_variables<'n>(
    band_names: impl IntoIterator<Item = &'n str>,
    free_variables: &BTreeSet<String>,
) -> BandVariables {
    let canonical: Vec<String> = band_names.into_iter().map(canonicalize_name).collect();
    let letters: Vec<String> = (0..canonical.len()).map(index_to_parameter).collect();

    let mut usable: Vec<bool> = canonical
        .iter()
        .map(|name| {
            is_valid_variable_name(name) && canonical.iter().filter(|n| *n == name).count() == 1
        })
        .collect();

    let colliding: Vec<usize> = (0..canonical.len())
        .filter(|&j| {
            usable[j]
                && letters
                    .iter()
                    .enumerate()
                    .any(|(i, letter)| i != j && *letter == canonical[j])
        })
        .collect();

    let mut ambiguous = Vec::new();
    if !colliding.is_empty() {
        let uses_band_names = (0..canonical.len()).any(|k| {
            usable[k] && !letters.contains(&canonical[k]) && free_variables.contains(&canonical[k])
        });

        if !uses_band_names {
            for j in colliding {
                if free_variables.contains(&canonical[j]) {
                    ambiguous.push(canonical[j].clone());
                }
                usable[j] = false;
            }
        }
    }

    let parameters: Vec<String> = (0..canonical.len())
        .map(|i| {
            if usable[i] {
                return canonical[i].clone();
            }

            let letter_is_band_name =
                (0..canonical.len()).any(|k| usable[k] && canonical[k] == letters[i]);
            if letter_is_band_name {
                // the band cannot be referred to, but needs a unique parameter name
                format!("_{i}")
            } else {
                letters[i].clone()
            }
        })
        .collect();

    let aliases = letters
        .iter()
        .zip(&parameters)
        .filter(|(letter, _)| !parameters.contains(letter))
        .map(|(letter, parameter)| (letter.clone(), parameter.clone()))
        .collect();

    BandVariables {
        parameters,
        aliases,
        ambiguous,
    }
}

#[async_trait]
impl RasterOperator for Expression {
    async fn _initialize(
        self: Box<Self>,
        path: ProcessingGraphOperatorPath,
        context: &dyn crate::engine::ExecutionContext,
    ) -> Result<Box<dyn InitializedRasterOperator>> {
        let name = CanonicOperatorName::from(&self);

        let source = self
            .sources
            .initialize_sources(path.clone(), context)
            .await?
            .raster;

        let in_descriptor = source.result_descriptor();

        ensure!(
            !in_descriptor.bands.is_empty() && in_descriptor.bands.len() <= 8,
            InvalidNumberOfExpressionInputBands {
                found: in_descriptor.bands.len()
            }
        );

        let band_names = in_descriptor
            .bands
            .iter()
            .map(|band| band.name.clone())
            .collect::<Vec<_>>();

        let function_name = self.params.output_band.as_ref().map_or_else(
            || "expression".to_owned(),
            // allow only idents
            |b| canonicalize_name(&b.name),
        );
        let code = self.params.expression;

        // users decide about the length of the expression, so it must not block a worker
        let (expression, code, variables) = crate::util::spawn_blocking(move || {
            let free_variables = ExpressionParser::free_variables(&code)?;
            let variables = band_variables(band_names.iter().map(String::as_str), &free_variables);

            let parameters = variables
                .parameters
                .iter()
                .map(|parameter| Parameter::Number(parameter.into()))
                .collect::<Vec<_>>();

            ExpressionParser::new(&parameters, DataType::Number)?
                .with_aliases(
                    variables
                        .aliases
                        .iter()
                        .map(|(alias, parameter)| (alias.into(), parameter.into())),
                )?
                // old expressions could assign variables with the names of bands
                .with_parameter_shadowing(true)
                .parse(&function_name, &code)
                .map(|expression| (expression, code, variables))
        })
        .await
        .map_err(RasterExpressionError::from)?
        .map_err(RasterExpressionError::from)?;

        if !variables.ambiguous.is_empty() {
            tracing::warn!(
                operator = %path,
                ambiguous = ?variables.ambiguous,
                "The expression uses band names that are also letters of other bands. \
                 They are interpreted as letters. Rename the bands to refer to them by name."
            );
        }

        let used_aliases = expression.used_aliases().collect::<Vec<_>>();
        if !used_aliases.is_empty() {
            tracing::debug!(
                operator = %path,
                aliases = ?used_aliases,
                bands = ?variables.parameters,
                "The expression refers to bands by letters, which is deprecated. Use the band names instead."
            );
        }

        let expression = context
            .expression_environment()
            .link(expression)
            .await
            .map_err(RasterExpressionError::from)?;

        let result_descriptor = RasterResultDescriptor {
            data_type: self.params.output_type,
            spatial_reference: in_descriptor.spatial_reference,
            time: in_descriptor.time,
            spatial_grid: in_descriptor.spatial_grid,
            bands: RasterBandDescriptors::new(vec![
                self.params
                    .output_band
                    .unwrap_or(RasterBandDescriptor::new_unitless("expression".into())),
            ])?,
        };

        let initialized_operator = InitializedExpression {
            name,
            path,
            result_descriptor,
            source,
            expression_string: code,
            expression,
            map_no_data: self.params.map_no_data,
        };

        Ok(initialized_operator.boxed())
    }

    span_fn!(Expression);
}

impl OperatorName for Expression {
    const TYPE_NAME: &'static str = "Expression";
}

#[derive(Clone)]
pub struct InitializedExpression {
    name: CanonicOperatorName,
    path: ProcessingGraphOperatorPath,
    result_descriptor: RasterResultDescriptor,
    source: Box<dyn InitializedRasterOperator>,
    expression_string: String,
    expression: Arc<LinkedExpression>,
    map_no_data: bool,
}

/// Macro for generating the match cases for number of bands to the `ExpressionInput` struct.
macro_rules! generate_match_cases {
    ($num_bands:expr, $output_type:expr, $expression:expr, $source_processor:expr, $result_descriptor:expr, $map_no_data:expr, $($x:expr),*) => {
        match $num_bands {
            $(
                $x => call_generic_raster_processor!(
                    $output_type,
                    ExpressionQueryProcessor::new(
                        $expression,
                        ExpressionInput::<$x> {
                            raster: $source_processor,
                        },
                        $result_descriptor,
                        $map_no_data.clone(),
                    )
                    .boxed()
                ),
            )*
            _ => unreachable!("number of bands was checked to be between 1 and 8"),
        }
    };
}

impl InitializedRasterOperator for InitializedExpression {
    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let output_type = self.result_descriptor().data_type;

        let expression = self.expression.clone();

        let source_processor = self.source.query_processor()?.into_f64();

        Ok(generate_match_cases!(
            self.source.result_descriptor().bands.len(),
            output_type,
            expression,
            source_processor,
            self.result_descriptor.clone(),
            self.map_no_data,
            1,
            2,
            3,
            4,
            5,
            6,
            7,
            8
        ))
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.name.clone()
    }

    fn name(&self) -> &'static str {
        Expression::TYPE_NAME
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.path.clone()
    }

    fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.ensure_resolution_is_compatible_for_optimization(resolution)?;

        Ok(Expression {
            params: ExpressionParams {
                expression: self.expression_string.clone(),
                output_type: self.result_descriptor.data_type,
                output_band: Some(self.result_descriptor.bands[0].clone()),
                map_no_data: self.map_no_data,
            },
            sources: SingleRasterSource {
                raster: self.source.optimize(resolution)?,
            },
        }
        .typed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        MockExecutionContext, MultipleRasterSources, QueryProcessor, SpatialGridDescriptor,
        TimeDescriptor,
    };
    use crate::mock::{MockRasterSource, MockRasterSourceParams};
    use crate::processing::{RasterStacker, RasterStackerParams};
    use futures::StreamExt;
    use geoengine_datatypes::primitives::{BandSelection, CacheHint, CacheTtlSeconds, Measurement};
    use geoengine_datatypes::primitives::{RasterQueryRectangle, TimeInterval};
    use geoengine_datatypes::raster::{
        Grid2D, GridBoundingBox2D, GridOrEmpty, MapElements, MaskedGrid2D, RasterTile2D,
        RenameBands, TileInformation, TilingSpecification,
    };
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use geoengine_datatypes::util::test::TestDefault;

    #[test]
    fn deserialize_params() {
        let s =
            r#"{"expression":"1*A","outputType":"F64","outputMeasurement":null,"mapNoData":false}"#;

        assert_eq!(
            serde_json::from_str::<ExpressionParams>(s).unwrap(),
            ExpressionParams {
                expression: "1*A".to_owned(),
                output_type: RasterDataType::F64,
                output_band: None,
                map_no_data: false,
            }
        );
    }

    #[test]
    fn serialize_params() {
        let s = r#"{"expression":"1*A","outputType":"F64","outputBand":null,"mapNoData":false}"#;

        assert_eq!(
            s,
            serde_json::to_string(&ExpressionParams {
                expression: "1*A".to_owned(),
                output_type: RasterDataType::F64,
                output_band: None,
                map_no_data: false,
            })
            .unwrap()
        );
    }

    #[test]
    fn serialize_params_no_data() {
        let s = r#"{"expression":"1*A","outputType":"F64","outputBand":null,"mapNoData":false}"#;

        assert_eq!(
            s,
            serde_json::to_string(&ExpressionParams {
                expression: "1*A".to_owned(),
                output_type: RasterDataType::F64,
                output_band: None,
                map_no_data: false,
            })
            .unwrap()
        );
    }

    #[tokio::test]
    async fn basic_unary() {
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(Some(3));

        let o = Expression {
            params: ExpressionParams {
                expression: "2 * A".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource { raster: raster_a },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            GridOrEmpty::from(
                MaskedGrid2D::new(
                    Grid2D::new([3, 2].into(), vec![2, 4, 0, 8, 10, 12],).unwrap(),
                    Grid2D::new([3, 2].into(), vec![true, true, false, true, true, true],).unwrap()
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn unary_map_no_data() {
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(Some(3));

        let o = Expression {
            params: ExpressionParams {
                expression: "2 * A".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: true,
            },
            sources: SingleRasterSource { raster: raster_a },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            GridOrEmpty::from(
                MaskedGrid2D::new(
                    Grid2D::new([3, 2].into(), vec![2, 4, 0, 8, 10, 12],).unwrap(), // pixels with no data are turned to Default::default() wich is 0. And 0 is the out_no_data value.
                    Grid2D::new([3, 2].into(), vec![true, true, false, true, true, true],).unwrap()
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn basic_binary() {
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(None);
        let raster_b = make_raster(None);

        let o = Expression {
            params: ExpressionParams {
                expression: "A+B".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a, raster_b],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            Grid2D::new([3, 2].into(), vec![2, 4, 6, 8, 10, 12],)
                .unwrap()
                .into()
        );
    }

    #[tokio::test]
    async fn basic_coalesce() {
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(Some(3));
        let raster_b = make_raster(None);

        let o = Expression {
            params: ExpressionParams {
                expression: "if A IS NODATA {
                       B * 2
                   } else if A == 6 {
                       NODATA
                   } else {
                       A
                   }"
                .to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: true,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a, raster_b],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            GridOrEmpty::from(
                MaskedGrid2D::new(
                    Grid2D::new([3, 2].into(), vec![1, 2, 6, 4, 5, 0],).unwrap(),
                    Grid2D::new([3, 2].into(), vec![true, true, true, true, true, false],).unwrap()
                )
                .unwrap()
            )
        );
    }

    #[tokio::test]
    async fn basic_ternary() {
        let no_data_value = 3;
        let no_data_value_option = Some(no_data_value);

        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(no_data_value_option);
        let raster_b = make_raster(no_data_value_option);
        let raster_c = make_raster(no_data_value_option);

        let o = Expression {
            params: ExpressionParams {
                expression: "A+B+C".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a, raster_b, raster_c],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        let first_result = result[0].as_ref().unwrap();

        assert!(!first_result.is_empty());

        let grid = match &first_result.grid_array {
            GridOrEmpty::Grid(g) => g,
            GridOrEmpty::Empty(_) => panic!(),
        };

        let res: Vec<Option<i8>> = grid.masked_element_deref_iterator().collect();

        assert_eq!(
            res,
            [Some(3), Some(6), None, Some(12), Some(15), Some(18)] // third is None is because all inputs are masked because 3 == no_data_value
        );
    }

    #[tokio::test]
    async fn octave_inputs() {
        let no_data_value = 0;
        let no_data_value_option = Some(no_data_value);

        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(no_data_value_option);
        let raster_b = make_raster(no_data_value_option);
        let raster_c = make_raster(no_data_value_option);
        let raster_d = make_raster(no_data_value_option);
        let raster_e = make_raster(no_data_value_option);
        let raster_f = make_raster(no_data_value_option);
        let raster_g = make_raster(no_data_value_option);
        let raster_h = make_raster(no_data_value_option);

        let o = Expression {
            params: ExpressionParams {
                expression: "A+B+C+D+E+F+G+H".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![
                            raster_a, raster_b, raster_c, raster_d, raster_e, raster_f, raster_g,
                            raster_h,
                        ],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            Grid2D::new([3, 2].into(), vec![8, 16, 24, 32, 40, 48],)
                .unwrap()
                .into()
        );
    }

    #[tokio::test]
    async fn it_classifies() {
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let operator = Expression {
            params: ExpressionParams {
                expression: "if A <= 1 { 0 } else if A <= 3 { 1 } else { 2 }".to_string(),
                output_type: RasterDataType::U8,
                output_band: Some(RasterBandDescriptor::new(
                    "a class".into(),
                    Measurement::classification(
                        "classes".into(),
                        [
                            (0, "Class A".into()),
                            (1, "Class B".into()),
                            (2, "Class C".into()),
                        ]
                        .into_iter()
                        .collect(),
                    ),
                )),
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![make_raster(None)],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await
        .unwrap();

        let processor = operator.query_processor().unwrap().get_u8().unwrap();

        let ctx = ctx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new_min_max(-3, -1, 0, 1).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<u8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        let first_result = result[0].as_ref().unwrap();

        assert!(!first_result.is_empty());

        let grid = match &first_result.grid_array {
            GridOrEmpty::Grid(g) => g,
            GridOrEmpty::Empty(_) => panic!(),
        };

        let res: Vec<Option<u8>> = grid.masked_element_deref_iterator().collect();

        assert_eq!(res, [Some(0), Some(1), Some(1), Some(2), Some(2), Some(2)]);
    }

    #[tokio::test]
    async fn test_functions() {
        let no_data_value = 0;
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ectx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let raster_a = make_raster(Some(no_data_value));

        let o = Expression {
            params: ExpressionParams {
                expression: "min(A * pi(), 10)".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ectx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ectx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().grid_array,
            Grid2D::new([3, 2].into(), vec![3, 6, 9, 10, 10, 10],)
                .unwrap()
                .into()
        );
    }

    /// Three inputs without data. With `mapNoData`, an expression that keeps no data gives an empty
    /// tile without computing it, one that makes data of no data still computes it. (A computed
    /// tile without data is empty as well, so the skip saves only the computation.)
    #[tokio::test]
    async fn it_skips_tiles_without_input_data_only_if_the_expression_keeps_no_data() {
        let ctx = MockExecutionContext::new_with_tiling_spec(TilingSpecification {
            tile_size_in_pixels: [3, 2].into(),
        });
        let empty_raster = || {
            MockRasterSource {
                params: MockRasterSourceParams {
                    data: vec![RasterTile2D::<i8>::new_with_tile_info(
                        TimeInterval::default(),
                        TileInformation {
                            global_tile_position: [-1, 0].into(),
                            tile_size_in_pixels: [3, 2].into(),
                            global_geo_transform: TestDefault::test_default(),
                        },
                        0,
                        GridOrEmpty::new_empty_shape([3, 2].into()),
                        CacheHint::no_cache(),
                    )],
                    result_descriptor: RasterResultDescriptor {
                        data_type: RasterDataType::I8,
                        spatial_reference: SpatialReference::epsg_4326().into(),
                        time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                        spatial_grid: SpatialGridDescriptor::source_from_parts(
                            TestDefault::test_default(),
                            GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                        ),
                        bands: RasterBandDescriptors::new_single_band(),
                    },
                },
            }
            .typed()
        };
        let compute = async |expression: &str| -> RasterTile2D<i8> {
            let processor = Expression {
                params: ExpressionParams {
                    expression: expression.to_string(),
                    output_type: RasterDataType::I8,
                    output_band: None,
                    map_no_data: true,
                },
                sources: SingleRasterSource {
                    raster: RasterStacker {
                        params: RasterStackerParams {
                            rename_bands: RenameBands::Default,
                        },
                        sources: MultipleRasterSources {
                            rasters: vec![empty_raster(), empty_raster(), empty_raster()],
                        },
                    }
                    .typed(),
                },
            }
            .typed()
            .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
            .await
            .unwrap()
            .query_processor()
            .unwrap()
            .get_i8()
            .unwrap();
            let query_ctx = ctx.mock_query_context(1.into());
            let mut tiles: Vec<Result<RasterTile2D<i8>>> = processor
                .query(
                    RasterQueryRectangle::new(
                        GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                        Default::default(),
                        BandSelection::first(),
                    ),
                    &query_ctx,
                )
                .await
                .unwrap()
                .collect()
                .await;
            assert_eq!(tiles.len(), 1);
            tiles.pop().unwrap().unwrap()
        };

        assert!(compute("A + B + C").await.is_empty());
        assert!(
            !compute("if A IS NODATA { 1 } else { A + B + C }")
                .await
                .is_empty()
        );
    }

    fn make_raster(no_data_value: Option<i8>) -> TypedRasterOperator {
        make_raster_with_cache_hint(no_data_value, CacheHint::no_cache())
    }

    fn make_raster_with_cache_hint(
        no_data_value: Option<i8>,
        cache_hint: CacheHint,
    ) -> TypedRasterOperator {
        make_raster_with_values(vec![1, 2, 3, 4, 5, 6], no_data_value, cache_hint)
    }

    fn make_raster_with_values(
        values: Vec<i8>,
        no_data_value: Option<i8>,
        cache_hint: CacheHint,
    ) -> TypedRasterOperator {
        let raster = Grid2D::<i8>::new([3, 2].into(), values).unwrap();

        let real_raster = if let Some(no_data_value) = no_data_value {
            MaskedGrid2D::from(raster)
                .map_elements(|e: Option<i8>| e.filter(|v| *v != no_data_value))
                .into()
        } else {
            GridOrEmpty::from(raster)
        };

        let raster_tile = RasterTile2D::new_with_tile_info(
            TimeInterval::default(),
            TileInformation {
                global_tile_position: [-1, 0].into(),
                tile_size_in_pixels: [3, 2].into(),
                global_geo_transform: TestDefault::test_default(),
            },
            0,
            real_raster,
            cache_hint,
        );

        MockRasterSource {
            params: MockRasterSourceParams {
                data: vec![raster_tile],
                result_descriptor: RasterResultDescriptor {
                    data_type: RasterDataType::I8,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    time: TimeDescriptor::new_irregular(Some(TimeInterval::default())),
                    spatial_grid: SpatialGridDescriptor::source_from_parts(
                        TestDefault::test_default(),
                        GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    ),
                    bands: RasterBandDescriptors::new_single_band(),
                },
            },
        }
        .typed()
    }

    #[tokio::test]
    async fn it_attaches_cache_hint_1() {
        let no_data_value = 0;
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ectx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let cache_hint = CacheHint::seconds(1234);
        let raster_a = make_raster_with_cache_hint(Some(no_data_value), cache_hint);

        let o = Expression {
            params: ExpressionParams {
                expression: "min(A * pi(), 10)".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ectx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ectx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert!(
            result[0].as_ref().unwrap().cache_hint.total_ttl_seconds() > CacheTtlSeconds::new(0)
                && result[0].as_ref().unwrap().cache_hint.total_ttl_seconds()
                    <= cache_hint.total_ttl_seconds()
        );
    }

    #[tokio::test]
    async fn it_attaches_cache_hint_2() {
        let no_data_value = 0;
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ectx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let cache_hint_a = CacheHint::seconds(1234);
        let raster_a = make_raster_with_cache_hint(Some(no_data_value), cache_hint_a);

        let cache_hint_b = CacheHint::seconds(4567);
        let raster_b = make_raster_with_cache_hint(Some(no_data_value), cache_hint_b);

        let o = Expression {
            params: ExpressionParams {
                expression: "A + B".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a, raster_b],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ectx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ectx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().cache_hint.expires(),
            cache_hint_a.merged(&cache_hint_b).expires()
        );
    }

    #[tokio::test]
    async fn it_attaches_cache_hint_3() {
        let no_data_value = 0;
        let tile_size_in_pixels = [3, 2].into();
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels,
        };

        let ectx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let cache_hint_a = CacheHint::seconds(1234);
        let raster_a = make_raster_with_cache_hint(Some(no_data_value), cache_hint_a);

        let cache_hint_b = CacheHint::seconds(4567);
        let raster_b = make_raster_with_cache_hint(Some(no_data_value), cache_hint_b);

        let cache_hint_c = CacheHint::seconds(7891);
        let raster_c = make_raster_with_cache_hint(Some(no_data_value), cache_hint_c);

        let o = Expression {
            params: ExpressionParams {
                expression: "A + B".to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Default,
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![raster_a, raster_b, raster_c],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ectx)
        .await
        .unwrap();

        let processor = o.query_processor().unwrap().get_i8().unwrap();

        let ctx = ectx.mock_query_context(1.into());
        let result_stream = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await
            .unwrap();

        let result: Vec<Result<RasterTile2D<i8>>> = result_stream.collect().await;

        assert_eq!(result.len(), 1);

        assert_eq!(
            result[0].as_ref().unwrap().cache_hint.expires(),
            cache_hint_a
                .merged(&cache_hint_b)
                .merged(&cache_hint_c)
                .expires()
        );
    }

    fn free_variables(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(ToString::to_string).collect()
    }

    fn strings(names: &[&str]) -> Vec<String> {
        names.iter().map(ToString::to_string).collect()
    }

    fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }

    #[test]
    fn it_names_band_variables() {
        assert_eq!(
            band_variables(["red", "nir"], &free_variables(&["nir", "red"])),
            BandVariables {
                parameters: strings(&["red", "nir"]),
                aliases: pairs(&[("A", "red"), ("B", "nir")]),
                ambiguous: vec![],
            }
        );

        assert_eq!(
            band_variables(["nir 1", "B04"], &free_variables(&[])),
            BandVariables {
                parameters: strings(&["nir_1", "B04"]),
                aliases: pairs(&[("A", "nir_1"), ("B", "B04")]),
                ambiguous: vec![],
            },
            "names are canonicalized"
        );

        assert_eq!(
            band_variables(["A", "nir"], &free_variables(&["A"])),
            BandVariables {
                parameters: strings(&["A", "nir"]),
                aliases: pairs(&[("B", "nir")]),
                ambiguous: vec![],
            },
            "a band named like its own letter needs no alias"
        );
    }

    #[test]
    fn it_falls_back_to_letters_for_unusable_band_names() {
        assert_eq!(
            band_variables(["1st", "if", "while"], &free_variables(&[])),
            BandVariables {
                parameters: strings(&["A", "B", "C"]),
                aliases: vec![],
                ambiguous: vec![],
            },
            "invalid names and keywords"
        );

        assert_eq!(
            band_variables(["nir-1", "nir_1", "red"], &free_variables(&[])),
            BandVariables {
                parameters: strings(&["A", "B", "red"]),
                aliases: pairs(&[("C", "red")]),
                ambiguous: vec![],
            },
            "names that are equal after canonicalization"
        );
    }

    #[test]
    fn it_resolves_band_names_that_are_letters_of_other_bands() {
        // old expression: `B` is the second band
        assert_eq!(
            band_variables(["B", "x"], &free_variables(&["B"])),
            BandVariables {
                parameters: strings(&["A", "x"]),
                aliases: pairs(&[("B", "x")]),
                ambiguous: strings(&["B"]),
            }
        );

        // new expression: `B` is the first band, since the expression uses the band name `x`
        assert_eq!(
            band_variables(["B", "x"], &free_variables(&["B", "x"])),
            BandVariables {
                parameters: strings(&["B", "x"]),
                aliases: pairs(&[("A", "B")]),
                ambiguous: vec![],
            }
        );

        // swapped letters
        assert_eq!(
            band_variables(["B", "A"], &free_variables(&["A", "B"])),
            BandVariables {
                parameters: strings(&["A", "B"]),
                aliases: vec![],
                ambiguous: strings(&["B", "A"]),
            }
        );

        // the letter of an unusable band is the name of another band
        assert_eq!(
            band_variables(["1st", "A", "x"], &free_variables(&["A", "x"])),
            BandVariables {
                parameters: strings(&["_0", "A", "x"]),
                aliases: pairs(&[("B", "A"), ("C", "x")]),
                ambiguous: vec![],
            }
        );
    }

    /// Computes `expression` on two bands with the values `1..=6` and `10..=60`.
    async fn compute_on_two_bands(band_names: [&str; 2], expression: &str) -> Result<Vec<i8>> {
        let tiling_specification = TilingSpecification {
            tile_size_in_pixels: [3, 2].into(),
        };
        let ctx = MockExecutionContext::new_with_tiling_spec(tiling_specification);

        let o = Expression {
            params: ExpressionParams {
                expression: expression.to_string(),
                output_type: RasterDataType::I8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: RasterStacker {
                    params: RasterStackerParams {
                        rename_bands: RenameBands::Rename(
                            band_names.iter().map(ToString::to_string).collect(),
                        ),
                    },
                    sources: MultipleRasterSources {
                        rasters: vec![
                            make_raster_with_values(
                                vec![1, 2, 3, 4, 5, 6],
                                None,
                                CacheHint::no_cache(),
                            ),
                            make_raster_with_values(
                                vec![10, 20, 30, 40, 50, 60],
                                None,
                                CacheHint::no_cache(),
                            ),
                        ],
                    },
                }
                .typed(),
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &ctx)
        .await?;

        let processor = o.query_processor()?.get_i8().expect("output type is i8");

        let ctx = ctx.mock_query_context(1.into());
        let result: Vec<Result<RasterTile2D<i8>>> = processor
            .query(
                RasterQueryRectangle::new(
                    GridBoundingBox2D::new([-3, 0], [-1, 1]).unwrap(),
                    Default::default(),
                    BandSelection::first(),
                ),
                &ctx,
            )
            .await?
            .collect()
            .await;

        assert_eq!(result.len(), 1);
        let tile = result.into_iter().next().expect("one tile")?;

        Ok(tile
            .grid_array
            .into_materialized_masked_grid()
            .inner_grid
            .data)
    }

    #[tokio::test]
    async fn it_uses_band_names_as_variables() {
        let expected = vec![9, 18, 27, 36, 45, 54];

        assert_eq!(
            compute_on_two_bands(["red", "nir"], "nir - red")
                .await
                .unwrap(),
            expected
        );
        assert_eq!(
            compute_on_two_bands(["red", "nir"], "B - A").await.unwrap(),
            expected,
            "deprecated letters"
        );
        assert_eq!(
            compute_on_two_bands(["red", "nir"], "nir - A")
                .await
                .unwrap(),
            expected,
            "mixed"
        );
        assert_eq!(
            compute_on_two_bands(["red", "nir"], "let red = A * 2; B - red + A")
                .await
                .unwrap(),
            expected,
            "old expressions can assign band names"
        );
    }

    #[tokio::test]
    async fn it_computes_band_names_that_are_letters_of_other_bands() {
        assert_eq!(
            compute_on_two_bands(["B", "x"], "B").await.unwrap(),
            vec![10, 20, 30, 40, 50, 60],
            "old expression: letters win"
        );
        assert_eq!(
            compute_on_two_bands(["B", "x"], "x - B").await.unwrap(),
            vec![9, 18, 27, 36, 45, 54],
            "new expression: band names win"
        );
    }

    #[tokio::test]
    async fn it_reports_unknown_band_names() {
        let error = compute_on_two_bands(["red", "nir"], "nri - red")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            error.contains("The variable `nri` was not defined. Available variables: `nir`, `red`"),
            "{error}"
        );
    }
}
