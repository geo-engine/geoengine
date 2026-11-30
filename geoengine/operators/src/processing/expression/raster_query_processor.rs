use super::RasterExpressionError;
use crate::{
    engine::{
        BoxRasterQueryProcessor, Footprint, FootprintCombine, QueryContext, QueryProcessor,
        RasterQueryProcessor, RasterResultDescriptor, unknown_footprints, zip_footprints,
    },
    util::Result,
};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use geoengine_datatypes::{
    primitives::{BandSelection, CacheHint, RasterQueryRectangle, TimeInterval},
    raster::{
        ConvertDataType, FromIndexFnParallel, GeoTransform, GridBoundingBox2D, GridIdx2D,
        GridIndexAccess, GridOrEmpty, GridOrEmpty2D, GridShape2D, GridShapeAccess,
        MapElementsParallel, MaskedGrid2D, Pixel, RasterTile2D,
    },
};
use geoengine_expression::LinkedExpression;
use libloading::Symbol;
use num_traits::AsPrimitive;
use std::{marker::PhantomData, sync::Arc};

pub struct ExpressionInput<const N: usize> {
    pub raster: BoxRasterQueryProcessor<f64>,
}

pub struct ExpressionQueryProcessor<TO, Sources>
where
    TO: Pixel,
{
    pub sources: Sources,
    pub result_descriptor: RasterResultDescriptor,
    pub phantom_data: PhantomData<TO>,
    pub program: Arc<LinkedExpression>,
    pub map_no_data: bool,
}

impl<TO, Sources> ExpressionQueryProcessor<TO, Sources>
where
    TO: Pixel,
{
    pub fn new(
        program: Arc<LinkedExpression>,
        sources: Sources,
        result_descriptor: RasterResultDescriptor,
        map_no_data: bool,
    ) -> Self {
        Self {
            sources,
            result_descriptor,
            program,
            phantom_data: PhantomData,
            map_no_data,
        }
    }
}

#[async_trait]
impl<TO, Tuple> QueryProcessor for ExpressionQueryProcessor<TO, Tuple>
where
    TO: Pixel,
    Tuple: ExpressionTupleProcessor<TO>,
{
    type Output = RasterTile2D<TO>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'b>(
        &'b self,
        query: RasterQueryRectangle,
        ctx: &'b dyn QueryContext,
    ) -> Result<BoxStream<'b, Result<Self::Output>>> {
        // rewrite query to request all input bands from the source. They are all combined in the single output band by means of the expression.
        let source_query = query.select_attributes(BandSelection::first_n(Tuple::num_bands()));

        // a tile whose inputs are all empty is empty, unless the expression makes data of no data
        let skips_empty = !self.map_no_data || Tuple::maps_no_data_to_no_data(&self.program)?;

        let stream =
            self.sources
                .zip_bands(source_query, ctx)
                .await?
                .and_then(move |rasters| async move {
                    if skips_empty && Tuple::all_empty(&rasters) {
                        return Ok(Tuple::empty_raster(&rasters));
                    }

                    let (
                        out_time,
                        out_tile_position,
                        out_global_geo_transform,
                        _output_grid_shape,
                        cache_hint,
                    ) = Tuple::metadata(&rasters);

                    let program = self.program.clone();
                    let map_no_data: bool = self.map_no_data;

                    let out = crate::util::spawn_blocking_with_thread_pool(
                        ctx.thread_pool().clone(),
                        move || Tuple::compute_expression(rasters, &program, map_no_data),
                    )
                    .await??;

                    Ok(RasterTile2D::new(
                        out_time,
                        out_tile_position,
                        0,
                        out_global_geo_transform,
                        out,
                        cache_hint,
                    ))
                });

        Ok(stream.boxed())
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        &self.result_descriptor
    }
}

#[async_trait]
impl<TO, Tuple> RasterQueryProcessor for ExpressionQueryProcessor<TO, Tuple>
where
    TO: Pixel,
    Tuple: ExpressionTupleProcessor<TO>,
{
    type RasterType = TO;

    async fn _time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        self.sources.time_query(query, ctx).await
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        precision: crate::engine::FootprintPrecision,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        // A footprint is a superset, so an expression that turns data into no-data, like
        // `fn(A) -> NODATA`, needs no care. Only turning no-data into data matters:
        // - Without `map_no_data`, a pixel is no-data if any input is, without evaluating the
        //   expression. So there is data only where all inputs have data.
        // - With it, the expression gets the no-data inputs. Evaluated once with all inputs no-data,
        //   it tells whether a pixel without data in any input stays without data. If it does, as
        //   `A + B` or `fn(A) -> NODATA`, there is data only where an input has data. If not, as
        //   `fn(A) -> 1`, any pixel can have data.
        let combine = if !self.map_no_data {
            FootprintCombine::Intersection
        } else if Tuple::maps_no_data_to_no_data(&self.program)? {
            FootprintCombine::Union
        } else {
            // the expression can turn no-data into data anywhere
            let time_steps = self.time_query(query.time_interval(), ctx).await?;
            return Ok(unknown_footprints(time_steps));
        };

        // Each input band is asked for itself and the streams are zipped.
        let mut streams = Vec::with_capacity(Tuple::num_bands() as usize);
        for band in 0..Tuple::num_bands() {
            streams.push(
                self.sources
                    .footprint_query(
                        query.select_attributes(BandSelection::new(vec![band])?),
                        precision,
                        ctx,
                    )
                    .await?,
            );
        }

        Ok(zip_footprints(
            streams,
            combine,
            ctx.footprint_boxes_per_step_limit(),
        ))
    }
}

#[async_trait]
trait ExpressionTupleProcessor<TO: Pixel>: Send + Sync {
    type Tuple: Send + 'static;

    async fn zip_bands<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Tuple>>>;

    fn all_empty(tuple: &Self::Tuple) -> bool;

    fn empty_raster(tuple: &Self::Tuple) -> RasterTile2D<TO>;

    fn metadata(
        tuple: &Self::Tuple,
    ) -> (
        TimeInterval,
        GridIdx2D,
        GeoTransform,
        GridShape2D,
        CacheHint,
    );

    fn compute_expression(
        tuple: Self::Tuple,
        program: &LinkedExpression,
        map_no_data: bool,
    ) -> Result<GridOrEmpty2D<TO>>;

    fn num_bands() -> u32;

    /// Whether the expression gives no data if all of its inputs are no data.
    fn maps_no_data_to_no_data(program: &LinkedExpression) -> Result<bool>;

    async fn time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>>;

    /// The footprints of the input rasters, without the expression. The rule of the expression
    /// is applied to them in `ExpressionQueryProcessor::_footprint_query`.
    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        precision: crate::engine::FootprintPrecision,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>>;
}

#[async_trait]
impl<TO> ExpressionTupleProcessor<TO> for ExpressionInput<1>
where
    TO: Pixel,
    f64: AsPrimitive<TO>,
{
    type Tuple = RasterTile2D<f64>;

    #[inline]
    async fn zip_bands<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Tuple>>> {
        self.raster.query(query, ctx).await
    }

    #[inline]
    fn all_empty(tuple: &Self::Tuple) -> bool {
        tuple.grid_array.is_empty()
    }

    #[inline]
    fn empty_raster(tuple: &Self::Tuple) -> RasterTile2D<TO> {
        tuple.clone().convert_data_type()
    }

    #[inline]
    fn metadata(
        tuple: &Self::Tuple,
    ) -> (
        TimeInterval,
        GridIdx2D,
        GeoTransform,
        GridShape2D,
        CacheHint,
    ) {
        let raster = &tuple;

        (
            raster.time,
            raster.tile_position,
            raster.global_geo_transform,
            raster.grid_shape(),
            raster.cache_hint,
        )
    }

    #[inline]
    fn compute_expression(
        raster: Self::Tuple,
        program: &LinkedExpression,
        map_no_data: bool,
    ) -> Result<GridOrEmpty2D<TO>> {
        let expression = unsafe {
            // we have to "trust" that the function has the signature we expect
            program
                .function_1::<Option<f64>>()
                .map_err(RasterExpressionError::from)?
        };

        if raster.is_empty() && !map_no_data {
            return Ok(GridOrEmpty::new_empty_shape(raster.grid_shape()));
        }

        let empty_result = if map_no_data {
            expression(None).map(TO::from_)
        } else {
            None
        };

        if raster.is_empty() {
            return match empty_result {
                Some(value) => Ok(GridOrEmpty::new_grid(MaskedGrid2D::new_filled(
                    raster.grid_shape(),
                    value,
                ))),
                None => Ok(GridOrEmpty::new_empty_shape(raster.grid_shape())),
            };
        }

        let map_fn = |in_value: Option<f64>| {
            // TODO: could be a |in_value: T1| if map no data is false!
            if in_value.is_none() {
                return empty_result;
            }

            let result = expression(in_value);

            result.map(TO::from_)
        };

        let res = raster.grid_array.map_elements_parallel(map_fn);

        Result::Ok(res)
    }

    fn num_bands() -> u32 {
        1
    }

    fn maps_no_data_to_no_data(program: &LinkedExpression) -> Result<bool> {
        let expression = unsafe {
            // we have to "trust" that the function has the signature we expect
            program
                .function_1::<Option<f64>>()
                .map_err(RasterExpressionError::from)?
        };
        Ok(expression(None).is_none())
    }

    async fn time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        self.raster.time_query(query, ctx).await
    }

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        precision: crate::engine::FootprintPrecision,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        self.raster.footprint_query(query, precision, ctx).await
    }
}

// TODO: implement this via macro for 2-8 sources
#[async_trait]
impl<TO> ExpressionTupleProcessor<TO> for ExpressionInput<2>
where
    TO: Pixel,
    f64: AsPrimitive<TO>,
{
    type Tuple = (RasterTile2D<f64>, RasterTile2D<f64>);

    #[inline]
    async fn zip_bands<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Tuple>>> {
        // chunk up the stream to get all bands for a spatial tile at once
        let stream = self.raster.query(query, ctx).await?.chunks(2).map(|chunk| {
            if chunk.len() != 2 {
                // if there are not exactly two tiles, it should mean the last tile was an error and the chunker ended prematurely
                if let Some(Err(e)) = chunk.into_iter().next_back() {
                    return Err(e);
                }
                // if there is no error, the source did not produce all bands, which likely means a bug in an operator
                return Err(crate::error::Error::MustNotHappen {
                    message: "source did not produce all bands (N: 2)".to_string(),
                });
            }

            let [a, b]: [Result<RasterTile2D<f64>>; 2] = chunk
                .try_into()
                .expect("all chunks should be of length 2 because it was checked above");
            match (a, b) {
                (Ok(t0), Ok(t1)) => Ok((t0, t1)),
                (Err(e), _) | (_, Err(e)) => Err(e),
            }
        });

        Ok(stream.boxed())
    }

    #[inline]
    fn all_empty(tuple: &Self::Tuple) -> bool {
        tuple.0.grid_array.is_empty() && tuple.1.grid_array.is_empty()
    }

    #[inline]
    fn empty_raster(tuple: &Self::Tuple) -> RasterTile2D<TO> {
        tuple.0.clone().convert_data_type()
    }

    #[inline]
    fn metadata(
        tuple: &Self::Tuple,
    ) -> (
        TimeInterval,
        GridIdx2D,
        GeoTransform,
        GridShape2D,
        CacheHint,
    ) {
        let raster = &tuple.0;

        (
            raster.time,
            raster.tile_position,
            raster.global_geo_transform,
            raster.grid_shape(),
            tuple.0.cache_hint.merged(&tuple.1.cache_hint),
        )
    }

    #[inline]
    fn compute_expression(
        rasters: Self::Tuple,
        program: &LinkedExpression,
        map_no_data: bool,
    ) -> Result<GridOrEmpty2D<TO>> {
        let expression = unsafe {
            // we have to "trust" that the function has the signature we expect
            program
                .function_2::<Option<f64>, Option<f64>>()
                .map_err(RasterExpressionError::from)?
        };

        if !map_no_data && rasters.0.is_empty() && rasters.1.is_empty() {
            return Ok(GridOrEmpty::new_empty_shape(rasters.0.grid_shape()));
        }

        let empty_result = if map_no_data {
            expression(None, None).map(TO::from_)
        } else {
            None
        };

        if rasters.0.is_empty() && rasters.1.is_empty() {
            return match empty_result {
                Some(value) => Ok(GridOrEmpty::new_grid(MaskedGrid2D::new_filled(
                    rasters.0.grid_shape(),
                    value,
                ))),
                None => Ok(GridOrEmpty::new_empty_shape(rasters.0.grid_shape())),
            };
        }

        let map_fn = |lin_idx: usize| {
            let t0_value = rasters.0.get_at_grid_index_unchecked(lin_idx);
            let t1_value = rasters.1.get_at_grid_index_unchecked(lin_idx);

            if !map_no_data && (t0_value.is_none() || t1_value.is_none()) {
                return None;
            }

            let result = expression(t0_value, t1_value);

            result.map(TO::from_)
        };

        let grid_shape = rasters.0.grid_shape();
        let out = GridOrEmpty::from_index_fn_parallel(&grid_shape, map_fn);

        let out_or_empty = match out {
            GridOrEmpty::Empty(t) => GridOrEmpty::Empty(t),
            GridOrEmpty::Grid(t) => {
                if t.validity_mask.data.iter().all(|&t| !t) {
                    tracing::trace!("Converting empty expression output to EmptyGrid");
                    GridOrEmpty::new_empty_shape(t.grid_shape())
                } else {
                    GridOrEmpty::Grid(t)
                }
            }
        };

        Result::Ok(out_or_empty)
    }

    fn num_bands() -> u32 {
        2
    }

    fn maps_no_data_to_no_data(program: &LinkedExpression) -> Result<bool> {
        let expression = unsafe {
            // we have to "trust" that the function has the signature we expect
            program
                .function_2::<Option<f64>, Option<f64>>()
                .map_err(RasterExpressionError::from)?
        };
        Ok(expression(None, None).is_none())
    }

    async fn time_query<'a>(
        &'a self,
        query: geoengine_datatypes::primitives::TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
        self.raster.time_query(query, ctx).await
    }

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        precision: crate::engine::FootprintPrecision,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        self.raster.footprint_query(query, precision, ctx).await
    }
}

type Function3 = fn(Option<f64>, Option<f64>, Option<f64>) -> Option<f64>;
type Function4 = fn(Option<f64>, Option<f64>, Option<f64>, Option<f64>) -> Option<f64>;
type Function5 = fn(Option<f64>, Option<f64>, Option<f64>, Option<f64>, Option<f64>) -> Option<f64>;
type Function6 =
    fn(Option<f64>, Option<f64>, Option<f64>, Option<f64>, Option<f64>, Option<f64>) -> Option<f64>;
type Function7 = fn(
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
) -> Option<f64>;
type Function8 = fn(
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
    Option<f64>,
) -> Option<f64>;

macro_rules! impl_expression_tuple_processor {
    ( $i:tt => $( $x:tt ),+ ) => {
        paste::paste! {
            impl_expression_tuple_processor!(
                @inner
                $i
                |
                $( $x ),*
                |
                $( [< pixel_ $x >] ),*
                |
                $( [< is_nodata_ $x >] ),*
                |
                [< Function $i >]
            );
        }
    };

    // We have `0, 1, 2, …` and `T0, T1, T2, …`
    (@inner $N:tt | $( $I:tt ),+ | $( $PIXEL:tt ),+ | $( $IS_NODATA:tt ),+ | $FN_T:ty ) => {
        #[async_trait]
        impl<TO> ExpressionTupleProcessor<TO> for ExpressionInput<$N>
        where
            TO: Pixel,
            f64: AsPrimitive<TO>,
        {
            type Tuple = [RasterTile2D<f64>; $N];

            #[inline]
            async fn zip_bands<'a>(
                &'a self,
                query: RasterQueryRectangle,
                ctx: &'a dyn QueryContext,
            ) -> Result<BoxStream<'a, Result<Self::Tuple>>> {
                // chunk up the stream to get all bands for a spatial tile at once
                let stream = self.raster.query(query, ctx).await?.chunks($N).map(|chunk| {
                    if chunk.len() != $N {
                        // if there are not exactly N tiles, it should mean the last tile was an error and the chunker ended prematurely
                        if let Some(Err(e)) = chunk.into_iter().last() {
                            return Err(e);
                        }
                        // if there is no error, the source did not produce all bands, which likely means a bug in an operator
                        return Err(crate::error::Error::MustNotHappen {
                            message: format!("source did not produce all bands, (N: {})", $N),
                        });
                    }

                    let mut ok_tiles = Vec::with_capacity($N);

                    for tile in chunk {
                        match tile {
                            Ok(tile) => ok_tiles.push(tile),
                            Err(e) => return Err(e),
                        }
                    }

                    let tuple: [RasterTile2D<f64>; $N] = ok_tiles
                        .try_into()
                        .expect("all chunks should be of the expected langth because it was checked above");

                    Ok(tuple)
                });

                Ok(stream.boxed())
            }

            #[inline]
            fn all_empty(tuple: &Self::Tuple) -> bool {
                $( tuple[$I].grid_array.is_empty() )&&*
            }

            #[inline]
            fn empty_raster(tuple: &Self::Tuple) -> RasterTile2D<TO> {
                tuple[0].clone().convert_data_type()
            }

            #[inline]
            fn metadata(tuple: &Self::Tuple) -> (TimeInterval, GridIdx2D, GeoTransform, GridShape2D, CacheHint) {
                let raster = &tuple[0];

                (
                    raster.time,
                    raster.tile_position,
                    raster.global_geo_transform,
                    raster.grid_shape(),
                    tuple.iter().fold(CacheHint::max_duration(), |acc, r| acc.merged(&r.cache_hint)),
                )
            }

            fn compute_expression(
                rasters: Self::Tuple,
                program: &LinkedExpression,
                map_no_data: bool,
            ) -> Result<GridOrEmpty2D<TO>> {
                let expression: Symbol<$FN_T> = unsafe {
                    // we have to "trust" that the function has the signature we expect
                    program.function_nary().map_err(RasterExpressionError::from)?
                };

                let all_empty = rasters.iter().all(|r| r.grid_array.is_empty());

                if all_empty && !map_no_data {
                    return Ok(GridOrEmpty::new_empty_shape(rasters[0].grid_shape()));
                };

                // call expression with $N None values correctly:
                let empty_result = if map_no_data {
                    expression(
                        $(
                            { let _ = $I; None } // this is a nice trick to get the correct number of None values for the function call
                        ),+
                    ).map(TO::from_)
                } else {
                    None
                };

                if all_empty {
                    return match empty_result {
                        Some(value) => Ok(GridOrEmpty::new_grid(MaskedGrid2D::new_filled(
                            rasters[0].grid_shape(),
                            value,
                        ))),
                        None => Ok(GridOrEmpty::new_empty_shape(rasters[0].grid_shape())),
                    };
                }

                let map_fn = |lin_idx: usize| {
                    $(
                        let $PIXEL = rasters[$I].get_at_grid_index_unchecked(lin_idx);
                        let $IS_NODATA = $PIXEL.is_none();
                    )*

                    if !map_no_data && ( $($IS_NODATA)||* ) {
                        return None;
                    }

                    let result = expression(
                        $(
                            $PIXEL
                        ),*
                    );

                    result.map(TO::from_)
                };

                let grid_shape = rasters[0].grid_shape();
                let out = GridOrEmpty::from_index_fn_parallel(&grid_shape, map_fn);

                Result::Ok(out)
            }

            fn num_bands() -> u32 {
                $N
            }

            fn maps_no_data_to_no_data(program: &LinkedExpression) -> Result<bool> {
                let expression: Symbol<$FN_T> = unsafe {
                    // we have to "trust" that the function has the signature we expect
                    program.function_nary().map_err(RasterExpressionError::from)?
                };
                // call expression with $N None values correctly:
                Ok(expression(
                    $(
                        { let _ = $I; None }
                    ),+
                )
                .is_none())
            }

            async fn time_query<'a>(
                &'a self,
                query: geoengine_datatypes::primitives::TimeInterval,
                ctx: &'a dyn QueryContext,
                ) -> Result<BoxStream<'a, Result<geoengine_datatypes::primitives::TimeInterval>>> {
                    self.raster.time_query(query, ctx).await
                }

            async fn footprint_query<'a>(
                &'a self,
                query: RasterQueryRectangle,
                precision: crate::engine::FootprintPrecision,
                ctx: &'a dyn QueryContext,
            ) -> Result<BoxStream<'a, Result<Footprint>>> {
                self.raster.footprint_query(query, precision, ctx).await
            }
        }


    };

    // For any input, generate `f64, bool`
    (@input_dtypes $x:tt) => {
        f64, bool
    };
}

impl_expression_tuple_processor!(3 => 0, 1, 2);
impl_expression_tuple_processor!(4 => 0, 1, 2, 3);
impl_expression_tuple_processor!(5 => 0, 1, 2, 3, 4);
impl_expression_tuple_processor!(6 => 0, 1, 2, 3, 4, 5);
impl_expression_tuple_processor!(7 => 0, 1, 2, 3, 4, 5, 6);
impl_expression_tuple_processor!(8 => 0, 1, 2, 3, 4, 5, 6, 7);

#[cfg(test)]
mod footprint_tests {
    use crate::engine::footprint_test_util::*;
    use crate::engine::{FootprintBounds, RasterOperator, SingleRasterSource, TypedRasterOperator};
    use crate::processing::{Expression, ExpressionParams};
    use geoengine_datatypes::raster::RasterDataType;

    fn expression_of(expression: &str, map_no_data: bool) -> TypedRasterOperator {
        Expression {
            params: ExpressionParams {
                expression: expression.to_string(),
                output_type: RasterDataType::U8,
                output_band: None,
                map_no_data,
            },
            sources: SingleRasterSource {
                raster: stack(stack_inputs()),
            },
        }
        .typed()
    }

    fn expression(map_no_data: bool) -> TypedRasterOperator {
        expression_of("A + B", map_no_data)
    }

    #[tokio::test]
    async fn it_expression_has_data_only_where_all_inputs_have() {
        // the inputs have data in different tiles, so no pixel has data in both
        let footprints = checked_footprints(expression(false), &[0]).await;
        assert_eq!(step_boxes(&footprints), [[].as_slice(), [].as_slice()]);

        // here both have data in tile 1, and only the first in tile 0
        let overlapping = Expression {
            params: ExpressionParams {
                expression: "A + B".to_string(),
                output_type: RasterDataType::U8,
                output_band: None,
                map_no_data: false,
            },
            sources: SingleRasterSource {
                raster: stack(vec![
                    source(
                        vec![
                            tile(0, 0, 0, true),
                            tile(0, 1, 0, true),
                            tile(5, 0, 0, false),
                            tile(5, 1, 0, false),
                        ],
                        1,
                        regular_time(),
                    ),
                    source(
                        vec![
                            tile(0, 0, 0, false),
                            tile(0, 1, 0, true),
                            tile(5, 0, 0, false),
                            tile(5, 1, 0, false),
                        ],
                        1,
                        regular_time(),
                    ),
                ]),
            },
        }
        .typed();
        let footprints = checked_footprints(overlapping, &[0]).await;
        assert_eq!(
            step_boxes(&footprints),
            [[tile_box(1)].as_slice(), [].as_slice()]
        );
    }

    #[tokio::test]
    async fn it_expression_with_map_no_data_has_data_where_any_input_has() {
        // `A + B` gives no data for inputs without data, so there is data where an input has some
        let footprints = checked_footprints(expression(true), &[0]).await;

        assert_eq!(
            step_boxes(&footprints),
            [[tile_box(0), tile_box(1)].as_slice(), [].as_slice()]
        );
    }

    #[tokio::test]
    async fn it_expression_that_makes_data_of_no_data_cannot_tell() {
        let footprints =
            checked_footprints(expression_of("if A IS NODATA { 1 } else { A }", true), &[0]).await;

        assert_eq!(footprints.len(), 2);
        assert!(
            footprints
                .iter()
                .all(|step| step.bounds == FootprintBounds::Unknown)
        );
    }

    /// Three inputs with data only in tile 0 of the first step. A tile without input data is
    /// skipped only if the expression keeps no data: one that makes data of no data still
    /// computes it. (A computed tile without data is empty as well, so the skip saves only the
    /// computation.)
    #[tokio::test]
    async fn it_skips_tiles_without_input_data_only_if_the_expression_keeps_no_data() {
        let three_inputs = |expression: &str| {
            let input = || {
                source(
                    vec![
                        tile(0, 0, 0, true),
                        tile(0, 1, 0, false),
                        tile(5, 0, 0, false),
                        tile(5, 1, 0, false),
                    ],
                    1,
                    regular_time(),
                )
            };
            Expression {
                params: ExpressionParams {
                    expression: expression.to_string(),
                    output_type: RasterDataType::U8,
                    output_band: None,
                    map_no_data: true,
                },
                sources: SingleRasterSource {
                    raster: stack(vec![input(), input(), input()]),
                },
            }
            .typed()
        };

        let kept = tiles_with_skipping(three_inputs("A + B + C"), false).await;
        let made = tiles_with_skipping(
            three_inputs("if A IS NODATA { 1 } else { A + B + C }"),
            false,
        )
        .await;

        let empty = |tiles: &[geoengine_datatypes::raster::RasterTile2D<u8>]| {
            tiles
                .iter()
                .map(|tile| tile.grid_array.is_empty())
                .collect::<Vec<_>>()
        };
        assert_eq!(empty(&kept), [false, true, true, true]);
        assert_eq!(empty(&made), [false, false, false, false]);
    }
}
