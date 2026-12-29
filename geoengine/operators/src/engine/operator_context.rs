//! The context of the errors of an operator: which operator of the processing graph failed, at
//! which path, and in which phase.
//!
//! The provided `initialize` methods of [`RasterOperator`](super::RasterOperator),
//! [`VectorOperator`](super::VectorOperator) and [`PlotOperator`](super::PlotOperator) add it to
//! the errors of `_initialize` and wrap the initialized operator in an [`ErrorContextOperator`],
//! whose query processors add it to the errors of their queries and result streams.
//! So no operator adds it itself.
//!
//! An error is wrapped only once, by the innermost operator in which it occurred: an operator
//! whose source failed passes the error on as it is ([`Error::in_operator`]).
//! A cancellation, e.g. of an aborted query, is no failure of an operator and is never wrapped.
//!
//! The wrappers of the execution context around an operator (statistics, quota, cache) are no
//! operators: an error of their own, e.g. exhausted quota, is marked as such
//! ([`Error::in_execution_context`]), so that the operators around them pass it on unlabelled.
//! A query that does not fit the operator, e.g. of a band that it does not have, is no error of
//! the wrappers, although they validate it first: it is the operator's.
//!
//! The path of the context refers to the graph that was initialized.
//! Only a path of the submitted processing graph is shown to users
//! ([`OperatorContext::submitted_path`]): a graph that the server derived from it, e.g. optimized
//! or with an injected operator, is initialized with a derived root path
//! ([`ProcessingGraphOperatorPath::initialize_derived_root`]).

use super::{
    BoxRasterQueryProcessor, BreadcrumbLevel, CanonicOperatorName, CreateSpan, ExecutionContext,
    Footprint, FootprintDetail, InitializedPlotOperator, InitializedRasterOperator,
    InitializedVectorOperator, OperatorGraph, PlotQueryProcessor, ProcessingGraphOperatorPath,
    QueryContext, QueryProcessor, RasterQueryProcessor, RasterResultDescriptor, ResultDescriptor,
    TypedPlotOperator, TypedPlotQueryProcessor, TypedRasterOperator, TypedRasterQueryProcessor,
    TypedVectorOperator, TypedVectorQueryProcessor, VectorQueryProcessor, VectorResultDescriptor,
};
use crate::engine::PlotResultDescriptor;
use crate::error::Error;
use crate::optimization::OptimizationError;
use crate::util::Result;
use async_trait::async_trait;
use futures::TryStreamExt;
use futures::stream::{BoxStream, StreamExt};
use geoengine_datatypes::primitives::{
    PlotQueryRectangle, RasterQueryRectangle, SpatialResolution, TimeInterval, VectorQueryRectangle,
};
use geoengine_datatypes::raster::{GridBoundingBox2D, Pixel, RasterTile2D};
use geoengine_error::{ClassifiedError, ErrorKind};
use std::fmt;

/// The phase of the life of an operator in which an error occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperatorPhase {
    /// The initialization of the operator, which checks its parameters and sources and
    /// creates its result descriptor.
    Initialization,
    /// The creation of the query processor of the initialized operator.
    QueryProcessorCreation,
    /// A query of the query processor, including the items of its result stream.
    Query,
}

impl fmt::Display for OperatorPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let phase = match self {
            Self::Initialization => "during initialization",
            Self::QueryProcessorCreation => "while creating its query processor",
            Self::Query => "during a query",
        };
        f.write_str(phase)
    }
}

/// The operator of a processing graph in which an error occurred, and the phase.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OperatorContext {
    /// The name of the operator, its `type` in the processing graph, e.g. `Expression`.
    pub operator: &'static str,
    /// The path of the operator in the graph that was initialized, which knows whether it is the
    /// submitted processing graph ([`OperatorContext::submitted_path`]).
    pub path: ProcessingGraphOperatorPath,
    /// The phase of the life of the operator in which the error occurred.
    pub phase: OperatorPhase,
}

impl OperatorContext {
    /// The context of an error of the operator `operator` at `path` during its initialization.
    pub fn of_initialization(operator: &'static str, path: &ProcessingGraphOperatorPath) -> Self {
        Self {
            operator,
            path: path.clone(),
            phase: OperatorPhase::Initialization,
        }
    }

    /// The path of the operator if it refers to the submitted processing graph, so that it can be
    /// shown to users; `None` for an operator of a graph that the server derived from it, e.g.
    /// optimized or with an injected operator, whose paths would point to the wrong operator.
    pub fn submitted_path(&self) -> Option<&ProcessingGraphOperatorPath> {
        match self.path.graph() {
            OperatorGraph::Submitted => Some(&self.path),
            OperatorGraph::Derived => None,
        }
    }

    /// The operator itself as the last level of its breadcrumb, with the number of its input if
    /// a sibling has the same name.
    pub fn level(&self) -> BreadcrumbLevel {
        BreadcrumbLevel {
            name: self.operator,
            input_number: self.path.ambiguous_input_number(),
        }
    }

    /// The operators from the root operator down to this operator, joined by
    /// [`BREADCRUMB_SEPARATOR`], e.g. `RasterTypeConversion → Expression → GdalSource`, or
    /// `RasterStacker → GdalSource (input 2)` if a sibling has the same name, or `None` if the
    /// names of the ancestors are unknown ([`ProcessingGraphOperatorPath::ancestors`]).
    pub fn breadcrumb(&self) -> Option<String> {
        let mut levels = self.path.ancestors()?;
        levels.push(self.level());
        Some(
            levels
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(BREADCRUMB_SEPARATOR),
        )
    }
}

/// The separator of the names of the operators on the way from the root operator to an operator,
/// e.g. `RasterTypeConversion → Expression → GdalSource`.
pub const BREADCRUMB_SEPARATOR: &str = " → ";

impl fmt::Display for OperatorContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            operator,
            path,
            phase,
        } = self;
        match path.graph() {
            OperatorGraph::Submitted => match self.breadcrumb() {
                Some(breadcrumb) if !path.is_root() => write!(
                    f,
                    "Operator `{operator}` at `{path}` ({breadcrumb}) failed {phase}"
                ),
                _ => write!(f, "Operator `{operator}` at `{path}` failed {phase}"),
            },
            OperatorGraph::Derived => write!(
                f,
                "Operator `{operator}` at `{path}` of a derived processing graph failed {phase}"
            ),
        }
    }
}

impl Error {
    /// Adds the context of the operator in which this error occurred, unless the error already
    /// carries the context of an operator, i.e. of a source of this operator, which is the
    /// innermost one that failed, or is an error of the execution context
    /// ([`Error::in_execution_context`]), which is not one of an operator, or is a cancellation,
    /// which is no failure.
    #[must_use]
    pub fn in_operator(self, context: impl FnOnce() -> OperatorContext) -> Self {
        if self.has_origin() || self.is_cancellation() {
            return self;
        }
        Self::OperatorFailed {
            context: context(),
            source: Box::new(self),
        }
    }

    /// Marks this error as an error of the execution context around an operator, e.g. of the
    /// quota check or of the cache, unless an operator or the execution context has claimed it
    /// already, so that no operator adds its context to it ([`Error::in_operator`]).
    /// A cancellation, which is no failure, passes unchanged.
    #[must_use]
    pub fn in_execution_context(self) -> Self {
        if self.has_origin() || self.is_cancellation() {
            return self;
        }
        Self::ExecutionContextFailed {
            source: Box::new(self),
        }
    }

    /// Whether an operator or the execution context has claimed this error, i.e. whether a level
    /// of its classified chain says where it occurred.
    fn has_origin(&self) -> bool {
        (self as &dyn ClassifiedError)
            .levels_of_type::<Error>()
            .any(|level| {
                matches!(
                    level,
                    Error::OperatorFailed { .. } | Error::ExecutionContextFailed { .. }
                )
            })
    }

    /// Whether this error is a cancellation, e.g. of an aborted query, which no operator or
    /// execution context claims.
    fn is_cancellation(&self) -> bool {
        self.kind() == ErrorKind::Cancelled
    }

    /// The error below the context of the operator, or the error itself if it has none at its
    /// top level, e.g. to match the error of an operator in a test.
    #[must_use]
    pub fn without_operator_context(self) -> Self {
        match self {
            Self::OperatorFailed { source, .. } => *source,
            error => error,
        }
    }
}

/// The context of the innermost operator in which `error` occurred, if it occurred in an operator
/// of a processing graph.
///
/// It searches the classified chain of `error`, so that it finds the context behind the
/// wrapping levels of higher crates, also behind `#[error(transparent)]` levels, which hide it
/// from [`std::error::Error::source`].
pub fn failed_operator(error: &dyn ClassifiedError) -> Option<&OperatorContext> {
    error
        .levels_of_type::<Error>()
        .filter_map(|level| match level {
            Error::OperatorFailed { context, .. } => Some(context),
            _ => None,
        })
        .last()
}

/// Who claims the errors that pass an [`ErrorContextOperator`] or an [`ErrorContextProcessor`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum ErrorScope {
    /// The operator `name` at `path`, which adds its [`OperatorContext`] to the errors that no
    /// source has claimed ([`Error::in_operator`]).
    Operator {
        name: &'static str,
        path: ProcessingGraphOperatorPath,
    },
    /// The wrappers of the execution context around the operator `name` at `path`: an error that
    /// the operator inside has not claimed is one of their own ([`Error::in_execution_context`]),
    /// except for an invalid query ([`ErrorScope::validate_query`]).
    ExecutionContext {
        name: &'static str,
        path: ProcessingGraphOperatorPath,
    },
}

impl ErrorScope {
    fn claim(&self, error: Error, phase: OperatorPhase) -> Error {
        match self {
            Self::Operator { name, path } => Self::claim_for_operator(error, name, path, phase),
            Self::ExecutionContext { .. } => error.in_execution_context(),
        }
    }

    fn claim_for_operator(
        error: Error,
        name: &'static str,
        path: &ProcessingGraphOperatorPath,
        phase: OperatorPhase,
    ) -> Error {
        error.in_operator(|| OperatorContext {
            operator: name,
            path: path.clone(),
            phase,
        })
    }

    /// Runs `validation`, a check of a query against the result descriptor of the operator,
    /// before the wrappers of the execution context get the query, and adds the context of the
    /// operator to its error.
    ///
    /// The provided methods of the query processors validate a query, so the outermost wrapper
    /// would find it invalid before the operator inside gets it, and claim the error.
    /// Without wrappers, the operator itself validates the query.
    fn validate_query(&self, validation: impl FnOnce() -> Result<()>) -> Result<()> {
        match self {
            Self::Operator { .. } => Ok(()),
            Self::ExecutionContext { name, path } => validation()
                .map_err(|error| Self::claim_for_operator(error, name, path, OperatorPhase::Query)),
        }
    }
}

/// Checks that the time steps of `descriptor`, if they are regular, can cover `query`, which
/// [`RasterQueryProcessor::time_query`] requires.
fn validate_time_query(descriptor: &RasterResultDescriptor, query: TimeInterval) -> Result<()> {
    if let Some(regular_time) = descriptor.time.dimension.unwrap_regular() {
        // the iterator is lazy; only its creation can fail
        let _time_steps = regular_time.intersecting_intervals(query)?;
    }
    Ok(())
}

/// An initialized operator whose errors carry where they occurred: the errors of
/// [`query_processor`](InitializedRasterOperator::query_processor), and of the queries and
/// result streams of its query processors ([`ErrorContextProcessor`]).
///
/// It wraps an operator with its [`OperatorContext`] ([`ErrorContextOperator::new`]), and the
/// wrappers of the execution context around it, whose own errors it marks as errors of the
/// execution context ([`ErrorContextOperator::in_execution_context`]).
/// [`ErrorContextOperator::wrap_raster_operator`] and its siblings do both, as `initialize` does.
///
/// It delegates everything else to the operator, so that it is invisible to the wrappers of the
/// execution context around it (statistics, quota, cache) and to the optimization.
pub struct ErrorContextOperator<O> {
    operator: O,
    scope: ErrorScope,
}

impl<O> ErrorContextOperator<O> {
    /// Wraps `operator`, the operator `name` at `path`.
    pub fn new(operator: O, name: &'static str, path: ProcessingGraphOperatorPath) -> Self {
        Self {
            operator,
            scope: ErrorScope::Operator { name, path },
        }
    }

    /// Wraps `operator`, the operator `name` at `path` wrapped in the wrappers of the execution
    /// context, so that the errors of these wrappers are marked as errors of the execution
    /// context.
    pub fn in_execution_context(
        operator: O,
        name: &'static str,
        path: ProcessingGraphOperatorPath,
    ) -> Self {
        Self {
            operator,
            scope: ErrorScope::ExecutionContext { name, path },
        }
    }

    fn claim(&self, error: Error, phase: OperatorPhase) -> Error {
        self.scope.claim(error, phase)
    }

    fn processor<P>(&self, processor: P) -> ErrorContextProcessor<P> {
        ErrorContextProcessor {
            processor,
            scope: self.scope.clone(),
        }
    }
}

impl ErrorContextOperator<Box<dyn InitializedRasterOperator>> {
    /// Wraps the initialized operator `operator`, the operator `name` at `path`, with its
    /// context, the wrappers of `context` and the marker of their errors, as `initialize` does.
    /// For an operator that is not initialized by `initialize`, e.g. one that the server injects
    /// around an initialized graph.
    pub fn wrap_raster_operator(
        operator: Box<dyn InitializedRasterOperator>,
        name: &'static str,
        path: ProcessingGraphOperatorPath,
        span: CreateSpan,
        context: &dyn ExecutionContext,
    ) -> Box<dyn InitializedRasterOperator> {
        let operator = Self::new(operator, name, path.clone()).boxed();
        let wrapped = context.wrap_initialized_raster_operator(operator, span);
        Self::in_execution_context(wrapped, name, path).boxed()
    }
}

impl ErrorContextOperator<Box<dyn InitializedVectorOperator>> {
    /// Wraps the initialized operator `operator` like
    /// [`ErrorContextOperator::wrap_raster_operator`].
    pub fn wrap_vector_operator(
        operator: Box<dyn InitializedVectorOperator>,
        name: &'static str,
        path: ProcessingGraphOperatorPath,
        span: CreateSpan,
        context: &dyn ExecutionContext,
    ) -> Box<dyn InitializedVectorOperator> {
        let operator = Self::new(operator, name, path.clone()).boxed();
        let wrapped = context.wrap_initialized_vector_operator(operator, span);
        Self::in_execution_context(wrapped, name, path).boxed()
    }
}

impl ErrorContextOperator<Box<dyn InitializedPlotOperator>> {
    /// Wraps the initialized operator `operator` like
    /// [`ErrorContextOperator::wrap_raster_operator`].
    pub fn wrap_plot_operator(
        operator: Box<dyn InitializedPlotOperator>,
        name: &'static str,
        path: ProcessingGraphOperatorPath,
        span: CreateSpan,
        context: &dyn ExecutionContext,
    ) -> Box<dyn InitializedPlotOperator> {
        let operator = Self::new(operator, name, path.clone()).boxed();
        let wrapped = context.wrap_initialized_plot_operator(operator, span);
        Self::in_execution_context(wrapped, name, path).boxed()
    }
}

/// Wraps every variant of a [`TypedRasterQueryProcessor`] with `$wrap`.
macro_rules! map_typed_raster_query_processor {
    ($processor:expr, $inner:ident => $wrap:expr) => {
        match $processor {
            TypedRasterQueryProcessor::U8($inner) => TypedRasterQueryProcessor::U8($wrap),
            TypedRasterQueryProcessor::U16($inner) => TypedRasterQueryProcessor::U16($wrap),
            TypedRasterQueryProcessor::U32($inner) => TypedRasterQueryProcessor::U32($wrap),
            TypedRasterQueryProcessor::U64($inner) => TypedRasterQueryProcessor::U64($wrap),
            TypedRasterQueryProcessor::I8($inner) => TypedRasterQueryProcessor::I8($wrap),
            TypedRasterQueryProcessor::I16($inner) => TypedRasterQueryProcessor::I16($wrap),
            TypedRasterQueryProcessor::I32($inner) => TypedRasterQueryProcessor::I32($wrap),
            TypedRasterQueryProcessor::I64($inner) => TypedRasterQueryProcessor::I64($wrap),
            TypedRasterQueryProcessor::F32($inner) => TypedRasterQueryProcessor::F32($wrap),
            TypedRasterQueryProcessor::F64($inner) => TypedRasterQueryProcessor::F64($wrap),
        }
    };
}

#[async_trait]
impl InitializedRasterOperator for ErrorContextOperator<Box<dyn InitializedRasterOperator>> {
    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.operator.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
        let processor = self
            .operator
            .query_processor()
            .map_err(|error| self.claim(error, OperatorPhase::QueryProcessorCreation))?;
        Ok(map_typed_raster_query_processor!(
            processor,
            processor => Box::new(self.processor(processor))
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.operator.canonic_name()
    }

    fn name(&self) -> &'static str {
        self.operator.name()
    }

    fn reads_cached_blocks(&self) -> bool {
        self.operator.as_ref().reads_cached_blocks()
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.operator.path()
    }

    fn data(&self) -> Option<String> {
        self.operator.data()
    }

    async fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedRasterOperator, OptimizationError> {
        self.operator.optimize(resolution).await
    }
}

#[async_trait]
impl InitializedVectorOperator for ErrorContextOperator<Box<dyn InitializedVectorOperator>> {
    fn result_descriptor(&self) -> &VectorResultDescriptor {
        self.operator.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedVectorQueryProcessor> {
        let processor = self
            .operator
            .query_processor()
            .map_err(|error| self.claim(error, OperatorPhase::QueryProcessorCreation))?;
        Ok(map_typed_query_processor!(
            processor,
            processor => Box::new(self.processor(processor))
        ))
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.operator.canonic_name()
    }

    fn name(&self) -> &'static str {
        self.operator.name()
    }

    fn path(&self) -> ProcessingGraphOperatorPath {
        self.operator.path()
    }

    fn data(&self) -> Option<String> {
        self.operator.data()
    }

    async fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedVectorOperator, OptimizationError> {
        self.operator.optimize(resolution).await
    }
}

#[async_trait]
impl InitializedPlotOperator for ErrorContextOperator<Box<dyn InitializedPlotOperator>> {
    fn result_descriptor(&self) -> &PlotResultDescriptor {
        self.operator.result_descriptor()
    }

    fn query_processor(&self) -> Result<TypedPlotQueryProcessor> {
        let processor = self
            .operator
            .query_processor()
            .map_err(|error| self.claim(error, OperatorPhase::QueryProcessorCreation))?;
        Ok(match processor {
            TypedPlotQueryProcessor::JsonPlain(processor) => {
                TypedPlotQueryProcessor::JsonPlain(Box::new(self.processor(processor)))
            }
            TypedPlotQueryProcessor::JsonVega(processor) => {
                TypedPlotQueryProcessor::JsonVega(Box::new(self.processor(processor)))
            }
            TypedPlotQueryProcessor::ImagePng(processor) => {
                TypedPlotQueryProcessor::ImagePng(Box::new(self.processor(processor)))
            }
        })
    }

    fn canonic_name(&self) -> CanonicOperatorName {
        self.operator.canonic_name()
    }

    async fn optimize(
        &self,
        resolution: SpatialResolution,
    ) -> Result<TypedPlotOperator, OptimizationError> {
        self.operator.optimize(resolution).await
    }
}

/// A query processor whose errors carry where they occurred: the [`OperatorContext`] of its
/// operator, or the marker of the execution context ([`ErrorContextOperator`]), on the errors of
/// its queries and the error items of its result streams.
///
/// Around the wrappers of the execution context, it validates a query before they get it, so that
/// the error of an invalid query names the operator ([`ErrorScope::validate_query`]).
///
/// It calls the methods of the wrapped processor that add the validation of the query and the
/// abort registration, so that it adds neither a second time, and passes every item of the
/// result stream on as it is, without buffering.
/// Only an error item is changed.
pub struct ErrorContextProcessor<P> {
    processor: P,
    scope: ErrorScope,
}

impl<P> ErrorContextProcessor<P> {
    fn claim(&self, error: Error) -> Error {
        self.scope.claim(error, OperatorPhase::Query)
    }

    fn with_context<'a, T>(
        &'a self,
        stream: Result<BoxStream<'a, Result<T>>>,
    ) -> Result<BoxStream<'a, Result<T>>>
    where
        P: Sync,
        T: 'a,
    {
        Ok(stream
            .map_err(|error| self.claim(error))?
            .map_err(|error| self.claim(error))
            .boxed())
    }
}

#[async_trait]
impl<T> QueryProcessor for ErrorContextProcessor<BoxRasterQueryProcessor<T>>
where
    T: Pixel,
{
    type Output = RasterTile2D<T>;
    type SpatialBounds = GridBoundingBox2D;
    type Selection = geoengine_datatypes::primitives::BandSelection;
    type ResultDescription = RasterResultDescriptor;

    async fn _query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        #[expect(clippy::used_underscore_items, reason = "delegates to the inner logic")]
        let stream = self.processor.as_ref()._query(query, ctx).await;
        self.with_context(stream)
    }

    async fn query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Self::Output>>> {
        self.scope
            .validate_query(|| self.result_descriptor().validate_query(&query))?;
        let stream = self.processor.as_ref().query(query, ctx).await;
        self.with_context(stream)
    }

    fn result_descriptor(&self) -> &RasterResultDescriptor {
        self.processor.as_ref().raster_result_descriptor()
    }
}

#[async_trait]
impl<T> RasterQueryProcessor for ErrorContextProcessor<BoxRasterQueryProcessor<T>>
where
    T: Pixel,
{
    type RasterType = T;

    async fn raster_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<RasterTile2D<T>>>> {
        self.scope
            .validate_query(|| self.result_descriptor().validate_query(&query))?;
        let stream = self.processor.as_ref().raster_query(query, ctx).await;
        self.with_context(stream)
    }

    async fn _time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        #[expect(clippy::used_underscore_items, reason = "delegates to the inner logic")]
        let stream = self.processor.as_ref()._time_query(query, ctx).await;
        self.with_context(stream)
    }

    async fn time_query<'a>(
        &'a self,
        query: TimeInterval,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
        self.scope
            .validate_query(|| validate_time_query(self.result_descriptor(), query))?;
        let stream = self.processor.as_ref().time_query(query, ctx).await;
        self.with_context(stream)
    }

    async fn _footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        #[expect(clippy::used_underscore_items, reason = "delegates to the inner logic")]
        let stream = self
            .processor
            .as_ref()
            ._footprint_query(query, detail, ctx)
            .await;
        self.with_context(stream)
    }

    async fn footprint_query<'a>(
        &'a self,
        query: RasterQueryRectangle,
        detail: FootprintDetail,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<Footprint>>> {
        let stream = self
            .processor
            .as_ref()
            .footprint_query(query, detail, ctx)
            .await;
        self.with_context(stream)
    }
}

#[async_trait]
impl<V> VectorQueryProcessor
    for ErrorContextProcessor<Box<dyn VectorQueryProcessor<VectorType = V>>>
where
    V: Send + 'static,
{
    type VectorType = V;

    async fn vector_query<'a>(
        &'a self,
        query: VectorQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<BoxStream<'a, Result<V>>> {
        self.scope
            .validate_query(|| self.vector_result_descriptor().validate_query(&query))?;
        let stream = self.processor.as_ref().vector_query(query, ctx).await;
        self.with_context(stream)
    }

    fn vector_result_descriptor(&self) -> &VectorResultDescriptor {
        self.processor.as_ref().vector_result_descriptor()
    }
}

#[async_trait]
impl<O> PlotQueryProcessor for ErrorContextProcessor<Box<dyn PlotQueryProcessor<OutputFormat = O>>>
where
    O: Send,
{
    type OutputFormat = O;

    fn plot_type(&self) -> &'static str {
        self.processor.plot_type()
    }

    async fn plot_query<'a>(
        &'a self,
        query: PlotQueryRectangle,
        ctx: &'a dyn QueryContext,
    ) -> Result<O> {
        self.processor
            .plot_query(query, ctx)
            .await
            .map_err(|error| self.claim(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{
        MockExecutionContext, MockQueryContext, PlotOperator, RasterOperator,
        SingleRasterOrVectorSource, SingleRasterSource, SingleVectorSource,
        StatisticsWrappingMockExecutionContext, TimeDescriptor, VectorOperator,
    };
    use crate::mock::{
        MockPointSource, MockPointSourceParams, MockRasterSource, MockRasterSourceParams,
    };
    use crate::plot::{Statistics, StatisticsParams};
    use crate::processing::{
        BandFilter, BandFilterParams, BandsByNameOrIndex, LineSimplification,
        LineSimplificationAlgorithm, LineSimplificationParams, RasterStacker, RasterStackerParams,
        RasterTypeConversion, RasterTypeConversionParams,
    };
    use crate::util::input::RasterOrVectorOperator;
    use bb8_postgres::bb8;
    use geoengine_datatypes::primitives::{
        BandSelection, CacheHint, Coordinate2D, TimeGranularity, TimeInstance, TimeStep,
    };
    use geoengine_datatypes::raster::{
        GeoTransform, Grid2D, RasterDataType, RenameBands, TileInformation,
    };
    use geoengine_datatypes::util::test::TestDefault;
    use geoengine_error::classified_error;
    use geoengine_error::{ErrorKind, ErrorReport};
    use indoc::indoc;

    fn descriptor() -> RasterResultDescriptor {
        RasterResultDescriptor::with_datatype_and_num_bands(
            RasterDataType::U8,
            1,
            GridBoundingBox2D::new([0, -2], [1, -1]).unwrap(),
            GeoTransform::new(Coordinate2D::new(0., 0.), 1., -1.).unwrap(),
            TimeDescriptor::new_irregular(Some(TimeInterval::default())),
        )
    }

    fn mock_raster_source() -> TypedRasterOperator {
        MockRasterSource {
            params: MockRasterSourceParams::<u8> {
                data: vec![],
                result_descriptor: descriptor(),
            },
        }
        .typed()
    }

    /// `RasterTypeConversion` at `[]` over `BandFilter` at `[0]`, which selects a band that its
    /// source does not have.
    fn graph_with_unknown_band() -> RasterTypeConversion {
        RasterTypeConversion {
            params: RasterTypeConversionParams {
                output_data_type: RasterDataType::F32,
            },
            sources: SingleRasterSource {
                raster: BandFilter {
                    params: BandFilterParams {
                        bands: BandsByNameOrIndex::Name(vec!["nir".to_string()]),
                    },
                    sources: SingleRasterSource {
                        raster: mock_raster_source(),
                    },
                }
                .typed(),
            },
        }
    }

    /// A `RasterStacker` at the root over `rasters`.
    fn stacker(rasters: Vec<TypedRasterOperator>) -> RasterStacker {
        RasterStacker {
            params: RasterStackerParams {
                rename_bands: RenameBands::Default,
            },
            sources: crate::engine::MultipleRasterSources { rasters },
        }
    }

    /// A `BandFilter` that selects a band that its source does not have.
    fn band_filter_with_unknown_band() -> TypedRasterOperator {
        BandFilter {
            params: BandFilterParams {
                bands: BandsByNameOrIndex::Name(vec!["nir".to_string()]),
            },
            sources: SingleRasterSource {
                raster: mock_raster_source(),
            },
        }
        .typed()
    }

    /// A `RasterTypeConversion` over `raster`.
    fn type_conversion(raster: TypedRasterOperator) -> TypedRasterOperator {
        RasterTypeConversion {
            params: RasterTypeConversionParams {
                output_data_type: RasterDataType::U8,
            },
            sources: SingleRasterSource { raster },
        }
        .typed()
    }

    /// The breadcrumb of the operator in which the initialization of `operator` failed.
    async fn breadcrumb_of_failed_initialization(operator: RasterStacker) -> Option<String> {
        let error = Box::new(operator)
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &MockExecutionContext::test_default(),
            )
            .await
            .err()
            .expect("an input should fail");
        failed_operator(&error).and_then(OperatorContext::breadcrumb)
    }

    #[tokio::test]
    async fn it_names_the_operators_from_the_root_to_the_failed_operator() {
        let error = Box::new(graph_with_unknown_band())
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &MockExecutionContext::test_default(),
            )
            .await
            .err()
            .expect("the band filter should fail");

        assert_eq!(
            failed_operator(&error).and_then(OperatorContext::breadcrumb),
            Some("RasterTypeConversion → BandFilter".to_string())
        );
    }

    #[tokio::test]
    async fn it_numbers_the_input_of_an_operator_whose_sibling_has_the_same_name() {
        assert_eq!(
            breadcrumb_of_failed_initialization(stacker(vec![
                mock_raster_source(),
                band_filter_with_unknown_band(),
            ]))
            .await,
            Some("RasterStacker → BandFilter".to_string()),
            "a name that is unique among the inputs gets no number"
        );
        assert_eq!(
            breadcrumb_of_failed_initialization(stacker(vec![
                band_filter_with_unknown_band(),
                band_filter_with_unknown_band(),
            ]))
            .await,
            Some("RasterStacker → BandFilter (input 1)".to_string()),
        );
        assert_eq!(
            breadcrumb_of_failed_initialization(stacker(vec![
                type_conversion(mock_raster_source()),
                type_conversion(band_filter_with_unknown_band()),
            ]))
            .await,
            Some("RasterStacker → RasterTypeConversion (input 2) → BandFilter".to_string()),
            "an intermediate level gets the number of its input"
        );
    }

    fn operator_failures(error: &Error) -> Vec<&OperatorContext> {
        (error as &dyn ClassifiedError)
            .levels_of_type::<Error>()
            .filter_map(|level| match level {
                Error::OperatorFailed { context, .. } => Some(context),
                _ => None,
            })
            .collect()
    }

    /// The error below the operator level, to compare the classifications.
    fn without_context(error: &Error) -> &Error {
        match error {
            Error::OperatorFailed { source, .. } => source,
            error => error,
        }
    }

    #[tokio::test]
    async fn it_names_the_innermost_operator_that_failed_during_initialization() {
        let error = Box::new(graph_with_unknown_band())
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &MockExecutionContext::test_default(),
            )
            .await
            .err()
            .expect("the band filter should fail");

        assert_eq!(
            operator_failures(&error),
            [&OperatorContext {
                operator: "BandFilter",
                path: ProcessingGraphOperatorPath::from([0].as_slice()),
                phase: OperatorPhase::Initialization,
            }]
        );
        assert_eq!(
            failed_operator(&error),
            operator_failures(&error).first().copied()
        );

        let cause = without_context(&error);
        assert_eq!(error.classification(), cause.classification());
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            (&error as &dyn ClassifiedError)
                .classifying_level()
                .error_name(),
            "BandNotFound"
        );

        assert_eq!(
            ErrorReport::new(&error).to_string(),
            indoc! {"
                Operator `BandFilter` at `[0]` (RasterTypeConversion → BandFilter) failed during initialization
                  1: BandFilter error
                  2: Band with name 'nir' not found in input raster."},
        );
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ErrorReport::public(cause).messages(),
            "the operator level is a label, which API responses leave out"
        );
    }

    #[tokio::test]
    async fn it_names_the_failing_vector_and_plot_operators_during_initialization() {
        let points = MockPointSource {
            params: MockPointSourceParams::new(vec![Coordinate2D::new(1., 2.)]),
        };
        let vector_error = Box::new(LineSimplification {
            params: LineSimplificationParams {
                algorithm: LineSimplificationAlgorithm::DouglasPeucker,
                epsilon: 1.0,
            },
            sources: SingleVectorSource {
                vector: points.typed(),
            },
        })
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &MockExecutionContext::test_default(),
        )
        .await
        .err()
        .expect("points cannot be simplified");

        assert_eq!(
            operator_failures(&vector_error),
            [&OperatorContext {
                operator: "LineSimplification",
                path: ProcessingGraphOperatorPath::initialize_root(),
                phase: OperatorPhase::Initialization,
            }]
        );

        let plot_error = Box::new(Statistics {
            params: StatisticsParams {
                column_names: vec![],
                percentiles: vec![],
            },
            sources: SingleRasterOrVectorSource {
                source: RasterOrVectorOperator::Raster(graph_with_unknown_band().typed()),
            },
        })
        .initialize(
            ProcessingGraphOperatorPath::initialize_root(),
            &MockExecutionContext::test_default(),
        )
        .await
        .err()
        .expect("the band filter should fail");

        assert_eq!(
            operator_failures(&plot_error),
            [&OperatorContext {
                operator: "BandFilter",
                path: ProcessingGraphOperatorPath::from([0, 0].as_slice()),
                phase: OperatorPhase::Initialization,
            }]
        );
    }

    /// What a [`TestOperator`] does.
    #[derive(Clone, Copy)]
    enum Behavior {
        /// Its query processor cannot be created.
        FailsToCreateProcessor,
        /// Its stream yields a tile, a transient error and another tile.
        YieldsAnError,
        /// It passes on the stream of its source, its errors wrapped into one of its own.
        PassesOnItsSource,
    }

    /// An initialized raster operator with a [`Behavior`], over an optional source.
    struct TestOperator {
        behavior: Behavior,
        source: Option<Box<dyn InitializedRasterOperator>>,
        descriptor: RasterResultDescriptor,
    }

    impl TestOperator {
        /// The operator at `path`, wrapped like `initialize` does.
        fn initialized(
            behavior: Behavior,
            source: Option<Box<dyn InitializedRasterOperator>>,
            path: &[u8],
        ) -> Box<dyn InitializedRasterOperator> {
            Box::new(ErrorContextOperator::new(
                Box::new(Self {
                    behavior,
                    source,
                    descriptor: descriptor(),
                }) as Box<dyn InitializedRasterOperator>,
                "Test",
                ProcessingGraphOperatorPath::from(path),
            ))
        }
    }

    #[async_trait]
    impl InitializedRasterOperator for TestOperator {
        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }

        fn query_processor(&self) -> Result<TypedRasterQueryProcessor> {
            let source = match &self.source {
                Some(source) => Some(source.query_processor()?.get_u8().expect("u8")),
                None => None,
            };
            match self.behavior {
                Behavior::FailsToCreateProcessor => Err(Error::NotYetImplemented),
                Behavior::YieldsAnError | Behavior::PassesOnItsSource => {
                    Ok(TypedRasterQueryProcessor::U8(Box::new(TestProcessor {
                        behavior: self.behavior,
                        source,
                        descriptor: self.descriptor.clone(),
                    })))
                }
            }
        }

        fn canonic_name(&self) -> CanonicOperatorName {
            CanonicOperatorName::new_unchecked(&"Test")
        }

        fn name(&self) -> &'static str {
            "Test"
        }

        fn path(&self) -> ProcessingGraphOperatorPath {
            ProcessingGraphOperatorPath::initialize_root()
        }

        async fn optimize(
            &self,
            _resolution: SpatialResolution,
        ) -> Result<TypedRasterOperator, OptimizationError> {
            Err(
                OptimizationError::OptimizationNotYetImplementedForOperator {
                    operator: "Test".to_string(),
                },
            )
        }
    }

    struct TestProcessor {
        behavior: Behavior,
        source: Option<BoxRasterQueryProcessor<u8>>,
        descriptor: RasterResultDescriptor,
    }

    fn tile(value: u8) -> RasterTile2D<u8> {
        RasterTile2D::new_with_tile_info(
            TimeInterval::default(),
            TileInformation {
                global_geo_transform: TestDefault::test_default(),
                tile_position: geoengine_datatypes::raster::TileIdx::new_y_x(0, 0),
                tile_size: geoengine_datatypes::raster::TileSize::new_unchecked(2, 2),
            },
            0,
            Grid2D::new_filled([2, 2].into(), value).into(),
            CacheHint::no_cache(),
        )
    }

    #[async_trait]
    impl QueryProcessor for TestProcessor {
        type Output = RasterTile2D<u8>;
        type SpatialBounds = GridBoundingBox2D;
        type Selection = BandSelection;
        type ResultDescription = RasterResultDescriptor;

        async fn _query<'a>(
            &'a self,
            query: RasterQueryRectangle,
            ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<RasterTile2D<u8>>>> {
            match (self.behavior, &self.source) {
                (Behavior::PassesOnItsSource, Some(source)) => Ok(source
                    .raster_query(query, ctx)
                    .await?
                    .map_err(|error| Error::QueryingProcessorFailed {
                        source: Box::new(error),
                    })
                    .boxed()),
                _ => Ok(futures::stream::iter([
                    Ok(tile(1)),
                    Err(Error::Bb8Postgres {
                        source: bb8::RunError::TimedOut,
                    }),
                    Ok(tile(2)),
                ])
                .boxed()),
            }
        }

        fn result_descriptor(&self) -> &RasterResultDescriptor {
            &self.descriptor
        }
    }

    #[async_trait]
    impl RasterQueryProcessor for TestProcessor {
        type RasterType = u8;

        async fn _time_query<'a>(
            &'a self,
            _query: TimeInterval,
            _ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<TimeInterval>>> {
            Err(Error::NotYetImplemented)
        }

        async fn _footprint_query<'a>(
            &'a self,
            _query: RasterQueryRectangle,
            _detail: FootprintDetail,
            _ctx: &'a dyn QueryContext,
        ) -> Result<BoxStream<'a, Result<Footprint>>> {
            Err(Error::NotYetImplemented)
        }
    }

    fn query() -> RasterQueryRectangle {
        RasterQueryRectangle::new(
            GridBoundingBox2D::new([0, -2], [1, -1]).unwrap(),
            TimeInterval::default(),
            BandSelection::first(),
        )
    }

    #[test]
    fn it_names_the_innermost_operator_whose_query_processor_cannot_be_created() {
        let source = TestOperator::initialized(Behavior::FailsToCreateProcessor, None, &[0, 1]);
        let operator = TestOperator::initialized(Behavior::PassesOnItsSource, Some(source), &[0]);

        let error = operator
            .query_processor()
            .expect_err("the source should fail");

        assert_eq!(
            operator_failures(&error),
            [&OperatorContext {
                operator: "Test",
                path: ProcessingGraphOperatorPath::from([0, 1].as_slice()),
                phase: OperatorPhase::QueryProcessorCreation,
            }]
        );
        assert_eq!(
            error.to_string(),
            "Operator `Test` at `[0, 1]` failed while creating its query processor"
        );
        assert_eq!(
            error.classification(),
            Error::NotYetImplemented.classification()
        );
    }

    #[tokio::test]
    async fn it_names_the_innermost_operator_of_a_failed_stream_item_and_keeps_the_stream() {
        let source = TestOperator::initialized(Behavior::YieldsAnError, None, &[0, 1]);
        let operator = TestOperator::initialized(Behavior::PassesOnItsSource, Some(source), &[0]);
        let processor = operator.query_processor().unwrap().get_u8().unwrap();
        let ctx = MockExecutionContext::test_default().mock_query_context_test_default();

        let items: Vec<_> = processor
            .raster_query(query(), &ctx)
            .await
            .unwrap()
            .collect()
            .await;

        assert_eq!(items.len(), 3, "the stream keeps all its items");
        let grid = |item: &Result<RasterTile2D<u8>>| {
            item.as_ref().ok().map(|tile| tile.grid_array.clone())
        };
        assert_eq!(grid(&items[0]), Some(tile(1).grid_array));
        assert_eq!(grid(&items[2]), Some(tile(2).grid_array));

        let error = items[1].as_ref().expect_err("the second item is an error");
        assert_eq!(
            operator_failures(error),
            [&OperatorContext {
                operator: "Test",
                path: ProcessingGraphOperatorPath::from([0, 1].as_slice()),
                phase: OperatorPhase::Query,
            }],
            "the outer operator does not wrap it again, although it wraps it into its own error"
        );

        let cause = Error::Bb8Postgres {
            source: bb8::RunError::TimedOut,
        };
        assert_eq!(error.classification(), cause.classification());
        assert!(error.is_transient());
        assert_eq!(error.kind(), ErrorKind::Internal);

        assert_eq!(
            ErrorReport::new(error)
                .messages()
                .get(1)
                .map(String::as_str),
            Some("Operator `Test` at `[0, 1]` failed during a query"),
            "the log chain has the operator level"
        );
    }

    /// A quota checker that finds the quota exhausted from the second check on, i.e. in the
    /// query of the source of the root operator, whose wrapper checks the quota after the
    /// wrapper of the root operator.
    #[derive(Default)]
    struct QuotaExhaustedBelowTheRoot {
        checks: std::sync::atomic::AtomicUsize,
    }

    /// The error of [`QuotaExhaustedBelowTheRoot`].
    #[classified_error]
    #[error(permission_denied, "The quota is exhausted")]
    struct QuotaExhausted;

    #[async_trait]
    impl crate::meta::quota::QuotaCheck for QuotaExhaustedBelowTheRoot {
        async fn ensure_quota_available(&self) -> Result<()> {
            if self
                .checks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                return Ok(());
            }
            Err(Error::CreatingProcessorFailed {
                source: Box::new(QuotaExhausted),
            })
        }
    }

    /// A query context whose quota suffices only for the root operator
    /// ([`QuotaExhaustedBelowTheRoot`]).
    fn query_context_with_quota_for_the_root(
        exe_ctx: &StatisticsWrappingMockExecutionContext,
    ) -> MockQueryContext {
        let (quota_sender, _quota_receiver) = tokio::sync::mpsc::unbounded_channel();
        exe_ctx.mock_query_context_with_query_extensions(
            crate::engine::ChunkByteSize::test_default(),
            None,
            Some(crate::meta::quota::QuotaTracking::new(
                quota_sender,
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
                uuid::Uuid::new_v4(),
            )),
            Some(Box::new(QuotaExhaustedBelowTheRoot::default())),
        )
    }

    /// The operator `name` at `path` with the raster descriptor `descriptor`, wrapped like
    /// `initialize` does, including the wrappers of `exe_ctx`.
    fn wrapped_operator(
        name: &'static str,
        path: &[u8],
        source: Option<Box<dyn InitializedRasterOperator>>,
        descriptor: RasterResultDescriptor,
        exe_ctx: &StatisticsWrappingMockExecutionContext,
    ) -> Box<dyn InitializedRasterOperator> {
        ErrorContextOperator::wrap_raster_operator(
            Box::new(TestOperator {
                behavior: Behavior::PassesOnItsSource,
                source,
                descriptor,
            }),
            name,
            ProcessingGraphOperatorPath::from(path),
            |_, _| tracing::Span::none(),
            exe_ctx,
        )
    }

    /// Execution contexts that wrap the operators with statistics and quota, without and with
    /// the raster cache around them, as the server does.
    fn wrapping_execution_contexts() -> [StatisticsWrappingMockExecutionContext; 2] {
        [false, true].map(
            |cache_raster_operators| StatisticsWrappingMockExecutionContext {
                cache_raster_operators,
                ..StatisticsWrappingMockExecutionContext::test_default()
            },
        )
    }

    /// A query of the band with the index 1, which [`descriptor`] does not have.
    fn query_of_missing_band() -> RasterQueryRectangle {
        query().select_attributes(BandSelection::new_single(1))
    }

    #[tokio::test]
    async fn it_names_the_operator_whose_query_is_invalid_inside_the_execution_context() {
        for exe_ctx in wrapping_execution_contexts() {
            let operator = wrapped_operator("Root", &[], None, descriptor(), &exe_ctx);
            let processor = operator.query_processor().unwrap().get_u8().unwrap();
            let ctx = query_context_with_quota_for_the_root(&exe_ctx);

            let raster_error = processor.raster_query(query_of_missing_band(), &ctx).await;
            let error = processor.query(query_of_missing_band(), &ctx).await;

            for error in [raster_error.err(), error.err()] {
                let error = error.expect("the band does not exist");
                assert_eq!(
                    operator_failures(&error),
                    [&OperatorContext {
                        operator: "Root",
                        path: ProcessingGraphOperatorPath::initialize_root(),
                        phase: OperatorPhase::Query,
                    }]
                );
                assert!(
                    matches!(
                        without_context(&error),
                        Error::BandDoesNotExist { band_idx: 1 }
                    ),
                    "{error:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn it_names_the_source_that_its_parent_queries_with_a_missing_band() {
        let exe_ctx = StatisticsWrappingMockExecutionContext::test_default();
        let source = wrapped_operator("Source", &[0], None, descriptor(), &exe_ctx);
        let parent_descriptor = RasterResultDescriptor {
            bands: crate::engine::RasterBandDescriptors::new_multiple_bands(2),
            ..descriptor()
        };
        let parent = wrapped_operator("Parent", &[], Some(source), parent_descriptor, &exe_ctx);
        let processor = parent.query_processor().unwrap().get_u8().unwrap();
        // the quota is exhausted for the source, but an invalid query does not get that far
        let ctx = query_context_with_quota_for_the_root(&exe_ctx);

        let error = processor
            .raster_query(query_of_missing_band(), &ctx)
            .await
            .err()
            .expect("the source does not have the band");

        assert_eq!(
            operator_failures(&error),
            [&OperatorContext {
                operator: "Source",
                path: ProcessingGraphOperatorPath::from([0].as_slice()),
                phase: OperatorPhase::Query,
            }]
        );
    }

    #[tokio::test]
    async fn it_names_the_operator_whose_regular_time_steps_cannot_cover_the_queried_time() {
        let regular = RasterResultDescriptor {
            time: TimeDescriptor::new_regular_with_epoch(
                None,
                TimeStep {
                    granularity: TimeGranularity::Months,
                    step: 1,
                },
            ),
            ..descriptor()
        };
        let all_time = TimeInterval::new_unchecked(TimeInstance::MIN, TimeInstance::MAX);

        for exe_ctx in wrapping_execution_contexts() {
            let operator = wrapped_operator("Root", &[], None, regular.clone(), &exe_ctx);
            let processor = operator.query_processor().unwrap().get_u8().unwrap();
            let ctx = query_context_with_quota_for_the_root(&exe_ctx);

            let error = processor
                .time_query(all_time, &ctx)
                .await
                .err()
                .expect("the last time step ends after the last valid time");

            assert_eq!(
                failed_operator(&error).map(|context| context.operator),
                Some("Root"),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn it_names_no_operator_for_exhausted_quota_below_a_parent_operator() {
        let exe_ctx = StatisticsWrappingMockExecutionContext::test_default();
        let operator = Box::new(RasterTypeConversion {
            params: RasterTypeConversionParams {
                output_data_type: RasterDataType::F32,
            },
            sources: SingleRasterSource {
                raster: mock_raster_source(),
            },
        })
        .initialize(ProcessingGraphOperatorPath::initialize_root(), &exe_ctx)
        .await
        .unwrap();
        let processor = operator.query_processor().unwrap().get_f32().unwrap();

        let ctx = query_context_with_quota_for_the_root(&exe_ctx);

        let Err(error) = processor.raster_query(query(), &ctx).await else {
            panic!("the quota is exhausted");
        };

        assert_eq!(operator_failures(&error), Vec::<&OperatorContext>::new());
        assert_eq!(failed_operator(&error), None);
        assert!(
            matches!(error, Error::ExecutionContextFailed { .. }),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["CreatingProcessorFailed", "The quota is exhausted"]
        );
        assert!(
            ErrorReport::new(&error)
                .messages()
                .iter()
                .all(|message| !message.starts_with("Operator")),
            "the log has no operator level: {}",
            ErrorReport::new(&error)
        );
    }

    #[tokio::test]
    async fn it_names_the_submitted_operator_below_an_injected_operator_and_none_for_the_injected_one()
     {
        let exe_ctx = MockExecutionContext::test_default();
        let submitted = TestOperator::initialized(Behavior::YieldsAnError, None, &[]);
        let injected = ErrorContextOperator::wrap_raster_operator(
            Box::new(TestOperator {
                behavior: Behavior::PassesOnItsSource,
                source: Some(submitted),
                descriptor: descriptor(),
            }),
            "Injected",
            ProcessingGraphOperatorPath::initialize_derived_root(),
            |_, _| tracing::Span::none(),
            &exe_ctx,
        );
        let processor = injected.query_processor().unwrap().get_u8().unwrap();
        let ctx = exe_ctx.mock_query_context_test_default();

        let items: Vec<_> = processor
            .raster_query(query(), &ctx)
            .await
            .unwrap()
            .collect()
            .await;
        let error = items[1].as_ref().expect_err("the submitted operator fails");
        assert_eq!(
            failed_operator(error).and_then(OperatorContext::submitted_path),
            Some(&ProcessingGraphOperatorPath::initialize_root())
        );

        let error = processor
            .time_query(TimeInterval::default(), &ctx)
            .await
            .err()
            .expect("the injected operator fails");
        let context = failed_operator(&error).expect("the injected operator is named");
        assert_eq!(context.operator, "Injected");
        assert_eq!(context.submitted_path(), None);
        assert_eq!(
            error.to_string(),
            "Operator `Injected` at `[]` of a derived processing graph failed during a query"
        );
    }

    /// A plot query processor whose queries are cancelled.
    struct CancelledPlotProcessor;

    #[async_trait]
    impl PlotQueryProcessor for CancelledPlotProcessor {
        type OutputFormat = String;

        fn plot_type(&self) -> &'static str {
            "Cancelled"
        }

        async fn plot_query<'a>(
            &'a self,
            _query: PlotQueryRectangle,
            _ctx: &'a dyn QueryContext,
        ) -> Result<String> {
            Err(Error::QueryCanceled)
        }
    }

    #[tokio::test]
    async fn it_passes_a_cancellation_on_without_an_operator_or_execution_context() {
        let ctx = MockExecutionContext::test_default().mock_query_context_test_default();
        let plot_query = || {
            PlotQueryRectangle::new(
                geoengine_datatypes::primitives::BoundingBox2D::new_unchecked(
                    (0., 0.).into(),
                    (1., 1.).into(),
                ),
                TimeInterval::default(),
                geoengine_datatypes::primitives::PlotSeriesSelection::all(),
            )
        };
        let scopes = [
            ErrorScope::Operator {
                name: "Cancelled",
                path: ProcessingGraphOperatorPath::from([0].as_slice()),
            },
            ErrorScope::ExecutionContext {
                name: "Cancelled",
                path: ProcessingGraphOperatorPath::from([0].as_slice()),
            },
        ];

        for scope in scopes {
            let processor = ErrorContextProcessor {
                processor: Box::new(CancelledPlotProcessor)
                    as Box<dyn PlotQueryProcessor<OutputFormat = String>>,
                scope: scope.clone(),
            };

            let error = processor
                .plot_query(plot_query(), &ctx)
                .await
                .expect_err("the query is cancelled");

            assert!(
                matches!(error, Error::QueryCanceled),
                "{scope:?}: {error:?}"
            );
            assert_eq!(operator_failures(&error), Vec::<&OperatorContext>::new());
            assert_eq!(failed_operator(&error), None);
            assert_eq!(error.kind(), ErrorKind::Cancelled);
        }
    }

    #[test]
    fn it_does_not_wrap_an_error_twice() {
        let context = |path: &[u8]| {
            let path = ProcessingGraphOperatorPath::from(path);
            move || OperatorContext {
                operator: "Test",
                path,
                phase: OperatorPhase::Query,
            }
        };

        let error = Error::NotYetImplemented
            .in_operator(context(&[0, 0]))
            .in_operator(context(&[0]))
            .in_operator(context(&[]));

        assert_eq!(operator_failures(&error).len(), 1);
        assert_eq!(
            failed_operator(&error).map(|context| context.path.to_string()),
            Some("[0, 0]".to_string())
        );
    }
}
