use crate::adapters::SimpleRasterStackerError;
use crate::engine::SpatialGridDescriptor;
use crate::optimization::OptimizationError;
use crate::processing::BandNeighborhoodAggregateError;
use crate::util::statistics::StatisticsError;
use bb8_postgres::bb8;
use geoengine_datatypes::dataset::{DataId, NamedData};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_datatypes::primitives::{FeatureDataType, TimeInterval};
use geoengine_datatypes::raster::RasterDataType;
use geoengine_datatypes::spatial_reference::SpatialReferenceOption;
use geoengine_error::{
    Classification, ClassifiedBox, ClassifiedError, ClassifiedErrorSource, ErrorLevel, ErrorSource,
    recover_classified,
};
use itertools::join;
use snafu::prelude::*;
use std::ops::Range;
use std::path::PathBuf;
use strum::IntoStaticStr;

#[derive(Debug, Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum Error {
    /// The error of an operator of a processing graph, with the operator, its path and the
    /// phase in which it failed: only the innermost operator in which the error occurred adds
    /// it (see [`Error::in_operator`]).
    ///
    /// Its text says where the error occurred, not what happened, so it is a label: API
    /// responses carry the path of the operator as a member of their own (`operatorPath`) and
    /// start with the error itself, while the log keeps the text.
    #[snafu(display("{context}"))]
    #[classify(label)]
    OperatorFailed {
        context: crate::engine::OperatorContext,
        source: Box<Error>,
    },

    /// An error of the execution context around an operator, e.g. exhausted quota or a failure
    /// of the cache, which is not an error of an operator: no operator adds its context to it
    /// (see [`Error::in_execution_context`]).
    ///
    /// Its text only names where the error occurred, so it is a label, like
    /// [`Error::OperatorFailed`].
    #[snafu(display("Error of the execution context outside of the operators"))]
    #[classify(label)]
    ExecutionContextFailed { source: Box<Error> },

    #[classify(internal)]
    UnsupportedRasterValue,

    #[classify(internal)]
    InvalidMeteosatSatellite,

    #[classify(internal)]
    InvalidUTCTimestamp,

    #[snafu(display("InvalidChannel Error (requested channel: {})", channel))]
    #[classify(invalid_input)]
    InvalidChannel { channel: usize },

    #[snafu(display("InvalidMeasurement Error; expected {}, found: {}", expected, found))]
    #[classify(invalid_input)]
    InvalidMeasurement { expected: String, found: String },

    #[snafu(display("CsvSource Error: {}", source))]
    #[classify(internal)]
    CsvSourceReader { source: csv::Error },

    #[snafu(display("CsvSource Error: {}", details))]
    #[classify(internal)]
    CsvSource { details: String },

    #[snafu(transparent)]
    #[classify(wrapping)]
    DataType {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal)]
    QueryProcessor,

    #[snafu(display(
        "InvalidSpatialReferenceError: expected \"{}\" found \"{}\"",
        expected,
        found
    ))]
    #[classify(invalid_input)]
    InvalidSpatialReference {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
    },

    #[classify(invalid_input)]
    AllSourcesMustHaveSameSpatialReference,

    #[snafu(display("InvalidOperatorSpec: {}", reason))]
    #[classify(invalid_input)]
    InvalidOperatorSpec { reason: String },

    // TODO: use something more general than `Range`, e.g. `dyn RangeBounds` that can, however not be made into an object
    #[snafu(display("InvalidNumberOfRasterInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    #[classify(invalid_input)]
    InvalidNumberOfRasterInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    #[classify(invalid_input)]
    InvalidNumberOfVectorInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    #[classify(invalid_input)]
    InvalidNumberOfInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("Column {} does not exist", column))]
    #[classify(invalid_input)]
    ColumnDoesNotExist { column: String },

    #[snafu(display("GdalError: {}", source))]
    #[classify(internal)]
    Gdal { source: gdal::errors::GdalError },

    #[snafu(display("IOError: {}", source))]
    #[classify(internal)]
    Io { source: std::io::Error },

    #[snafu(display("SerdeJsonError: {}", source))]
    #[classify(internal)]
    SerdeJson { source: serde_json::Error },

    #[classify(invalid_input)]
    InvalidExpression,

    #[snafu(display(
        "The expression operator only supports inputs with up to 8 bands. Found {found} bands.",
    ))]
    #[classify(invalid_input)]
    InvalidNumberOfExpressionInputBands { found: usize },
    #[classify(invalid_input)]
    InvalidNumberOfRasterStackerInputs,

    #[classify(invalid_input)]
    InvalidNoDataValueValueForOutputDataType,

    #[snafu(display("Invalid type: expected {} found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidType { expected: String, found: String },

    #[snafu(display("Invalid operator type: expected {} found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidOperatorType { expected: String, found: String },

    #[snafu(display("Invalid vector type: expected {} found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidVectorType { expected: String, found: String },

    #[snafu(display("Invalid number: {}", source))]
    #[classify(invalid_input, internal_message)]
    InvalidNumber { source: typed_floats::InvalidNumber },

    #[snafu(display("Column types do not match: {:?} - {:?}", left, right))]
    #[classify(invalid_input)]
    ColumnTypeMismatch {
        left: FeatureDataType,
        right: FeatureDataType,
    },

    #[snafu(display("Dataset '{name}' is unknown: {source}"))]
    #[classify(not_found, internal_message)]
    UnknownDataset {
        name: String,
        source: std::io::Error,
    },

    #[snafu(display("Dataset name '{name}' does not exist or is not accessible"))]
    #[classify(not_found)]
    UnknownDatasetName { name: NamedData },

    #[snafu(display("Cannot resolve dataset name '{name}': {source}"))]
    #[classify(wrapping)]
    CannotResolveDatasetName {
        name: NamedData,
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[snafu(display("Dataset spec '{name}' is invalid: {source}"))]
    #[classify(internal)]
    InvalidDatasetSpec {
        name: String,
        source: serde_json::Error,
    },

    #[classify(not_found)]
    UnknownMlModelName { name: MlModelName },

    #[classify(wrapping)]
    CannotResolveMlModelName {
        name: MlModelName,
        source: Box<dyn ClassifiedErrorSource>,
    },
    #[classify(wrapping)]
    LoadingMlMetadataFailed {
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[classify(invalid_input)]
    TimeIntervalColumnNameMissing,

    #[classify(invalid_input)]
    TimeIntervalDurationMissing,

    #[snafu(display("Unable to parse time: {source}"))]
    #[classify(
        internal,
        embedding,
        recover(geoengine_datatypes::primitives::DateTimeError)
    )]
    TimeParse { source: Box<dyn ErrorSource> },

    #[classify(internal)]
    TimeInstanceNotDisplayable,

    #[snafu(display("Time string placeholder '{name}' is invalid"))]
    #[classify(invalid_input)]
    InvalidTimeStringPlaceholder { name: String },

    #[snafu(display("Problem with dataset metadata"))]
    #[classify(with = boxed_source_classification)]
    DatasetMetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[classify(internal)]
    Arrow { source: arrow::error::ArrowError },

    #[snafu(display(
        "Dataset '{data}' has no overview level {overview_level}, but it declares the levels 2 to {max_overview_level}"
    ))]
    #[classify(internal)]
    OverviewLevelNotAvailable {
        data: String,
        overview_level: u32,
        max_overview_level: u32,
    },

    #[snafu(display("There is no data with id '{id:?}'"))]
    #[classify(not_found)]
    NoDataWithGivenId { id: DataId },

    #[classify(internal)]
    RasterRootPathNotConfigured, // TODO: remove when GdalSource uses LoadingInfo

    #[classify(invalid_input)]
    InvalidDataId,
    #[classify(invalid_input)]
    InvalidMetaDataType,
    #[classify(not_found)]
    UnknownDataId,
    #[classify(invalid_input)]
    DataIdTypeMissMatch,

    #[snafu(display("The dataset does not exist or is not accessible"))]
    #[classify(not_found)]
    UnknownDatasetId,

    // Error during loading of meta data. The source error typically comes from the services crate
    #[snafu(display("Could not load meta data: {}", source))]
    #[classify(with = boxed_source_classification)]
    MetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: this error should not be propagated to user
    #[snafu(display("Could not open gdal dataset for file path {:?}", file_path))]
    #[classify(internal)]
    CouldNotOpenGdalDataset { file_path: String },

    #[classify(internal)]
    FilePathNotRepresentableAsString,

    #[snafu(transparent)]
    #[classify(wrapping)]
    SpawnedTask {
        source: crate::util::SpawnedTaskError,
    },

    #[classify(invalid_input)]
    OgrSourceColumnsSpecMissing,

    #[classify(invalid_input)]
    EmptyInput,

    #[classify(internal)]
    OgrFieldValueIsNotDateTime,
    #[classify(internal)]
    OgrFieldValueIsNotString,
    #[classify(internal)]
    OgrFieldValueIsNotValidForTimestamp,
    #[snafu(display("Expected {expected} but got the value {field_value:?}"))]
    #[classify(internal)]
    OgrColumnFieldTypeMismatch {
        expected: String,
        field_value: gdal::vector::FieldValue,
    },

    #[classify(internal)]
    FeatureDataValueMustNotBeNull,
    #[classify(internal)]
    InvalidFeatureDataType,
    #[classify(invalid_input)]
    InvalidRasterDataType,

    #[snafu(display("No candidate source resolutions were produced."))]
    #[classify(internal)]
    NoSourceResolution,

    #[classify(invalid_input)]
    WindowSizeMustNotBeZero,

    #[classify(internal)]
    NotYetImplemented,

    #[snafu(display(
        "Warp supports the downsampling method `mode` only for integer inputs, not for {data_type:?}"
    ))]
    #[classify(invalid_input)]
    WarpModeRequiresIntegerInput {
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    #[snafu(display(
        "Warp with the downsampling method `mode` could keep up to {estimated_mb} MB per output \
         tile for a footprint of {footprint_pixels} {data_type:?} input pixels per output pixel, more \
         than the limit of {budget_mb} MB (`[query_context] warp_mode_max_memory_per_tile_mb`). Add \
         overviews to the input or choose a finer output resolution."
    ))]
    #[classify(invalid_input)]
    WarpModeExceedsMemoryBudget {
        estimated_mb: u64,
        budget_mb: u64,
        footprint_pixels: u64,
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    #[classify(invalid_input)]
    TemporalRasterAggregationLastValidRequiresNoData,
    #[classify(invalid_input)]
    TemporalRasterAggregationFirstValidRequiresNoData,
    #[classify(invalid_input)]
    TemporalRasterAggregationMeanRequiresNoData,

    #[classify(internal)]
    NoSpatialBoundsAvailable,

    #[classify(internal)]
    ChannelSend,
    #[snafu(display("LoadingInfoError: {}", source))]
    #[classify(with = boxed_source_classification)]
    LoadingInfo {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("CreatingProcessorFailed: {}", source))]
    #[classify(wrapping)]
    CreatingProcessorFailed {
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[classify(internal)]
    NotImplemented,

    #[snafu(display("Exceeded the tile limit {limit}"))]
    #[classify(invalid_input)]
    TileLimitExceeded { limit: usize },

    #[classify(invalid_input)]
    FeatureDataNotAggregatable,

    #[classify(internal)]
    FeatureDataLengthMismatch,

    #[classify(internal)]
    OgrSqlQuery,

    #[classify(internal)]
    GdalRasterDataTypeNotSupported,

    #[classify(internal)]
    DynamicGdalSourceSpecHasEmptyTimePlaceholders,

    #[snafu(display("Input `{}` must be greater than zero at `{}`", name, scope))]
    #[classify(invalid_input)]
    InputMustBeGreaterThanZero {
        scope: &'static str,
        name: &'static str,
    },

    #[classify(invalid_input)]
    DuplicateOutputColumns,

    #[snafu(display("Column name conflict: {} already exists", name))]
    #[classify(invalid_input)]
    ColumnNameConflict { name: String },

    #[snafu(display("Input column `{:}` is missing", name))]
    #[classify(invalid_input)]
    MissingInputColumn { name: String },

    #[snafu(display(
        "Raster data sets with a different origin than upper left are currently not supported"
    ))]
    #[classify(internal)]
    GeoTransformOrigin,

    #[snafu(display("Statistics error: {}", source))]
    #[classify(label)]
    Statistics {
        source: crate::util::statistics::StatisticsError,
    },

    #[snafu(display("Expression error: {source}"), context(false))]
    #[classify(label)]
    ExpressionOperator {
        source: crate::processing::RasterExpressionError,
    },

    #[snafu(context(false), display("VectorExpression error: {}", source))]
    #[classify(label)]
    VectorExpressionOperator {
        source: crate::processing::VectorExpressionError,
    },

    #[snafu(display("TimeProjection error: {source}"), context(false))]
    #[classify(label)]
    TimeProjectionOperator {
        source: crate::processing::TimeProjectionError,
    },
    #[snafu(display("BandFilter error: {source}"), context(false))]
    #[classify(label)]
    BandFilterOperator {
        source: crate::processing::BandFilterError,
    },
    #[snafu(display("MockRasterSource error: {}", source))]
    #[classify(label)]
    MockRasterSource {
        source: crate::mock::MockRasterSourceError,
    },
    #[snafu(display("Interpolation error: {source}"), context(false))]
    #[classify(label)]
    InterpolationOperator {
        source: crate::processing::InterpolationError,
    },
    #[snafu(context(false))]
    #[classify(label)]
    DownsampleOperator {
        source: crate::processing::DownsamplingError,
    },
    #[snafu(display("TimeShift error: {source}"), context(false))]
    #[classify(label)]
    TimeShift {
        source: crate::processing::TimeShiftError,
    },

    #[classify(internal)]
    AlphaBandAsMaskNotAllowed,

    #[classify(invalid_input)]
    SpatialReferenceMustNotBeUnreferenced,

    #[snafu(display("RasterKernel error: {source}"), context(false))]
    #[classify(label)]
    RasterKernel {
        source: crate::processing::NeighborhoodAggregateError,
    },

    #[snafu(display("GdalSource error: {source}"), context(false))]
    #[classify(label)]
    GdalSource {
        source: crate::source::GdalSourceError,
    },

    #[snafu(display("MultiBandGdalSource error: {source}"), context(false))]
    #[classify(label)]
    MultiBandGdalSource {
        source: crate::source::MultiBandGdalSourceError,
    },

    #[classify(cancelled)]
    QueryCanceled,

    #[classify(internal)]
    AbortTriggerAlreadyUsed,

    #[snafu(display("The sub path '{}' escapes the base path '{}'", sub_path.display(), base.display()))]
    #[classify(invalid_input, internal_message)]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[snafu(display("Invalid data provider configuration: {reason}"))]
    #[classify(internal)]
    InvalidDataProviderConfig { reason: String },

    #[snafu(context(false), display("PieChart error: {}", source))]
    #[classify(label)]
    PieChart { source: crate::plot::PieChartError },

    #[snafu(display(
        "InvalidNumberOfTimeStepsError: expected \"{}\" found \"{}\"",
        expected,
        found
    ))]
    #[classify(invalid_input)]
    InvalidNumberOfTimeSteps { expected: usize, found: usize },

    #[classify(with = boxed_source_classification)]
    QueryingProcessorFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: wrap this somehow, because it's pro
    #[classify(permission_denied)]
    PermissionDenied,

    #[snafu(context(false))]
    #[snafu(display("LineSimplification error: {}", source))]
    #[classify(label)]
    LineSimplification {
        source: crate::processing::LineSimplificationError,
    },

    #[snafu(context(false), display("PngCreation error: {source}"))]
    #[classify(label)]
    PngCreation {
        source: crate::util::raster_stream_to_png::PngCreationError,
    },

    #[snafu(context(false))]
    #[snafu(display("Cache can't produce the promissed result error: {source}"))]
    #[classify(with = boxed_source_classification)]
    CacheCantProduceResult {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Cache error: {source}"))]
    #[classify(label)]
    Cache {
        source: crate::cache::error::CacheError,
    },

    #[snafu(display("RasterResults are incompatible error: {a:?} vs {b:?}"))]
    #[classify(invalid_input)]
    CantMergeSpatialGridDescriptor {
        a: SpatialGridDescriptor,
        b: SpatialGridDescriptor,
    },

    #[snafu(display(
        "Input stream {stream_index} is not temporally aligned. Expected {expected:?}, found {found:?}."
    ))]
    #[classify(internal)]
    InputStreamsMustBeTemporallyAligned {
        stream_index: usize,
        expected: TimeInterval,
        found: TimeInterval,
    },

    #[classify(internal)]
    AtLeastOneStreamRequired,

    #[snafu(display("Operation {operation:?} does not support queries with multiple bands."))]
    #[classify(invalid_input)]
    OperationDoesNotSupportMultiBandQueriesYet { operation: &'static str },

    #[snafu(display("Invalid band count. Expected {}, found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidBandCount { expected: u32, found: u32 },

    #[snafu(display(
        "The raster inputs must have the same spatial reference and datatype, but they have the SRS's [{}] and datatypes {:?}.",
        join(spatial_references, ", "),
        datatypes
    ))]
    #[classify(invalid_input)]
    RasterInputsMustHaveSameSpatialReferenceAndDatatype {
        datatypes: Vec<RasterDataType>,
        spatial_references: Vec<SpatialReferenceOption>,
    },

    #[classify(invalid_input)]
    GdalSourceDoesNotSupportQueryingOtherBandsThanTheFirstOneYet,

    #[snafu(display("Raster band names must be unique. Found {duplicate_key} more than once.",))]
    #[classify(invalid_input)]
    RasterBandNamesMustBeUnique { duplicate_key: String },
    #[snafu(display("Raster band names must not be empty"))]
    #[classify(invalid_input)]
    RasterBandNameMustNotBeEmpty,
    #[snafu(display("Raster band names must not be longer than 256 bytes"))]
    #[classify(invalid_input)]
    RasterBandNameTooLong,

    #[classify(invalid_input)]
    AtLeastOneRasterBandDescriptorRequired,

    #[snafu(display("Band {band_idx} does not exist."))]
    #[classify(invalid_input)]
    BandDoesNotExist { band_idx: u32 },
    #[snafu(display(
        "The GeoTIFF band order {band_order:?} must contain each band of the band selection {band_selection:?} exactly once."
    ))]
    #[classify(invalid_input)]
    GeoTiffBandOrderMustMatchBandSelection {
        band_order: Vec<u32>,
        band_selection: Vec<u32>,
    },
    #[snafu(display("MachineLearning error: {}", source))]
    #[classify(
        label,
        recover(crate::machine_learning::MachineLearningError),
        fallback(internal)
    )]
    MachineLearning {
        // TODO: make `source: MachineLearningError`, once pro features is removed
        source: Box<dyn ErrorSource>,
    },
    #[snafu(display("MustNotHappen: {message}, this is a bug"))]
    #[classify(internal)]
    MustNotHappen { message: String },

    #[classify(internal)]
    ReprojectionFailed,

    #[snafu(display("PostgresError: {}", source))]
    #[classify(internal)]
    Postgres { source: tokio_postgres::Error },

    #[snafu(display("Bb8PostgresError: {}", source))]
    #[classify(with = bb8_classification)]
    Bb8Postgres {
        source: bb8::RunError<tokio_postgres::Error>,
    },
    #[snafu(context(false), display("BandNeighborhoodAggregate: {source}"))]
    #[classify(label)]
    BandNeighborhoodAggregate {
        source: BandNeighborhoodAggregateError,
    },
    #[snafu(display("Error during processing graph optimization: {source}"))]
    #[classify(wrapping)]
    Optimization { source: OptimizationError },

    #[snafu(display(
        "Footprint query needs {searches} catalog searches, the limit is {limit}. Query a smaller area or time range."
    ))]
    #[classify(invalid_input)]
    FootprintQueryTooLarge { searches: usize, limit: usize },

    #[snafu(display("Error in the SimpleRasterStacker: {source}"))]
    #[classify(label)]
    SimpleRasterStacker { source: SimpleRasterStackerError },
}

/// Recovers the classification of a boxed source (`Box<dyn Error + Send + Sync>`) of an [`Error`],
/// which holds foreign errors as well as classified ones. These are the error types that are
/// boxed into such a field:
/// - the operators' own errors: [`Error`], also shared as `Arc<Error>`,
///   [`CacheError`](crate::cache::error::CacheError) and
///   [`GdalProcessPoolError`](crate::source::GdalProcessPoolError),
/// - errors of higher crates, boxed with [`ClassifiedBox::boxed`].
///
/// `None` for foreign errors, e.g. of the database, of the pool, IO, task joins or plain strings.
fn recover_boxed_source<'e>(
    source: &'e (dyn std::error::Error + 'static),
) -> Option<&'e dyn ClassifiedError> {
    recover_classified::<Error>(source)
        .or_else(|| {
            source
                .downcast_ref::<std::sync::Arc<Error>>()
                .map(|error| error.as_ref() as &dyn ClassifiedError)
        })
        .or_else(|| recover_classified::<crate::cache::error::CacheError>(source))
        .or_else(|| recover_classified::<crate::source::GdalProcessPoolError>(source))
        .or_else(|| recover_classified::<ClassifiedBox>(source))
}

/// The classification of a boxed source (`Box<dyn Error + Send + Sync>`) of an [`Error`]:
/// the classification of the recovered classified error (see [`recover_boxed_source`]), that of
/// a database pool error like [`Error::Bb8Postgres`], and an internal error otherwise.
#[allow(
    clippy::borrowed_box,
    reason = "`#[classify(with = ...)]` passes the boxed field by reference"
)]
fn boxed_source_classification(
    source: &Box<dyn std::error::Error + Send + Sync>,
) -> ErrorLevel<'_> {
    if let Some(pool_error) = source.downcast_ref::<bb8::RunError<tokio_postgres::Error>>() {
        return bb8_classification(pool_error);
    }
    ErrorLevel::wrapping_recovered(
        recover_boxed_source(source.as_ref()),
        Classification::internal(),
    )
}

/// The classification of a failure to get a database connection from the pool: only a timeout of
/// the pool is transient.
fn bb8_classification(source: &bb8::RunError<tokio_postgres::Error>) -> ErrorLevel<'static> {
    match source {
        bb8::RunError::User(_) => Classification::internal().into(),
        bb8::RunError::TimedOut => Classification::internal().transient().into(),
    }
}

impl From<crate::mock::MockRasterSourceError> for Error {
    fn from(source: crate::mock::MockRasterSourceError) -> Self {
        Error::MockRasterSource { source }
    }
}

/// The error requires to be `Send`.
/// This inner modules tries to enforce this.
mod requirements {
    use super::*;

    #[allow(dead_code)]
    trait RequiresSend: Send {}

    impl RequiresSend for Error {}
}

impl From<gdal::errors::GdalError> for Error {
    fn from(gdal_error: gdal::errors::GdalError) -> Self {
        Self::Gdal { source: gdal_error }
    }
}

impl From<std::io::Error> for Error {
    fn from(io_error: std::io::Error) -> Self {
        Self::Io { source: io_error }
    }
}

impl From<serde_json::Error> for Error {
    fn from(serde_json_error: serde_json::Error) -> Self {
        Self::SerdeJson {
            source: serde_json_error,
        }
    }
}

impl From<arrow::error::ArrowError> for Error {
    fn from(source: arrow::error::ArrowError) -> Self {
        Error::Arrow { source }
    }
}

impl From<crate::util::statistics::StatisticsError> for Error {
    fn from(source: StatisticsError) -> Self {
        Error::Statistics { source }
    }
}

impl From<typed_floats::InvalidNumber> for Error {
    fn from(source: typed_floats::InvalidNumber) -> Self {
        Error::InvalidNumber { source }
    }
}

impl From<crate::cache::error::CacheError> for Error {
    fn from(source: crate::cache::error::CacheError) -> Self {
        Error::Cache { source }
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    use crate::processing::RasterExpressionError;
    use crate::source::gdal_worker_process::process_common::{
        IpcProcessError, IpcProcessGdalErrorKind,
    };
    use crate::source::{GdalSourceError, MultiBandGdalSourceError};
    use geoengine_error::{ErrorKind, ErrorReport, Visibility};
    use geoengine_expression::error::{ExpressionParserError, ExpressionSemanticError};

    #[test]
    fn it_classifies_unknown_dataset_names_as_not_found() {
        let error = Error::UnknownDatasetName {
            name: NamedData::with_system_name("ndvi"),
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["Dataset name 'ndvi' does not exist or is not accessible"]
        );
    }

    #[test]
    fn it_delegates_expression_parse_errors_and_keeps_them_public() {
        let parser_error: ExpressionParserError =
            ExpressionSemanticError::EmptyExpressionName.into_definition_parser_error();
        let parser_message = parser_error.to_string();
        let error = Error::ExpressionOperator {
            source: RasterExpressionError::Parser {
                source: parser_error,
            },
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            ErrorReport::public(&error).messages(),
            [parser_message.as_str()],
            "the labels of the expression operator and of the parser are left out"
        );
        assert_eq!(
            ErrorReport::new(&error).messages(),
            [
                "Expression error",
                "Cannot parse expression",
                parser_message.as_str()
            ],
            "the log keeps the labels"
        );
    }

    #[test]
    fn it_classifies_a_pool_timeout_as_transient() {
        let error = Error::Bb8Postgres {
            source: bb8::RunError::TimedOut,
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
        assert_eq!(error.visibility(), Visibility::Internal);
    }

    #[test]
    fn it_classifies_rate_limited_gdal_reads_as_transient_external_errors_without_details() {
        let error = Error::MultiBandGdalSource {
            source: MultiBandGdalSourceError::IpcProcessError {
                source: IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::RateLimited,
                    details: "HTTP response code: 429 for https://example.com/a.tif?token=secret"
                        .to_string(),
                },
            },
        };

        assert_eq!(error.kind(), ErrorKind::External);
        assert!(error.is_transient());
        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_does_not_retry_missing_files() {
        let error = Error::GdalSource {
            source: GdalSourceError::IpcProcessError {
                source: IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::FileNotFound,
                    details: "/data/raster.tif: No such file or directory".to_string(),
                },
            },
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(!error.is_transient());
    }

    #[test]
    fn it_classifies_a_boxed_pool_timeout_as_transient() {
        // as `services` boxes a failed `conn_pool.get()` into `MetaData`
        let error = Error::MetaData {
            source: Box::new(bb8::RunError::<tokio_postgres::Error>::TimedOut),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
        assert!(error.classified_source().is_none());
    }

    #[test]
    fn it_ends_the_classified_chain_at_opaque_sources() {
        let error = Error::MetaData {
            source: Box::new(std::io::Error::other("connection reset")),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.classified_source().is_none());
        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_recovers_boxed_sources_of_our_own_error_types() {
        let error = Error::CannotResolveDatasetName {
            name: NamedData::with_system_name("ndvi"),
            source: Box::new(Error::UnknownDatasetName {
                name: NamedData::with_system_name("ndvi"),
            }),
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(error.classified_source().is_some());
    }

    #[test]
    fn it_recovers_the_cache_error_behind_a_cache_result() {
        // as `wrap_result_stream` of the cache operator boxes it
        let cache_error: Result<(), crate::cache::error::CacheError> =
            Err(crate::cache::error::CacheError::CouldNotFilterResults);
        let error = cache_error
            .map_err(|source| Error::CacheCantProduceResult {
                source: source.into(),
            })
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(!error.is_transient());
        assert_eq!(
            error.classified_source().map(ToString::to_string),
            Some(crate::cache::error::CacheError::CouldNotFilterResults.to_string())
        );
    }

    #[test]
    fn it_classifies_an_invalid_type_behind_meta_data_as_invalid_input() {
        // as `services` boxes it when a dataset has meta data of another type
        let error = Error::MetaData {
            source: Box::new(Error::InvalidType {
                expected: "OgrMetaData".to_string(),
                found: "GdalMetaDataRegular".to_string(),
            }),
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert!(error.classified_source().is_some());
    }

    #[test]
    fn it_recovers_shared_errors_behind_a_failed_processor_query() {
        let error = Error::QueryingProcessorFailed {
            source: Box::new(std::sync::Arc::new(Error::UnknownDatasetName {
                name: NamedData::with_system_name("ndvi"),
            })),
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
    }

    #[test]
    fn it_keeps_a_cancelled_query_cancelled_below_a_png_chunk() {
        let error =
            crate::util::raster_stream_to_png::PngCreationError::QueryDidNotProduceNextChunk {
                source: Box::new(Error::QueryCanceled),
            };

        assert_eq!(error.kind(), ErrorKind::Cancelled);
        assert!(!error.is_transient());
    }
}
