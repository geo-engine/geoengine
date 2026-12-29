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
    classified_error, recover_classified,
};
use itertools::join;
use std::ops::Range;
use std::path::PathBuf;
use strum::IntoStaticStr;

#[classified_error]
#[derive(IntoStaticStr)]
pub enum Error {
    /// The error of an operator of a processing graph, with the operator, its path and the
    /// phase in which it failed: only the innermost operator in which the error occurred adds
    /// it (see [`Error::in_operator`]).
    ///
    /// Its text says where the error occurred, not what happened, so it is a label: API
    /// responses carry the operator as a member of their own (`operator`) and start with the
    /// error itself, while the log keeps the text.
    #[error(label, "{context}")]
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
    #[error(label, "Error of the execution context outside of the operators")]
    ExecutionContextFailed { source: Box<Error> },

    #[error(internal)]
    UnsupportedRasterValue,

    #[error(internal)]
    InvalidMeteosatSatellite,

    #[error(internal)]
    InvalidUTCTimestamp,

    #[error(invalid_input, "InvalidChannel Error (requested channel: {})", channel)]
    InvalidChannel { channel: usize },

    #[error(
        invalid_input,
        "InvalidMeasurement Error; expected {}, found: {}",
        expected,
        found
    )]
    InvalidMeasurement { expected: String, found: String },

    #[error(internal, "CsvSource Error: {}", source)]
    CsvSourceReader { source: csv::Error },

    #[error(internal, "CsvSource Error: {}", details)]
    CsvSource { details: String },

    #[error(transparent)]
    DataType {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal)]
    QueryProcessor,

    #[error(
        invalid_input,
        "InvalidSpatialReferenceError: expected \"{}\" found \"{}\"",
        expected,
        found
    )]
    InvalidSpatialReference {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
    },

    #[error(invalid_input)]
    AllSourcesMustHaveSameSpatialReference,

    #[error(invalid_input, "InvalidOperatorSpec: {}", reason)]
    InvalidOperatorSpec { reason: String },

    // TODO: use something more general than `Range`, e.g. `dyn RangeBounds` that can, however not be made into an object
    #[error(
        invalid_input,
        "InvalidNumberOfRasterInputsError: expected \"[{} .. {}]\" found \"{}\"",
        expected.start,
        expected.end,
        found
    )]
    InvalidNumberOfRasterInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[error(
        invalid_input,
        "InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"",
        expected.start,
        expected.end,
        found
    )]
    InvalidNumberOfVectorInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[error(
        invalid_input,
        "InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"",
        expected.start,
        expected.end,
        found
    )]
    InvalidNumberOfInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[error(invalid_input, "Column {} does not exist", column)]
    ColumnDoesNotExist { column: String },

    #[error(internal, "GdalError: {}", source)]
    Gdal { source: gdal::errors::GdalError },

    #[error(internal, "IOError: {}", source)]
    Io { source: std::io::Error },

    #[error(internal, "SerdeJsonError: {}", source)]
    SerdeJson { source: serde_json::Error },

    #[error(invalid_input)]
    InvalidExpression,

    #[error(
        invalid_input,
        "The expression operator only supports inputs with up to 8 bands. Found {found} bands."
    )]
    InvalidNumberOfExpressionInputBands { found: usize },
    #[error(invalid_input)]
    InvalidNumberOfRasterStackerInputs,

    #[error(invalid_input)]
    InvalidNoDataValueValueForOutputDataType,

    #[error(invalid_input, "Invalid type: expected {} found {}", expected, found)]
    InvalidType { expected: String, found: String },

    #[error(
        invalid_input,
        "Invalid operator type: expected {} found {}",
        expected,
        found
    )]
    InvalidOperatorType { expected: String, found: String },

    #[error(
        invalid_input,
        "Invalid vector type: expected {} found {}",
        expected,
        found
    )]
    InvalidVectorType { expected: String, found: String },

    #[error(invalid_input, internal_message, "Invalid number: {}", source)]
    InvalidNumber { source: typed_floats::InvalidNumber },

    #[error(invalid_input, "Column types do not match: {:?} - {:?}", left, right)]
    ColumnTypeMismatch {
        left: FeatureDataType,
        right: FeatureDataType,
    },

    #[error(not_found, internal_message, "Dataset '{name}' is unknown: {source}")]
    UnknownDataset {
        name: String,
        source: std::io::Error,
    },

    #[error(
        not_found,
        "Dataset with name '{name}' does not exist or is not accessible"
    )]
    UnknownDatasetName { name: NamedData },

    #[error(wrapping, "Cannot resolve dataset name '{name}': {source}")]
    CannotResolveDatasetName {
        name: NamedData,
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[error(internal, "Dataset spec '{name}' is invalid: {source}")]
    InvalidDatasetSpec {
        name: String,
        source: serde_json::Error,
    },

    #[error(not_found)]
    UnknownMlModelName { name: MlModelName },

    #[error(wrapping)]
    CannotResolveMlModelName {
        name: MlModelName,
        source: Box<dyn ClassifiedErrorSource>,
    },
    #[error(wrapping)]
    LoadingMlMetadataFailed {
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[error(invalid_input)]
    TimeIntervalColumnNameMissing,

    #[error(invalid_input)]
    TimeIntervalDurationMissing,

    #[error(
        internal,
        embedding,
        recover(geoengine_datatypes::primitives::DateTimeError),
        "Unable to parse time: {source}"
    )]
    TimeParse { source: Box<dyn ErrorSource> },

    #[error(internal)]
    TimeInstanceNotDisplayable,

    #[error(invalid_input, "Time string placeholder '{name}' is invalid")]
    InvalidTimeStringPlaceholder { name: String },

    #[error(with = boxed_source_classification, "Problem with dataset metadata")]
    DatasetMetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error(internal)]
    Arrow { source: arrow::error::ArrowError },

    #[error(
        internal,
        "Dataset '{data}' has no overview level {overview_level}, but it declares the levels 2 to {max_overview_level}"
    )]
    OverviewLevelNotAvailable {
        data: String,
        overview_level: u32,
        max_overview_level: u32,
    },

    #[error(not_found, "There is no data with id '{id:?}'")]
    NoDataWithGivenId { id: DataId },

    #[error(internal)]
    RasterRootPathNotConfigured, // TODO: remove when GdalSource uses LoadingInfo

    #[error(invalid_input)]
    InvalidDataId,
    #[error(invalid_input)]
    InvalidMetaDataType,
    #[error(not_found)]
    UnknownDataId,
    #[error(invalid_input)]
    DataIdTypeMissMatch,

    #[error(not_found, "The dataset does not exist or is not accessible")]
    UnknownDatasetId,

    // Error during loading of meta data. The source error typically comes from the services crate
    #[error(with = boxed_source_classification, "Could not load meta data: {}", source)]
    MetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: this error should not be propagated to user
    #[error(internal, "Could not open gdal dataset for file path {:?}", file_path)]
    CouldNotOpenGdalDataset { file_path: String },

    #[error(internal)]
    FilePathNotRepresentableAsString,

    #[error(transparent)]
    SpawnedTask {
        source: crate::util::SpawnedTaskError,
    },

    #[error(invalid_input)]
    OgrSourceColumnsSpecMissing,

    #[error(invalid_input)]
    EmptyInput,

    #[error(internal)]
    OgrFieldValueIsNotDateTime,
    #[error(internal)]
    OgrFieldValueIsNotString,
    #[error(internal)]
    OgrFieldValueIsNotValidForTimestamp,
    #[error(internal, "Expected {expected} but got the value {field_value:?}")]
    OgrColumnFieldTypeMismatch {
        expected: String,
        field_value: gdal::vector::FieldValue,
    },

    #[error(internal)]
    FeatureDataValueMustNotBeNull,
    #[error(internal)]
    InvalidFeatureDataType,
    #[error(invalid_input)]
    InvalidRasterDataType,

    #[error(internal, "No candidate source resolutions were produced.")]
    NoSourceResolution,

    #[error(invalid_input)]
    WindowSizeMustNotBeZero,

    #[error(internal)]
    NotYetImplemented,

    #[error(
        invalid_input,
        "Warp supports the downsampling method `mode` only for integer inputs, not for {data_type:?}"
    )]
    WarpModeRequiresIntegerInput {
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    #[error(
        invalid_input,
        "Warp with the downsampling method `mode` could keep up to {estimated_mb} MB per output \
         tile for a footprint of {footprint_pixels} {data_type:?} input pixels per output pixel, more \
         than the limit of {budget_mb} MB (`[query_context] warp_mode_max_memory_per_tile_mb`). Add \
         overviews to the input or choose a finer output resolution."
    )]
    WarpModeExceedsMemoryBudget {
        estimated_mb: u64,
        budget_mb: u64,
        footprint_pixels: u64,
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    #[error(invalid_input)]
    TemporalRasterAggregationLastValidRequiresNoData,
    #[error(invalid_input)]
    TemporalRasterAggregationFirstValidRequiresNoData,
    #[error(invalid_input)]
    TemporalRasterAggregationMeanRequiresNoData,

    #[error(internal)]
    NoSpatialBoundsAvailable,

    #[error(internal)]
    ChannelSend,
    #[error(with = boxed_source_classification, "LoadingInfoError: {}", source)]
    LoadingInfo {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error(wrapping, "CreatingProcessorFailed: {}", source)]
    CreatingProcessorFailed {
        source: Box<dyn ClassifiedErrorSource>,
    },

    #[error(internal)]
    NotImplemented,

    #[error(invalid_input, "Exceeded the tile limit {limit}")]
    TileLimitExceeded { limit: usize },

    #[error(invalid_input)]
    FeatureDataNotAggregatable,

    #[error(internal)]
    FeatureDataLengthMismatch,

    #[error(internal)]
    OgrSqlQuery,

    #[error(internal)]
    GdalRasterDataTypeNotSupported,

    #[error(internal)]
    DynamicGdalSourceSpecHasEmptyTimePlaceholders,

    #[error(
        invalid_input,
        "Input `{}` must be greater than zero at `{}`",
        name,
        scope
    )]
    InputMustBeGreaterThanZero {
        scope: &'static str,
        name: &'static str,
    },

    #[error(invalid_input)]
    DuplicateOutputColumns,

    #[error(invalid_input, "Column name conflict: {} already exists", name)]
    ColumnNameConflict { name: String },

    #[error(invalid_input, "Input column `{:}` is missing", name)]
    MissingInputColumn { name: String },

    #[error(
        internal,
        "Raster data sets with a different origin than upper left are currently not supported"
    )]
    GeoTransformOrigin,

    #[error(label, "Statistics error: {}", source)]
    Statistics {
        source: crate::util::statistics::StatisticsError,
    },

    #[error(label, no_context, "Expression error: {source}")]
    ExpressionOperator {
        source: crate::processing::RasterExpressionError,
    },

    #[error(label, no_context, "VectorExpression error: {}", source)]
    VectorExpressionOperator {
        source: crate::processing::VectorExpressionError,
    },

    #[error(label, no_context, "TimeProjection error: {source}")]
    TimeProjectionOperator {
        source: crate::processing::TimeProjectionError,
    },
    #[error(label, no_context, "BandFilter error: {source}")]
    BandFilterOperator {
        source: crate::processing::BandFilterError,
    },
    #[error(label, "MockRasterSource error: {}", source)]
    MockRasterSource {
        source: crate::mock::MockRasterSourceError,
    },
    #[error(label, no_context, "Interpolation error: {source}")]
    InterpolationOperator {
        source: crate::processing::InterpolationError,
    },
    #[error(label, no_context)]
    DownsampleOperator {
        source: crate::processing::DownsamplingError,
    },
    #[error(label, no_context, "TimeShift error: {source}")]
    TimeShift {
        source: crate::processing::TimeShiftError,
    },

    #[error(internal)]
    AlphaBandAsMaskNotAllowed,

    #[error(invalid_input)]
    SpatialReferenceMustNotBeUnreferenced,

    #[error(label, no_context, "RasterKernel error: {source}")]
    RasterKernel {
        source: crate::processing::NeighborhoodAggregateError,
    },

    #[error(label, no_context, "GdalSource error: {source}")]
    GdalSource {
        source: crate::source::GdalSourceError,
    },

    #[error(label, no_context, "MultiBandGdalSource error: {source}")]
    MultiBandGdalSource {
        source: crate::source::MultiBandGdalSourceError,
    },

    #[error(cancelled)]
    QueryCanceled,

    #[error(internal)]
    AbortTriggerAlreadyUsed,

    #[error(
        invalid_input,
        internal_message,
        "The sub path '{}' escapes the base path '{}'",
        sub_path.display(),
        base.display()
    )]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[error(internal, "Invalid data provider configuration: {reason}")]
    InvalidDataProviderConfig { reason: String },

    #[error(label, no_context, "PieChart error: {}", source)]
    PieChart { source: crate::plot::PieChartError },

    #[error(
        invalid_input,
        "InvalidNumberOfTimeStepsError: expected \"{}\" found \"{}\"",
        expected,
        found
    )]
    InvalidNumberOfTimeSteps { expected: usize, found: usize },

    #[error(with = boxed_source_classification)]
    QueryingProcessorFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: wrap this somehow, because it's pro
    #[error(permission_denied)]
    PermissionDenied,

    #[error(label, no_context, "LineSimplification error: {}", source)]
    LineSimplification {
        source: crate::processing::LineSimplificationError,
    },

    #[error(label, no_context, "PngCreation error: {source}")]
    PngCreation {
        source: crate::util::raster_stream_to_png::PngCreationError,
    },

    #[error(
        with = boxed_source_classification,
        no_context,
        "Cache can't produce the promissed result error: {source}"
    )]
    CacheCantProduceResult {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error(label, "Cache error: {source}")]
    Cache {
        source: crate::cache::error::CacheError,
    },

    #[error(invalid_input, "RasterResults are incompatible error: {a:?} vs {b:?}")]
    CantMergeSpatialGridDescriptor {
        a: SpatialGridDescriptor,
        b: SpatialGridDescriptor,
    },

    #[error(
        internal,
        "Input stream {stream_index} is not temporally aligned. Expected {expected:?}, found {found:?}."
    )]
    InputStreamsMustBeTemporallyAligned {
        stream_index: usize,
        expected: TimeInterval,
        found: TimeInterval,
    },

    #[error(internal)]
    AtLeastOneStreamRequired,

    #[error(
        invalid_input,
        "Operation {operation:?} does not support queries with multiple bands."
    )]
    OperationDoesNotSupportMultiBandQueriesYet { operation: &'static str },

    #[error(
        invalid_input,
        "Invalid band count. Expected {}, found {}",
        expected,
        found
    )]
    InvalidBandCount { expected: u32, found: u32 },

    #[error(
        invalid_input,
        "The raster inputs must have the same spatial reference and datatype, but they have the SRS's [{}] and datatypes {:?}.",
        join(spatial_references, ", "),
        datatypes
    )]
    RasterInputsMustHaveSameSpatialReferenceAndDatatype {
        datatypes: Vec<RasterDataType>,
        spatial_references: Vec<SpatialReferenceOption>,
    },

    #[error(invalid_input)]
    GdalSourceDoesNotSupportQueryingOtherBandsThanTheFirstOneYet,

    #[error(
        invalid_input,
        "Raster band names must be unique. Found {duplicate_key} more than once."
    )]
    RasterBandNamesMustBeUnique { duplicate_key: String },
    #[error(invalid_input, "Raster band names must not be empty")]
    RasterBandNameMustNotBeEmpty,
    #[error(invalid_input, "Raster band names must not be longer than 256 bytes")]
    RasterBandNameTooLong,

    #[error(invalid_input)]
    AtLeastOneRasterBandDescriptorRequired,

    #[error(invalid_input, "Band {band_idx} does not exist.")]
    BandDoesNotExist { band_idx: u32 },
    #[error(
        invalid_input,
        "The GeoTIFF band order {band_order:?} must contain each band of the band selection {band_selection:?} exactly once."
    )]
    GeoTiffBandOrderMustMatchBandSelection {
        band_order: Vec<u32>,
        band_selection: Vec<u32>,
    },
    #[error(
        label,
        recover(crate::machine_learning::MachineLearningError),
        fallback(internal),
        "MachineLearning error: {}",
        source
    )]
    MachineLearning {
        // TODO: make `source: MachineLearningError`, once pro features is removed
        source: Box<dyn ErrorSource>,
    },
    #[error(internal, "MustNotHappen: {message}, this is a bug")]
    MustNotHappen { message: String },

    #[error(internal)]
    ReprojectionFailed,

    #[error(internal, "PostgresError: {}", source)]
    Postgres { source: tokio_postgres::Error },

    #[error(with = bb8_classification, "Bb8PostgresError: {}", source)]
    Bb8Postgres {
        source: bb8::RunError<tokio_postgres::Error>,
    },
    #[error(label, no_context, "BandNeighborhoodAggregate: {source}")]
    BandNeighborhoodAggregate {
        source: BandNeighborhoodAggregateError,
    },
    #[error(wrapping, "Error during processing graph optimization: {source}")]
    Optimization { source: OptimizationError },

    #[error(
        invalid_input,
        "Footprint query needs {searches} catalog searches, the limit is {limit}. Query a smaller area or time range."
    )]
    FootprintQueryTooLarge { searches: usize, limit: usize },

    #[error(label, "Error in the SimpleRasterStacker: {source}")]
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
#[expect(
    clippy::borrowed_box,
    reason = "`with = ...` in `#[error(...)]` passes the boxed field by reference"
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

    #[expect(dead_code, reason = "only checks the bound at compile time")]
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
            ["Dataset with name 'ndvi' does not exist or is not accessible"]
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
