use crate::adapters::SimpleRasterStackerError;
use crate::engine::SpatialGridDescriptor;
use crate::optimization::OptimizationError;
use crate::processing::BandNeighborhoodAggregateError;
use crate::util::statistics::StatisticsError;
use bb8_postgres::bb8;
use geoengine_datatypes::dataset::{DataId, NamedData};
use geoengine_datatypes::error::ErrorSource;
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_datatypes::primitives::{Coordinate2D, FeatureDataType, TimeInterval};
use geoengine_datatypes::raster::{RasterDataType, SpatialGridDefinition, TileOverlap, TileSize};
use geoengine_datatypes::spatial_reference::SpatialReferenceOption;
use itertools::join;
use snafu::prelude::*;
use std::ops::Range;
use std::path::PathBuf;
use strum::IntoStaticStr;

#[derive(Debug, Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum Error {
    UnsupportedRasterValue,

    InvalidMeteosatSatellite,

    InvalidUTCTimestamp,

    #[snafu(display("InvalidChannel Error (requested channel: {})", channel))]
    InvalidChannel {
        channel: usize,
    },

    #[snafu(display("InvalidMeasurement Error; expected {}, found: {}", expected, found))]
    InvalidMeasurement {
        expected: String,
        found: String,
    },

    #[snafu(display("CsvSource Error: {}", source))]
    CsvSourceReader {
        source: csv::Error,
    },

    #[snafu(display("CsvSource Error: {}", details))]
    CsvSource {
        details: String,
    },

    #[snafu(transparent)]
    DataType {
        source: geoengine_datatypes::error::Error,
    },
    QueryProcessor,

    #[snafu(display(
        "InvalidSpatialReferenceError: expected \"{}\" found \"{}\"",
        expected,
        found
    ))]
    InvalidSpatialReference {
        expected: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
        found: geoengine_datatypes::spatial_reference::SpatialReferenceOption,
    },

    AllSourcesMustHaveSameSpatialReference,

    #[snafu(display("InvalidOperatorSpec: {}", reason))]
    InvalidOperatorSpec {
        reason: String,
    },

    // TODO: use something more general than `Range`, e.g. `dyn RangeBounds` that can, however not be made into an object
    #[snafu(display("InvalidNumberOfRasterInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    InvalidNumberOfRasterInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    InvalidNumberOfVectorInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("InvalidNumberOfVectorInputsError: expected \"[{} .. {}]\" found \"{}\"", expected.start, expected.end, found))]
    InvalidNumberOfInputs {
        expected: Range<usize>,
        found: usize,
    },

    #[snafu(display("Column {} does not exist", column))]
    ColumnDoesNotExist {
        column: String,
    },

    #[snafu(display("GdalError: {}", source))]
    Gdal {
        source: gdal::errors::GdalError,
    },

    #[snafu(display("IOError: {}", source))]
    Io {
        source: std::io::Error,
    },

    #[snafu(display("SerdeJsonError: {}", source))]
    SerdeJson {
        source: serde_json::Error,
    },

    InvalidExpression,

    #[snafu(display(
        "The expression operator only supports inputs with up to 8 bands. Found {found} bands.",
    ))]
    InvalidNumberOfExpressionInputBands {
        found: usize,
    },
    InvalidNumberOfRasterStackerInputs,

    InvalidNoDataValueValueForOutputDataType,

    #[snafu(display("Invalid type: expected {} found {}", expected, found))]
    InvalidType {
        expected: String,
        found: String,
    },

    #[snafu(display("Invalid operator type: expected {} found {}", expected, found))]
    InvalidOperatorType {
        expected: String,
        found: String,
    },

    #[snafu(display("Invalid vector type: expected {} found {}", expected, found))]
    InvalidVectorType {
        expected: String,
        found: String,
    },

    #[snafu(display("Invalid number: {}", source))]
    InvalidNumber {
        source: typed_floats::InvalidNumber,
    },

    #[snafu(display("Column types do not match: {:?} - {:?}", left, right))]
    ColumnTypeMismatch {
        left: FeatureDataType,
        right: FeatureDataType,
    },

    #[snafu(display("Dataset '{name}' is unknown: {source}"))]
    UnknownDataset {
        name: String,
        source: std::io::Error,
    },

    #[snafu(display("Dataset name '{name}' does not exist"))]
    UnknownDatasetName {
        name: NamedData,
    },

    #[snafu(display("Cannot resolve dataset name '{name}': {source}"))]
    CannotResolveDatasetName {
        name: NamedData,
        source: Box<dyn ErrorSource>,
    },

    #[snafu(display("Dataset spec '{name}' is invalid: {source}"))]
    InvalidDatasetSpec {
        name: String,
        source: serde_json::Error,
    },

    UnknownMlModelName {
        name: MlModelName,
    },

    CannotResolveMlModelName {
        name: MlModelName,
        source: Box<dyn ErrorSource>,
    },
    LoadingMlMetadataFailed {
        source: Box<dyn ErrorSource>,
    },

    TimeIntervalColumnNameMissing,

    TimeIntervalDurationMissing,

    #[snafu(display("Unable to parse time: {source}"))]
    TimeParse {
        source: Box<dyn ErrorSource>,
    },

    TimeInstanceNotDisplayable,

    #[snafu(display("Time string placeholder '{name}' is invalid"))]
    InvalidTimeStringPlaceholder {
        name: String,
    },

    #[snafu(display("Problem with dataset metadata"))]
    DatasetMetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    Arrow {
        source: arrow::error::ArrowError,
    },

    #[snafu(display(
        "Dataset '{data}' has no overview level {overview_level}, but it declares the levels 2 to {max_overview_level}"
    ))]
    OverviewLevelNotAvailable {
        data: String,
        overview_level: u32,
        max_overview_level: u32,
    },

    #[snafu(display("There is no data with id '{id:?}'"))]
    NoDataWithGivenId {
        id: DataId,
    },

    RasterRootPathNotConfigured, // TODO: remove when GdalSource uses LoadingInfo

    InvalidDataId,
    InvalidMetaDataType,
    UnknownDataId,
    DataIdTypeMissMatch,

    UnknownDatasetId,

    // Error during loading of meta data. The source error typically comes from the services crate
    #[snafu(display("Could not load meta data: {}", source))]
    MetaData {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: this error should not be propagated to user
    #[snafu(display("Could not open gdal dataset for file path {:?}", file_path))]
    CouldNotOpenGdalDataset {
        file_path: String,
    },

    FilePathNotRepresentableAsString,

    #[snafu(display("Error when joining task"))]
    TokioJoin {
        source: tokio::task::JoinError,
    },

    OgrSourceColumnsSpecMissing,

    EmptyInput,

    OgrFieldValueIsNotDateTime,
    OgrFieldValueIsNotString,
    OgrFieldValueIsNotValidForTimestamp,
    #[snafu(display("Expected {expected} but got the value {field_value:?}"))]
    OgrColumnFieldTypeMismatch {
        expected: String,
        field_value: gdal::vector::FieldValue,
    },

    FeatureDataValueMustNotBeNull,
    InvalidFeatureDataType,
    InvalidRasterDataType,

    #[snafu(display("No candidate source resolutions were produced."))]
    NoSourceResolution,

    WindowSizeMustNotBeZero,

    NotYetImplemented,

    #[snafu(display(
        "Warp supports the downsampling method `mode` only for integer inputs, not for {data_type:?}"
    ))]
    WarpModeRequiresIntegerInput {
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    #[snafu(display(
        "Warp with the downsampling method `mode` could keep up to {estimated_mb} MB per output \
         tile for a footprint of {footprint_pixels} {data_type:?} input pixels per output pixel, more \
         than the limit of {budget_mb} MB (`[query_context] warp_mode_max_memory_per_tile_mb`). Add \
         overviews to the input or choose a finer output resolution."
    ))]
    WarpModeExceedsMemoryBudget {
        estimated_mb: u64,
        budget_mb: u64,
        footprint_pixels: u64,
        data_type: geoengine_datatypes::raster::RasterDataType,
    },

    TemporalRasterAggregationLastValidRequiresNoData,
    TemporalRasterAggregationFirstValidRequiresNoData,
    TemporalRasterAggregationMeanRequiresNoData,

    NoSpatialBoundsAvailable,

    ChannelSend,
    #[snafu(display("LoadingInfoError: {}", source))]
    LoadingInfo {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("CreatingProcessorFailed: {}", source))]
    CreatingProcessorFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    NotImplemented,

    #[snafu(display("Exceeded the tile limit {limit}"))]
    TileLimitExceeded {
        limit: usize,
    },

    FeatureDataNotAggregatable,

    FeatureDataLengthMismatch,

    OgrSqlQuery,

    GdalRasterDataTypeNotSupported,

    DynamicGdalSourceSpecHasEmptyTimePlaceholders,

    #[snafu(display("Input `{}` must be greater than zero at `{}`", name, scope))]
    InputMustBeGreaterThanZero {
        scope: &'static str,
        name: &'static str,
    },

    DuplicateOutputColumns,

    #[snafu(display("Column name conflict: {} already exists", name))]
    ColumnNameConflict {
        name: String,
    },

    #[snafu(display("Input column `{:}` is missing", name))]
    MissingInputColumn {
        name: String,
    },

    #[snafu(display(
        "Raster data sets with a different origin than upper left are currently not supported"
    ))]
    GeoTransformOrigin,

    #[snafu(display("Statistics error: {}", source))]
    Statistics {
        source: crate::util::statistics::StatisticsError,
    },

    #[snafu(display("Expression error: {source}"), context(false))]
    ExpressionOperator {
        source: crate::processing::RasterExpressionError,
    },

    #[snafu(context(false), display("VectorExpression error: {}", source))]
    VectorExpressionOperator {
        source: crate::processing::VectorExpressionError,
    },

    #[snafu(display("TimeProjection error: {source}"), context(false))]
    TimeProjectionOperator {
        source: crate::processing::TimeProjectionError,
    },
    #[snafu(display("BandFilter error: {source}"), context(false))]
    BandFilterOperator {
        source: crate::processing::BandFilterError,
    },
    #[snafu(display("MockRasterSource error: {}", source))]
    MockRasterSource {
        source: crate::mock::MockRasterSourceError,
    },
    #[snafu(display("Interpolation error: {source}"), context(false))]
    InterpolationOperator {
        source: crate::processing::InterpolationError,
    },
    #[snafu(context(false))]
    DownsampleOperator {
        source: crate::processing::DownsamplingError,
    },
    #[snafu(display("TimeShift error: {source}"), context(false))]
    TimeShift {
        source: crate::processing::TimeShiftError,
    },

    AlphaBandAsMaskNotAllowed,

    SpatialReferenceMustNotBeUnreferenced,

    #[snafu(display("RasterKernel error: {source}"), context(false))]
    RasterKernel {
        source: crate::processing::NeighborhoodAggregateError,
    },

    #[snafu(display("GdalSource error: {source}"), context(false))]
    GdalSource {
        source: crate::source::GdalSourceError,
    },

    #[snafu(display("MultiBandGdalSource error: {source}"), context(false))]
    MultiBandGdalSource {
        source: crate::source::MultiBandGdalSourceError,
    },

    QueryCanceled,

    AbortTriggerAlreadyUsed,

    #[snafu(display("The sub path '{}' escapes the base path '{}'", sub_path.display(), base.display()))]
    SubPathMustNotEscapeBasePath {
        base: PathBuf,
        sub_path: PathBuf,
    },

    #[snafu(display("Invalid data provider configuration: {reason}"))]
    InvalidDataProviderConfig {
        reason: String,
    },

    #[snafu(context(false), display("PieChart error: {}", source))]
    PieChart {
        source: crate::plot::PieChartError,
    },

    #[snafu(display(
        "InvalidNumberOfTimeStepsError: expected \"{}\" found \"{}\"",
        expected,
        found
    ))]
    InvalidNumberOfTimeSteps {
        expected: usize,
        found: usize,
    },

    QueryingProcessorFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    // TODO: wrap this somehow, because it's pro
    PermissionDenied,

    #[snafu(context(false))]
    #[snafu(display("LineSimplification error: {}", source))]
    LineSimplification {
        source: crate::processing::LineSimplificationError,
    },

    #[snafu(context(false), display("PngCreation error: {source}"))]
    PngCreation {
        source: crate::util::raster_stream_to_png::PngCreationError,
    },

    #[snafu(context(false))]
    #[snafu(display("Cache can't produce the promissed result error: {source}"))]
    CacheCantProduceResult {
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[snafu(display("Cache error: {source}"))]
    Cache {
        source: crate::cache::error::CacheError,
    },

    #[snafu(display("RasterResults are incompatible error: {a:?} vs {b:?}"))]
    CantMergeSpatialGridDescriptor {
        a: SpatialGridDescriptor,
        b: SpatialGridDescriptor,
    },

    #[snafu(display(
        "ReTile is blit-only: input and output grids must have equal pixel size and the output origin must be aligned to an input grid pixel edge. Input: {input:?}, origin: {origin:?}"
    ))]
    ReTileGridMismatch {
        input: SpatialGridDefinition,
        origin: Coordinate2D,
    },

    #[snafu(display(
        "The stacker requires all raster inputs to have the same pixel size and be aligned to the output grid (origin: {origin:?}). Input at index {index} is not pixel-aligned. Apply a ReTile or resampling operator before stacking."
    ))]
    RasterInputsNotReTileCompatible {
        origin: Coordinate2D,
        index: usize,
    },

    #[snafu(display(
        "All files of a dataset must use the same tile size override, found {first:?} and {other:?}"
    ))]
    InconsistentTileSizeOverride {
        first: Option<TileSize>,
        other: Option<TileSize>,
    },

    #[snafu(display(
        "Invalid tile overlap {overlap}: the halo must be strictly smaller than the core tile size on each axis."
    ))]
    InvalidOverlap {
        overlap: TileOverlap,
    },

    #[snafu(display(
        "{operator} does not support overlapping tiles. Apply a RemoveTileOverlap operator on the input first."
    ))]
    OverlappingTilesNotSupported {
        operator: &'static str,
    },

    #[snafu(display(
        "Raster inputs carry different tile overlaps: {a} vs {b}. Normalize the inputs with AddTileOverlap or RemoveTileOverlap first."
    ))]
    UnequalTileOverlap {
        a: TileOverlap,
        b: TileOverlap,
    },

    #[snafu(display(
        "Not enough tile overlap available: requested {}, but only {} is present.",
        requested,
        available
    ))]
    NotEnoughTileOverlap {
        requested: TileOverlap,
        available: TileOverlap,
    },

    #[snafu(display(
        "Input stream {stream_index} is not temporally aligned. Expected {expected:?}, found {found:?}."
    ))]
    InputStreamsMustBeTemporallyAligned {
        stream_index: usize,
        expected: TimeInterval,
        found: TimeInterval,
    },

    AtLeastOneStreamRequired,

    #[snafu(display("Operation {operation:?} does not support queries with multiple bands."))]
    OperationDoesNotSupportMultiBandQueriesYet {
        operation: &'static str,
    },

    #[snafu(display("Invalid band count. Expected {}, found {}", expected, found))]
    InvalidBandCount {
        expected: u32,
        found: u32,
    },

    #[snafu(display(
        "The raster inputs must have the same spatial reference and datatype, but they have the SRS's [{}] and datatypes {:?}.",
        join(spatial_references, ", "),
        datatypes
    ))]
    RasterInputsMustHaveSameSpatialReferenceAndDatatype {
        datatypes: Vec<RasterDataType>,
        spatial_references: Vec<SpatialReferenceOption>,
    },

    GdalSourceDoesNotSupportQueryingOtherBandsThanTheFirstOneYet,

    #[snafu(display("Raster band names must be unique. Found {duplicate_key} more than once.",))]
    RasterBandNamesMustBeUnique {
        duplicate_key: String,
    },
    #[snafu(display("Raster band names must not be empty"))]
    RasterBandNameMustNotBeEmpty,
    #[snafu(display("Raster band names must not be longer than 256 bytes"))]
    RasterBandNameTooLong,

    AtLeastOneRasterBandDescriptorRequired,

    #[snafu(display("Band {band_idx} does not exist."))]
    BandDoesNotExist {
        band_idx: u32,
    },
    #[snafu(display(
        "The GeoTIFF band order {band_order:?} must contain each band of the band selection {band_selection:?} exactly once."
    ))]
    GeoTiffBandOrderMustMatchBandSelection {
        band_order: Vec<u32>,
        band_selection: Vec<u32>,
    },
    #[snafu(display("MachineLearning error: {}", source))]
    MachineLearning {
        // TODO: make `source: MachineLearningError`, once pro features is removed
        source: Box<dyn ErrorSource>,
    },
    #[snafu(display("MustNotHappen: {message}, this is a bug"))]
    MustNotHappen {
        message: String,
    },

    ReprojectionFailed,

    #[snafu(display("PostgresError: {}", source))]
    Postgres {
        source: tokio_postgres::Error,
    },

    #[snafu(display("Bb8PostgresError: {}", source))]
    Bb8Postgres {
        source: bb8::RunError<tokio_postgres::Error>,
    },
    #[snafu(context(false), display("BandNeighborhoodAggregate: {source}"))]
    BandNeighborhoodAggregate {
        source: BandNeighborhoodAggregateError,
    },
    #[snafu(display("Error during processing graph optimization: {source}"))]
    Optimization {
        source: OptimizationError,
    },

    #[snafu(display(
        "Footprint query needs {searches} catalog searches, the limit is {limit}. Query a smaller area or time range."
    ))]
    FootprintQueryTooLarge {
        searches: usize,
        limit: usize,
    },

    #[snafu(display("Error in the SimpleRasterStacker: {source}"))]
    SimpleRasterStacker {
        source: SimpleRasterStackerError,
    },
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

impl From<tokio::task::JoinError> for Error {
    fn from(source: tokio::task::JoinError) -> Self {
        Error::TokioJoin { source }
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
