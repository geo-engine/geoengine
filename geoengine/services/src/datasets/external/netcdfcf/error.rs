use gdal::errors::GdalError;
use geoengine_datatypes::dataset::{DataId, DataProviderId};
use geoengine_error::ErrorSource;
use geoengine_error::{ClassifiedError, recover_classified};
use snafu::Snafu;
use std::path::PathBuf;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum NetCdfCf4DProviderError {
    #[classify(internal)]
    NotYetImplemented,
    #[classify(internal)]
    DataTypeNotYetImplemented { data_type: String },
    #[classify(internal)]
    MissingTimeCoverageStart { source: GdalError },
    #[classify(internal)]
    MissingTimeCoverageEnd { source: GdalError },
    #[classify(internal)]
    MissingTimeCoverageResolution { source: GdalError },
    #[classify(internal)]
    MissingTitle { source: GdalError },
    #[classify(internal)]
    MissingSummary { source: GdalError },
    #[classify(internal)]
    MissingCrs { source: GdalError },
    #[classify(internal, caused_by)]
    CannotConvertSRefFromGdal {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal)]
    MissingSubdatasets,
    #[classify(internal)]
    MissingEntities { source: GdalError },
    #[classify(internal)]
    MissingTimeDimension { source: GdalError },
    #[classify(internal)]
    MissingGroupName,
    #[classify(internal)]
    MissingFileName,
    #[classify(internal)]
    NoTitleForGroup { metadata_key: String },
    #[classify(internal)]
    CannotParseNumberOfEntities { source: std::num::ParseIntError },
    #[classify(internal)]
    CannotSplitNumberOfEntities,
    #[classify(internal)]
    CannotConvertTimeCoverageToInt { source: std::num::ParseIntError },
    #[classify(internal)]
    CannotParseTimeCoverageDate { source: Box<dyn ErrorSource> },
    #[classify(internal)]
    CannotComputeMinMax { source: GdalError },
    #[classify(internal)]
    TimeCoverageYearOverflows { year: i32 },
    #[classify(internal)]
    CannotParseTimeCoverageResolution { source: chrono::format::ParseError },
    #[classify(internal)]
    TimeCoverageResolutionMustConsistsOnlyOfIntParts { source: std::num::ParseIntError },
    #[classify(internal)]
    TimeCoverageResolutionPartsMustNotBeEmpty,
    #[classify(internal)]
    TimeCoverageResolutionMustStartWithP,
    #[classify(internal, caused_by)]
    CannotDefineTimeCoverageEnd {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal, caused_by)]
    GeneratingResultDescriptorFromDataset {
        source: geoengine_operators::error::Error,
    },
    #[classify(internal, caused_by)]
    GeneratingParametersFromDataset {
        source: geoengine_operators::error::Error,
    },
    #[classify(internal, caused_by)]
    InvalidTimeCoverageInstant {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal, caused_by)]
    InvalidTimeCoverageInterval {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal, caused_by)]
    CannotCalculateStepsInTimeCoverageInterval {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(invalid_input)]
    InvalidExternalDataId { data_id: DataId },
    #[classify(invalid_input)]
    InvalidDataIdLength { length: usize },
    #[classify(internal, caused_by)]
    InvalidDatasetIdFile {
        source: geoengine_operators::error::Error,
    },
    #[classify(internal, caused_by)]
    CannotParseCrs {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(invalid_input)]
    DatasetIdEntityNotANumber { source: std::num::ParseIntError },
    #[classify(internal)]
    CannotComputeSubdatasetsFromMetadata,
    #[classify(internal)]
    GdalMd { source: GdalError },
    #[classify(internal)]
    UnknownGdalDatatype { type_number: u32 },
    #[classify(internal)]
    MustBe4DDataset { number_of_dimensions: usize },
    #[classify(internal)]
    CannotGetGeoTransform { source: GdalError },
    #[classify(internal)]
    InvalidGeoTransformLength { length: usize },
    #[classify(internal)]
    InvalidGeoTransformNumbers { source: std::num::ParseFloatError },
    #[classify(internal)]
    InvalidGeoTransformPixelSize { source: typed_floats::InvalidNumber },
    #[classify(invalid_input)]
    CannotParseDatasetId { source: serde_json::Error },
    #[classify(internal, caused_by)]
    InvalidTimeRangeForDataset {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(internal)]
    PathToDataIsEmpty,
    #[classify(internal)]
    MissingDataType,
    #[classify(internal)]
    CannotOpenColorizerFile { source: std::io::Error },
    #[classify(internal)]
    CannotReadColorizerFile { source: std::io::Error },
    #[classify(internal)]
    CannotParseColorizer { source: serde_json::Error },
    #[classify(internal, caused_by, recover_with = recover_netcdf_source)]
    CannotCreateColorizer { source: Box<dyn ErrorSource> },
    #[classify(internal, caused_by)]
    CannotCreateFallbackColorizer {
        source: geoengine_datatypes::error::Error,
    },
    #[classify(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    DatasetIsNotInProviderPath { source: Box<dyn ErrorSource> },
    #[classify(invalid_input)]
    FileIsNotInProviderPath { file: String },
    #[classify(internal)]
    CannotRetrieveUnit { source: GdalError },
    #[classify(internal)]
    CannotReadDimensions { source: GdalError },
    #[classify(internal)]
    InvalidDirectory { source: Box<dyn ErrorSource> },
    #[classify(internal, caused_by, recover_with = recover_netcdf_source)]
    CannotCreateOverviews { source: Box<dyn ErrorSource> },

    #[snafu(display("For a refresh, all overview files for `{dataset}` must be there, but {missing} is missing.", dataset = dataset.display(), missing = missing.display()))]
    #[classify(internal)]
    OverviewMissingForRefresh { dataset: PathBuf, missing: PathBuf },

    #[snafu(display("Cannot find overviews for `{dataset}`", dataset = dataset.display()))]
    #[classify(internal)]
    MissingOverviews { dataset: PathBuf },

    #[snafu(display("New metadata for `{dataset}` do not match group and entity structure. Please recreate the overviews.", dataset = dataset.display()))]
    #[classify(internal)]
    RefreshedMetadataDoNotMatch { dataset: PathBuf },

    #[classify(internal)]
    CannotWriteMetadataFile { source: Box<dyn ErrorSource> },
    #[classify(internal)]
    CannotReadInputFileDir { path: PathBuf },
    #[classify(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotOpenNetCdfDataset { source: Box<dyn ErrorSource> },
    #[classify(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotOpenNetCdfSubdataset { source: Box<dyn ErrorSource> },
    #[snafu(display("Cannot generate loading info: {source}"))]
    #[classify(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotGenerateLoadingInfo { source: Box<dyn ErrorSource> },

    #[snafu(display("Cannot store loading info in database: {source}"))]
    #[classify(internal)]
    CannotStoreLoadingInfo { source: Box<dyn ErrorSource> },

    #[classify(invalid_input)]
    InvalidCollectionId { id: String },

    #[snafu(display("Cannot parse NetCDF file metadata: {source}"))]
    #[classify(internal)]
    CannotParseNetCdfFile { source: Box<dyn ErrorSource> },
    #[snafu(display("Cannot lookup dataset with id {id}"))]
    #[classify(not_found)]
    CannotLookupDataset { id: String },
    #[snafu(display("Cannot find NetCdfCf provider with id {id}"))]
    #[classify(not_found)]
    NoNetCdfCfProviderForId { id: DataProviderId },
    #[classify(internal)]
    NoNetCdfCfProviderAvailable,
    #[snafu(display("NetCdfCf provider with id {id} cannot list files"))]
    #[classify(internal)]
    CdfCfProviderCannotListFiles { id: DataProviderId },
    #[snafu(display("Internal server error"))]
    #[classify(internal)]
    Internal { source: Box<dyn ErrorSource> },
    #[classify(internal)]
    CannotCreateInProgressFlag,
    #[classify(internal)]
    CannotRemoveInProgressFlag { source: Box<dyn ErrorSource> },
    #[classify(not_found)]
    NoOverviewsGeneratedForSource { path: String },
    #[classify(conflict)]
    CannotRemoveOverviewsWhileCreationIsInProgress,

    #[snafu(display("NetCdfCf provider cannot remove overviews: {source}"))]
    #[classify(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotRemoveOverviews { source: Box<dyn ErrorSource> },
    #[snafu(display("NetCdfCf provider cannot create overviews for `{dataset}`: {source}", dataset = dataset.display()))]
    #[classify(internal, caused_by, recover_with = recover_netcdf_source)]
    CannotCreateOverview {
        dataset: PathBuf,
        source: Box<dyn ErrorSource>,
    },
    #[classify(internal)]
    UnsupportedMetaDataDefinition,

    #[snafu(display("Cannot serialize layer definition: {source}"))]
    #[classify(internal)]
    CannotSerializeLayer { source: serde_json::Error },

    #[snafu(display("Cannot serialize layer collection definition: {source}"))]
    #[classify(internal)]
    CannotSerializeLayerCollection { source: serde_json::Error },

    #[snafu(display("Cannot get database connection: {source}"))]
    #[classify(with = crate::error::bb8_classification)]
    DatabaseConnection {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },

    #[snafu(display("Cannot start database transaction: {source}"))]
    #[classify(internal)]
    DatabaseTransaction { source: Box<dyn ErrorSource> },

    #[snafu(display("Cannot commit overview to database: {source}"))]
    #[classify(internal)]
    DatabaseTransactionCommit { source: Box<dyn ErrorSource> },

    #[snafu(display("Unexpected execution error: Please contact the system administrator"))]
    #[classify(internal)]
    UnexpectedExecution { source: Box<dyn ErrorSource> },

    #[snafu(display("Unexpected GDAL error during creation of dataset"))]
    #[classify(internal)]
    OpeningDatasetForWriting { source: GdalError },
}

/// Recovers the classification of a boxed source of a [`NetCdfCf4DProviderError`], which is one of
/// the error types the provider forwards: its own, the services', the operators' or the
/// datatypes' error. `None` for any other (foreign) error.
fn recover_netcdf_source<'e>(
    source: &'e (dyn std::error::Error + 'static),
) -> Option<&'e dyn ClassifiedError> {
    recover_classified::<NetCdfCf4DProviderError>(source)
        .or_else(|| recover_classified::<crate::error::Error>(source))
        .or_else(|| recover_classified::<geoengine_operators::error::Error>(source))
        .or_else(|| recover_classified::<geoengine_datatypes::error::Error>(source))
}
