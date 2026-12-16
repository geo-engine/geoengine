use gdal::errors::GdalError;
use geoengine_datatypes::dataset::{DataId, DataProviderId};
use geoengine_error::ErrorSource;
use geoengine_error::{ClassifiedError, classified_error, recover_classified};
use std::path::PathBuf;

#[classified_error]
pub enum NetCdfCf4DProviderError {
    #[error(internal)]
    NotYetImplemented,
    #[error(internal)]
    DataTypeNotYetImplemented { data_type: String },
    #[error(internal)]
    MissingTimeCoverageStart { source: GdalError },
    #[error(internal)]
    MissingTimeCoverageEnd { source: GdalError },
    #[error(internal)]
    MissingTimeCoverageResolution { source: GdalError },
    #[error(internal)]
    MissingTitle { source: GdalError },
    #[error(internal)]
    MissingSummary { source: GdalError },
    #[error(internal)]
    MissingCrs { source: GdalError },
    #[error(internal, caused_by)]
    CannotConvertSRefFromGdal {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal)]
    MissingSubdatasets,
    #[error(internal)]
    MissingEntities { source: GdalError },
    #[error(internal)]
    MissingTimeDimension { source: GdalError },
    #[error(internal)]
    MissingGroupName,
    #[error(internal)]
    MissingFileName,
    #[error(internal)]
    NoTitleForGroup { metadata_key: String },
    #[error(internal)]
    CannotParseNumberOfEntities { source: std::num::ParseIntError },
    #[error(internal)]
    CannotSplitNumberOfEntities,
    #[error(internal)]
    CannotConvertTimeCoverageToInt { source: std::num::ParseIntError },
    #[error(internal)]
    CannotParseTimeCoverageDate { source: Box<dyn ErrorSource> },
    #[error(internal)]
    CannotComputeMinMax { source: GdalError },
    #[error(internal)]
    TimeCoverageYearOverflows { year: i32 },
    #[error(internal)]
    CannotParseTimeCoverageResolution { source: chrono::format::ParseError },
    #[error(internal)]
    TimeCoverageResolutionMustConsistsOnlyOfIntParts { source: std::num::ParseIntError },
    #[error(internal)]
    TimeCoverageResolutionPartsMustNotBeEmpty,
    #[error(internal)]
    TimeCoverageResolutionMustStartWithP,
    #[error(internal, caused_by)]
    CannotDefineTimeCoverageEnd {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal, caused_by)]
    GeneratingResultDescriptorFromDataset {
        source: geoengine_operators::error::Error,
    },
    #[error(internal, caused_by)]
    GeneratingParametersFromDataset {
        source: geoengine_operators::error::Error,
    },
    #[error(internal, caused_by)]
    InvalidTimeCoverageInstant {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal, caused_by)]
    InvalidTimeCoverageInterval {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal, caused_by)]
    CannotCalculateStepsInTimeCoverageInterval {
        source: geoengine_datatypes::error::Error,
    },
    #[error(invalid_input)]
    InvalidExternalDataId { data_id: DataId },
    #[error(invalid_input)]
    InvalidDataIdLength { length: usize },
    #[error(internal, caused_by)]
    InvalidDatasetIdFile {
        source: geoengine_operators::error::Error,
    },
    #[error(internal, caused_by)]
    CannotParseCrs {
        source: geoengine_datatypes::error::Error,
    },
    #[error(invalid_input)]
    DatasetIdEntityNotANumber { source: std::num::ParseIntError },
    #[error(internal)]
    CannotComputeSubdatasetsFromMetadata,
    #[error(internal)]
    GdalMd { source: GdalError },
    #[error(internal)]
    UnknownGdalDatatype { type_number: u32 },
    #[error(internal)]
    MustBe4DDataset { number_of_dimensions: usize },
    #[error(internal)]
    CannotGetGeoTransform { source: GdalError },
    #[error(internal)]
    InvalidGeoTransformLength { length: usize },
    #[error(internal)]
    InvalidGeoTransformNumbers { source: std::num::ParseFloatError },
    #[error(internal)]
    InvalidGeoTransformPixelSize { source: typed_floats::InvalidNumber },
    #[error(invalid_input)]
    CannotParseDatasetId { source: serde_json::Error },
    #[error(internal, caused_by)]
    InvalidTimeRangeForDataset {
        source: geoengine_datatypes::error::Error,
    },
    #[error(internal)]
    PathToDataIsEmpty,
    #[error(internal)]
    MissingDataType,
    #[error(internal)]
    CannotOpenColorizerFile { source: std::io::Error },
    #[error(internal)]
    CannotReadColorizerFile { source: std::io::Error },
    #[error(internal)]
    CannotParseColorizer { source: serde_json::Error },
    #[error(internal, caused_by, recover_with = recover_netcdf_source)]
    CannotCreateColorizer { source: Box<dyn ErrorSource> },
    #[error(internal, caused_by)]
    CannotCreateFallbackColorizer {
        source: geoengine_datatypes::error::Error,
    },
    #[error(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    DatasetIsNotInProviderPath { source: Box<dyn ErrorSource> },
    #[error(invalid_input)]
    FileIsNotInProviderPath { file: String },
    #[error(internal)]
    CannotRetrieveUnit { source: GdalError },
    #[error(internal)]
    CannotReadDimensions { source: GdalError },
    #[error(internal)]
    InvalidDirectory { source: Box<dyn ErrorSource> },
    #[error(internal, caused_by, recover_with = recover_netcdf_source)]
    CannotCreateOverviews { source: Box<dyn ErrorSource> },

    #[error(
        internal,
        "For a refresh, all overview files for `{dataset}` must be there, but {missing} is missing.",
        dataset = dataset.display(),
        missing = missing.display()
    )]
    OverviewMissingForRefresh { dataset: PathBuf, missing: PathBuf },

    #[error(internal, "Cannot find overviews for `{dataset}`", dataset = dataset.display())]
    MissingOverviews { dataset: PathBuf },

    #[error(
        internal,
        "New metadata for `{dataset}` do not match group and entity structure. Please recreate the overviews.",
        dataset = dataset.display()
    )]
    RefreshedMetadataDoNotMatch { dataset: PathBuf },

    #[error(internal)]
    CannotWriteMetadataFile { source: Box<dyn ErrorSource> },
    #[error(internal)]
    CannotReadInputFileDir { path: PathBuf },
    #[error(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotOpenNetCdfDataset { source: Box<dyn ErrorSource> },
    #[error(wrapping, recover_with = recover_netcdf_source, fallback(internal))]
    CannotOpenNetCdfSubdataset { source: Box<dyn ErrorSource> },
    #[error(
        wrapping,
        recover_with = recover_netcdf_source,
        fallback(internal),
        "Cannot generate loading info: {source}"
    )]
    CannotGenerateLoadingInfo { source: Box<dyn ErrorSource> },

    #[error(internal, "Cannot store loading info in database: {source}")]
    CannotStoreLoadingInfo { source: Box<dyn ErrorSource> },

    #[error(invalid_input)]
    InvalidCollectionId { id: String },

    #[error(internal, "Cannot parse NetCDF file metadata: {source}")]
    CannotParseNetCdfFile { source: Box<dyn ErrorSource> },
    #[error(not_found, "Cannot lookup dataset with id {id}")]
    CannotLookupDataset { id: String },
    #[error(not_found, "Cannot find NetCdfCf provider with id {id}")]
    NoNetCdfCfProviderForId { id: DataProviderId },
    #[error(internal)]
    NoNetCdfCfProviderAvailable,
    #[error(internal, "NetCdfCf provider with id {id} cannot list files")]
    CdfCfProviderCannotListFiles { id: DataProviderId },
    #[error(internal, "Internal server error")]
    Internal { source: Box<dyn ErrorSource> },
    #[error(internal)]
    CannotCreateInProgressFlag,
    #[error(internal)]
    CannotRemoveInProgressFlag { source: Box<dyn ErrorSource> },
    #[error(not_found)]
    NoOverviewsGeneratedForSource { path: String },
    #[error(conflict)]
    CannotRemoveOverviewsWhileCreationIsInProgress,

    #[error(
        wrapping,
        recover_with = recover_netcdf_source,
        fallback(internal),
        "NetCdfCf provider cannot remove overviews: {source}"
    )]
    CannotRemoveOverviews { source: Box<dyn ErrorSource> },
    #[error(
        internal,
        caused_by,
        recover_with = recover_netcdf_source,
        "NetCdfCf provider cannot create overviews for `{dataset}`: {source}",
        dataset = dataset.display()
    )]
    CannotCreateOverview {
        dataset: PathBuf,
        source: Box<dyn ErrorSource>,
    },
    #[error(internal)]
    UnsupportedMetaDataDefinition,

    #[error(internal, "Cannot serialize layer definition: {source}")]
    CannotSerializeLayer { source: serde_json::Error },

    #[error(internal, "Cannot serialize layer collection definition: {source}")]
    CannotSerializeLayerCollection { source: serde_json::Error },

    #[error(with = crate::error::bb8_classification, "Cannot get database connection: {source}")]
    DatabaseConnection {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },

    #[error(internal, "Cannot start database transaction: {source}")]
    DatabaseTransaction { source: Box<dyn ErrorSource> },

    #[error(internal, "Cannot commit overview to database: {source}")]
    DatabaseTransactionCommit { source: Box<dyn ErrorSource> },

    #[error(
        internal,
        "Unexpected execution error: Please contact the system administrator"
    )]
    UnexpectedExecution { source: Box<dyn ErrorSource> },

    #[error(internal, "Unexpected GDAL error during creation of dataset")]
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
