use crate::layers::listing::LayerCollectionId;
use crate::util::postgres::{DbDomainError, DbError};
use gdal::errors::GdalError;
use geoengine_datatypes::dataset::{DataId, DataProviderId, LayerId};
use geoengine_error::ErrorSource;
use geoengine_error::{ClassifiedError, classified_error, recover_classified};
use geoengine_operators::util::SpawnedTaskError;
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
    #[error(
        wrapping,
        "Cannot generate the result descriptor of the overview '{}'",
        overview.display()
    )]
    GeneratingResultDescriptorFromDataset {
        overview: PathBuf,
        source: geoengine_operators::error::Error,
    },
    #[error(
        wrapping,
        "Cannot generate the GDAL parameters of the overview '{}'",
        overview.display()
    )]
    GeneratingParametersFromDataset {
        overview: PathBuf,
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
    #[error(internal, caused_by, "Cannot create the colorizer of the data range")]
    CannotCreateColorizer {
        #[source(from(crate::error::Error, Box::new))]
        source: Box<crate::error::Error>,
    },
    #[error(internal, caused_by)]
    CannotCreateFallbackColorizer {
        source: geoengine_datatypes::error::Error,
    },
    #[error(
        wrapping,
        "The dataset '{}' is not in the directory of the data connector",
        dataset.display()
    )]
    DatasetIsNotInProviderPath {
        dataset: PathBuf,
        source: geoengine_datatypes::error::Error,
    },
    #[error(
        internal,
        "Cannot make the path '{}' relative to the directory of the data connector",
        path.display()
    )]
    StripProviderPath {
        path: PathBuf,
        source: std::path::StripPrefixError,
    },
    #[error(
        wrapping,
        "Cannot determine the overview directory of the dataset '{}'",
        dataset.display()
    )]
    OverviewDirectoryOfDataset {
        dataset: PathBuf,
        #[source(from(crate::error::Error, Box::new))]
        source: Box<crate::error::Error>,
    },
    #[error(invalid_input)]
    FileIsNotInProviderPath { file: String },
    #[error(internal)]
    CannotRetrieveUnit { source: GdalError },
    #[error(internal)]
    CannotReadDimensions { source: GdalError },
    #[error(internal, "Cannot list the files of the directory '{}'", path.display())]
    InvalidDirectory {
        path: PathBuf,
        source: walkdir::Error,
    },
    #[error(internal, "Cannot resolve the directory '{}' of the data connector", path.display())]
    CanonicalizeProviderPath {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error(internal, "Cannot create the overview directory '{}'", path.display())]
    CreateOverviewDirectory {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error(
        internal,
        caused_by,
        "Cannot read the GDAL configuration of the server"
    )]
    GdalConfiguration {
        #[source(from(crate::error::Error, Box::new))]
        source: Box<crate::error::Error>,
    },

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
    #[error(wrapping, "Cannot open the NetCDF dataset '{}'", dataset.display())]
    CannotOpenNetCdfDataset {
        dataset: PathBuf,
        #[source(from(NetCdfCf4DProviderError, Box::new))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[error(wrapping, "Cannot open the NetCDF subdataset '{subdataset}'")]
    CannotOpenNetCdfSubdataset {
        subdataset: String,
        #[source(from(NetCdfCf4DProviderError, Box::new))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[error(
        wrapping,
        "Cannot open the NetCDF array '{array}' to read its spatial reference"
    )]
    CannotOpenNetCdfArray {
        array: String,
        source: geoengine_operators::error::Error,
    },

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

    #[error(wrapping, "Cannot remove the overviews of the dataset '{}'", dataset.display())]
    CannotRemoveOverviews {
        dataset: PathBuf,
        #[source(from(NetCdfCf4DProviderError, Box::new))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[error(internal, "Cannot remove the overview directory '{}'", path.display())]
    RemoveOverviewDirectory {
        path: PathBuf,
        source: std::io::Error,
    },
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

    #[error(wrapping, "Cannot lock the overviews of the NetCDF file '{file}'")]
    LockOverviews { file: String, source: DbError },
    #[error(wrapping, "Cannot unlock the overviews of the NetCDF file '{file}'")]
    UnlockOverviews { file: String, source: DbError },
    #[error(
        wrapping,
        "Cannot check whether overviews of the NetCDF file '{file}' exist"
    )]
    CheckOverviews { file: String, source: DbError },
    #[error(wrapping, "Cannot store the overviews of the NetCDF file '{file}'")]
    StoreOverviews { file: String, source: DbError },
    #[error(
        wrapping,
        "Cannot remove the stored overviews of the NetCDF file '{file}'"
    )]
    RemoveStoredOverviews { file: String, source: DbError },
    #[error(wrapping, "Cannot load the overview collection '{collection}'")]
    LoadOverviewCollection {
        collection: LayerCollectionId,
        source: DbError,
    },
    #[error(wrapping, "Cannot load the overview layer '{layer}'")]
    LoadOverviewLayer { layer: LayerId, source: DbError },
    #[error(
        wrapping,
        "Cannot load the loading info of entity {entity} of the NetCDF file '{file}'"
    )]
    LoadOverviewLoadingInfo {
        file: String,
        entity: usize,
        source: DbError,
    },

    #[error(
        internal,
        caused_by,
        "The task that reads the metadata of the NetCDF file '{file}' failed"
    )]
    ReadMetaDataTask {
        file: String,
        source: SpawnedTaskError,
    },

    #[error(
        internal,
        caused_by,
        "The task that reads the groups and the time coverage of the NetCDF dataset '{}' failed",
        dataset.display()
    )]
    ReadStructureTask {
        dataset: PathBuf,
        source: SpawnedTaskError,
    },

    #[error(
        internal,
        caused_by,
        "The task that generates the loading info of the overview '{}' failed",
        overview.display()
    )]
    GenerateLoadingInfoTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[error(
        internal,
        caused_by,
        "The task that opens the overview '{}' failed",
        overview.display()
    )]
    OpenOverviewTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[error(
        internal,
        caused_by,
        "The task that creates the overview '{}' failed",
        overview.display()
    )]
    CreateOverviewTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[error(
        internal,
        caused_by,
        "The task that computes the minimum and maximum of an overview failed"
    )]
    ComputeMinMaxTask { source: SpawnedTaskError },

    #[error(
        internal,
        caused_by,
        "The task that lists the NetCDF files of the data connector failed"
    )]
    ListFilesTask { source: SpawnedTaskError },

    #[error(internal, "Cannot list the NetCDF files in the directory '{}'", path.display())]
    CannotListDirectory {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error(wrapping, "Cannot load the EBV classes of the GEO BON EBV portal")]
    LoadEbvClasses {
        source: crate::util::http::RemoteRequestError,
    },

    #[error(
        wrapping,
        "Cannot load the datasets of the EBV '{ebv_name}' of the GEO BON EBV portal"
    )]
    LoadEbvDatasets {
        ebv_name: String,
        source: crate::util::http::RemoteRequestError,
    },

    #[error(
        wrapping,
        "Cannot load the metadata of the dataset '{id}' of the GEO BON EBV portal"
    )]
    LoadEbvDatasetMetadata {
        id: String,
        source: crate::util::http::RemoteRequestError,
    },

    #[error(internal, "Unexpected GDAL error during creation of dataset")]
    OpeningDatasetForWriting { source: GdalError },
}

impl DbDomainError for NetCdfCf4DProviderError {}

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
