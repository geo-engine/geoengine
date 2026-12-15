use crate::layers::listing::LayerCollectionId;
use crate::util::postgres::{DbDomainError, DbError};
use gdal::errors::GdalError;
use geoengine_datatypes::dataset::{DataId, DataProviderId, LayerId};
use geoengine_error::ErrorSource;
use geoengine_error::{ClassifiedError, recover_classified};
use geoengine_operators::util::SpawnedTaskError;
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
    #[snafu(display("Cannot generate the result descriptor of the overview '{}'", overview.display()))]
    #[classify(wrapping)]
    GeneratingResultDescriptorFromDataset {
        overview: PathBuf,
        source: geoengine_operators::error::Error,
    },
    #[snafu(display("Cannot generate the GDAL parameters of the overview '{}'", overview.display()))]
    #[classify(wrapping)]
    GeneratingParametersFromDataset {
        overview: PathBuf,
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
    #[snafu(display("Cannot create the colorizer of the data range"))]
    #[classify(internal, caused_by)]
    CannotCreateColorizer {
        #[snafu(source(from(crate::error::Error, Box::new)))]
        source: Box<crate::error::Error>,
    },
    #[classify(internal, caused_by)]
    CannotCreateFallbackColorizer {
        source: geoengine_datatypes::error::Error,
    },
    #[snafu(display("The dataset '{}' is not in the directory of the data connector", dataset.display()))]
    #[classify(wrapping)]
    DatasetIsNotInProviderPath {
        dataset: PathBuf,
        source: geoengine_datatypes::error::Error,
    },
    #[snafu(display("Cannot make the path '{}' relative to the directory of the data connector", path.display()))]
    #[classify(internal)]
    StripProviderPath {
        path: PathBuf,
        source: std::path::StripPrefixError,
    },
    #[snafu(display("Cannot determine the overview directory of the dataset '{}'", dataset.display()))]
    #[classify(wrapping)]
    OverviewDirectoryOfDataset {
        dataset: PathBuf,
        #[snafu(source(from(crate::error::Error, Box::new)))]
        source: Box<crate::error::Error>,
    },
    #[classify(invalid_input)]
    FileIsNotInProviderPath { file: String },
    #[classify(internal)]
    CannotRetrieveUnit { source: GdalError },
    #[classify(internal)]
    CannotReadDimensions { source: GdalError },
    #[snafu(display("Cannot list the files of the directory '{}'", path.display()))]
    #[classify(internal)]
    InvalidDirectory {
        path: PathBuf,
        source: walkdir::Error,
    },
    #[snafu(display("Cannot resolve the directory '{}' of the data connector", path.display()))]
    #[classify(internal)]
    CanonicalizeProviderPath {
        path: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("Cannot create the overview directory '{}'", path.display()))]
    #[classify(internal)]
    CreateOverviewDirectory {
        path: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("Cannot read the GDAL configuration of the server"))]
    #[classify(internal, caused_by)]
    GdalConfiguration {
        #[snafu(source(from(crate::error::Error, Box::new)))]
        source: Box<crate::error::Error>,
    },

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
    #[snafu(display("Cannot open the NetCDF dataset '{}'", dataset.display()))]
    #[classify(wrapping)]
    CannotOpenNetCdfDataset {
        dataset: PathBuf,
        #[snafu(source(from(NetCdfCf4DProviderError, Box::new)))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[snafu(display("Cannot open the NetCDF subdataset '{subdataset}'"))]
    #[classify(wrapping)]
    CannotOpenNetCdfSubdataset {
        subdataset: String,
        #[snafu(source(from(NetCdfCf4DProviderError, Box::new)))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[snafu(display("Cannot open the NetCDF array '{array}' to read its spatial reference"))]
    #[classify(wrapping)]
    CannotOpenNetCdfArray {
        array: String,
        source: geoengine_operators::error::Error,
    },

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

    #[snafu(display("Cannot remove the overviews of the dataset '{}'", dataset.display()))]
    #[classify(wrapping)]
    CannotRemoveOverviews {
        dataset: PathBuf,
        #[snafu(source(from(NetCdfCf4DProviderError, Box::new)))]
        source: Box<NetCdfCf4DProviderError>,
    },
    #[snafu(display("Cannot remove the overview directory '{}'", path.display()))]
    #[classify(internal)]
    RemoveOverviewDirectory {
        path: PathBuf,
        source: std::io::Error,
    },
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

    #[snafu(display("Cannot lock the overviews of the NetCDF file '{file}'"))]
    #[classify(wrapping)]
    LockOverviews { file: String, source: DbError },
    #[snafu(display("Cannot unlock the overviews of the NetCDF file '{file}'"))]
    #[classify(wrapping)]
    UnlockOverviews { file: String, source: DbError },
    #[snafu(display("Cannot check whether overviews of the NetCDF file '{file}' exist"))]
    #[classify(wrapping)]
    CheckOverviews { file: String, source: DbError },
    #[snafu(display("Cannot store the overviews of the NetCDF file '{file}'"))]
    #[classify(wrapping)]
    StoreOverviews { file: String, source: DbError },
    #[snafu(display("Cannot remove the stored overviews of the NetCDF file '{file}'"))]
    #[classify(wrapping)]
    RemoveStoredOverviews { file: String, source: DbError },
    #[snafu(display("Cannot load the overview collection '{collection}'"))]
    #[classify(wrapping)]
    LoadOverviewCollection {
        collection: LayerCollectionId,
        source: DbError,
    },
    #[snafu(display("Cannot load the overview layer '{layer}'"))]
    #[classify(wrapping)]
    LoadOverviewLayer { layer: LayerId, source: DbError },
    #[snafu(display(
        "Cannot load the loading info of entity {entity} of the NetCDF file '{file}'"
    ))]
    #[classify(wrapping)]
    LoadOverviewLoadingInfo {
        file: String,
        entity: usize,
        source: DbError,
    },

    #[snafu(display("The task that reads the metadata of the NetCDF file '{file}' failed"))]
    #[classify(internal, caused_by)]
    ReadMetaDataTask {
        file: String,
        source: SpawnedTaskError,
    },

    #[snafu(display("The task that reads the groups and the time coverage of the NetCDF dataset '{}' failed", dataset.display()))]
    #[classify(internal, caused_by)]
    ReadStructureTask {
        dataset: PathBuf,
        source: SpawnedTaskError,
    },

    #[snafu(display("The task that generates the loading info of the overview '{}' failed", overview.display()))]
    #[classify(internal, caused_by)]
    GenerateLoadingInfoTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[snafu(display("The task that opens the overview '{}' failed", overview.display()))]
    #[classify(internal, caused_by)]
    OpenOverviewTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[snafu(display("The task that creates the overview '{}' failed", overview.display()))]
    #[classify(internal, caused_by)]
    CreateOverviewTask {
        overview: PathBuf,
        source: SpawnedTaskError,
    },

    #[snafu(display("The task that computes the minimum and maximum of an overview failed"))]
    #[classify(internal, caused_by)]
    ComputeMinMaxTask { source: SpawnedTaskError },

    #[snafu(display("The task that lists the NetCDF files of the data connector failed"))]
    #[classify(internal, caused_by)]
    ListFilesTask { source: SpawnedTaskError },

    #[snafu(display("Cannot list the NetCDF files in the directory '{}'", path.display()))]
    #[classify(internal)]
    CannotListDirectory {
        path: PathBuf,
        source: std::io::Error,
    },

    #[snafu(display("Cannot load the EBV classes of the GEO BON EBV portal"))]
    #[classify(wrapping)]
    LoadEbvClasses {
        source: crate::util::http::RemoteRequestError,
    },

    #[snafu(display("Cannot load the datasets of the EBV '{ebv_name}' of the GEO BON EBV portal"))]
    #[classify(wrapping)]
    LoadEbvDatasets {
        ebv_name: String,
        source: crate::util::http::RemoteRequestError,
    },

    #[snafu(display("Cannot load the metadata of the dataset '{id}' of the GEO BON EBV portal"))]
    #[classify(wrapping)]
    LoadEbvDatasetMetadata {
        id: String,
        source: crate::util::http::RemoteRequestError,
    },

    #[snafu(display("Unexpected GDAL error during creation of dataset"))]
    #[classify(internal)]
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
