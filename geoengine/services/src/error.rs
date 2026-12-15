use crate::api::model::datatypes::{
    DatasetId, SpatialReference, SpatialReferenceOption, TimeInstance, TimeInterval,
};
use crate::datasets::external::netcdfcf::NetCdfCf4DProviderError;
use crate::util::postgres::DbDomainError;
use crate::util::problem::problem_response_error;
use crate::{
    layers::listing::LayerCollectionId, processing_graphs::processing_graph::ProcessingGraphId,
};
use geoengine_datatypes::dataset::{DataProviderId, LayerId};
use geoengine_datatypes::primitives::RegularTimeDimension;
use geoengine_error::ErrorReport;
use geoengine_error::{
    Classification, ClassifiedError, ErrorKind, ErrorLevel, ErrorSource, Transience,
};
use snafu::prelude::*;
use std::fmt;
use std::path::PathBuf;
use strum::IntoStaticStr;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum Error {
    #[snafu(transparent)]
    #[classify(wrapping)]
    DataType {
        source: geoengine_datatypes::error::Error,
    },
    #[snafu(transparent)]
    #[classify(wrapping)]
    Operator {
        source: geoengine_operators::error::Error,
    },
    #[snafu(display("The id '{id}' is not a UUID"))]
    #[classify(invalid_input)]
    Uuid { id: String, source: uuid::Error },
    /// The web server failed to bind or to run.
    #[snafu(display("The web server failed"))]
    #[classify(wrapping)]
    WebServer {
        source: crate::server::WebServerError,
    },
    #[snafu(transparent)]
    #[classify(wrapping)]
    SpawnedTask {
        source: geoengine_operators::util::SpawnedTaskError,
    },

    #[classify(internal)]
    TokioSignal { source: std::io::Error },

    /// The address of the server, which its `[web]` settings define, is not a valid URL.
    #[snafu(display("The address '{url}' of the server is not a valid URL"))]
    #[classify(internal)]
    InvalidServerUrl {
        url: String,
        source: url::ParseError,
    },
    /// A URL of the server, e.g. a link in a response, cannot be built from its address.
    #[snafu(display("Cannot join the path '{path}' to the server URL '{base}'"))]
    #[classify(internal)]
    JoinServerUrl {
        base: url::Url,
        path: String,
        source: url::ParseError,
    },

    #[classify(internal)]
    TokioChannelSend,

    #[snafu(display("Cannot serialize the query string"))]
    #[classify(internal)]
    UnableToSerializeQueryString {
        source: serde_urlencoded::ser::Error,
    },

    #[classify(internal)]
    ServerStartup,

    /// Invalid settings of the server
    #[snafu(display("Invalid config: {}", reason))]
    #[classify(internal)]
    InvalidConfig { reason: String },
    #[snafu(display("The data connector definition is invalid"), context(false))]
    #[classify(invalid_input, caused_by)]
    InvalidDataConnectorDefinition {
        source: crate::datasets::external::stac::StacDefinitionError,
    },
    #[snafu(display("Registration failed: {}", reason))]
    #[classify(internal)]
    RegistrationFailed { reason: String },
    #[snafu(display("Tried to create duplicate: {}", reason))]
    #[classify(conflict)]
    Duplicate { reason: String },
    #[snafu(display("User does not exist or password is wrong."))]
    #[classify(unauthenticated)]
    LoginFailed,
    #[snafu(display("The session id is invalid."))]
    #[classify(unauthenticated)]
    InvalidSession,
    #[snafu(display("Invalid admin token"))]
    #[classify(unauthenticated)]
    InvalidAdminToken,
    #[snafu(display("Header with authorization token not provided."))]
    #[classify(unauthenticated)]
    MissingAuthorizationHeader,
    #[snafu(display("Authentication scheme must be Bearer."))]
    #[classify(unauthenticated)]
    InvalidAuthorizationScheme,

    #[snafu(display("Authorization error: {}", source))]
    #[classify(with = unauthorized_classification)]
    Unauthorized { source: Box<Error> },
    #[classify(permission_denied)]
    AccessDenied,
    #[snafu(display("Failed to create the project."))]
    #[classify(internal)]
    ProjectCreateFailed,
    #[snafu(display("Failed to list projects."))]
    #[classify(internal)]
    ProjectListFailed,
    #[snafu(display("The project failed to load."))]
    #[classify(internal)]
    ProjectLoadFailed,
    #[snafu(display("Failed to update the project."))]
    #[classify(internal)]
    ProjectUpdateFailed,
    #[snafu(display("Failed to delete the project."))]
    #[classify(internal)]
    ProjectDeleteFailed,
    #[classify(permission_denied)]
    PermissionFailed,
    #[snafu(display("A permission error occurred"))]
    #[classify(label)]
    PermissionDb {
        source: crate::permissions::PermissionDbError,
    },
    #[snafu(display("A role error occurred"))]
    #[classify(label)]
    RoleDb { source: crate::users::RoleDbError },
    #[snafu(transparent)]
    #[classify(wrapping)]
    UserDb { source: crate::users::UserDbError },
    #[classify(permission_denied)]
    ProjectDbUnauthorized,

    #[classify(invalid_input)]
    InvalidNamespace,

    #[classify(invalid_input)]
    InvalidSpatialReference,
    #[snafu(display("SpatialReferenceMissmatch: Found {}, expected: {}", found, expected))]
    #[classify(invalid_input)]
    SpatialReferenceMissmatch {
        found: SpatialReferenceOption,
        expected: SpatialReferenceOption,
    },

    #[classify(invalid_input)]
    InvalidWfsTypeNames,

    #[classify(not_found)]
    NoProcessingGraphForGivenId,

    #[snafu(display(
        "Database cannot be cleared on startup because it was started without that setting before."
    ))]
    #[classify(internal)]
    ClearDatabaseOnStartupNotAllowed,

    #[snafu(display("Database schema must not be `public`."))]
    #[classify(internal)]
    InvalidDatabaseSchema,

    #[snafu(display("Identifier does not have the right format."))]
    #[classify(invalid_input)]
    InvalidUuid,
    #[classify(internal)]
    SessionNotInitialized,

    #[classify(internal)]
    ConfigLockFailed,

    #[classify(internal)]
    Config { source: config::ConfigError },

    #[snafu(display("Unable to parse IP address: {source}"))]
    #[classify(internal)]
    AddrParse { source: std::net::AddrParseError },

    #[snafu(display("Missing working directory"))]
    #[classify(internal)]
    MissingWorkingDirectory { source: std::io::Error },

    #[classify(internal)]
    MissingSettingsDirectory,

    #[classify(invalid_input)]
    DataIdTypeMissMatch,
    #[classify(not_found)]
    UnknownDataId,
    #[snafu(display("The data connector does not exist or is not accessible"))]
    #[classify(not_found)]
    UnknownProviderId,
    #[classify(invalid_input)]
    MissingDatasetId,

    #[snafu(display("The dataset does not exist or is not accessible"))]
    #[classify(not_found)]
    UnknownDatasetId,

    #[classify(permission_denied)]
    OperationRequiresAdminPrivilige,
    #[classify(permission_denied)]
    OperationRequiresOwnerPermission,

    #[snafu(display("Permission denied for dataset with id {:?}", dataset))]
    #[classify(permission_denied)]
    DatasetPermissionDenied { dataset: DatasetId },

    #[snafu(display("Updating permission ({}, {:?}, {}) denied", role, dataset, permission))]
    #[classify(permission_denied)]
    UpdateDatasetPermission {
        role: String,
        dataset: DatasetId,
        permission: String,
    },

    #[snafu(display("Permission ({}, {:?}, {}) already exists", role, dataset, permission))]
    #[classify(conflict)]
    DuplicateDatasetPermission {
        role: String,
        dataset: DatasetId,
        permission: String,
    },

    // TODO: move to pro folder, because permissions are pro only
    #[snafu(display("Permission denied"))]
    #[classify(permission_denied)]
    PermissionDenied,

    #[snafu(display("Parameter {} must have length between {} and {}", parameter, min, max))]
    #[classify(invalid_input)]
    InvalidStringLength {
        parameter: String,
        min: usize,
        max: usize,
    },

    #[snafu(display("Limit must be <= {}", limit))]
    #[classify(invalid_input)]
    InvalidListLimit { limit: usize },

    #[snafu(display("Band {band} does not exist, the processing graph has {count} bands"))]
    #[classify(invalid_input)]
    FootprintBandOutOfRange { band: u32, count: u32 },

    #[classify(invalid_input)]
    UploadFieldMissingFileName,
    #[classify(not_found)]
    UnknownUploadId,
    #[classify(invalid_input)]
    PathIsNotAFile,
    #[classify(invalid_input)]
    InvalidUploadFileName,
    #[classify(invalid_input)]
    InvalidDatasetIdNamespace,
    #[classify(conflict)]
    DuplicateDatasetId,
    #[snafu(display("Dataset name '{}' already exists", dataset_name))]
    #[classify(conflict)]
    DatasetNameAlreadyExists {
        dataset_name: String,
        dataset_id: DatasetId,
    },
    #[snafu(display("Dataset name '{}' does not exist or is not accessible", dataset_name))]
    #[classify(not_found)]
    UnknownDatasetName { dataset_name: String },
    #[classify(invalid_input)]
    InvalidDatasetName,
    #[snafu(display("Layer name '{layer_name}' is invalid"))]
    #[classify(invalid_input)]
    DatasetInvalidLayerName { layer_name: String },
    #[classify(invalid_input)]
    DatasetHasNoAutoImportableLayer,
    #[classify(invalid_input)]
    EmptyDatasetCannotBeImported,
    #[classify(invalid_input)]
    NoMainFileCandidateFound,
    #[classify(invalid_input)]
    NoFeatureDataTypeForColumnDataType,

    #[snafu(display("Spatial reference '{srs_string}' is unknown"))]
    #[classify(invalid_input)]
    UnknownSpatialReference { srs_string: String },

    #[classify(internal)]
    NotYetImplemented,

    #[snafu(display("Band '{band_name}' does not exist"))]
    #[classify(invalid_input)]
    StacNoSuchBand { band_name: String },
    #[classify(external)]
    StacInvalidGeoTransform,
    #[classify(external)]
    StacInvalidBbox,
    #[snafu(display("Irregular time dimensions are not supported by the STAC provider"))]
    #[classify(invalid_input)]
    StacIrregularTimeDimensionNotSupported,
    #[classify(invalid_input)]
    RasterDataTypeNotSupportByGdal,

    #[classify(invalid_input)]
    MissingSpatialReference,

    #[classify(invalid_input)]
    WcsVersionNotSupported,
    #[classify(invalid_input)]
    WcsGridOriginMustEqualBoundingboxUpperLeft,
    #[classify(invalid_input)]
    WcsBoundingboxCrsMustEqualGridBaseCrs,
    #[classify(invalid_input)]
    WcsInvalidGridOffsets,

    #[classify(invalid_input)]
    InvalidDatasetId,

    #[classify(external)]
    PangaeaNoTsv,
    #[classify(external)]
    GfbioMissingAbcdField,
    #[classify(invalid_input)]
    ExpectedExternalDataId,
    #[classify(invalid_input)]
    InvalidDataId,

    #[classify(not_found)]
    Nature40UnknownRasterDbname,
    #[classify(external)]
    Nature40WcsDatasetMissingLabelInMetadata,

    #[snafu(display("Spatial reference system '{srs_string}' is unknown"))]
    #[classify(invalid_input)]
    UnknownSrsString { srs_string: String },

    #[snafu(display("Axis ordering is unknown for SRS '{srs_string}'"))]
    #[classify(invalid_input)]
    AxisOrderingNotKnownForSrs { srs_string: String },

    #[snafu(display("Anonymous access is disabled, please log in"))]
    #[classify(unauthenticated)]
    AnonymousAccessDisabled,

    #[snafu(display("User registration is disabled"))]
    #[classify(permission_denied)]
    UserRegistrationDisabled,

    #[classify(not_found)]
    UserDoesNotExist,
    #[classify(not_found)]
    RoleDoesNotExist,
    #[classify(conflict)]
    RoleWithNameAlreadyExists,
    #[classify(conflict)]
    RoleAlreadyAssigned,
    #[classify(conflict)]
    RoleNotAssigned,

    #[snafu(display(
        "WCS request endpoint {} must match identifier {}",
        endpoint,
        identifier
    ))]
    #[classify(invalid_input)]
    WCSEndpointIdentifierMissmatch {
        endpoint: ProcessingGraphId,
        identifier: ProcessingGraphId,
    },
    #[snafu(display(
        "WCS request endpoint {} must match identifiers {}",
        endpoint,
        identifiers
    ))]
    #[classify(invalid_input)]
    WCSEndpointIdentifiersMissmatch {
        endpoint: ProcessingGraphId,
        identifiers: ProcessingGraphId,
    },
    #[snafu(display("WMS request endpoint {} must match layer {}", endpoint, layer))]
    #[classify(invalid_input)]
    WMSEndpointLayerMissmatch {
        endpoint: ProcessingGraphId,
        layer: ProcessingGraphId,
    },
    #[snafu(display(
        "WFS request endpoint {} must match type_names {}",
        endpoint,
        type_names
    ))]
    #[classify(invalid_input)]
    WFSEndpointTypeNamesMissmatch {
        endpoint: ProcessingGraphId,
        type_names: ProcessingGraphId,
    },
    #[snafu(display(
        "WMS unsupported image size: {}x{}, max is {}x{}",
        width,
        height,
        max_width,
        max_height
    ))]
    #[classify(invalid_input)]
    WMSInvalidImageSize {
        width: u32,
        height: u32,
        max_width: u32,
        max_height: u32,
    },

    #[snafu(context(false))]
    #[classify(label)]
    NetCdfCf4DProvider { source: NetCdfCf4DProviderError },

    #[classify(external)]
    AbcdUnitIdColumnMissingInDatabase,

    #[classify(invalid_input)]
    BaseUrlMustEndWithSlash,

    #[snafu(context(false))]
    #[classify(label)]
    LayerDb { source: crate::layers::LayerDbError },

    #[snafu(transparent)]
    #[classify(wrapping)]
    DatasetDb {
        source: crate::datasets::DatasetDbError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    ProcessingGraphDb {
        source: crate::processing_graphs::registry::ProcessingGraphDbError,
    },

    #[snafu(context(false), display("{source}"))]
    #[classify(wrapping)]
    ProjectDb {
        source: crate::projects::error::ProjectDbError,
    },

    #[snafu(display("Operator '{operator}' is unknown"))]
    #[classify(invalid_input)]
    UnknownOperator { operator: String },

    #[snafu(display("The id is expected to be an uuid, but it is '{found}'."))]
    #[classify(invalid_input)]
    IdStringMustBeUuid { found: String },

    #[snafu(context(false), display("TaskError: {}", source))]
    #[classify(label)]
    Task { source: crate::tasks::TaskError },

    #[snafu(display("'{id}' is not a known layer collection id"))]
    #[classify(not_found)]
    UnknownLayerCollectionId { id: LayerCollectionId },
    #[snafu(display("'{id}' is not a known layer id"))]
    #[classify(not_found)]
    UnknownLayerId { id: LayerId },
    #[classify(invalid_input)]
    InvalidLayerCollectionId,
    #[classify(invalid_input)]
    InvalidLayerId,

    #[snafu(context(false))]
    #[classify(label)]
    ProcessingGraphApi {
        source: crate::api::handlers::processing_graphs::ProcessingGraphApiError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    ProcessingGraphConversion {
        source: crate::api::model::processing_graphs::error::ProcessingGraphConversionError,
    },

    #[snafu(display("The sub path '{}' escapes the base path '{}'", sub_path.display(), base.display()))]
    #[classify(invalid_input, internal_message)]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[snafu(display("The sub path '{}' contains references to the parent '{}'", sub_path.display(), base.display()))]
    #[classify(invalid_input, internal_message)]
    PathMustNotContainParentReferences { base: PathBuf, sub_path: PathBuf },

    #[snafu(display("Time instance must be between {} and {}, but is {}", min.inner(), max.inner(), is))]
    #[classify(invalid_input)]
    InvalidTimeInstance {
        min: TimeInstance,
        max: TimeInstance,
        is: i64,
    },

    #[snafu(display("The code '{code}' of the spatial reference is not a number"))]
    #[classify(invalid_input)]
    ParseU32 {
        code: String,
        source: <u32 as std::str::FromStr>::Err,
    },
    #[snafu(display("InvalidSpatialReferenceString: {}", spatial_reference_string))]
    #[classify(invalid_input)]
    InvalidSpatialReferenceString { spatial_reference_string: String },

    #[snafu(context(false), display("OidcError: {}", source))]
    #[classify(label)]
    Oidc { source: crate::users::OidcError },

    #[snafu(display(
        "Could not resolve a Proj string for this SpatialReference: {}",
        spatial_ref
    ))]
    #[classify(invalid_input)]
    ProjStringUnresolvable { spatial_ref: SpatialReference },

    #[snafu(display(
        "Cannot resolve the query's BBOX ({:?}) in the selected SRS ({})",
        query_bbox,
        query_srs
    ))]
    #[classify(invalid_input)]
    UnresolvableQueryBoundingBox2DInSrs {
        query_srs: SpatialReference,
        query_bbox: crate::api::model::datatypes::BoundingBox2D,
    },

    #[snafu(display("Result Descriptor field '{}' {}", field, cause))]
    #[classify(invalid_input)]
    LayerResultDescriptorMissingFields { field: String, cause: String },

    #[classify(invalid_input)]
    ProviderDoesNotSupportBrowsing,

    #[classify(invalid_input)]
    InvalidPath,

    /// The request asks for something that the addressed resource does not support, e.g. a search
    /// type or the provenance of a data connector without provenance
    #[snafu(display("{message}"))]
    #[classify(invalid_input)]
    UnsupportedRequest { message: String },

    #[classify(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[snafu(display(
        "Unexpected database version during migration, expected `{}` but found `{}`",
        expected,
        found
    ))]
    #[classify(internal)]
    UnexpectedDatabaseVersionDuringMigration { expected: String, found: String },

    #[snafu(transparent)]
    #[classify(wrapping)]
    DatabaseSetup {
        source: crate::contexts::DatabaseSetupError,
    },

    #[snafu(display(
        "Aruna providers are no longer supported. Remove them before migrating. Existing Aruna providers (id, name): {}",
        providers.join(", ")
    ))]
    #[classify(internal)]
    ArunaProvidersExist { providers: Vec<String> },

    #[snafu(display("Raster band names must be unique. Found {duplicate_key} more than once."))]
    #[classify(invalid_input)]
    RasterBandNamesMustBeUnique { duplicate_key: String },
    #[snafu(display("Raster band names must not be empty"))]
    #[classify(invalid_input)]
    RasterBandNameMustNotBeEmpty,
    #[snafu(display("Raster band names must not be longer than 256 bytes"))]
    #[classify(invalid_input)]
    RasterBandNameTooLong,

    #[snafu(display("Resource id is invalid: type: {}, id: {}", resource_type, resource_id))]
    #[classify(invalid_input)]
    InvalidResourceId {
        resource_type: String,
        resource_id: String,
    },

    #[snafu(display("Unknown volume name: {}", volume_name))]
    #[classify(not_found)]
    UnknownVolumeName { volume_name: String },

    #[snafu(display("Cannot access path of volume with name {}", volume_name))]
    #[classify(internal)]
    CannotAccessVolumePath { volume_name: String },

    #[snafu(display("A provider with id '{}' already exists", provider_id))]
    #[classify(conflict)]
    ProviderIdAlreadyExists { provider_id: DataProviderId },

    #[snafu(display("An existing provider's type cannot be modified"))]
    #[classify(invalid_input)]
    ProviderTypeUnmodifiable,

    #[snafu(display("An existing provider's id cannot be modified"))]
    #[classify(invalid_input)]
    ProviderIdUnmodifiable,

    #[snafu(display("Resource '{name}' of kind {kind} does not exist or is not accessible"))]
    #[classify(not_found)]
    UnknownResource { kind: String, name: String },

    #[snafu(display("MachineLearning error: {}", source))]
    #[classify(
        label,
        recover(crate::machine_learning::error::MachineLearningError),
        fallback(internal)
    )]
    MachineLearning {
        // TODO: make `source: MachineLearningError`, once pro features is removed
        source: Box<dyn ErrorSource>,
    },

    #[classify(label)]
    DatasetName {
        source: crate::datasets::DatasetNameError,
    },

    #[classify(label)]
    MlModelName {
        source: geoengine_datatypes::machine_learning::MlModelNameError,
    },

    #[snafu(display("WildLIVE connector error: {source}"), context(false))]
    #[classify(label)]
    Wildlive {
        source: crate::datasets::external::WildliveError,
    },
    #[snafu(display(
        "Dataset tile time `{times:?}` conflict with existing times `{existing_times:?}`"
    ))]
    #[classify(conflict)]
    DatasetTileTimeConflict {
        times: Vec<TimeInterval>,
        existing_times: Vec<TimeInterval>,
    },
    #[snafu(display(
        "Dataset tile times `{times:?}` conflict with dataset regularity {time_dim:?}"
    ))]
    #[classify(conflict)]
    DatasetTileRegularTimeConflict {
        times: Vec<TimeInterval>,
        time_dim: RegularTimeDimension,
    },
    #[snafu(display(
        "Dataset tile z-index of files `{files:?}` conflict with existing tiles with the same z-indexes"
    ))]
    #[classify(conflict)]
    DatasetTileZIndexConflict { files: Vec<String> },

    #[snafu(transparent)]
    #[classify(wrapping)]
    Edr {
        source: crate::datasets::external::edr::EdrProviderError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    Gbif {
        source: crate::datasets::external::gbif::GbifError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    GfbioAbcd {
        source: crate::datasets::external::gfbio_abcd::GfbioAbcdError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    GfbioCollections {
        source: crate::datasets::external::gfbio_collections::GfbioCollectionsError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    Pangaea {
        source: crate::datasets::external::pangaea::PangaeaError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    SentinelS2L2aCogs {
        source: crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2aCogsError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    StacClient {
        source: crate::datasets::external::stac::StacClientError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    StacAuth {
        source: crate::datasets::external::stac::StacAuthError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    AddFromDirectory {
        source: crate::layers::add_from_directory::AddFromDirectoryError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    DbType {
        source: crate::contexts::DbTypeError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    ProcessingGraphJson {
        source: crate::processing_graphs::processing_graph::ProcessingGraphJsonError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    PlotQuery {
        source: crate::queries::plot::PlotQueryError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    CreateDatasetFromProcessingGraph {
        source: crate::datasets::CreateDatasetFromProcessingGraphError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    Wms {
        source: crate::api::handlers::wms::WmsError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    Upload {
        source: crate::api::handlers::upload::UploadError,
    },

    #[snafu(transparent)]
    #[classify(wrapping)]
    UploadInspection {
        source: crate::api::handlers::datasets::UploadInspectionError,
    },
}

/// The classification of [`Error::Unauthorized`], which wraps every error of the authentication
/// of a request: it is [`ErrorKind::Unauthenticated`] only for a genuine authentication failure,
/// i.e. a missing or invalid header, session or token. Other sources, e.g. an operation that
/// requires an admin or a database failure while loading the session, keep their own kind and
/// transience.
///
/// Its display text only names the category of its source, so it is a
/// [label](ErrorLevel::as_label) in both cases: the `detail` of an API response is the message of
/// the source, e.g. `User does not exist or password is wrong.`, while the type stays
/// `unauthorized` for a genuine authentication failure.
fn unauthorized_classification(source: &Error) -> ErrorLevel<'_> {
    match source.kind() {
        ErrorKind::Unauthenticated | ErrorKind::InvalidInput => Classification::unauthenticated()
            .embedding(source)
            .as_label(),
        ErrorKind::NotFound
        | ErrorKind::PermissionDenied
        | ErrorKind::Conflict
        | ErrorKind::External
        | ErrorKind::Internal
        | ErrorKind::Cancelled => ErrorLevel::label(source),
    }
}

/// Whether retrying a failed HTTP request to an external service may succeed: after a timeout,
/// a connection failure, rate limiting or a server error.
pub(crate) fn reqwest_transience(error: &reqwest::Error) -> Transience {
    let transient_status = error.status().is_some_and(is_transient_http_status);
    if error.is_timeout() || error.is_connect() || transient_status {
        Transience::Transient
    } else {
        Transience::Permanent
    }
}

/// Whether retrying a request that a service answered with `status` may succeed: after a server
/// error, rate limiting or a request timeout.
pub(crate) fn is_transient_http_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
        || matches!(
            status,
            reqwest::StatusCode::TOO_MANY_REQUESTS | reqwest::StatusCode::REQUEST_TIMEOUT
        )
}

problem_response_error!(Error);

impl DbDomainError for Error {}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

impl From<crate::datasets::DatasetNameError> for Error {
    fn from(source: crate::datasets::DatasetNameError) -> Self {
        Error::DatasetName { source }
    }
}

impl From<geoengine_datatypes::machine_learning::MlModelNameError> for Error {
    fn from(source: geoengine_datatypes::machine_learning::MlModelNameError) -> Self {
        Error::MlModelName { source }
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    use crate::api::handlers::ogc::error::OgcApiError;
    use crate::api::handlers::projects::ProjectHandlerError;
    use crate::api::model::responses::datasets::errors::AddDatasetTilesError;
    use crate::permissions::PermissionDbError;
    use crate::projects::ProjectId;
    use crate::projects::error::ProjectDbError;
    use crate::users::RoleDbError;
    use geoengine_datatypes::dataset::NamedData;
    use geoengine_error::{ErrorKind, Visibility};
    use geoengine_operators::source::GdalProcessPoolError;
    use geoengine_operators::source::gdal_worker_process::process_common::{
        IpcProcessError, IpcProcessGdalErrorKind,
    };

    #[test]
    fn it_delegates_wrapped_operator_errors_and_exposes_their_chain() {
        let error = Error::Operator {
            source: geoengine_operators::error::Error::UnknownDatasetName {
                name: NamedData::with_system_name("ndvi"),
            },
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(
            error.classified_source().map(ClassifiedError::kind),
            Some(ErrorKind::NotFound)
        );
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["Dataset name 'ndvi' does not exist or is not accessible"]
        );
    }

    /// A session lookup that gets no connection from the pool in time.
    fn session_lookup_pool_timeout() -> Error {
        Error::UserDb {
            source: crate::users::UserDbError::LoadSession {
                source: crate::util::postgres::DbError::Pool {
                    source: bb8_postgres::bb8::RunError::TimedOut,
                },
            },
        }
    }

    #[test]
    fn it_classifies_a_database_pool_timeout_as_transient() {
        let error = session_lookup_pool_timeout();

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_keeps_io_errors_of_server_files_internal() {
        let error = Error::Upload {
            source: crate::api::handlers::upload::UploadError::WriteUploadedFile {
                path: "/var/lib/geoengine/upload/file.csv".into(),
                source: std::io::Error::other("permission denied"),
            },
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert_eq!(error.visibility(), Visibility::Internal);
        assert!(!error.is_transient());
        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_classifies_missing_authentication_as_unauthenticated() {
        let error = Error::Unauthorized {
            source: Box::new(Error::MissingAuthorizationHeader),
        };

        assert_eq!(error.kind(), ErrorKind::Unauthenticated);
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["Header with authorization token not provided."]
        );
    }

    #[test]
    fn it_classifies_duplicates_as_conflicts() {
        let error = Error::Duplicate {
            reason: "E-mail already exists".to_string(),
        };

        assert_eq!(error.kind(), ErrorKind::Conflict);
        assert_eq!(error.visibility(), Visibility::Public);
    }

    #[test]
    fn it_delegates_handler_errors_to_the_project_database_error() {
        let project = ProjectId::from_u128(0x1);
        let error = ProjectHandlerError::LoadProjectVersion {
            source: ProjectDbError::ProjectNotFound { project },
        };

        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(
            ErrorReport::public(&error).messages(),
            [
                "Could not load project version".to_string(),
                format!("Project {project} does not exist")
            ]
        );
    }

    #[test]
    fn it_takes_kind_and_transience_of_a_pool_timeout_inside_a_permission_db_error() {
        let error = Error::PermissionDb {
            source: PermissionDbError::CheckAdmin {
                user: crate::users::UserId::from_u128(1),
                source: crate::util::postgres::DbError::Pool {
                    source: bb8_postgres::bb8::RunError::TimedOut,
                },
            },
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_classifies_a_missing_admin_privilege_inside_unauthorized_as_permission_denied() {
        let error = Error::Unauthorized {
            source: Box::new(Error::OperationRequiresAdminPrivilige),
        };

        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }

    #[test]
    fn it_keeps_a_session_lookup_timeout_inside_unauthorized_internal_and_transient() {
        let error = Error::Unauthorized {
            source: Box::new(session_lookup_pool_timeout()),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_delegates_role_db_errors_to_their_source() {
        let error = Error::RoleDb {
            source: RoleDbError::RoleAlreadyExists {
                role_name: "foo".to_string(),
            },
        };

        assert_eq!(error.kind(), ErrorKind::Conflict);
    }

    #[test]
    fn it_stays_transient_below_a_level_with_an_own_kind() {
        let error = OgcApiError::Service {
            source: session_lookup_pool_timeout(),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_keeps_a_cancelled_query_cancelled_when_wrapped() {
        let wrapped = Error::Operator {
            source: geoengine_operators::error::Error::QueryCanceled,
        };

        assert_eq!(wrapped.kind(), ErrorKind::Cancelled);
        assert!(!wrapped.is_transient());

        let caused = OgcApiError::Service { source: wrapped };

        assert_eq!(caused.kind(), ErrorKind::Cancelled);
        assert!(!caused.is_transient());
    }

    #[test]
    fn it_blames_the_request_only_for_bad_tile_files() {
        let missing_file = AddDatasetTilesError::CannotOpenTileFile {
            source: GdalProcessPoolError::IpcProcessError {
                source: IpcProcessError::GdalError {
                    kind: IpcProcessGdalErrorKind::FileNotFound,
                    details: "tile.tif: No such file or directory".to_string(),
                },
            },
            file_path: "tile.tif".to_string(),
        };
        let worker_panic = AddDatasetTilesError::CannotOpenTileFile {
            source: GdalProcessPoolError::WorkerPanic,
            file_path: "tile.tif".to_string(),
        };

        assert_eq!(missing_file.kind(), ErrorKind::InvalidInput);
        assert_eq!(worker_panic.kind(), ErrorKind::Internal);
    }
}
