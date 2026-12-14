use crate::api::model::datatypes::{
    DatasetId, SpatialReference, SpatialReferenceOption, TimeInstance, TimeInterval,
};
use crate::datasets::external::netcdfcf::NetCdfCf4DProviderError;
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
    #[snafu(display("Uuid error: {source}"))]
    #[classify(invalid_input, internal_message)]
    Uuid { source: uuid::Error },
    #[snafu(display("Serde json error: {source}"))]
    #[classify(internal)]
    SerdeJson { source: serde_json::Error },
    #[classify(internal)]
    Io { source: std::io::Error },
    /// The web server failed to bind or to run.
    #[snafu(display("The web server failed"))]
    #[classify(wrapping)]
    WebServer {
        source: crate::server::WebServerError,
    },
    #[classify(internal)]
    TokioJoin { source: tokio::task::JoinError },

    #[classify(internal)]
    TokioSignal { source: std::io::Error },

    #[classify(external, transience = reqwest_transience)]
    Reqwest { source: reqwest::Error },
    #[snafu(display("Unable to parse url: {source}"))]
    #[classify(invalid_input, internal_message)]
    Url { source: url::ParseError },
    #[classify(internal)]
    Proj { source: proj::ProjError },

    #[snafu(context(false))]
    #[classify(internal)]
    TraceOltp {
        source: opentelemetry_otlp::ExporterBuildError,
    },

    #[classify(internal)]
    TokioChannelSend,

    #[snafu(display("Unable to parse query string: {}", source))]
    #[classify(invalid_input, internal_message)]
    UnableToParseQueryString { source: serde_urlencoded::de::Error },

    #[snafu(display("Unable to serialize query string: {}", source))]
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
    #[classify(internal)]
    LogoutFailed,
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
    #[classify(
        label,
        recover(crate::permissions::PermissionDbError),
        fallback(permission_denied, internal_message)
    )]
    PermissionDb { source: Box<dyn ErrorSource> },
    #[snafu(display("A role error occurred"))]
    #[classify(label, recover(crate::users::RoleDbError), fallback(internal))]
    RoleDb { source: Box<dyn ErrorSource> },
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

    #[classify(internal)]
    TokioPostgres {
        source: bb8_postgres::tokio_postgres::Error,
    },

    #[classify(internal, transient)]
    TokioPostgresTimeout,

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
    #[snafu(display("Failed loading multipart body: {reason}"))]
    #[classify(invalid_input, internal_message)]
    Multipart {
        // TODO: this error is not send, so this does not work
        // source: actix_multipart::MultipartError,
        reason: String,
    },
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
    #[snafu(display("GdalError: {}", source))]
    #[classify(internal)]
    Gdal { source: gdal::errors::GdalError },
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
    #[snafu(display(
        "Failed to parse stac response from '{url}'. Error: {error}\nOriginal Response: {response}"
    ))]
    #[classify(external, internal_message)]
    StacJsonResponse {
        url: String,
        response: String,
        error: serde_json::Error,
    },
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
    #[snafu(display("The response from the EDR server does not match the expected format."))]
    #[classify(external)]
    EdrInvalidMetadataFormat,
    #[classify(invalid_input)]
    ExpectedExternalDataId,
    #[classify(invalid_input)]
    InvalidDataId,

    #[classify(not_found)]
    Nature40UnknownRasterDbname,
    #[classify(external)]
    Nature40WcsDatasetMissingLabelInMetadata,

    #[snafu(display("FlexiLogger initialization error"))]
    #[classify(internal)]
    Logger {
        source: flexi_logger::FlexiLoggerError,
    },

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

    #[classify(invalid_input)]
    Api { source: anyhow::Error },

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

    #[snafu(display("ParseU32: {}", source))]
    #[classify(invalid_input, internal_message)]
    ParseU32 {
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

    #[snafu(display("Invalid number: {}", source))]
    #[classify(invalid_input, internal_message)]
    InvalidNumber { source: typed_floats::InvalidNumber },

    #[classify(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[snafu(display(
        "Unexpected database version during migration, expected `{}` but found `{}`",
        expected,
        found
    ))]
    #[classify(internal)]
    UnexpectedDatabaseVersionDuringMigration { expected: String, found: String },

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

/// The classification of a failure to get a database connection from the pool: only a timeout of
/// the pool is transient.
pub(crate) fn bb8_classification(
    source: &bb8_postgres::bb8::RunError<tokio_postgres::Error>,
) -> ErrorLevel<'static> {
    match source {
        bb8_postgres::bb8::RunError::User(_) => Classification::internal().into(),
        bb8_postgres::bb8::RunError::TimedOut => Classification::internal().transient().into(),
    }
}

/// Whether retrying a failed HTTP request to an external service may succeed: after a timeout,
/// a connection failure, rate limiting or an unavailable gateway or service.
pub(crate) fn reqwest_transience(error: &reqwest::Error) -> Transience {
    let transient_status = error.status().is_some_and(|status| {
        matches!(
            status,
            reqwest::StatusCode::TOO_MANY_REQUESTS
                | reqwest::StatusCode::BAD_GATEWAY
                | reqwest::StatusCode::SERVICE_UNAVAILABLE
                | reqwest::StatusCode::GATEWAY_TIMEOUT
        )
    });
    if error.is_timeout() || error.is_connect() || transient_status {
        Transience::Transient
    } else {
        Transience::Permanent
    }
}

problem_response_error!(Error);

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", ErrorReport::new(self))
    }
}

impl From<bb8_postgres::bb8::RunError<<bb8_postgres::PostgresConnectionManager<bb8_postgres::tokio_postgres::NoTls> as bb8_postgres::bb8::ManageConnection>::Error>> for Error {
    fn from(e: bb8_postgres::bb8::RunError<<bb8_postgres::PostgresConnectionManager<bb8_postgres::tokio_postgres::NoTls> as bb8_postgres::bb8::ManageConnection>::Error>) -> Self {
        match e {
            bb8_postgres::bb8::RunError::User(e) => Self::TokioPostgres { source: e },
            bb8_postgres::bb8::RunError::TimedOut => Self::TokioPostgresTimeout,
        }
    }
}

// TODO: remove automatic conversion to our Error because we do not want to leak database internals in the API

impl From<bb8_postgres::tokio_postgres::error::Error> for Error {
    fn from(e: bb8_postgres::tokio_postgres::error::Error) -> Self {
        Self::TokioPostgres { source: e }
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::SerdeJson { source: e }
    }
}

impl From<serde_urlencoded::de::Error> for Error {
    fn from(e: serde_urlencoded::de::Error) -> Self {
        Self::UnableToParseQueryString { source: e }
    }
}

impl From<serde_urlencoded::ser::Error> for Error {
    fn from(e: serde_urlencoded::ser::Error) -> Self {
        Self::UnableToSerializeQueryString { source: e }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io { source: e }
    }
}

impl From<gdal::errors::GdalError> for Error {
    fn from(gdal_error: gdal::errors::GdalError) -> Self {
        Self::Gdal { source: gdal_error }
    }
}

impl From<reqwest::Error> for Error {
    fn from(source: reqwest::Error) -> Self {
        Self::Reqwest { source }
    }
}

impl From<actix_multipart::MultipartError> for Error {
    fn from(source: actix_multipart::MultipartError) -> Self {
        Self::Multipart {
            reason: source.to_string(),
        }
    }
}

impl From<url::ParseError> for Error {
    fn from(source: url::ParseError) -> Self {
        Self::Url { source }
    }
}

impl From<flexi_logger::FlexiLoggerError> for Error {
    fn from(source: flexi_logger::FlexiLoggerError) -> Self {
        Self::Logger { source }
    }
}

impl From<proj::ProjError> for Error {
    fn from(source: proj::ProjError) -> Self {
        Self::Proj { source }
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(source: tokio::task::JoinError) -> Self {
        Error::TokioJoin { source }
    }
}

impl From<typed_floats::InvalidNumber> for Error {
    fn from(source: typed_floats::InvalidNumber) -> Self {
        Error::InvalidNumber { source }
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

    #[test]
    fn it_classifies_a_database_pool_timeout_as_transient() {
        let error = Error::TokioPostgresTimeout;

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_keeps_io_errors_internal() {
        let error = Error::Io {
            source: std::io::Error::other("/var/lib/geoengine/upload: permission denied"),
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
            source: Box::new(PermissionDbError::Bb8 {
                source: bb8_postgres::bb8::RunError::TimedOut,
            }),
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
            source: Box::new(Error::TokioPostgresTimeout),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert!(error.is_transient());
    }

    #[test]
    fn it_delegates_role_db_errors_to_the_recovered_source() {
        let error = Error::RoleDb {
            source: Box::new(RoleDbError::RoleAlreadyExists {
                role_name: "foo".to_string(),
            }),
        };

        assert_eq!(error.kind(), ErrorKind::Conflict);
    }

    #[test]
    fn it_stays_transient_below_a_level_with_an_own_kind() {
        let error = OgcApiError::Service {
            source: Error::TokioPostgresTimeout,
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
