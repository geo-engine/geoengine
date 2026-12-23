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
    classified_error,
};
use std::fmt;
use std::path::PathBuf;
use strum::IntoStaticStr;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[classified_error(debug = false)]
#[derive(IntoStaticStr)]
pub enum Error {
    #[error(transparent)]
    DataType {
        source: geoengine_datatypes::error::Error,
    },
    #[error(transparent)]
    Operator {
        source: geoengine_operators::error::Error,
    },
    #[error(invalid_input, internal_message, "Uuid error: {source}")]
    Uuid { source: uuid::Error },
    #[error(internal, "Serde json error: {source}")]
    SerdeJson { source: serde_json::Error },
    #[error(internal)]
    Io { source: std::io::Error },
    /// The web server failed to bind or to run.
    #[error(wrapping, "The web server failed")]
    WebServer {
        source: crate::server::WebServerError,
    },
    #[error(internal)]
    TokioJoin { source: tokio::task::JoinError },

    #[error(internal)]
    TokioSignal { source: std::io::Error },

    #[error(external, transience = reqwest_transience)]
    Reqwest { source: reqwest::Error },
    #[error(invalid_input, internal_message, "Unable to parse url: {source}")]
    Url { source: url::ParseError },
    #[error(internal)]
    Proj { source: proj::ProjError },

    #[error(internal, no_context)]
    TraceOltp {
        source: opentelemetry_otlp::ExporterBuildError,
    },

    #[error(internal)]
    TokioChannelSend,

    #[error(
        invalid_input,
        internal_message,
        "Unable to parse query string: {}",
        source
    )]
    UnableToParseQueryString { source: serde_urlencoded::de::Error },

    #[error(internal, "Unable to serialize query string: {}", source)]
    UnableToSerializeQueryString {
        source: serde_urlencoded::ser::Error,
    },

    #[error(internal)]
    ServerStartup,

    /// Invalid settings of the server
    #[error(internal, "Invalid config: {}", reason)]
    InvalidConfig { reason: String },
    #[error(
        invalid_input,
        caused_by,
        no_context,
        "The data connector definition is invalid"
    )]
    InvalidDataConnectorDefinition {
        source: crate::datasets::external::stac::StacDefinitionError,
    },
    #[error(internal, "Registration failed: {}", reason)]
    RegistrationFailed { reason: String },
    #[error(conflict, "Tried to create duplicate: {}", reason)]
    Duplicate { reason: String },
    #[error(unauthenticated, "User does not exist or password is wrong.")]
    LoginFailed,
    #[error(internal)]
    LogoutFailed,
    #[error(unauthenticated, "The session id is invalid.")]
    InvalidSession,
    #[error(unauthenticated, "Invalid admin token")]
    InvalidAdminToken,
    #[error(unauthenticated, "Header with authorization token not provided.")]
    MissingAuthorizationHeader,
    #[error(unauthenticated, "Authentication scheme must be Bearer.")]
    InvalidAuthorizationScheme,

    #[error(with = unauthorized_classification, "Authorization error: {}", source)]
    Unauthorized { source: Box<Error> },
    #[error(permission_denied)]
    AccessDenied,
    #[error(internal, "Failed to create the project.")]
    ProjectCreateFailed,
    #[error(internal, "Failed to list projects.")]
    ProjectListFailed,
    #[error(internal, "The project failed to load.")]
    ProjectLoadFailed,
    #[error(internal, "Failed to update the project.")]
    ProjectUpdateFailed,
    #[error(internal, "Failed to delete the project.")]
    ProjectDeleteFailed,
    #[error(permission_denied)]
    PermissionFailed,
    #[error(
        label,
        recover(crate::permissions::PermissionDbError),
        fallback(permission_denied, internal_message),
        "A permission error occurred"
    )]
    PermissionDb { source: Box<dyn ErrorSource> },
    #[error(
        label,
        recover(crate::users::RoleDbError),
        fallback(internal),
        "A role error occurred"
    )]
    RoleDb { source: Box<dyn ErrorSource> },
    #[error(permission_denied)]
    ProjectDbUnauthorized,

    #[error(invalid_input)]
    InvalidNamespace,

    #[error(invalid_input)]
    InvalidSpatialReference,
    #[error(
        invalid_input,
        "SpatialReferenceMissmatch: Found {}, expected: {}",
        found,
        expected
    )]
    SpatialReferenceMissmatch {
        found: SpatialReferenceOption,
        expected: SpatialReferenceOption,
    },

    #[error(invalid_input)]
    InvalidWfsTypeNames,

    #[error(not_found)]
    NoProcessingGraphForGivenId,

    #[error(internal)]
    TokioPostgres {
        source: bb8_postgres::tokio_postgres::Error,
    },

    #[error(internal, transient)]
    TokioPostgresTimeout,

    #[error(
        internal,
        "Database cannot be cleared on startup because it was started without that setting before."
    )]
    ClearDatabaseOnStartupNotAllowed,

    #[error(internal, "Database schema must not be `public`.")]
    InvalidDatabaseSchema,

    #[error(invalid_input, "Identifier does not have the right format.")]
    InvalidUuid,
    #[error(internal)]
    SessionNotInitialized,

    #[error(internal)]
    ConfigLockFailed,

    #[error(internal)]
    Config { source: config::ConfigError },

    #[error(internal, "Unable to parse IP address: {source}")]
    AddrParse { source: std::net::AddrParseError },

    #[error(internal, "Missing working directory")]
    MissingWorkingDirectory { source: std::io::Error },

    #[error(internal)]
    MissingSettingsDirectory,

    #[error(invalid_input)]
    DataIdTypeMissMatch,
    #[error(not_found)]
    UnknownDataId,
    #[error(not_found, "The data connector does not exist or is not accessible")]
    UnknownProviderId,
    #[error(invalid_input)]
    MissingDatasetId,

    #[error(not_found, "The dataset does not exist or is not accessible")]
    UnknownDatasetId,

    #[error(permission_denied)]
    OperationRequiresAdminPrivilige,
    #[error(permission_denied)]
    OperationRequiresOwnerPermission,

    #[error(
        permission_denied,
        "Permission denied for dataset with id {:?}",
        dataset
    )]
    DatasetPermissionDenied { dataset: DatasetId },

    #[error(
        permission_denied,
        "Updating permission ({}, {:?}, {}) denied",
        role,
        dataset,
        permission
    )]
    UpdateDatasetPermission {
        role: String,
        dataset: DatasetId,
        permission: String,
    },

    #[error(
        conflict,
        "Permission ({}, {:?}, {}) already exists",
        role,
        dataset,
        permission
    )]
    DuplicateDatasetPermission {
        role: String,
        dataset: DatasetId,
        permission: String,
    },

    // TODO: move to pro folder, because permissions are pro only
    #[error(permission_denied, "Permission denied")]
    PermissionDenied,

    #[error(
        invalid_input,
        "Parameter {} must have length between {} and {}",
        parameter,
        min,
        max
    )]
    InvalidStringLength {
        parameter: String,
        min: usize,
        max: usize,
    },

    #[error(invalid_input, "Limit must be <= {}", limit)]
    InvalidListLimit { limit: usize },

    #[error(
        invalid_input,
        "Band {band} does not exist, the processing graph has {count} bands"
    )]
    FootprintBandOutOfRange { band: u32, count: u32 },

    #[error(invalid_input)]
    UploadFieldMissingFileName,
    #[error(not_found)]
    UnknownUploadId,
    #[error(invalid_input)]
    PathIsNotAFile,
    #[error(
        invalid_input,
        internal_message,
        "Failed loading multipart body: {reason}"
    )]
    Multipart { reason: String },
    #[error(invalid_input)]
    InvalidUploadFileName,
    #[error(invalid_input)]
    InvalidDatasetIdNamespace,
    #[error(conflict)]
    DuplicateDatasetId,
    #[error(conflict, "Dataset name '{}' already exists", dataset_name)]
    DatasetNameAlreadyExists { dataset_name: String },
    #[error(
        not_found,
        "Dataset with name '{}' does not exist or is not accessible",
        dataset_name
    )]
    UnknownDatasetName { dataset_name: String },
    #[error(invalid_input)]
    InvalidDatasetName,
    #[error(invalid_input, "Layer name '{layer_name}' is invalid")]
    DatasetInvalidLayerName { layer_name: String },
    #[error(invalid_input)]
    DatasetHasNoAutoImportableLayer,
    #[error(internal, "GdalError: {}", source)]
    Gdal { source: gdal::errors::GdalError },
    #[error(invalid_input)]
    EmptyDatasetCannotBeImported,
    #[error(invalid_input)]
    NoMainFileCandidateFound,
    #[error(invalid_input)]
    NoFeatureDataTypeForColumnDataType,

    #[error(invalid_input, "Spatial reference '{srs_string}' is unknown")]
    UnknownSpatialReference { srs_string: String },

    #[error(internal)]
    NotYetImplemented,

    #[error(invalid_input, "Band '{band_name}' does not exist")]
    StacNoSuchBand { band_name: String },
    #[error(external)]
    StacInvalidGeoTransform,
    #[error(external)]
    StacInvalidBbox,
    #[error(
        invalid_input,
        "Irregular time dimensions are not supported by the STAC provider"
    )]
    StacIrregularTimeDimensionNotSupported,
    #[error(
        external,
        internal_message,
        "Failed to parse stac response from '{url}'. Error: {error}\nOriginal Response: {response}"
    )]
    StacJsonResponse {
        url: String,
        response: String,
        error: serde_json::Error,
    },
    #[error(invalid_input)]
    RasterDataTypeNotSupportByGdal,

    #[error(invalid_input)]
    MissingSpatialReference,

    #[error(invalid_input)]
    WcsVersionNotSupported,
    #[error(invalid_input)]
    WcsGridOriginMustEqualBoundingboxUpperLeft,
    #[error(invalid_input)]
    WcsBoundingboxCrsMustEqualGridBaseCrs,
    #[error(invalid_input)]
    WcsInvalidGridOffsets,

    #[error(invalid_input)]
    InvalidDatasetId,

    #[error(external)]
    PangaeaNoTsv,
    #[error(external)]
    GfbioMissingAbcdField,
    #[error(
        external,
        "The response from the EDR server does not match the expected format."
    )]
    EdrInvalidMetadataFormat,
    #[error(invalid_input)]
    ExpectedExternalDataId,
    #[error(invalid_input)]
    InvalidDataId,

    #[error(not_found)]
    Nature40UnknownRasterDbname,
    #[error(external)]
    Nature40WcsDatasetMissingLabelInMetadata,

    #[error(internal, "FlexiLogger initialization error")]
    Logger {
        source: flexi_logger::FlexiLoggerError,
    },

    #[error(invalid_input, "Spatial reference system '{srs_string}' is unknown")]
    UnknownSrsString { srs_string: String },

    #[error(invalid_input, "Axis ordering is unknown for SRS '{srs_string}'")]
    AxisOrderingNotKnownForSrs { srs_string: String },

    #[error(unauthenticated, "Anonymous access is disabled, please log in")]
    AnonymousAccessDisabled,

    #[error(permission_denied, "User registration is disabled")]
    UserRegistrationDisabled,

    #[error(not_found, "User with id {user_id} does not exist.")]
    UserDoesNotExist { user_id: crate::users::UserId },
    #[error(not_found)]
    RoleDoesNotExist,
    #[error(conflict)]
    RoleWithNameAlreadyExists,
    #[error(conflict)]
    RoleAlreadyAssigned,
    #[error(conflict)]
    RoleNotAssigned,

    #[error(
        invalid_input,
        "WCS request endpoint {} must match identifier {}",
        endpoint,
        identifier
    )]
    WCSEndpointIdentifierMissmatch {
        endpoint: ProcessingGraphId,
        identifier: ProcessingGraphId,
    },
    #[error(
        invalid_input,
        "WCS request endpoint {} must match identifiers {}",
        endpoint,
        identifiers
    )]
    WCSEndpointIdentifiersMissmatch {
        endpoint: ProcessingGraphId,
        identifiers: ProcessingGraphId,
    },
    #[error(
        invalid_input,
        "WMS request endpoint {} must match layer {}",
        endpoint,
        layer
    )]
    WMSEndpointLayerMissmatch {
        endpoint: ProcessingGraphId,
        layer: ProcessingGraphId,
    },
    #[error(
        invalid_input,
        "WFS request endpoint {} must match type_names {}",
        endpoint,
        type_names
    )]
    WFSEndpointTypeNamesMissmatch {
        endpoint: ProcessingGraphId,
        type_names: ProcessingGraphId,
    },
    #[error(
        invalid_input,
        "WMS unsupported image size: {}x{}, max is {}x{}",
        width,
        height,
        max_width,
        max_height
    )]
    WMSInvalidImageSize {
        width: u32,
        height: u32,
        max_width: u32,
        max_height: u32,
    },

    #[error(label, no_context)]
    NetCdfCf4DProvider { source: NetCdfCf4DProviderError },

    #[error(external)]
    AbcdUnitIdColumnMissingInDatabase,

    #[error(invalid_input)]
    BaseUrlMustEndWithSlash,

    #[error(label, no_context)]
    LayerDb { source: crate::layers::LayerDbError },

    #[error(wrapping, no_context, "{source}")]
    ProjectDb {
        source: crate::projects::error::ProjectDbError,
    },

    #[error(invalid_input, "Operator '{operator}' is unknown")]
    UnknownOperator { operator: String },

    #[error(
        invalid_input,
        "The id is expected to be an uuid, but it is '{found}'."
    )]
    IdStringMustBeUuid { found: String },

    #[error(label, no_context, "TaskError: {}", source)]
    Task { source: crate::tasks::TaskError },

    #[error(not_found, "'{id}' is not a known layer collection id")]
    UnknownLayerCollectionId { id: LayerCollectionId },
    #[error(not_found, "'{id}' is not a known layer id")]
    UnknownLayerId { id: LayerId },
    #[error(invalid_input)]
    InvalidLayerCollectionId,
    #[error(invalid_input)]
    InvalidLayerId,

    #[error(label, no_context)]
    ProcessingGraphApi {
        source: crate::api::handlers::processing_graphs::ProcessingGraphApiError,
    },

    #[error(invalid_input)]
    Api { source: anyhow::Error },

    #[error(
        invalid_input,
        internal_message,
        "The sub path '{}' escapes the base path '{}'",
        sub_path.display(),
        base.display()
    )]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[error(
        invalid_input,
        internal_message,
        "The sub path '{}' contains references to the parent '{}'",
        sub_path.display(),
        base.display()
    )]
    PathMustNotContainParentReferences { base: PathBuf, sub_path: PathBuf },

    #[error(
        invalid_input,
        "Time instance must be between {} and {}, but is {}",
        min.inner(),
        max.inner(),
        is
    )]
    InvalidTimeInstance {
        min: TimeInstance,
        max: TimeInstance,
        is: i64,
    },

    #[error(invalid_input, internal_message, "ParseU32: {}", source)]
    ParseU32 {
        source: <u32 as std::str::FromStr>::Err,
    },
    #[error(
        invalid_input,
        "InvalidSpatialReferenceString: {}",
        spatial_reference_string
    )]
    InvalidSpatialReferenceString { spatial_reference_string: String },

    #[error(label, no_context, "OidcError: {}", source)]
    Oidc { source: crate::users::OidcError },

    #[error(
        invalid_input,
        "Could not resolve a Proj string for this SpatialReference: {}",
        spatial_ref
    )]
    ProjStringUnresolvable { spatial_ref: SpatialReference },

    #[error(
        invalid_input,
        "Cannot resolve the query's BBOX ({:?}) in the selected SRS ({})",
        query_bbox,
        query_srs
    )]
    UnresolvableQueryBoundingBox2DInSrs {
        query_srs: SpatialReference,
        query_bbox: crate::api::model::datatypes::BoundingBox2D,
    },

    #[error(invalid_input, "Result Descriptor field '{}' {}", field, cause)]
    LayerResultDescriptorMissingFields { field: String, cause: String },

    #[error(invalid_input)]
    ProviderDoesNotSupportBrowsing,

    #[error(invalid_input)]
    InvalidPath,

    /// The request asks for something that the addressed resource does not support, e.g. a search
    /// type or the provenance of a data connector without provenance
    #[error(invalid_input, "{message}")]
    UnsupportedRequest { message: String },

    #[error(invalid_input, internal_message, "Invalid number: {}", source)]
    InvalidNumber { source: typed_floats::InvalidNumber },

    #[error(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[error(
        internal,
        "Unexpected database version during migration, expected `{}` but found `{}`",
        expected,
        found
    )]
    UnexpectedDatabaseVersionDuringMigration { expected: String, found: String },

    #[error(
        internal,
        "Aruna providers are no longer supported. Remove them before migrating. Existing Aruna providers (id, name): {}",
        providers.join(", ")
    )]
    ArunaProvidersExist { providers: Vec<String> },

    #[error(
        invalid_input,
        "Raster band names must be unique. Found {duplicate_key} more than once."
    )]
    RasterBandNamesMustBeUnique { duplicate_key: String },
    #[error(invalid_input, "Raster band names must not be empty")]
    RasterBandNameMustNotBeEmpty,
    #[error(invalid_input, "Raster band names must not be longer than 256 bytes")]
    RasterBandNameTooLong,

    #[error(
        invalid_input,
        "Resource id is invalid: type: {}, id: {}",
        resource_type,
        resource_id
    )]
    InvalidResourceId {
        resource_type: String,
        resource_id: String,
    },

    #[error(not_found, "Unknown volume name: {}", volume_name)]
    UnknownVolumeName { volume_name: String },

    #[error(internal, "Cannot access path of volume with name {}", volume_name)]
    CannotAccessVolumePath { volume_name: String },

    #[error(conflict, "A provider with id '{}' already exists", provider_id)]
    ProviderIdAlreadyExists { provider_id: DataProviderId },

    #[error(invalid_input, "An existing provider's type cannot be modified")]
    ProviderTypeUnmodifiable,

    #[error(invalid_input, "An existing provider's id cannot be modified")]
    ProviderIdUnmodifiable,

    #[error(
        not_found,
        "Resource '{name}' of kind {kind} does not exist or is not accessible"
    )]
    UnknownResource { kind: String, name: String },

    #[error(
        label,
        recover(crate::machine_learning::error::MachineLearningError),
        fallback(internal),
        "MachineLearning error: {}",
        source
    )]
    MachineLearning {
        // TODO: make `source: MachineLearningError`, once pro features is removed
        source: Box<dyn ErrorSource>,
    },

    #[error(label)]
    DatasetName {
        source: crate::datasets::DatasetNameError,
    },

    #[error(label)]
    MlModelName {
        source: geoengine_datatypes::machine_learning::MlModelNameError,
    },

    #[error(label, no_context, "WildLIVE connector error: {source}")]
    Wildlive {
        source: crate::datasets::external::WildliveError,
    },
    #[error(
        conflict,
        "Dataset tile time `{times:?}` conflict with existing times `{existing_times:?}`"
    )]
    DatasetTileTimeConflict {
        times: Vec<TimeInterval>,
        existing_times: Vec<TimeInterval>,
    },
    #[error(
        conflict,
        "Dataset tile times `{times:?}` conflict with dataset regularity {time_dim:?}"
    )]
    DatasetTileRegularTimeConflict {
        times: Vec<TimeInterval>,
        time_dim: RegularTimeDimension,
    },
    #[error(
        conflict,
        "Dataset tile z-index of files `{files:?}` conflict with existing tiles with the same z-indexes"
    )]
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

impl From<axum::extract::multipart::MultipartError> for Error {
    fn from(source: axum::extract::multipart::MultipartError) -> Self {
        Self::Multipart {
            reason: source.body_text(),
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
    use geoengine_operators::source::level_reader::LevelReadError;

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
            ["Dataset with name 'ndvi' does not exist or is not accessible"]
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
            }
            .into(),
            file_path: "tile.tif".to_string(),
        };
        let worker_panic = AddDatasetTilesError::CannotOpenTileFile {
            source: GdalProcessPoolError::WorkerPanic.into(),
            file_path: "tile.tif".to_string(),
        };

        let missing_natively = AddDatasetTilesError::CannotOpenTileFile {
            source: LevelReadError::NotFound {
                file: "tile.tif".to_string(),
            },
            file_path: "tile.tif".to_string(),
        };
        let declined_without_workers = AddDatasetTilesError::CannotOpenTileFile {
            source: LevelReadError::Declined {
                file: "tile.tif".to_string(),
                source: std::sync::Arc::new(std::io::Error::other("no GDAL workers")),
            },
            file_path: "tile.tif".to_string(),
        };

        assert_eq!(missing_file.kind(), ErrorKind::InvalidInput);
        assert_eq!(worker_panic.kind(), ErrorKind::Internal);
        assert_eq!(missing_natively.kind(), ErrorKind::InvalidInput);
        assert_eq!(declined_without_workers.kind(), ErrorKind::Internal);
    }
}
