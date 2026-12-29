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
    #[error(invalid_input, "The id '{id}' is not a UUID")]
    Uuid { id: String, source: uuid::Error },
    /// The web server failed to bind or to run.
    #[error(wrapping, "The web server failed")]
    WebServer {
        source: crate::server::WebServerError,
    },
    /// The request itself is malformed, e.g. its query string.
    #[error(transparent)]
    Request {
        source: crate::util::problem::RequestError,
    },
    #[error(transparent)]
    SpawnedTask {
        source: geoengine_operators::util::SpawnedTaskError,
    },

    #[error(internal)]
    TokioSignal { source: std::io::Error },

    /// The address of the server, which its `[web]` settings define, is not a valid URL.
    #[error(internal, "The address '{url}' of the server is not a valid URL")]
    InvalidServerUrl {
        url: String,
        source: url::ParseError,
    },
    /// A URL of the server, e.g. a link in a response, cannot be built from its address.
    #[error(internal, "Cannot join the path '{path}' to the server URL '{base}'")]
    JoinServerUrl {
        base: url::Url,
        path: String,
        source: url::ParseError,
    },

    #[error(internal)]
    TokioChannelSend,

    #[error(internal, "Cannot serialize the query string")]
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
    #[error(label, "A permission error occurred")]
    PermissionDb {
        source: crate::permissions::PermissionDbError,
    },
    #[error(label, "A role error occurred")]
    RoleDb { source: crate::users::RoleDbError },
    #[error(transparent)]
    UserDb { source: crate::users::UserDbError },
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
    #[error(invalid_input)]
    ExpectedExternalDataId,
    #[error(invalid_input)]
    InvalidDataId,

    #[error(not_found)]
    Nature40UnknownRasterDbname,
    #[error(external)]
    Nature40WcsDatasetMissingLabelInMetadata,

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

    #[error(transparent)]
    DatasetDb {
        source: crate::datasets::DatasetDbError,
    },

    #[error(transparent)]
    ProcessingGraphDb {
        source: crate::processing_graphs::registry::ProcessingGraphDbError,
    },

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

    #[error(transparent)]
    ProcessingGraphConversion {
        source: crate::api::model::processing_graphs::error::ProcessingGraphConversionError,
    },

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

    #[error(
        invalid_input,
        "The code '{code}' of the spatial reference is not a number"
    )]
    ParseU32 {
        code: String,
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

    #[error(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[error(
        internal,
        "Unexpected database version during migration, expected `{}` but found `{}`",
        expected,
        found
    )]
    UnexpectedDatabaseVersionDuringMigration { expected: String, found: String },

    #[error(transparent)]
    DatabaseSetup {
        source: crate::contexts::DatabaseSetupError,
    },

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

    #[error(transparent)]
    Edr {
        source: crate::datasets::external::edr::EdrProviderError,
    },

    #[error(transparent)]
    Gbif {
        source: crate::datasets::external::gbif::GbifError,
    },

    #[error(transparent)]
    GfbioAbcd {
        source: crate::datasets::external::gfbio_abcd::GfbioAbcdError,
    },

    #[error(transparent)]
    GfbioCollections {
        source: crate::datasets::external::gfbio_collections::GfbioCollectionsError,
    },

    #[error(transparent)]
    Pangaea {
        source: crate::datasets::external::pangaea::PangaeaError,
    },

    #[error(transparent)]
    SentinelS2L2aCogs {
        source: crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2aCogsError,
    },

    #[error(transparent)]
    StacClient {
        source: crate::datasets::external::stac::StacClientError,
    },

    #[error(transparent)]
    StacAuth {
        source: crate::datasets::external::stac::StacAuthError,
    },

    #[error(transparent)]
    AddFromDirectory {
        source: crate::layers::add_from_directory::AddFromDirectoryError,
    },

    #[error(transparent)]
    DbType {
        source: crate::contexts::DbTypeError,
    },

    #[error(transparent)]
    ProcessingGraphJson {
        source: crate::processing_graphs::processing_graph::ProcessingGraphJsonError,
    },

    #[error(transparent)]
    PlotQuery {
        source: crate::queries::plot::PlotQueryError,
    },

    #[error(transparent)]
    CreateDatasetFromProcessingGraph {
        source: crate::datasets::CreateDatasetFromProcessingGraphError,
    },

    #[error(transparent)]
    Wms {
        source: crate::api::handlers::wms::WmsError,
    },

    #[error(transparent)]
    Upload {
        source: crate::api::handlers::upload::UploadError,
    },

    #[error(transparent)]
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
            ["Dataset with name 'ndvi' does not exist or is not accessible"]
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
