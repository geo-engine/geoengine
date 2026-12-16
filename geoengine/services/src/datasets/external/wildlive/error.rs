use crate::util::http::{RedactedUrl, RemoteRequestError};
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_error::classified_error;
use geoengine_operators::util::SpawnedTaskError;

#[classified_error]
pub enum WildliveError {
    #[error(internal, "Cannot serialize the id of a WildLIVE! layer collection")]
    SerializeCollectionId {
        source: serde_urlencoded::ser::Error,
    },
    #[error(internal, "Cannot parse the WildLIVE! layer collection id '{id}'")]
    ParseCollectionId {
        id: String,
        source: serde_urlencoded::de::Error,
    },
    #[error(internal, "Cannot serialize the id of a WildLIVE! layer")]
    SerializeLayerId {
        source: serde_urlencoded::ser::Error,
    },
    #[error(internal, "Cannot parse the WildLIVE! layer id '{id}'")]
    ParseLayerId {
        id: String,
        source: serde_urlencoded::de::Error,
    },
    #[error(
        internal,
        "Cannot join the path '{path}' to the URL '{issuer}' of the OIDC provider"
    )]
    IssuerUrl {
        issuer: RedactedUrl,
        path: String,
        source: url::ParseError,
    },
    #[error(internal, "Cannot serialize the search request for the WildLIVE API")]
    SerializeSearchRequest { source: serde_json::Error },
    #[error(
        wrapping,
        "Cannot search the {result_type} objects of the WildLIVE API"
    )]
    Search {
        result_type: &'static str,
        source: RemoteRequestError,
    },
    #[error(wrapping, "Cannot load the project '{project_id}' of the WildLIVE API")]
    LoadProject {
        project_id: String,
        source: RemoteRequestError,
    },
    #[error(external, embedding, "Unable to get bounds for project: {source}")]
    InvalidProjectBounds {
        source: geoengine_datatypes::error::Error,
    },
    #[error(external, "Empty project bounds for project: {project}")]
    EmptyProjectBounds { project: String },
    #[error(
        internal,
        caused_by,
        "The task that creates the features of the WildLIVE! projects failed"
    )]
    CreateProjectFeaturesTask { source: SpawnedTaskError },
    #[error(
        internal,
        caused_by,
        "The task that creates the station features of the WildLIVE! project '{project_id}' failed"
    )]
    CreateStationFeaturesTask {
        project_id: String,
        source: SpawnedTaskError,
    },
    #[error(internal, "Cannot build the HTTP client for the token requests")]
    BuildHttpClient { source: reqwest::Error },
    #[error(wrapping, "Cannot check whether the WildLIVE! projects are cached")]
    CheckCachedProjects { source: DbError },
    #[error(wrapping, "Cannot cache the WildLIVE! projects")]
    CacheProjects { source: DbError },
    #[error(
        wrapping,
        "Cannot check whether the stations of the WildLIVE! project '{project}' are cached"
    )]
    CheckCachedStations { project: String, source: DbError },
    #[error(
        wrapping,
        "Cannot cache the stations of the WildLIVE! project '{project}'"
    )]
    CacheStations { project: String, source: DbError },
    #[error(
        wrapping,
        "Cannot check whether the captures of the WildLIVE! project '{project}' are cached"
    )]
    CheckCachedCaptures { project: String, source: DbError },
    #[error(
        wrapping,
        "Cannot cache the captures of the WildLIVE! project '{project}'"
    )]
    CacheCaptures { project: String, source: DbError },
    #[error(
        wrapping,
        "Cannot load the name of the cached WildLIVE! project '{project}'"
    )]
    LoadProjectName { project: String, source: DbError },
    #[error(internal, "Unable to create temporary directory: {source}")]
    TempDirCreation { source: std::io::Error },
    #[error(internal)]
    UnableToCreateDatasetFilename { source: std::fmt::Error },
    #[error(internal)]
    UnableToWriteDataset { source: std::io::Error },

    #[error(
        external,
        "The capture time stamp '{time_stamp}' of the image object '{image_object}' is invalid"
    )]
    InvalidCaptureTimeStamp {
        image_object: String,
        time_stamp: String,
        source: chrono::ParseError,
    },

    #[error(external)]
    UnableToLookupStation,

    #[error(
        external,
        "Cannot exchange the refresh token at the OIDC provider '{issuer}'"
    )]
    AuthKeyInvalid {
        issuer: RedactedUrl,
        source: TokenRequestError,
    },

    #[error(
        external,
        "Cannot exchange the authorization code at the OIDC provider '{issuer}'"
    )]
    ExchangeAuthorizationCode {
        issuer: RedactedUrl,
        source: TokenRequestError,
    },

    #[error(
        internal,
        caused_by,
        "Missing configuration `[{section}]` for WildLIVE! on the server"
    )]
    MissingConfiguration {
        section: &'static str,
        #[source(from(crate::error::Error, Box::new))]
        source: Box<crate::error::Error>,
    },

    #[error(invalid_input, "The provided connector is not of type Wildlive")]
    WrongConnectorType,

    #[error(external, "The token response of the OIDC provider has no ID token")]
    MissingIdToken,

    #[error(external, "Cannot read the user from the ID token")]
    IdTokenClaims {
        source: openidconnect::ClaimsVerificationError,
    },

    #[error(external, "Cannot fetch the JSON web key set from '{url}'")]
    FetchJwks {
        url: RedactedUrl,
        source: openidconnect::DiscoveryError<openidconnect::HttpClientError<reqwest::Error>>,
    },

    #[error(
        wrapping,
        "Cannot fetch the tokens of the identity provider '{broker_provider}' from the OIDC provider"
    )]
    BrokerTokens {
        broker_provider: String,
        source: RemoteRequestError,
    },

    #[error(
        wrapping,
        "The OIDC provider refused to hand out the tokens of the identity provider '{broker_provider}'"
    )]
    BrokerRefusedTokens {
        broker_provider: String,
        source: RemoteRequestError,
    },
}

impl DbDomainError for WildliveError {}

/// The error of a token request to an OIDC provider.
pub type TokenRequestError = oauth2::RequestTokenError<
    oauth2::HttpClientError<reqwest::Error>,
    oauth2::StandardErrorResponse<openidconnect::core::CoreErrorResponseType>,
>;
