use crate::util::http::{RedactedUrl, RemoteRequestError};
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_error::ClassifiedError;
use geoengine_operators::util::SpawnedTaskError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
pub enum WildliveError {
    #[snafu(display("Cannot serialize the id of a WildLIVE! layer collection"))]
    #[classify(internal)]
    SerializeCollectionId {
        source: serde_urlencoded::ser::Error,
    },
    #[snafu(display("Cannot parse the WildLIVE! layer collection id '{id}'"))]
    #[classify(internal)]
    ParseCollectionId {
        id: String,
        source: serde_urlencoded::de::Error,
    },
    #[snafu(display("Cannot serialize the id of a WildLIVE! layer"))]
    #[classify(internal)]
    SerializeLayerId {
        source: serde_urlencoded::ser::Error,
    },
    #[snafu(display("Cannot parse the WildLIVE! layer id '{id}'"))]
    #[classify(internal)]
    ParseLayerId {
        id: String,
        source: serde_urlencoded::de::Error,
    },
    #[snafu(display("Cannot join the path '{path}' to the URL '{issuer}' of the OIDC provider"))]
    #[classify(internal)]
    IssuerUrl {
        issuer: RedactedUrl,
        path: String,
        source: url::ParseError,
    },
    #[snafu(display("Cannot serialize the search request for the WildLIVE API"))]
    #[classify(internal)]
    SerializeSearchRequest { source: serde_json::Error },
    #[snafu(display("Cannot search the {result_type} objects of the WildLIVE API"))]
    #[classify(wrapping)]
    Search {
        result_type: &'static str,
        source: RemoteRequestError,
    },
    #[snafu(display("Cannot load the project '{project_id}' of the WildLIVE API"))]
    #[classify(wrapping)]
    LoadProject {
        project_id: String,
        source: RemoteRequestError,
    },
    #[snafu(display("Unable to get bounds for project: {source}"))]
    #[classify(external, embedding)]
    InvalidProjectBounds {
        source: geoengine_datatypes::error::Error,
    },
    #[snafu(display("Empty project bounds for project: {project}"))]
    #[classify(external)]
    EmptyProjectBounds { project: String },
    #[snafu(display("The task that creates the features of the WildLIVE! projects failed"))]
    #[classify(internal, caused_by)]
    CreateProjectFeaturesTask { source: SpawnedTaskError },
    #[snafu(display(
        "The task that creates the station features of the WildLIVE! project '{project_id}' failed"
    ))]
    #[classify(internal, caused_by)]
    CreateStationFeaturesTask {
        project_id: String,
        source: SpawnedTaskError,
    },
    #[snafu(display("Cannot build the HTTP client for the token requests"))]
    #[classify(internal)]
    BuildHttpClient { source: reqwest::Error },
    #[snafu(display("Cannot check whether the WildLIVE! projects are cached"))]
    #[classify(wrapping)]
    CheckCachedProjects { source: DbError },
    #[snafu(display("Cannot cache the WildLIVE! projects"))]
    #[classify(wrapping)]
    CacheProjects { source: DbError },
    #[snafu(display(
        "Cannot check whether the stations of the WildLIVE! project '{project}' are cached"
    ))]
    #[classify(wrapping)]
    CheckCachedStations { project: String, source: DbError },
    #[snafu(display("Cannot cache the stations of the WildLIVE! project '{project}'"))]
    #[classify(wrapping)]
    CacheStations { project: String, source: DbError },
    #[snafu(display(
        "Cannot check whether the captures of the WildLIVE! project '{project}' are cached"
    ))]
    #[classify(wrapping)]
    CheckCachedCaptures { project: String, source: DbError },
    #[snafu(display("Cannot cache the captures of the WildLIVE! project '{project}'"))]
    #[classify(wrapping)]
    CacheCaptures { project: String, source: DbError },
    #[snafu(display("Cannot load the name of the cached WildLIVE! project '{project}'"))]
    #[classify(wrapping)]
    LoadProjectName { project: String, source: DbError },
    #[snafu(display("Unable to create temporary directory: {source}"))]
    #[classify(internal)]
    TempDirCreation { source: std::io::Error },
    #[classify(internal)]
    UnableToCreateDatasetFilename { source: std::fmt::Error },
    #[classify(internal)]
    UnableToWriteDataset { source: std::io::Error },

    #[snafu(display(
        "The capture time stamp '{time_stamp}' of the image object '{image_object}' is invalid"
    ))]
    #[classify(external)]
    InvalidCaptureTimeStamp {
        image_object: String,
        time_stamp: String,
        source: chrono::ParseError,
    },

    #[classify(external)]
    UnableToLookupStation,

    #[snafu(display("Cannot exchange the refresh token at the OIDC provider '{issuer}'"))]
    #[classify(external)]
    AuthKeyInvalid {
        issuer: RedactedUrl,
        source: TokenRequestError,
    },

    #[snafu(display("Cannot exchange the authorization code at the OIDC provider '{issuer}'"))]
    #[classify(external)]
    ExchangeAuthorizationCode {
        issuer: RedactedUrl,
        source: TokenRequestError,
    },

    #[snafu(display("Missing configuration `[{section}]` for WildLIVE! on the server"))]
    #[classify(internal, caused_by)]
    MissingConfiguration {
        section: &'static str,
        #[snafu(source(from(crate::error::Error, Box::new)))]
        source: Box<crate::error::Error>,
    },

    #[snafu(display("The provided connector is not of type Wildlive"))]
    #[classify(invalid_input)]
    WrongConnectorType,

    #[snafu(display("The token response of the OIDC provider has no ID token"))]
    #[classify(external)]
    MissingIdToken,

    #[snafu(display("Cannot read the user from the ID token"))]
    #[classify(external)]
    IdTokenClaims {
        source: openidconnect::ClaimsVerificationError,
    },

    #[snafu(display("Cannot fetch the JSON web key set from '{url}'"))]
    #[classify(external)]
    FetchJwks {
        url: RedactedUrl,
        source: openidconnect::DiscoveryError<openidconnect::HttpClientError<reqwest::Error>>,
    },

    #[snafu(display(
        "Cannot fetch the tokens of the identity provider '{broker_provider}' from the OIDC provider"
    ))]
    #[classify(wrapping)]
    BrokerTokens {
        broker_provider: String,
        source: RemoteRequestError,
    },

    #[snafu(display(
        "The OIDC provider refused to hand out the tokens of the identity provider '{broker_provider}'"
    ))]
    #[classify(wrapping)]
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
