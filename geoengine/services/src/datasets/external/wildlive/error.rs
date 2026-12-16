use geoengine_error::ErrorSource;
use geoengine_error::classified_error;

#[classified_error]
pub enum WildliveError {
    #[error(internal, "Unable to parse collection id")]
    UnableToSerializeCollectionId { source: Box<dyn ErrorSource> },
    #[error(
        external,
        internal_message,
        no_context,
        "Unable to parse JSON: {source}"
    )]
    InvalidJSON { source: serde_json::Error },
    #[error(internal, no_context, "Unable to parse URL: {source}")]
    InvalidUrl { source: url::ParseError },
    #[error(
        external,
        transience = crate::error::reqwest_transience,
        internal_message,
        no_context,
        "Unable to make web request: {source}"
    )]
    InvalidRequest { source: reqwest::Error },
    #[error(external, embedding, "Unable to get bounds for project: {source}")]
    InvalidProjectBounds {
        source: geoengine_datatypes::error::Error,
    },
    #[error(external, "Empty project bounds for project: {project}")]
    EmptyProjectBounds { project: String },
    #[error(
        internal,
        caused_by,
        recover(crate::error::Error),
        "Unexpected execution error: Please contact the system administrator"
    )]
    UnexpectedExecution { source: Box<dyn ErrorSource> },
    #[error(with = crate::error::bb8_classification, "Cannot get a database connection")]
    DatabaseConnection {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
    #[error(internal, "Unable to create temporary directory: {source}")]
    TempDirCreation { source: std::io::Error },
    #[error(internal)]
    UnableToCreateDatasetFilename { source: std::fmt::Error },
    #[error(internal)]
    UnableToWriteDataset { source: std::io::Error },

    #[error(external)]
    InvalidCaptureTimeStamp { source: Box<dyn ErrorSource> },

    #[error(external)]
    UnableToLookupStation,

    #[error(external, "Invalid authentication key")]
    AuthKeyInvalid { source: Box<dyn ErrorSource> },

    #[error(
        internal,
        caused_by,
        recover(crate::error::Error),
        "Missing configuration for Wildlive OIDC on server"
    )]
    MissingConfiguration { source: Box<dyn ErrorSource> },

    #[error(invalid_input, "The provided connector is not of type Wildlive")]
    WrongConnectorType,

    #[error(external, "OIDC Error: {info}")]
    Oidc {
        info: &'static str,
        source: Box<dyn ErrorSource>,
    },
}
