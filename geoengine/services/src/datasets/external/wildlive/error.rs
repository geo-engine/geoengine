use geoengine_error::ClassifiedError;
use geoengine_error::ErrorSource;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
pub enum WildliveError {
    #[snafu(display("Unable to parse collection id"))]
    #[classify(internal)]
    UnableToSerializeCollectionId { source: Box<dyn ErrorSource> },
    #[snafu(display("Unable to parse JSON: {source}"), context(false))]
    #[classify(external, internal_message)]
    InvalidJSON { source: serde_json::Error },
    #[snafu(display("Unable to parse URL: {source}"), context(false))]
    #[classify(internal)]
    InvalidUrl { source: url::ParseError },
    #[snafu(display("Unable to make web request: {source}"), context(false))]
    #[classify(external, transience = crate::error::reqwest_transience, internal_message)]
    InvalidRequest { source: reqwest::Error },
    #[snafu(display("Unable to get bounds for project: {source}"))]
    #[classify(external, embedding)]
    InvalidProjectBounds {
        source: geoengine_datatypes::error::Error,
    },
    #[snafu(display("Empty project bounds for project: {project}"))]
    #[classify(external)]
    EmptyProjectBounds { project: String },
    #[snafu(display("Unexpected execution error: Please contact the system administrator"))]
    #[classify(internal, caused_by, recover(crate::error::Error))]
    UnexpectedExecution { source: Box<dyn ErrorSource> },
    #[snafu(display("Cannot get a database connection"))]
    #[classify(with = crate::error::bb8_classification)]
    DatabaseConnection {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
    #[snafu(display("Unable to create temporary directory: {source}"))]
    #[classify(internal)]
    TempDirCreation { source: std::io::Error },
    #[classify(internal)]
    UnableToCreateDatasetFilename { source: std::fmt::Error },
    #[classify(internal)]
    UnableToWriteDataset { source: std::io::Error },

    #[classify(external)]
    InvalidCaptureTimeStamp { source: Box<dyn ErrorSource> },

    #[classify(external)]
    UnableToLookupStation,

    #[snafu(display("Invalid authentication key"))]
    #[classify(external)]
    AuthKeyInvalid { source: Box<dyn ErrorSource> },

    #[snafu(display("Missing configuration for Wildlive OIDC on server"))]
    #[classify(internal, caused_by, recover(crate::error::Error))]
    MissingConfiguration { source: Box<dyn ErrorSource> },

    #[snafu(display("The provided connector is not of type Wildlive"))]
    #[classify(invalid_input)]
    WrongConnectorType,

    #[snafu(display("OIDC Error: {info}"))]
    #[classify(external)]
    Oidc {
        info: &'static str,
        source: Box<dyn ErrorSource>,
    },
}
