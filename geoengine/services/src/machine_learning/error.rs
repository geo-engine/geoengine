use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_error::classified_error;
use strum::IntoStaticStr;

#[classified_error(module = error)]
#[derive(IntoStaticStr)]
pub enum MachineLearningError {
    #[error(internal, caused_by)]
    CouldNotFindMlModelFile { source: Box<crate::error::Error> },
    #[error(not_found, "Model '{name}' does not exist or is not accessible")]
    ModelNotFound { name: MlModelName },
    #[error(conflict)]
    DuplicateMlModelName { name: MlModelName },
    #[error(invalid_input)]
    InvalidModelNamespace { name: MlModelName },
    #[error(internal, "An unexpected database error occurred.")]
    Postgres { source: tokio_postgres::Error },
    #[error(with = crate::error::bb8_classification, "An unexpected database error occurred.")]
    Bb8 {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
    #[error(label, "An underlying MachineLearningError occured: {source}")]
    MachineLearning {
        source: Box<geoengine_operators::machine_learning::MachineLearningError>,
    },
}

impl From<bb8_postgres::tokio_postgres::error::Error> for MachineLearningError {
    fn from(e: bb8_postgres::tokio_postgres::error::Error) -> Self {
        Self::Postgres { source: e }
    }
}

impl From<geoengine_operators::machine_learning::MachineLearningError> for MachineLearningError {
    fn from(e: geoengine_operators::machine_learning::MachineLearningError) -> Self {
        Self::MachineLearning {
            source: Box::new(e),
        }
    }
}
