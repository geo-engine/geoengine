use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_error::ClassifiedError;
use snafu::Snafu;
use strum::IntoStaticStr;

#[derive(Debug, Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(MachineLearningError)), module(error))] // disables default `Snafu` suffix
pub enum MachineLearningError {
    #[classify(internal, caused_by)]
    CouldNotFindMlModelFile { source: Box<crate::error::Error> },
    #[snafu(display("Model '{name}' does not exist or is not accessible"))]
    #[classify(not_found)]
    ModelNotFound { name: MlModelName },
    #[classify(conflict)]
    DuplicateMlModelName { name: MlModelName },
    #[classify(invalid_input)]
    InvalidModelNamespace { name: MlModelName },
    #[snafu(display("An unexpected database error occurred."))]
    #[classify(internal)]
    Postgres { source: tokio_postgres::Error },
    #[snafu(display("An unexpected database error occurred."))]
    #[classify(with = crate::error::bb8_classification)]
    Bb8 {
        source: bb8_postgres::bb8::RunError<tokio_postgres::Error>,
    },
    #[snafu(display("An underlying MachineLearningError occured: {source}"))]
    #[classify(label)]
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
