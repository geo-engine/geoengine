use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_error::ClassifiedError;
use snafu::Snafu;
use strum::IntoStaticStr;

#[derive(Debug, Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(MachineLearningError)), module(ml_error))] // disables default `Snafu` suffix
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
    #[snafu(
        display("Cannot list the ML models of user {user}"),
        context(suffix(false))
    )]
    #[classify(wrapping)]
    ListModels { user: UserId, source: DbError },
    #[snafu(display("Cannot load ML model '{name}'"), context(suffix(false)))]
    #[classify(wrapping)]
    LoadModel { name: MlModelName, source: DbError },
    #[snafu(display("Cannot add ML model '{name}'"), context(suffix(false)))]
    #[classify(wrapping)]
    AddModel { name: MlModelName, source: DbError },
    #[snafu(
        display("Cannot resolve the id of ML model '{name}'"),
        context(suffix(false))
    )]
    #[classify(wrapping)]
    ResolveModelName { name: MlModelName, source: DbError },
    #[snafu(display("An underlying MachineLearningError occured: {source}"))]
    #[classify(label)]
    MachineLearning {
        source: Box<geoengine_operators::machine_learning::MachineLearningError>,
    },
}

impl DbDomainError for MachineLearningError {}

impl From<geoengine_operators::machine_learning::MachineLearningError> for MachineLearningError {
    fn from(e: geoengine_operators::machine_learning::MachineLearningError) -> Self {
        Self::MachineLearning {
            source: Box::new(e),
        }
    }
}
