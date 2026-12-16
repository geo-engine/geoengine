use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::machine_learning::MlModelName;
use geoengine_error::classified_error;
use strum::IntoStaticStr;

#[classified_error(module = ml_error)]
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
    #[error(wrapping, "Cannot list the ML models of user {user}")]
    ListModels { user: UserId, source: DbError },
    #[error(wrapping, "Cannot load ML model '{name}'")]
    LoadModel { name: MlModelName, source: DbError },
    #[error(wrapping, "Cannot add ML model '{name}'")]
    AddModel { name: MlModelName, source: DbError },
    #[error(wrapping, "Cannot resolve the id of ML model '{name}'")]
    ResolveModelName { name: MlModelName, source: DbError },
    #[error(label, "An underlying MachineLearningError occured: {source}")]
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
