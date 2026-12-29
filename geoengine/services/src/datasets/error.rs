use crate::datasets::DatasetName;
use crate::datasets::upload::UploadId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::{DataId, DatasetId};
use geoengine_error::classified_error;

/// The failures of the database actions of the datasets and uploads.
#[classified_error(module = dataset_error, strict)]
pub enum DatasetDbError {
    #[error(wrapping, "Cannot list the datasets of user {user}")]
    ListDatasets { user: UserId, source: DbError },
    #[error(wrapping, "Cannot load dataset {dataset}")]
    LoadDataset { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot load the provenance of dataset {dataset}")]
    LoadProvenance { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot load the loading info of dataset {dataset}")]
    LoadLoadingInfo { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot resolve the id of dataset '{name}'")]
    ResolveDatasetName { name: DatasetName, source: DbError },
    #[error(wrapping, "Cannot complete the search for datasets of user {user}")]
    AutocompleteDatasets { user: UserId, source: DbError },
    #[error(wrapping, "Cannot load the meta data of {data:?}")]
    LoadMetaData { data: DataId, source: DbError },
    #[error(wrapping, "Cannot load the time steps of dataset {dataset}")]
    LoadTimeSteps { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot load the tiles of dataset {dataset}")]
    LoadTiles { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot load the footprints of dataset {dataset}")]
    LoadFootprints { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot add the dataset '{display_name}'")]
    AddDataset {
        display_name: String,
        source: DbError,
    },
    #[error(wrapping, "Cannot update dataset {dataset}")]
    UpdateDataset { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot update the loading info of dataset {dataset}")]
    UpdateLoadingInfo { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot update the symbology of dataset {dataset}")]
    UpdateSymbology { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot update the provenance of dataset {dataset}")]
    UpdateProvenance { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot delete dataset {dataset}")]
    DeleteDataset { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot add tiles to dataset {dataset}")]
    AddDatasetTiles { dataset: DatasetId, source: DbError },
    #[error(wrapping, "Cannot load upload {upload}")]
    LoadUpload { upload: UploadId, source: DbError },
    #[error(wrapping, "Cannot create upload {upload}")]
    CreateUpload { upload: UploadId, source: DbError },
}

impl DbDomainError for DatasetDbError {}

/// The meta data providers of the datasets answer with errors of the operators, which carry the
/// failed database action as their source.
impl From<DatasetDbError> for geoengine_operators::error::Error {
    fn from(source: DatasetDbError) -> Self {
        Self::MetaData {
            source: geoengine_error::ClassifiedBox::boxed(source),
        }
    }
}
