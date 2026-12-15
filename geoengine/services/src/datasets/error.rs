use crate::datasets::DatasetName;
use crate::datasets::upload::UploadId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::{DataId, DatasetId};
use geoengine_error::ClassifiedError;
use snafu::Snafu;

/// The failures of the database actions of the datasets and uploads.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)), context(suffix(false)), module(dataset_error))]
#[classify(strict)]
pub enum DatasetDbError {
    #[snafu(display("Cannot list the datasets of user {user}"))]
    #[classify(wrapping)]
    ListDatasets { user: UserId, source: DbError },
    #[snafu(display("Cannot load dataset {dataset}"))]
    #[classify(wrapping)]
    LoadDataset { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot load the provenance of dataset {dataset}"))]
    #[classify(wrapping)]
    LoadProvenance { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot load the loading info of dataset {dataset}"))]
    #[classify(wrapping)]
    LoadLoadingInfo { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot resolve the id of dataset '{name}'"))]
    #[classify(wrapping)]
    ResolveDatasetName { name: DatasetName, source: DbError },
    #[snafu(display("Cannot complete the search for datasets of user {user}"))]
    #[classify(wrapping)]
    AutocompleteDatasets { user: UserId, source: DbError },
    #[snafu(display("Cannot load the meta data of {data:?}"))]
    #[classify(wrapping)]
    LoadMetaData { data: DataId, source: DbError },
    #[snafu(display("Cannot load the time steps of dataset {dataset}"))]
    #[classify(wrapping)]
    LoadTimeSteps { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot load the tiles of dataset {dataset}"))]
    #[classify(wrapping)]
    LoadTiles { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot load the footprints of dataset {dataset}"))]
    #[classify(wrapping)]
    LoadFootprints { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot add the dataset '{display_name}'"))]
    #[classify(wrapping)]
    AddDataset {
        display_name: String,
        source: DbError,
    },
    #[snafu(display("Cannot update dataset {dataset}"))]
    #[classify(wrapping)]
    UpdateDataset { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot update the loading info of dataset {dataset}"))]
    #[classify(wrapping)]
    UpdateLoadingInfo { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot update the symbology of dataset {dataset}"))]
    #[classify(wrapping)]
    UpdateSymbology { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot update the provenance of dataset {dataset}"))]
    #[classify(wrapping)]
    UpdateProvenance { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot delete dataset {dataset}"))]
    #[classify(wrapping)]
    DeleteDataset { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot add tiles to dataset {dataset}"))]
    #[classify(wrapping)]
    AddDatasetTiles { dataset: DatasetId, source: DbError },
    #[snafu(display("Cannot load upload {upload}"))]
    #[classify(wrapping)]
    LoadUpload { upload: UploadId, source: DbError },
    #[snafu(display("Cannot create upload {upload}"))]
    #[classify(wrapping)]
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
