use super::listing::LayerCollectionId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::{DataProviderId, LayerId};
use geoengine_error::classified_error;

#[classified_error(module = layer_error, strict)]
pub enum LayerDbError {
    #[error(not_found, "There is no layer with the given id {id}")]
    NoLayerForGivenId { id: LayerId },

    #[error(not_found, "There is no layer collection with the given id {id}")]
    NoLayerCollectionForGivenId { id: LayerCollectionId },

    #[error(not_found, "There is no layer {layer} in collection {collection}")]
    NoLayerForGivenIdInCollection {
        collection: LayerCollectionId,
        layer: LayerId,
    },

    #[error(
        not_found,
        "There is no collection {collection} in collection {parent}"
    )]
    NoCollectionForGivenIdInCollection {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
    },

    #[error(invalid_input, "You must not remove the root collection")]
    CannotRemoveRootCollection,

    #[error(wrapping, "Cannot update layer {layer}")]
    UpdateLayer { layer: LayerId, source: DbError },

    #[error(wrapping, "Cannot remove layer {layer}")]
    RemoveLayer { layer: LayerId, source: DbError },

    #[error(wrapping, "Cannot create layer {layer} in collection {collection}")]
    AddLayer {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot add layer {layer} to collection {collection}")]
    AddLayerToCollection {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(
        wrapping,
        "Cannot create collection {collection} in collection {parent}"
    )]
    AddCollection {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot add collection {collection} to collection {parent}")]
    AddCollectionToParent {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot remove collection {collection}")]
    RemoveCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot remove layer {layer} from collection {collection}")]
    RemoveLayerFromCollection {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(
        wrapping,
        "Cannot remove collection {collection} from collection {parent}"
    )]
    RemoveCollectionFromParent {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot update collection {collection}")]
    UpdateCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot load collection {collection}")]
    LoadCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot search collection {collection}")]
    SearchCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot complete the search in collection {collection}")]
    AutocompleteSearch {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[error(wrapping, "Cannot load layer {layer}")]
    LoadLayer { layer: LayerId, source: DbError },

    #[error(wrapping, "Cannot check the permission for data connector {provider}")]
    CheckDataConnectorPermission {
        provider: DataProviderId,
        source: DbError,
    },

    #[error(wrapping, "Cannot add data connector {provider}")]
    AddDataConnector {
        provider: DataProviderId,
        source: DbError,
    },

    #[error(wrapping, "Cannot list the data connectors of user {user}")]
    ListDataConnectors { user: UserId, source: DbError },

    #[error(wrapping, "Cannot load the definition of data connector {provider}")]
    LoadDataConnectorDefinition {
        provider: DataProviderId,
        source: DbError,
    },

    #[error(wrapping, "Cannot update data connector {provider}")]
    UpdateDataConnector {
        provider: DataProviderId,
        source: DbError,
    },

    #[error(wrapping, "Cannot delete data connector {provider}")]
    DeleteDataConnector {
        provider: DataProviderId,
        source: DbError,
    },
}

impl DbDomainError for LayerDbError {}
