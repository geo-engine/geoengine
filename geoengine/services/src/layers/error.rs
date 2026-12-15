use super::listing::LayerCollectionId;
use crate::users::UserId;
use crate::util::postgres::{DbDomainError, DbError};
use geoengine_datatypes::dataset::{DataProviderId, LayerId};
use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)) /* disables default `Snafu` suffix */,
    module(layer_error),
)]
pub enum LayerDbError {
    #[snafu(display("There is no layer with the given id {id}"))]
    #[classify(not_found)]
    NoLayerForGivenId { id: LayerId },

    #[snafu(display("There is no layer collection with the given id {id}"))]
    #[classify(not_found)]
    NoLayerCollectionForGivenId { id: LayerCollectionId },

    #[snafu(display("There is no layer {layer} in collection {collection}"))]
    #[classify(not_found)]
    NoLayerForGivenIdInCollection {
        collection: LayerCollectionId,
        layer: LayerId,
    },

    #[snafu(display("There is no collection {collection} in collection {parent}"))]
    #[classify(not_found)]
    NoCollectionForGivenIdInCollection {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
    },

    #[snafu(display("You must not remove the root collection"))]
    #[classify(invalid_input)]
    CannotRemoveRootCollection,

    #[snafu(display("Cannot update layer {layer}"))]
    #[classify(wrapping)]
    UpdateLayer { layer: LayerId, source: DbError },

    #[snafu(display("Cannot remove layer {layer}"))]
    #[classify(wrapping)]
    RemoveLayer { layer: LayerId, source: DbError },

    #[snafu(display("Cannot create layer {layer} in collection {collection}"))]
    #[classify(wrapping)]
    AddLayer {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot add layer {layer} to collection {collection}"))]
    #[classify(wrapping)]
    AddLayerToCollection {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot create collection {collection} in collection {parent}"))]
    #[classify(wrapping)]
    AddCollection {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot add collection {collection} to collection {parent}"))]
    #[classify(wrapping)]
    AddCollectionToParent {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot remove collection {collection}"))]
    #[classify(wrapping)]
    RemoveCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot remove layer {layer} from collection {collection}"))]
    #[classify(wrapping)]
    RemoveLayerFromCollection {
        layer: LayerId,
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot remove collection {collection} from collection {parent}"))]
    #[classify(wrapping)]
    RemoveCollectionFromParent {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot update collection {collection}"))]
    #[classify(wrapping)]
    UpdateCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot load collection {collection}"))]
    #[classify(wrapping)]
    LoadCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot search collection {collection}"))]
    #[classify(wrapping)]
    SearchCollection {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot complete the search in collection {collection}"))]
    #[classify(wrapping)]
    AutocompleteSearch {
        collection: LayerCollectionId,
        source: DbError,
    },

    #[snafu(display("Cannot load layer {layer}"))]
    #[classify(wrapping)]
    LoadLayer { layer: LayerId, source: DbError },

    #[snafu(display("Cannot check the permission for data connector {provider}"))]
    #[classify(wrapping)]
    CheckDataConnectorPermission {
        provider: DataProviderId,
        source: DbError,
    },

    #[snafu(display("Cannot add data connector {provider}"))]
    #[classify(wrapping)]
    AddDataConnector {
        provider: DataProviderId,
        source: DbError,
    },

    #[snafu(display("Cannot list the data connectors of user {user}"))]
    #[classify(wrapping)]
    ListDataConnectors { user: UserId, source: DbError },

    #[snafu(display("Cannot load the definition of data connector {provider}"))]
    #[classify(wrapping)]
    LoadDataConnectorDefinition {
        provider: DataProviderId,
        source: DbError,
    },

    #[snafu(display("Cannot update data connector {provider}"))]
    #[classify(wrapping)]
    UpdateDataConnector {
        provider: DataProviderId,
        source: DbError,
    },

    #[snafu(display("Cannot delete data connector {provider}"))]
    #[classify(wrapping)]
    DeleteDataConnector {
        provider: DataProviderId,
        source: DbError,
    },
}

impl DbDomainError for LayerDbError {}
