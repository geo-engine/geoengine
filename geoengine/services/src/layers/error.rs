use super::listing::LayerCollectionId;
use geoengine_datatypes::dataset::LayerId;
use geoengine_error::classified_error;

#[classified_error(strict)]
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

    #[error(
        invalid_input,
        "Cannot remove collection {collection}, because it is a default collection."
    )]
    CannotRemoveDefaultCollection { collection: LayerCollectionId },

    #[error(
        invalid_input,
        "Cannot remove collection {collection} from collection {parent}, because it is a default collection."
    )]
    CannotDetachDefaultCollection {
        collection: LayerCollectionId,
        parent: LayerCollectionId,
    },
}
