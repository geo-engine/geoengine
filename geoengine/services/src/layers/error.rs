use super::listing::LayerCollectionId;
use geoengine_datatypes::dataset::LayerId;
use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[classify(strict)]
#[snafu(
    visibility(pub(crate)),
    context(suffix(false)) /* disables default `Snafu` suffix */,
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
}
