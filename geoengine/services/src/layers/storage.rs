use super::external::{DataProvider, TypedDataProviderDefinition};
use super::layer::{AddLayer, AddLayerCollection, UpdateLayer, UpdateLayerCollection};
use super::listing::LayerCollectionId;
use crate::error::Result;

use async_trait::async_trait;
use geoengine_datatypes::dataset::{DataProviderId, LayerId};
use serde::{Deserialize, Serialize};
use utoipa::IntoParams;
use uuid::Uuid;
use validator::Validate;

pub const INTERNAL_PROVIDER_ID: DataProviderId =
    DataProviderId::from_u128(0xce5e_84db_cbf9_48a2_9a32_d4b7_cc56_ea74);

/// The data connector that lists projects as collections and their layers and plots as layers.
pub const PROJECTS_PROVIDER_ID: DataProviderId =
    DataProviderId::from_u128(0xa7fd_61d6_d2d6_4684_a933_3a21_2989_5237);

pub const INTERNAL_LAYER_DB_ROOT_COLLECTION_ID: Uuid =
    Uuid::from_u128(0x0510_2bb3_a855_4a37_8a8a_3002_6a91_fef1);

#[async_trait]
/// Storage for layers and layer collections
pub trait LayerDb: Send + Sync {
    /// add new `layer` to the given `collection`
    async fn add_layer(&self, layer: AddLayer, collection: &LayerCollectionId) -> Result<LayerId>;

    /// add new `layer` with fixed `id` to the given `collection`
    /// TODO: remove this method and allow stable names instead
    async fn add_layer_with_id(
        &self,
        id: &LayerId,
        layer: AddLayer,
        collection: &LayerCollectionId,
    ) -> Result<()>;

    /// update layer
    async fn update_layer(&self, id: &LayerId, layer: UpdateLayer) -> Result<()>;

    /// remove layer
    async fn remove_layer(&self, id: &LayerId) -> Result<()>;

    /// add existing `layer` to the given `collection`
    async fn add_layer_to_collection(
        &self,
        layer: &LayerId,
        collection: &LayerCollectionId,
    ) -> Result<()>;

    /// add new `collection` to the given `parent`
    // TODO: remove once stable names are available
    async fn add_layer_collection(
        &self,
        collection: AddLayerCollection,
        parent: &LayerCollectionId,
    ) -> Result<LayerCollectionId>;

    /// add new `collection` with fixex `id` to the given `parent`
    // TODO: remove once stable names are available
    async fn add_layer_collection_with_id(
        &self,
        id: &LayerCollectionId,
        collection: AddLayerCollection,
        parent: &LayerCollectionId,
    ) -> Result<()>;

    /// add existing `collection` to given `parent`
    async fn add_collection_to_parent(
        &self,
        collection: &LayerCollectionId,
        parent: &LayerCollectionId,
    ) -> Result<()>;

    /// Update collection
    async fn update_layer_collection(
        &self,
        collection: &LayerCollectionId,
        update: UpdateLayerCollection,
    ) -> Result<()>;

    /// Removes a collection from the database.
    ///
    /// Does not work on the root collection.
    ///
    /// Potentially removes sub-collections if they have no other parent.
    /// Potentially removes layers if they have no other parent.
    async fn remove_layer_collection(&self, collection: &LayerCollectionId) -> Result<()>;

    /// Removes a collection from a parent collection.
    ///
    /// Does not work on the root collection.
    ///
    /// Potentially removes sub-collections if they have no other parent.
    /// Potentially removes layers if they have no other parent.
    async fn remove_layer_collection_from_parent(
        &self,
        collection: &LayerCollectionId,
        parent: &LayerCollectionId,
    ) -> Result<()>;

    /// Removes a layer from a collection.
    async fn remove_layer_from_collection(
        &self,
        layer: &LayerId,
        collection: &LayerCollectionId,
    ) -> Result<()>;

    // TODO: update
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayerProviderListing {
    pub id: DataProviderId,
    pub name: String,
    pub priority: i16,
}
#[derive(Debug, Clone, Serialize, Deserialize, IntoParams, Validate)]
#[into_params(parameter_in = Query)]
// TODO: validate user input
pub struct LayerProviderListingOptions {
    pub offset: u32,
    pub limit: u32,
}

#[async_trait]
pub trait LayerProviderDb: Send + Sync + 'static {
    /// Shared STAC request coordination for this database's application context.
    fn stac_request_registry(&self) -> &crate::datasets::external::stac::StacRequestRegistry;

    /// The GDAL worker pool of this database's application context, for data connectors that
    /// read file headers.
    fn gdal_process_pool(
        &self,
    ) -> &std::sync::Arc<geoengine_operators::source::gdal_worker_process::GdalProcessPool>;

    /// The native raster reader of this database's application context, if it reads any format,
    /// for data connectors that read file headers.
    fn native_raster_reader(
        &self,
    ) -> Option<std::sync::Arc<geoengine_operators::source::native_read::NativeRasterReader>>;

    /// The cache of raster file headers of this database's application context, for data
    /// connectors that read file headers: tiles find the headers they cached.
    fn raster_header_cache(
        &self,
    ) -> std::sync::Arc<geoengine_operators::source::level_source::HeaderCache>;

    async fn add_layer_provider(
        &self,
        provider: TypedDataProviderDefinition,
    ) -> Result<DataProviderId>;

    async fn list_layer_providers(
        &self,
        options: LayerProviderListingOptions,
    ) -> Result<Vec<LayerProviderListing>>;

    async fn load_layer_provider(&self, id: DataProviderId) -> Result<Box<dyn DataProvider>>;

    async fn get_layer_provider_definition(
        &self,
        id: DataProviderId,
    ) -> Result<TypedDataProviderDefinition>;

    async fn update_layer_provider_definition(
        &self,
        id: DataProviderId,
        provider: TypedDataProviderDefinition,
    ) -> Result<()>;

    async fn delete_layer_provider(&self, id: DataProviderId) -> Result<()>;

    // TODO: share/remove/update layer providers
}
