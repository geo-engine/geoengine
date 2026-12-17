import {Injectable, inject} from '@angular/core';
import {
    AutocompleteHandlerRequest,
    LayerCollection,
    LayersApi,
    ProviderCapabilities,
    SearchHandlerRequest,
    Layer as LayerDict,
    TypedResultDescriptor,
    ProviderLayerId,
    RasterSymbology as RasterSymbologyDict,
    UpdateLayerCollection,
    UpdateLayer,
    AddLayerCollection,
    AddLayer,
    LayerProviderListing,
    LayerToProcessingGraphIdHandlerRequest,
    TypedDataProviderDefinition,
} from '@geoengine/api-client';
import {UUID} from '../datasets/dataset.model';
import {LayerMetadata, RasterLayerMetadata, VectorLayerMetadata} from '../layers/layer-metadata.model';
import {Layer, RasterLayer, VectorLayer} from '../layers/layer.model';
import {ProcessingGraphsService} from '../processing-graphs/processing-graphs.service';
import {RasterSymbology, VectorSymbology, VectorSymbologyDict} from '../symbology/symbology.model';
import {UserService} from '../user/user.service';
import {RandomColorService} from '../util/services/random-color.service';
import {createVectorSymbology} from '../util/symbologies';

/** The query parameters of a layer that the backend binds into its graph, e.g. `maxCloudCover`. */
export type LayerParameters = Omit<LayerToProcessingGraphIdHandlerRequest, 'provider' | 'layer'>;

@Injectable({
    providedIn: 'root',
})
export class LayersService {
    private sessionService = inject(UserService);
    private processingGraphsService = inject(ProcessingGraphsService);
    private randomColorService = inject(RandomColorService);

    async getLayerCollectionItems(provider: UUID, collection: string, offset = 0, limit = 20): Promise<LayerCollection> {
        const layersApi = await this.sessionService.api(LayersApi);

        return layersApi.listCollectionHandler({provider, collection, offset, limit});
    }

    async getRootLayerCollectionItems(offset = 0, limit = 20): Promise<LayerCollection> {
        const layersApi = await this.sessionService.api(LayersApi);

        return layersApi.listRootCollectionsHandler({offset, limit});
    }

    async getLayer(provider: UUID, layer: string): Promise<LayerDict> {
        const layersApi = await this.sessionService.api(LayersApi);

        return layersApi.layerHandler({provider, layer});
    }

    /**
     * Registers the graph of a layer and returns its id. Parameters, e.g. a maximum cloud cover, are bound into the graph
     * of a layer that declares them; without parameters, the graph is the stored one.
     */
    async registerAndGetLayerProcessingGraphId(providerId: UUID, layerId: string, parameters: LayerParameters = {}): Promise<UUID> {
        const layersApi = await this.sessionService.api(LayersApi);

        const processingGraph = await layersApi.layerToProcessingGraphIdHandler({...parameters, provider: providerId, layer: layerId});

        return processingGraph.id;
    }

    async getProcessingGraphIdMetadata(processingGraphId: UUID): Promise<VectorLayerMetadata | RasterLayerMetadata> {
        const processingGraphMetadataDict = await this.getProcessingGraphIdMetadataDict(processingGraphId);
        return LayerMetadata.fromDict(processingGraphMetadataDict);
    }

    async getProcessingGraphIdMetadataDict(processingGraphId: UUID): Promise<TypedResultDescriptor> {
        return await this.processingGraphsService.getMetadata(processingGraphId);
    }

    /**
     * Fetches the capabilities of a layer provider.
     */
    async capabilities(providerId: UUID, options?: {abortController?: AbortController}): Promise<ProviderCapabilities> {
        const layersApi = await this.sessionService.api(LayersApi);

        return await layersApi.providerCapabilitiesHandler(
            {provider: providerId},
            {
                signal: options?.abortController?.signal,
            },
        );
    }

    /**
     * Searches a layer collection with autocomplete.
     *
     * @returns an array of matching layer (collection) names
     *
     * Returns an empty array…
     * - on success, when no results are found
     * - on error, e.g., when autocomplete is not supported by the backend
     * - on abort, e.g., when `options.signal` is aborted
     */
    async autocompleteSearch(request: AutocompleteHandlerRequest, options?: {signal?: AbortSignal}): Promise<Array<string>> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi
            .autocompleteHandler(request, {
                signal: options?.signal,
            })
            // on error or abort, just return an empty result
            .catch(() => []);
    }

    /**
     * Searches a layer collection.
     *
     * @returns a virtual layer collection of matching layers and layer collections
     */
    async search(
        request: SearchHandlerRequest,
        options?: {abortController?: AbortController; signal?: AbortSignal},
    ): Promise<LayerCollection> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.searchHandler(request, {
            signal: options?.signal ?? options?.abortController?.signal,
        });
    }

    /**
     * Creates a project layer that is a copy of the catalog layer `layerId`.
     *
     * With `keepReference`, the copy refers to the catalog layer as its source.
     * The copy is always independent of later changes of the catalog layer.
     */
    async resolveLayer(layerId: ProviderLayerId, options?: {keepReference?: boolean}): Promise<Layer> {
        const layer = await this.getLayer(layerId.providerId, layerId.layerId);

        const copiedFields = {
            name: layer.name,
            description: layer.description,
            properties: (layer.properties ?? []).map(([key, value]): [string, string] => [key, value]),
            metadata: layer.metadata ?? {},
            source: options?.keepReference ? layerId : undefined,
        };

        const processingGraphId = await this.registerAndGetLayerProcessingGraphId(layerId.providerId, layerId.layerId);

        const metadata = await this.getProcessingGraphIdMetadata(processingGraphId);

        if (metadata instanceof VectorLayerMetadata) {
            return new VectorLayer({
                ...copiedFields,
                processingGraphId,
                isVisible: true,
                isLegendVisible: false,
                symbology: layer.symbology
                    ? VectorSymbology.fromVectorSymbologyDict(layer.symbology as VectorSymbologyDict)
                    : createVectorSymbology(metadata.dataType.getCode(), this.randomColorService.getRandomColorRgba()),
            });
        } else if (metadata instanceof RasterLayerMetadata) {
            return new RasterLayer({
                ...copiedFields,
                processingGraphId,
                isVisible: true,
                isLegendVisible: false,
                symbology: layer.symbology
                    ? RasterSymbology.fromRasterSymbologyDict(layer.symbology as RasterSymbologyDict)
                    : RasterSymbology.fromRasterSymbologyDict({
                          type: 'raster',
                          opacity: 1.0,
                          rasterColorizer: {
                              type: 'singleBand',
                              band: 0,
                              bandColorizer: {
                                  type: 'linearGradient',
                                  breakpoints: [
                                      {value: 1, color: [0, 0, 0, 255]},
                                      {value: 255, color: [255, 255, 255, 255]},
                                  ],
                                  overColor: [255, 255, 255, 127],
                                  underColor: [0, 0, 0, 127],
                                  noDataColor: [0, 0, 0, 0],
                              },
                          },
                      }),
            });
        } else {
            // TODO: implement plots, etc.
            throw new Error('Adding this processing graph type is unimplemented, yet');
        }
    }

    async addLayerToCollection(layer: UUID, collection: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.addExistingLayerToCollection({
            collection,
            layer,
        });
    }

    async removeLayerFromCollection(layer: UUID, collection: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.removeLayerFromCollection({
            collection,
            layer,
        });
    }

    async addCollectionToCollection(collection: UUID, parent: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.addExistingCollectionToCollection({
            parent,
            collection,
        });
    }

    async removeCollectionFromCollection(collection: UUID, parent: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.removeCollectionFromCollection({
            parent,
            collection,
        });
    }

    async updateLayerCollection(collection: UUID, update: UpdateLayerCollection): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.updateCollection({
            collection,
            updateLayerCollection: update,
        });
    }

    async removeLayerCollection(collection: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.removeCollection({
            collection,
        });
    }

    async updateLayer(layer: UUID, update: UpdateLayer): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.updateLayer({
            layer,
            updateLayer: update,
        });
    }

    async removeLayer(layer: UUID): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);
        return await layersApi.removeLayer({
            layer,
        });
    }

    async addCollection(parent: UUID, add: AddLayerCollection): Promise<UUID> {
        const layersApi = await this.sessionService.api(LayersApi);
        const response = await layersApi.addCollection({
            collection: parent,
            addLayerCollection: add,
        });

        return response.id;
    }

    async addLayer(parent: UUID, add: AddLayer): Promise<UUID> {
        const layersApi = await this.sessionService.api(LayersApi);
        const response = await layersApi.addLayer({
            collection: parent,
            addLayer: add,
        });

        return response.id;
    }

    async getProviders(offset = 0, limit = 20): Promise<LayerProviderListing[]> {
        const layersApi = await this.sessionService.api(LayersApi);

        return layersApi.listProviders({limit: limit, offset: offset});
    }

    async getProviderDefinition(provider: string): Promise<TypedDataProviderDefinition> {
        const layersApi = await this.sessionService.api(LayersApi);

        return layersApi.getProviderDefinition({provider});
    }

    async updateProviderDefinition(provider: string, typedDataProviderDefinition: TypedDataProviderDefinition): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);

        await layersApi.updateProviderDefinition({provider, typedDataProviderDefinition});
    }

    async addProvider(typedDataProviderDefinition: TypedDataProviderDefinition): Promise<string> {
        const layersApi = await this.sessionService.api(LayersApi);

        return await layersApi.addProvider({typedDataProviderDefinition}).then((response) => response.id);
    }

    async deleteProvider(provider: string): Promise<void> {
        const layersApi = await this.sessionService.api(LayersApi);

        await layersApi.deleteProvider({provider});
    }
}
