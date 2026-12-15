import {
    EffectRef,
    Injector,
    ResourceRef,
    ResourceStatus,
    Signal,
    WritableSignal,
    computed,
    effect,
    linkedSignal,
    resource,
    signal,
    untracked,
} from '@angular/core';
import {OGCWFSApi, ProcessingGraph, ProcessingGraphParameter} from '@geoengine/api-client';
import {
    Bindings,
    bindingsEqual,
    bindingsKey,
    bindingsToQueryParameters,
    ClusteredPointSymbology,
    Layer,
    LayerData,
    LayerMetadata,
    LineSymbology,
    NotificationService,
    PROJECTS_PROVIDER_ID,
    PolygonSymbology,
    ProcessingGraphsService,
    RasterData,
    SpatialReference,
    SymbologyType,
    Time,
    VectorData,
    VectorLayerMetadata,
    bboxDictToExtent,
    errorMessage,
    extentToBboxDict,
    initialBindings,
    parameterDefaults,
    unixTimestampToIsoString,
    UUID,
} from '@geoengine/common';
import type {ViewportSize} from '../map/map.service';
import {abortableDelay} from '../util/abortable-delay';
import {
    addTimeToProperties,
    createClusteredPointLayerQueryWorkflow,
    createSimplifiedLinesOrPolygonsLayerQueryWorkflow,
} from './layer-query-workflows';
import {LoadingState} from './loading-state.model';

/**
 * The state of a layer of the project: the layer with its latest changes, its metadata and the data for the map.
 */
export interface LayerState {
    readonly layer: Signal<Layer>;
    /** The metadata, `undefined` while it loads or if it could not be loaded */
    readonly metadata: Signal<LayerMetadata | undefined>;
    readonly metadataStatus: Signal<LoadingState>;
    /** The data for the map: the features of a vector layer, or the time and projection of a raster layer */
    readonly data: Signal<LayerData | undefined>;
    readonly dataStatus: Signal<LoadingState>;
    /** The status of the metadata and the data together */
    readonly status: Signal<LoadingState>;
    /**
     * The parameters that the processing graph of the layer declares, with their defaults, or `undefined` while they load.
     * Empty for a graph without parameters or if the graph could not be loaded.
     */
    readonly parameters: Signal<LayerParameters | undefined>;
}

/** The parameters of a layer's processing graph and their defaults, the values at their targets in the graph */
export interface LayerParameters {
    readonly parameters: ReadonlyArray<ProcessingGraphParameter>;
    readonly defaults: Bindings;
}

const NO_PARAMETERS: LayerParameters = {parameters: [], defaults: {}};

/** What the state of a layer needs from the project and its services */
export interface LayerStateContext {
    readonly time: Signal<Time | undefined>;
    readonly spatialReference: Signal<SpatialReference | undefined>;
    readonly viewport: Signal<ViewportSize>;
    /** How long the data waits for further changes of the view before it is requested, in milliseconds */
    readonly debounceMs: number;
    readonly wmsBaseUrl: string;
    readonly wfsApi: Signal<OGCWFSApi>;
    readonly processingGraphsService: ProcessingGraphsService;
    readonly notificationService: NotificationService;
    /** The injector of the resources, which live until `destroy` */
    readonly injector: Injector;
    /**
     * Sets the bindings of the layer, e.g. the defaults of its required parameters, which a request for its data must
     * bind. Without it, the state binds nothing by itself.
     */
    readonly setBindings?: (layer: Layer, bindings: Bindings) => void;
}

/** What the features of a vector layer are requested for */
interface VectorDataQuery {
    readonly time: Time;
    readonly spatialReference: SpatialReference;
    readonly viewport: ViewportSize;
    readonly metadata: VectorLayerMetadata;
    /** Whether the map shows the features clustered or simplified, which needs a processing graph of its own */
    readonly isClusteredOrSimplified: boolean;
}

/**
 * The state of a layer of the project, see `LayerState`, which the `ProjectService` creates for each of its layers.
 */
export class ProjectLayerState implements LayerState {
    private readonly _layer: WritableSignal<Layer>;
    readonly layer: Signal<Layer>;

    private readonly metadataResource: ResourceRef<LayerMetadata | undefined>;
    readonly metadata: Signal<LayerMetadata | undefined>;
    readonly metadataStatus: Signal<LoadingState>;

    /** The status of the tiles of a raster layer, which its map layer reports */
    private readonly rasterDataStatus = signal(LoadingState.OK);
    /** Counts the reloads of the data of a raster layer, whose map layer then requests its tiles again */
    private readonly rasterReloads = signal(0);
    private readonly vectorDataResource?: ResourceRef<VectorData | undefined>;
    readonly data: Signal<LayerData | undefined>;
    readonly dataStatus: Signal<LoadingState>;

    readonly status: Signal<LoadingState>;

    private readonly parametersResource: ResourceRef<LayerParameters | undefined>;
    readonly parameters: Signal<LayerParameters | undefined>;

    /** The processing graphs for clustered or simplified features, by projection, resolution and bindings */
    private readonly queryProcessingGraphIds = new Map<string, UUID>();
    /** The bound graphs of the layer, by bindings, which the graphs for clustered or simplified features embed */
    private readonly originalProcessingGraphs = new Map<string, Promise<ProcessingGraph>>();

    /** Binds the defaults of required parameters, see `LayerStateContext.setBindings` */
    private readonly bindRequired?: EffectRef;

    /** Aborts on `destroy`, e.g., to end the waiting of `loadedMetadata` */
    private readonly destroyed = new AbortController();

    constructor(
        layer: Layer,
        private readonly context: LayerStateContext,
    ) {
        this._layer = signal(layer);
        this.layer = this._layer.asReadonly();

        // the metadata depends on the bindings, but not on other changes of the layer, e.g. its name
        const processingGraph = computed(() => ({processingGraphId: this.layer().workflowId, bindings: this.layer().bindings}), {
            equal: (a, b) => a.processingGraphId === b.processingGraphId && bindingsEqual(a.bindings, b.bindings),
        });

        this.metadataResource = resource({
            params: () => processingGraph(),
            loader: async ({params: {processingGraphId, bindings}}) => {
                try {
                    return LayerMetadata.fromDict(await context.processingGraphsService.getMetadata(processingGraphId, bindings));
                } catch (error) {
                    context.notificationService.error(`${untracked(this.layer).name}: ${errorMessage(error)}`);
                    throw error;
                }
            },
            injector: context.injector,
        });
        this.metadata = computed(() => (this.metadataResource.hasValue() ? this.metadataResource.value() : undefined));
        this.metadataStatus = computed(() => loadingStateOf(this.metadataResource.status()));

        if (layer.layerType === 'raster') {
            this.data = computed(() => {
                this.rasterReloads();
                const time = context.time();
                const spatialReference = context.spatialReference();
                return time && spatialReference ? new RasterData(time, spatialReference, context.wmsBaseUrl) : undefined;
            });
            this.dataStatus = this.rasterDataStatus.asReadonly();
        } else {
            const vectorDataResource = this.createVectorDataResource();
            this.vectorDataResource = vectorDataResource;
            // the map keeps the features of the last request until the next one arrives
            this.data = linkedSignal<VectorData | undefined, VectorData | undefined>({
                source: () => (vectorDataResource.hasValue() ? vectorDataResource.value() : undefined),
                computation: (data, previous) => data ?? previous?.value,
            });
            this.dataStatus = computed(() => loadingStateOf(vectorDataResource.status()));
        }

        this.status = computed(() => combinedLoadingState([this.metadataStatus(), this.dataStatus()]));

        // the declarations are those of the stored graph, so they do not depend on the bindings
        this.parametersResource = resource({
            params: () => this.layer().workflowId,
            loader: async ({params: processingGraphId}): Promise<LayerParameters> => {
                try {
                    const graph = await context.processingGraphsService.getProcessingGraph(processingGraphId);
                    const parameters = graph.parameters ?? [];
                    return parameters.length ? {parameters, defaults: parameterDefaults(graph)} : NO_PARAMETERS;
                } catch {
                    // the metadata reports the errors of the graph already
                    return NO_PARAMETERS;
                }
            },
            injector: context.injector,
        });
        this.parameters = computed(() => (this.parametersResource.hasValue() ? this.parametersResource.value() : undefined));

        // a required parameter must be bound in every request for the data, so its default is bound unless it has a value
        const setBindings = context.setBindings;
        if (setBindings) {
            this.bindRequired = effect(
                () => {
                    const parameters = this.parameters();
                    const current = this.layer();
                    if (!parameters?.parameters.some((parameter) => parameter.required)) return;
                    const bindings = initialBindings(parameters.parameters, parameters.defaults, current.bindings);
                    if (!bindingsEqual(bindings, current.bindings)) untracked(() => setBindings(current, bindings));
                },
                {injector: context.injector, manualCleanup: true},
            );
        }
    }

    /** Takes the latest version of the layer, e.g., after a change of its name or symbology */
    setLayer(layer: Layer): void {
        this._layer.set(layer);
    }

    /** Sets the status of the tiles of a raster layer, e.g., from its map layer */
    setRasterDataStatus(status: LoadingState): void {
        if (this.layer().layerType !== 'raster') {
            throw Error('It is only allowed to change the state of a raster layer');
        }
        this.rasterDataStatus.set(status);
    }

    /** Loads the metadata and the data again, e.g., after an error */
    reload(): void {
        this.metadataResource.reload();
        this.vectorDataResource?.reload();
        this.rasterReloads.update((reloads) => reloads + 1);
    }

    /** The metadata once it is loaded; rejects if it cannot be loaded or the state is destroyed before */
    async loadedMetadata(): Promise<LayerMetadata> {
        const destroyed = this.destroyed.signal;
        if (destroyed.aborted) {
            throw new Error(`The layer ${this.layer().name} was removed`);
        }
        return await new Promise<LayerMetadata>((resolve, reject) => {
            let watch: EffectRef | undefined = undefined;
            const settle = (): void => {
                watch?.destroy();
                destroyed.removeEventListener('abort', onDestroy);
            };
            const onDestroy = (): void => {
                settle();
                reject(new Error(`The layer ${untracked(this.layer).name} was removed`));
            };
            destroyed.addEventListener('abort', onDestroy, {once: true});
            watch = effect(
                () => {
                    if (this.metadataResource.status() === 'error') {
                        settle();
                        reject(untracked(this.metadataResource.error) ?? new Error('The metadata could not be loaded'));
                        return;
                    }
                    const metadata = this.metadata();
                    if (metadata) {
                        settle();
                        resolve(metadata);
                    }
                },
                {injector: this.context.injector, manualCleanup: true},
            );
        });
    }

    destroy(): void {
        this.destroyed.abort();
        this.bindRequired?.destroy();
        this.metadataResource.destroy();
        this.parametersResource.destroy();
        this.vectorDataResource?.destroy();
    }

    private createVectorDataResource(): ResourceRef<VectorData | undefined> {
        const isClusteredOrSimplified = computed(() => {
            const symbology = this.layer().symbology;
            if (symbology instanceof ClusteredPointSymbology) {
                return true;
            }
            if (symbology instanceof LineSymbology || symbology instanceof PolygonSymbology) {
                return symbology.autoSimplified;
            }
            return false;
        });

        return resource({
            params: (): VectorDataQuery | undefined => {
                const time = this.context.time();
                const spatialReference = this.context.spatialReference();
                const metadata = this.metadata();
                if (!time || !spatialReference || !metadata) {
                    return undefined;
                }
                return {
                    time,
                    spatialReference,
                    viewport: this.context.viewport(),
                    metadata: metadata as VectorLayerMetadata,
                    isClusteredOrSimplified: isClusteredOrSimplified(),
                };
            },
            loader: async ({params: query, abortSignal}) => {
                // waits for further changes, e.g., while the map moves
                await abortableDelay(this.context.debounceMs, abortSignal);
                try {
                    return await this.loadVectorData(query, abortSignal);
                } catch (error) {
                    if (!abortSignal.aborted) {
                        this.context.notificationService.error(`${untracked(this.layer).name}: ${errorMessage(error)}`);
                    }
                    throw error;
                }
            },
            injector: this.context.injector,
        });
    }

    private async loadVectorData(query: VectorDataQuery, abortSignal: AbortSignal): Promise<VectorData> {
        const layer = untracked(this.layer);
        const {time, spatialReference, viewport} = query;
        const processingGraphId = query.isClusteredOrSimplified ? await this.queryProcessingGraphId(layer, query) : undefined;

        const wfsResponse = await untracked(this.context.wfsApi).wfsHandler(
            {
                service: 'WFS',
                version: '2.0.0',
                request: 'GetFeature',
                processingGraph: processingGraphId ?? layer.id,
                typeNames: processingGraphId ?? `layer:${PROJECTS_PROVIDER_ID}:${layer.id}`,
                // a graph for clustered or simplified features embeds the bound graph and declares no parameters
                bindings: processingGraphId ? undefined : bindingsToQueryParameters(layer.bindings),
                bbox: bboxDictToExtent(extentToBboxDict(viewport.extent)).join(','),
                time: `${unixTimestampToIsoString(time.toDict().start)}/${unixTimestampToIsoString(time.toDict().end)}`,
                srsName: spatialReference.srsString,
            },
            {signal: abortSignal},
        );
        addTimeToProperties(wfsResponse);

        const requestExtent: [number, number, number, number] = [0, 0, 0, 0]; // TODO: why is this empty?
        return VectorData.olParse(time, spatialReference, requestExtent, wfsResponse);
    }

    /** The processing graph that clusters or simplifies the features for the projection and the resolution of the query */
    private async queryProcessingGraphId(layer: Layer, query: VectorDataQuery): Promise<UUID> {
        const bindings = bindingsKey(layer.bindings);
        const key = `${query.spatialReference.srsString}@${query.viewport.resolution}?${bindings}`;
        const cached = this.queryProcessingGraphIds.get(key);
        if (cached) {
            return cached;
        }

        // TODO: capture possible changes to the layers's processing graph?
        let originalProcessingGraphRequest = this.originalProcessingGraphs.get(bindings);
        if (!originalProcessingGraphRequest) {
            originalProcessingGraphRequest = this.context.processingGraphsService.getProcessingGraph(layer.workflowId, layer.bindings);
            this.originalProcessingGraphs.set(bindings, originalProcessingGraphRequest);
        }
        const originalProcessingGraph = await originalProcessingGraphRequest;

        let processingGraph: ProcessingGraph;
        switch (layer.symbology.getSymbologyType()) {
            case SymbologyType.POINT:
                processingGraph = createClusteredPointLayerQueryWorkflow(
                    originalProcessingGraph,
                    query.metadata,
                    query.spatialReference,
                    query.viewport.resolution,
                );
                break;
            case SymbologyType.LINE:
            case SymbologyType.POLYGON:
                processingGraph = createSimplifiedLinesOrPolygonsLayerQueryWorkflow(
                    originalProcessingGraph,
                    query.metadata,
                    query.spatialReference,
                    query.viewport.resolution,
                );
                break;
            default:
                throw new Error(`Unsupported symbology type for simplification: ${layer.symbology.getSymbologyType()}`);
        }

        const processingGraphId = await this.context.processingGraphsService.registerProcessingGraph(processingGraph);
        this.queryProcessingGraphIds.set(key, processingGraphId);
        return processingGraphId;
    }
}

/** The loading state of a resource: one that waits for its params, e.g., for the metadata, counts as done */
export function loadingStateOf(status: ResourceStatus): LoadingState {
    switch (status) {
        case 'loading':
        case 'reloading':
            return LoadingState.LOADING;
        case 'error':
            return LoadingState.ERROR;
        case 'idle':
        case 'resolved':
        case 'local':
            return LoadingState.OK;
    }
}

/** The state of several loads together: loading wins over an error, and an error over missing data */
export function combinedLoadingState(states: Array<LoadingState>): LoadingState {
    if (states.includes(LoadingState.LOADING)) {
        return LoadingState.LOADING;
    }
    if (states.includes(LoadingState.ERROR)) {
        return LoadingState.ERROR;
    }
    if (states.includes(LoadingState.NODATAFORGIVENTIME)) {
        return LoadingState.NODATAFORGIVENTIME;
    }
    return LoadingState.OK;
}
