import {computed, effect, inject, linkedSignal, resource, ResourceRef, Service, signal, untracked} from '@angular/core';
import {unByKey} from 'ol/Observable';
import {toLonLat} from 'ol/proj';
import {CollectionItem, Layer as LayerDict, TimeStepFromJSON} from '@geoengine/api-client';
import {
    Bindings,
    LAYER_DB_PROVIDER_ID,
    LAYER_DB_ROOT_COLLECTION_ID,
    LayersService,
    NO_BINDINGS,
    ParameterDeclarations,
    PromiseCache,
    Time,
    UUID,
    UserService,
    bindingsKey,
    coerceBinding,
    coerceBindings,
    bindingsOfDeclarations,
    parameterDeclarations,
    timeStepDictTotimeStepDuration,
} from '@geoengine/common';
import {MapService} from '@geoengine/core';
import {MapStateService} from '../map-state.service';
import {coverageContains, parseCoverage} from './coverage';
import type {GeographicCenter} from './coverage';
import {DataSourceCategory, DataSourceDefinition, DataSourceLayer, DataSourceVariant, MapExtent, VisualizationPreset} from './data-sources';

/** How many layers and their graph ids `layer` and `processingGraphId` keep, more than a catalogue shows at once */
const LAYERS_CACHED = 64;

/** Initial catalogue path, matched by name so it works across deployments with different collection and layer ids. */
const INITIAL_DATA_SOURCE = {
    category: 'Sentinel-2',
    name: 'Sentinel-2 Global Mosaics',
};

/**
 * The data source and preset to select at the start, e.g. from the URL; keys that are not in the catalogue are ignored.
 * A data source without a preset starts with the visualization hidden.
 */
export interface StartSelection {
    readonly source?: string;
    readonly preset?: string;
}

/**
 * Service for managing layers in the EOdyssey.
 */
@Service()
export class EOdysseyLayerService {
    readonly layerService = inject(LayersService);
    private readonly mapService = inject(MapService);
    private readonly mapState = inject(MapStateService);
    private readonly userService = inject(UserService);

    /** The selection to start with, until it is shown or the user selects something else, see `requestStartSelection` */
    private readonly startSelection = signal<StartSelection>({});

    readonly selectedCategory = linkedSignal<DataSourceCategory[] | undefined, DataSourceCategory | undefined>({
        source: () => (this.catalogueLoading() ? undefined : this.categories()),
        computation: (categories, previous) => {
            if (!categories) return previous?.value;
            const startSource = this.startSelection().source;
            return (
                categories.find((category) => category.sources.some((source) => source.key === startSource)) ??
                categories.find((category) => category.key === previous?.value?.key) ??
                categories.find((category) => category.name === INITIAL_DATA_SOURCE.category) ??
                categories[0]
            );
        },
    });
    readonly selectedDataSource = linkedSignal<DataSourceDefinition[] | undefined, DataSourceDefinition | undefined>({
        source: () => (this.catalogueLoading() ? undefined : this.dataSources()),
        computation: (sources, previous) => {
            if (!sources) return previous?.value;
            const startSource = this.startSelection().source;
            return (
                sources.find((source) => source.key === startSource) ??
                sources.find((source) => source.key === previous?.value?.key) ??
                (this.selectedCategory()?.name === INITIAL_DATA_SOURCE.category
                    ? sources.find((source) => source.name === INITIAL_DATA_SOURCE.name)
                    : undefined) ??
                sources[0]
            );
        },
    });
    readonly selectedVariantKey = linkedSignal<DataSourceDefinition | undefined, string | undefined>({
        source: () => this.selectedDataSource(),
        computation: (source, previous) => {
            if (!source) return undefined;
            const preferredKey =
                previous?.source?.key === source.key ? previous.value : untracked(() => this.getMapCenterVariantKey(source));
            return source.variants.find((variant) => variant.key === preferredKey)?.key ?? source.variants[0]?.key;
        },
    });
    readonly selectedPresetKey = linkedSignal<
        {sourceKey: string | undefined; variantKey: string | undefined; presets: VisualizationPreset[]},
        string | undefined
    >({
        source: () => ({
            sourceKey: this.selectedDataSource()?.key,
            variantKey: this.selectedVariantKey(),
            presets: this.currentPresets(),
        }),
        computation: (selection, previous) => {
            const start = this.startSelection();
            if (selection.sourceKey === start.source && selection.presets.some((preset) => preset.key === start.preset)) {
                return start.preset;
            }
            if (
                selection.sourceKey === previous?.source.sourceKey &&
                selection.variantKey === previous?.source.variantKey &&
                selection.presets.some((preset) => preset.key === previous?.value)
            ) {
                return previous?.value;
            }
            return selection.presets[0]?.key;
        },
    });
    readonly selectedPresetIndex = computed(() =>
        Math.max(
            0,
            this.currentPresets().findIndex((preset) => preset.key === this.selectedPresetKey()),
        ),
    );
    readonly mapCenter = signal<GeographicCenter | undefined>(undefined);
    private readonly pendingCenterSelection = linkedSignal({
        source: () => this.selectedDataSource()?.key,
        computation: () => !untracked(this.mapCenter),
    });
    /**
     * The imagery the map shows of the data source: none or the selected preset. A new data source shows its selected
     * preset, the first one, so the map shows data at once; "None" is chosen explicitly.
     */
    readonly shown = linkedSignal<string | undefined, 'none' | 'preset'>({
        source: () => this.selectedDataSource()?.key,
        computation: (sourceKey) => {
            const start = untracked(this.startSelection);
            return sourceKey !== undefined && sourceKey === start.source && start.preset === undefined ? 'none' : 'preset';
        },
    });
    /**
     * The date a newly selected data source moved, because the date before lay outside its data: from where, to which time
     * step start, and in which direction the data ended. Set by the panel, told on the map; another data source forgets it.
     */
    readonly dateMoved = linkedSignal<string | undefined, {from: Time; to: number; direction: 1 | -1} | undefined>({
        source: () => this.selectedDataSource()?.key,
        computation: () => undefined,
    });
    /** The map shows where the scenes of the date are, alone or over the imagery. Kept when the data source changes. */
    readonly availabilityShown = signal(false);
    /** The map does not load the tiles of the imagery at this zoom yet. Set by the map. */
    readonly zoomRequired = signal(false);
    /** Snapshot of the visualization on the map, independent of the pending catalogue selection. */
    private readonly appliedVisualization = signal<
        {source: DataSourceDefinition; variant: DataSourceVariant; preset: VisualizationPreset} | undefined
    >(undefined);
    /**
     * The data source whose time step was applied last. Removing the visualization keeps it, so applying the same
     * data source again does not reset the step.
     */
    private readonly timeSource = signal<DataSourceDefinition | undefined>(undefined);
    readonly dataSourceOfTime = this.timeSource.asReadonly();
    readonly appliedDataSource = computed(() => this.appliedVisualization()?.source);
    readonly appliedPresetKey = computed(() => this.appliedVisualization()?.preset.key);
    readonly appliedVariant = computed(() => this.appliedVisualization()?.variant);
    readonly appliedMaxMapExtent = computed(() => this.appliedDataSource()?.maxMapExtent);
    /** The selected source's limit, including when imagery is hidden and only availability is shown. */
    readonly selectedMaxMapExtent = computed(() => this.selectedDataSource()?.maxMapExtent);
    private readonly variantPresetCache = signal(new Map<string, VisualizationPreset[]>());
    private variantLoadGeneration = 0;
    private readonly variantLoadEpochs = new Map<string, number>();
    private readonly variantLoadingKeys = signal(new Set<string>());
    private readonly variantLoadTokens = new Map<string, number>();
    private nextVariantLoadToken = 0;
    private readonly variantLoadErrorKey = signal<string | undefined>(undefined);
    private readonly variantLoadError = signal<string | undefined>(undefined);

    readonly catalogueError = computed(() => {
        const error = this.catalogueResource.error();
        if (error instanceof Error) {
            return error.message;
        }
        return error ? String(error) : undefined;
    });

    private readonly catalogueResource: ResourceRef<DataSourceCategory[] | undefined> = resource({
        params: () => LAYER_DB_ROOT_COLLECTION_ID,
        loader: ({params}) => this.loadCatalogue(params),
    });

    readonly categories = computed(() => (this.catalogueResource.hasValue() ? this.catalogueResource.value() : []));
    readonly dataSources = computed(() => this.selectedCategory()?.sources ?? []);
    readonly catalogueLoading = computed(() => this.catalogueResource.isLoading());
    readonly currentVariants = computed(() => this.selectedDataSource()?.variants ?? []);
    readonly sortedVariants = computed(() =>
        [...this.currentVariants()].sort((a, b) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key)),
    );
    readonly hasCoverageVariants = computed(() => this.currentVariants().some((variant) => variant.coverage !== undefined));
    readonly mapCenterVariantKey = computed(() => {
        const source = this.selectedDataSource();
        const center = this.mapCenter();
        return source && center ? this.findCoverageVariantKey(source, center, this.selectedVariantKey()) : undefined;
    });
    readonly mapCenterSelectionMessage = computed(() => {
        if (!this.hasCoverageVariants()) return undefined;
        if (!this.mapCenter()) return 'The map center is not available yet.';
        return this.mapCenterVariantKey() ? undefined : 'No available region covers the map center.';
    });
    readonly selectedVariant = computed(() => {
        const variants = this.currentVariants();
        return variants.find((variant) => variant.key === this.selectedVariantKey()) ?? variants[0];
    });
    readonly currentPresets = computed(() => {
        const source = this.selectedDataSource();
        const variant = this.selectedVariant();
        if (!source || !variant) {
            return [];
        }
        return this.variantPresetCache().get(variantCacheKey(source.key, variant.key)) ?? [];
    });
    readonly variantLoading = computed(() => {
        const source = this.selectedDataSource();
        const variant = this.selectedVariant();
        return (
            source !== undefined &&
            variant !== undefined &&
            this.variantLoadingKeys().has(variantCacheKey(source.key, variant.key)) &&
            this.variantLoadErrorKey() !== variantCacheKey(source.key, variant.key)
        );
    });
    readonly variantError = computed(() => {
        const source = this.selectedDataSource();
        const variant = this.selectedVariant();
        return source !== undefined && variant !== undefined && this.variantLoadErrorKey() === variantCacheKey(source.key, variant.key)
            ? this.variantLoadError()
            : undefined;
    });
    readonly selectedPreset = computed(() => {
        const presets = this.currentPresets();
        return presets.find((preset) => preset.key === this.selectedPresetKey());
    });
    readonly canApplyPreset = computed(() => {
        const selected = this.selectedPreset();
        const applied = this.appliedVisualization();
        return (
            !!selected &&
            (selected.connectorId !== applied?.preset.connectorId ||
                selected.layerId !== applied?.preset.layerId ||
                this.selectedVariant()?.key !== applied?.variant.key ||
                this.selectedDataSource()?.key !== applied?.source.key)
        );
    });
    /**
     * The values for parameters that the user set or the URL started with, by name. A value applies to every layer that
     * declares a parameter of that name, so it is kept when another layer is selected, and each layer binds only those
     * it declares. They can be texts, e.g. from the URL, until the declarations of a layer tell their types.
     */
    readonly parameterValues = signal<Bindings>(NO_BINDINGS);
    /** The layers of the catalogue, by layer key, which do not change while the app is open, see `layer` */
    private readonly layers = new PromiseCache<string, LayerDict>(LAYERS_CACHED);
    /** The processing graph ids of the layers, by layer key, see `processingGraphId` */
    private readonly processingGraphIds = new PromiseCache<string, UUID>(LAYERS_CACHED);
    /** The parameters that the graphs of layers declare, by layer key, once they are loaded, see `bindingsOf` */
    private readonly declarations = signal<ReadonlyMap<string, ParameterDeclarations>>(new Map());
    /** The keys of the layers whose declarations could not be loaded, until they are loaded again, see `retryLayers` */
    private readonly failedLayers = signal<ReadonlySet<string>>(new Set());
    /** Whether the layer on the map or the selected one could not be loaded, so it shows no data */
    readonly layerFailed = computed(() => {
        const failed = this.failedLayers();
        return this.presetsWithData().some((preset) => failed.has(layerKey(preset.connectorId, preset.layerId)));
    });
    /** The parameters of the selected preset's layer, `undefined` while they load or if there is no preset */
    readonly selectedParameters = computed(() => {
        const preset = this.selectedPreset();
        return preset && this.declarations().get(layerKey(preset.connectorId, preset.layerId));
    });
    /** The bindings of the selected preset's layer, see `bindingsOf` */
    readonly selectedBindings = computed<Bindings | undefined>(
        () => {
            const preset = this.selectedPreset();
            return preset && this.bindingsOf(preset.connectorId, preset.layerId);
        },
        {equal: sameBindings},
    );
    /**
     * The layer on the map with its bindings, see `bindingsOf`. `undefined` while its declarations load, so that no tile
     * is requested without the bindings of its required parameters.
     */
    readonly mapTileLayer = computed<DataSourceLayer | undefined>(
        () => {
            const preset = this.appliedVisualization()?.preset;
            if (!preset) return undefined;
            // the bindings of the applied layer itself, also while another preset is selected that is not applied yet
            const bindings = this.bindingsOf(preset.connectorId, preset.layerId);
            if (!bindings) return undefined;
            const layer = {dataConnectorId: preset.connectorId, layerId: preset.layerId};
            return bindingsKey(bindings) ? {...layer, bindings} : layer;
        },
        // the same layer stays the same object, e.g. while another preset is selected that is not applied yet
        {
            equal: (a, b) =>
                a?.dataConnectorId === b?.dataConnectorId &&
                a?.layerId === b?.layerId &&
                bindingsKey(a?.bindings) === bindingsKey(b?.bindings),
        },
    );

    constructor() {
        effect((onCleanup) => {
            const view = this.mapService.view();
            const listener = view.on('change:center', () => this.updateMapCenter());
            untracked(() => this.updateMapCenter());
            onCleanup(() => unByKey(listener));
        });
        effect(() => {
            if (this.catalogueLoading()) {
                this.invalidateVariantPresets();
                return;
            }
            const source = this.selectedDataSource();
            const variant = this.selectedVariant();
            if (source && variant) untracked(() => void this.ensureVariantPresets(source, variant));
        });
        // the declarations of the layers whose data is requested: the one on the map and the selected one
        let sessionToken = untracked(this.userService.sessionToken);
        effect(() => {
            // another user may not read the layers of the one before, nor their graphs
            const token = this.userService.sessionToken();
            if (token !== sessionToken) {
                sessionToken = token;
                untracked(() => this.clearLayers());
            }
            for (const preset of this.presetsWithData()) {
                untracked(() => void this.loadDeclarations(preset.connectorId, preset.layerId));
            }
        });
        // A value that is not valid for a parameter of the selected layer goes, e.g. one of the URL, which the controls
        // would replace with their next change anyway. Values for parameters that the layer does not declare stay.
        effect(() => {
            const declarations = this.selectedParameters();
            if (!declarations) return;
            const values = this.parameterValues();
            const invalid = declarations.parameters
                .filter(({name}) => values[name] !== undefined)
                .filter((parameter) => coerceBinding(parameter, values[parameter.name]) === undefined)
                .map(({name}) => name);
            if (!invalid.length) return;
            untracked(() =>
                this.parameterValues.update((current) => {
                    const next = {...current};
                    for (const name of invalid) delete next[name];
                    return next;
                }),
            );
        });
        // Map notices can change the selected region while another panel is open.
        effect(() => {
            if (this.shown() !== 'preset') {
                untracked(() => this.removeVisualization());
            } else if (this.canApplyPreset()) {
                untracked(() => this.applySelectedPreset());
            }
        });
    }

    retryCatalogue(): void {
        this.invalidateVariantPresets();
        this.catalogueResource.reload();
    }

    /** Loads the layers again that could not be loaded, of those on the map and selected */
    retryLayers(): void {
        for (const preset of this.presetsWithData()) {
            void this.loadDeclarations(preset.connectorId, preset.layerId);
        }
    }

    /** Forgets the layers, their graphs and declarations, which are loaded again as needed */
    private clearLayers(): void {
        this.layers.clear();
        this.processingGraphIds.clear();
        if (this.declarations().size) this.declarations.set(new Map());
        if (this.failedLayers().size) this.failedLayers.set(new Set());
    }

    /** The presets whose data is requested: the one on the map and the selected one */
    private presetsWithData(): Array<VisualizationPreset> {
        return [this.appliedVisualization()?.preset, this.selectedPreset()].filter((preset) => preset !== undefined);
    }

    retryVariant(): void {
        const source = this.selectedDataSource();
        const variant = this.selectedVariant();
        if (!source || !variant) {
            return;
        }
        this.removeCachedVariant(source.key, variant.key);
        untracked(() => void this.ensureVariantPresets(source, variant, true));
    }

    /**
     * Selects this data source and preset once the catalogue has them, instead of the default ones. It holds until the map
     * shows a visualization or the user selects something else; unknown keys leave the default.
     */
    requestStartSelection(selection: StartSelection): void {
        this.startSelection.set(selection);
    }

    /** Selects a category; opening the panel of the selected one, e.g. when it expands for a start selection, changes nothing */
    setSelectedCategory(key: string): void {
        const category = this.categories().find((candidate) => candidate.key === key);
        if (!category || category.key === this.selectedCategory()?.key) {
            return;
        }
        this.startSelection.set({});
        this.selectedCategory.set(category);
    }

    setSelectedDataSource(key: string): void {
        const dataSource = this.dataSources().find((source) => source.key === key);
        if (!dataSource || this.selectedDataSource()?.key === dataSource.key) {
            return;
        }
        this.startSelection.set({});
        this.selectedDataSource.set(dataSource);
    }

    setSelectedVariant(key: string): void {
        const variant = this.currentVariants().find((candidate) => candidate.key === key);
        if (!variant) {
            return;
        }
        if (variant.key !== this.selectedVariantKey()) this.startSelection.set({});
        this.pendingCenterSelection.set(false);
        this.selectedVariantKey.set(variant.key);
    }

    selectMapCenterVariant(): void {
        this.updateMapCenter();
        const key = this.mapCenterVariantKey();
        if (key) this.setSelectedVariant(key);
    }

    setSelectedPreset(key: string): void {
        const index = this.currentPresets().findIndex((preset) => preset.key === key);
        if (index < 0 || key === this.selectedPresetKey()) {
            return;
        }
        this.startSelection.set({});
        this.selectedPresetKey.set(key);
    }

    applySelectedPreset(): void {
        const source = this.selectedDataSource();
        const variant = this.selectedVariant();
        const preset = this.selectedPreset();
        if (source && variant && preset && this.canApplyPreset()) {
            const sourceChanged = source !== this.timeSource();
            this.appliedVisualization.set({source, variant, preset});
            // what the map shows now is the selection, e.g. a region of a later pan picks its own preset
            this.startSelection.set({});
            this.timeSource.set(source);
            if (sourceChanged && source.defaultTimeStep) this.mapState.setTimeStepDuration(source.defaultTimeStep);
        }
    }

    /** Values for parameters to start with, e.g. from the URL; they apply to every layer that declares them. */
    requestStartBindings(bindings: Bindings): void {
        this.parameterValues.set(bindings);
    }

    /**
     * Sets the values for the parameters of the selected preset's layer, e.g. from its controls. The values of other
     * parameters stay, and a parameter without a value in `bindings` goes back to its default.
     */
    setSelectedBindings(bindings: Bindings): void {
        const declared = new Set(this.selectedParameters()?.parameters.map((parameter) => parameter.name) ?? Object.keys(bindings));
        this.parameterValues.update((values) => {
            const next: Record<string, Bindings[string]> = {};
            for (const [name, value] of Object.entries(values)) {
                if (!declared.has(name)) next[name] = value;
            }
            return {...next, ...bindings};
        });
    }

    /**
     * The bindings of a layer's data requests: the values in `parameterValues` of the parameters that its graph declares,
     * and the defaults of its required ones, without which a data request fails. `undefined` while its declarations load,
     * since a request must neither bind a name that is not declared nor leave out a required one.
     */
    bindingsOf(dataConnectorId: string, layerId: string): Bindings | undefined {
        const declarations = this.declarations().get(layerKey(dataConnectorId, layerId));
        // a value for a parameter that the layer does not declare is not bound
        return bindingsOfDeclarations(declarations, declarations && coerceBindings(this.parameterValues(), declarations.parameters));
    }

    /** The layer of the catalogue, loaded once and shared, e.g. by the parameters and the legend */
    layer(dataConnectorId: string, layerId: string): Promise<LayerDict> {
        return this.layers.get(layerKey(dataConnectorId, layerId), () => this.layerService.getLayer(dataConnectorId, layerId));
    }

    /** The processing graph id of a layer, registered once and shared, e.g. by the map, the legend and the footprints */
    processingGraphId(dataConnectorId: string, layerId: string): Promise<UUID> {
        return this.processingGraphIds.get(layerKey(dataConnectorId, layerId), () =>
            this.layerService.registerAndGetLayerProcessingGraphId(dataConnectorId, layerId),
        );
    }

    /**
     * Loads the declarations of a layer's parameters once, see `bindingsOf`. A failed load is not kept, so the layer
     * requests no data, shows as `layerFailed`, and the next selection of the layer or `retryLayers` loads them again.
     */
    private async loadDeclarations(dataConnectorId: string, layerId: string): Promise<void> {
        const key = layerKey(dataConnectorId, layerId);
        if (untracked(this.declarations).has(key)) return;
        let declarations: ParameterDeclarations;
        try {
            declarations = parameterDeclarations((await this.layer(dataConnectorId, layerId)).processingGraph);
        } catch {
            this.failedLayers.update((failed) => (failed.has(key) ? failed : new Set(failed).add(key)));
            return;
        }
        this.failedLayers.update((failed) => {
            if (!failed.has(key)) return failed;
            const next = new Set(failed);
            next.delete(key);
            return next;
        });
        this.declarations.update((all) => (all.has(key) ? all : new Map(all).set(key, declarations)));
    }

    /** Takes the visualization off the map, e.g. to see only the boxes where data exists. */
    removeVisualization(): void {
        this.appliedVisualization.set(undefined);
    }

    /** Load EDV -> category -> data source -> region, leaving preset layers lazy. */
    private async loadCatalogue(rootCollectionId: string): Promise<DataSourceCategory[]> {
        const edvCollection = await this.findItem(rootCollectionId, (item) => item.type === 'collection' && item.name === 'EDV');
        const edvCollectionId = edvCollection && getCollectionId(edvCollection);
        if (!edvCollectionId) {
            throw new Error('EDV collection was not found under the layer database root');
        }
        const items = (await this.allItems(edvCollectionId)).filter(isCollection);
        // Keep existing deployments usable until their catalogue is bootstrapped with categories.
        const legacySources = items.filter((item) => getProperties(item).has('edv:dataset'));
        const categories = await Promise.all(
            items
                .filter((item) => !getProperties(item).has('edv:dataset'))
                .map(async (item): Promise<DataSourceCategory> => ({
                    key: item.id.collectionId,
                    name: item.name,
                    sources: await this.loadSources((await this.allItems(item.id.collectionId)).filter(isCollection)),
                })),
        );
        if (legacySources.length) {
            categories.push({key: edvCollectionId, name: 'Data Sources', sources: await this.loadSources(legacySources)});
        }
        requireUniqueKeys(
            categories.flatMap((category) => category.sources),
            'data source',
        );
        return categories.sort((a, b) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key));
    }

    private async loadSources(items: Extract<CollectionItem, {type: 'collection'}>[]): Promise<DataSourceDefinition[]> {
        const sources = await Promise.all(items.map((item) => this.loadDataset(item)));
        requireUniqueKeys(sources, 'data source');
        return sources
            .filter((source) => source.variants.length > 0)
            .sort((a, b) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key));
    }

    private async loadDataset(dataset: Extract<CollectionItem, {type: 'collection'}>): Promise<DataSourceDefinition> {
        const metadata = getProperties(dataset);
        const key = requiredProperty(dataset, 'edv:dataset');
        const items = await this.allItems(dataset.id.collectionId);
        const variants = items.filter(isCollection).map((item) => this.loadVariant(item));
        requireUniqueKeys(variants, 'region in ' + dataset.name);
        variants.sort((a, b) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key));
        const timeStep = metadata.get('edv:timeStep');
        return {
            key,
            name: dataset.name,
            variants,
            // no `edv:defaultTime`: selecting a data source keeps the date the user chose
            defaultTimeStep: timeStep ? timeStepDictTotimeStepDuration(TimeStepFromJSON(JSON.parse(timeStep))) : undefined,
            citation: metadata.get('edv:citation') ?? '',
            maxMapExtent: parseMapExtent(metadata.get('edv:maxMapExtent')),
        };
    }

    private loadVariant(item: Extract<CollectionItem, {type: 'collection'}>): DataSourceVariant {
        const crs = requiredProperty(item, 'edv:crs');
        return {
            key: crs,
            name: item.name,
            crs,
            coverage: parseCoverage(getProperties(item).get('edv:coverage')),
            collectionId: item.id.collectionId,
        };
    }

    private createPreset(item: Extract<CollectionItem, {type: 'layer'}>): VisualizationPreset {
        const metadata = getProperties(item);
        return {
            key: requiredProperty(item, 'edv:presetKey'),
            displayName: item.name,
            backgroundImage: metadata.get('edv:thumbnail') ?? 'assets/grey.jpg',
            connectorId: item.id.providerId,
            layerId: item.id.layerId,
            order: parseFiniteNumber(metadata.get('edv:order')) ?? 0,
        };
    }

    private invalidateVariantPresets(): void {
        this.variantLoadGeneration += 1;
        this.variantLoadEpochs.clear();
        this.variantPresetCache.set(new Map());
        this.variantLoadingKeys.set(new Set());
        this.variantLoadTokens.clear();
        this.variantLoadErrorKey.set(undefined);
        this.variantLoadError.set(undefined);
    }

    private removeCachedVariant(sourceKey: string, variantKey: string): void {
        const cache = new Map(this.variantPresetCache());
        const key = variantCacheKey(sourceKey, variantKey);
        cache.delete(key);
        this.variantPresetCache.set(cache);
        this.variantLoadEpochs.set(key, (this.variantLoadEpochs.get(key) ?? 0) + 1);
        this.variantLoadingKeys.update((keys) => {
            const next = new Set(keys);
            next.delete(key);
            return next;
        });
        this.variantLoadTokens.delete(key);
        if (this.variantLoadErrorKey() === key) {
            this.variantLoadErrorKey.set(undefined);
        }
        this.variantLoadError.set(undefined);
    }

    private async ensureVariantPresets(source: DataSourceDefinition, variant: DataSourceVariant, force = false): Promise<void> {
        const key = variantCacheKey(source.key, variant.key);
        const cached = this.variantPresetCache().get(key);
        if (!force && cached) {
            return;
        }
        if (this.variantLoadTokens.has(key)) {
            return;
        }
        const generation = this.variantLoadGeneration;
        const epoch = this.variantLoadEpochs.get(key) ?? 0;
        const token = ++this.nextVariantLoadToken;
        this.variantLoadTokens.set(key, token);
        this.variantLoadingKeys.update((keys) => new Set(keys).add(key));
        if (this.variantLoadErrorKey() === key) {
            this.variantLoadErrorKey.set(undefined);
            this.variantLoadError.set(undefined);
        }
        try {
            const items = await this.allItems(variant.collectionId);
            const presets = items
                .filter((item): item is Extract<CollectionItem, {type: 'layer'}> => item.type === 'layer')
                .map((item) => this.createPreset(item));
            requireUniqueKeys(presets, 'preset in ' + variant.name);
            presets.sort((a, b) => a.order - b.order || a.key.localeCompare(b.key));
            if (generation !== this.variantLoadGeneration || epoch !== (this.variantLoadEpochs.get(key) ?? 0)) {
                this.finishVariantLoad(key, token);
                return;
            }
            const cache = new Map(this.variantPresetCache());
            cache.set(key, presets);
            this.variantPresetCache.set(cache);
            this.finishVariantLoad(key, token);
            if (this.selectedDataSource()?.key === source.key && this.selectedVariantKey() === variant.key) {
                if (this.variantLoadErrorKey() === key) {
                    this.variantLoadErrorKey.set(undefined);
                    this.variantLoadError.set(undefined);
                }
            }
        } catch (error) {
            if (generation !== this.variantLoadGeneration || epoch !== (this.variantLoadEpochs.get(key) ?? 0)) {
                this.finishVariantLoad(key, token);
                return;
            }
            this.finishVariantLoad(key, token);
            if (this.selectedDataSource()?.key === source.key && this.selectedVariantKey() === variant.key) {
                this.variantLoadErrorKey.set(key);
                this.variantLoadError.set(error instanceof Error ? error.message : String(error));
            }
        }
    }

    private finishVariantLoad(key: string, token: number): void {
        if (this.variantLoadTokens.get(key) !== token) {
            return;
        }
        this.variantLoadTokens.delete(key);
        this.variantLoadingKeys.update((keys) => {
            const next = new Set(keys);
            next.delete(key);
            return next;
        });
    }

    private async findItem(collection: string, predicate: (item: CollectionItem) => boolean): Promise<CollectionItem | undefined> {
        const limit = 20;
        let offset = 0;
        while (true) {
            const page = await this.layerService.getLayerCollectionItems(LAYER_DB_PROVIDER_ID, collection, offset, limit);
            const item = page.items.find(predicate);
            if (item || page.items.length < limit) {
                return item;
            }
            offset += limit;
        }
    }

    private async allItems(collection: string): Promise<CollectionItem[]> {
        const result: CollectionItem[] = [];
        const limit = 20;
        let offset = 0;
        while (true) {
            const page = await this.layerService.getLayerCollectionItems(LAYER_DB_PROVIDER_ID, collection, offset, limit);
            result.push(...page.items);
            if (page.items.length < limit) {
                return result;
            }
            offset += limit;
        }
    }

    private updateMapCenter(): void {
        // Resolve the initial choice before updating the center so later pans preserve it.
        const pendingCenterSelection = this.pendingCenterSelection();
        this.selectedVariantKey();
        const view = this.mapService.getView();
        const center = view.getCenter();
        if (!center) {
            this.mapCenter.set(undefined);
            return;
        }
        const [longitude, latitude] = toLonLat(center, view.getProjection());
        if (!Number.isFinite(longitude) || !Number.isFinite(latitude)) {
            this.mapCenter.set(undefined);
            return;
        }
        const geographicCenter = {longitude, latitude};
        this.mapCenter.set(geographicCenter);
        const source = this.selectedDataSource();
        if (pendingCenterSelection && source) {
            const key = this.getMapCenterVariantKey(source);
            if (key && key !== this.selectedVariantKey()) this.setAutomaticVariant(key);
            this.pendingCenterSelection.set(false);
        }
    }

    private getMapCenterVariantKey(source: DataSourceDefinition | undefined): string | undefined {
        const center = this.mapCenter();
        if (!source || !center) return undefined;
        return this.findCoverageVariantKey(source, center);
    }

    private findCoverageVariantKey(source: DataSourceDefinition, center: GeographicCenter, preferredKey?: string): string | undefined {
        const matching = [...source.variants]
            .filter((variant) => variant.coverage && coverageContains(variant.coverage, center))
            .sort((a, b) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key));
        return matching.find((variant) => variant.key === preferredKey)?.key ?? matching[0]?.key;
    }

    private setAutomaticVariant(key: string): void {
        this.selectedVariantKey.set(key);
    }
}

const isCollection = (item: CollectionItem): item is Extract<CollectionItem, {type: 'collection'}> => item.type === 'collection';

const requiredProperty = (item: CollectionItem, key: string): string => {
    const value = getProperties(item).get(key);
    if (!value) throw new Error('Missing ' + key + ' on ' + item.name);
    return value;
};

/** Whether two bindings are the same, where `undefined` stands for bindings that are not known yet */
function sameBindings(a: Bindings | undefined, b: Bindings | undefined): boolean {
    return a === b || (a !== undefined && b !== undefined && bindingsKey(a) === bindingsKey(b));
}

/** Identifies a layer of a data connector */
function layerKey(dataConnectorId: string, layerId: string): string {
    return `${dataConnectorId}/${layerId}`;
}

const requireUniqueKeys = (items: readonly {key: string}[], context: string): void => {
    const keys = new Set<string>();
    for (const item of items) {
        if (keys.has(item.key)) throw new Error('Duplicate ' + context + ': ' + item.key);
        keys.add(item.key);
    }
};

const variantCacheKey = (sourceKey: string, variantKey: string): string => sourceKey + '/' + variantKey;

function getProperties(item: CollectionItem): Map<string, string> {
    const metadata = new Map<string, string>();
    for (const property of (item.properties as unknown[] | undefined) ?? []) {
        if (Array.isArray(property) && property.length === 2) {
            metadata.set(String(property[0]), String(property[1]));
        }
    }
    return metadata;
}

const getCollectionId = (item: CollectionItem): string | undefined => (item.type === 'collection' ? item.id.collectionId : undefined);

function parseFiniteNumber(value: string | undefined): number | undefined {
    if (value === undefined) {
        return undefined;
    }
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : undefined;
}

function parseMapExtent(value: string | undefined): MapExtent | undefined {
    if (value === undefined) return undefined;
    try {
        const parsed: unknown = JSON.parse(value);
        if (
            typeof parsed === 'object' &&
            parsed !== null &&
            'width' in parsed &&
            typeof parsed.width === 'number' &&
            Number.isFinite(parsed.width) &&
            parsed.width > 0 &&
            'height' in parsed &&
            typeof parsed.height === 'number' &&
            Number.isFinite(parsed.height) &&
            parsed.height > 0
        ) {
            return {width: parsed.width, height: parsed.height};
        }
    } catch {
        // Report malformed JSON using the same catalogue error as invalid dimensions.
    }
    throw new Error('Invalid edv:maxMapExtent: ' + value);
}
