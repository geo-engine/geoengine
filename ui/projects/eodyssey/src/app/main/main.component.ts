import {A11yModule} from '@angular/cdk/a11y';
import {
    ChangeDetectionStrategy,
    Component,
    ElementRef,
    DestroyRef,
    afterRenderEffect,
    afterNextRender,
    booleanAttribute,
    computed,
    effect,
    inject,
    Injector,
    input,
    resource,
    signal,
    viewChild,
} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatButtonModule} from '@angular/material/button';
import {MatButtonToggleModule} from '@angular/material/button-toggle';
import {MatIconModule} from '@angular/material/icon';
import {MatRadioModule} from '@angular/material/radio';
import {MatSidenavModule} from '@angular/material/sidenav';
import {MatToolbar, MatToolbarModule} from '@angular/material/toolbar';
import {MatTooltipModule} from '@angular/material/tooltip';
import {isActive, Router, RouterModule} from '@angular/router';
import type {Extent} from 'ol/extent';
import {unByKey} from 'ol/Observable';
import {Layer, LayersService, ProcessingGraphsService, RasterLayerMetadata, Time, UserService, UUID} from '@geoengine/common';
import {
    FootprintsService,
    ProjectService,
    MapService,
    MapContainerComponent,
    CoreModule,
    ReadStatusService,
    SpatialReferenceService,
    TMSId,
    WGS_84,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {formatDate} from '../layers/format-date';
import {EOdysseyLayerService} from '../layers/layers.service';
import {viewportOutsideBounds} from './data-bounds';
import type {MapViewport} from './data-bounds';
import {mapExtentMaxResolution, zoomBelowResolution} from './map-extent';
import {addCitationToMapImage} from './map-image-export';
import {MeasureDirective, MeasurementType} from './measure.directive';

@Component({
    selector: 'geoengine-main',
    templateUrl: './main.component.html',
    styleUrls: ['./main.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        A11yModule,
        CoreModule,
        MapContainerComponent,
        MatButtonModule,
        MatButtonToggleModule,
        MatIconModule,
        MatRadioModule,
        MatSidenavModule,
        MatToolbarModule,
        MatTooltipModule,
        MeasureDirective,
        RouterModule,
    ],
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '(window:resize)': 'onResize()',
    },
})
export class MainComponent {
    readonly config = inject(AppConfig);
    private readonly injector = inject(Injector);
    private readonly footprintsService = inject(FootprintsService);
    readonly projectService = inject(ProjectService);
    readonly userService = inject(UserService);
    private readonly mapService = inject(MapService);
    private readonly router = inject(Router);
    private readonly eodysseyLayerService = inject(EOdysseyLayerService);
    private readonly layersService = inject(LayersService);
    private readonly processingGraphsService = inject(ProcessingGraphsService);

    private readonly spatialReferenceService = inject(SpatialReferenceService);

    readonly topToolbar = viewChild.required<MatToolbar, ElementRef<HTMLElement>>('topToolbar', {read: ElementRef});
    readonly mapComponent = viewChild.required(MapContainerComponent);

    readonly layersReverse = signal<Array<Layer>>([]);

    readonly totalHeight = signal(window.innerHeight);
    readonly topToolbarHeight = signal(64);
    readonly middleContainerHeight = computed(() => this.totalHeight() - this.topToolbarHeight());

    readonly sessionToken = toSignal(this.userService.getSessionTokenStream());
    readonly isGuestUser = toSignal(this.userService.isGuestUserStream(), {initialValue: true});

    readonly spatialReference = toSignal(this.projectService.getSpatialReferenceStream());
    readonly currentTime = toSignal(this.projectService.getTimeStream());
    /** The date of the imagery, which waits until picking dates has rested, see `FootprintsService.requestTime`. */
    readonly imageryTime = this.footprintsService.requestTime;
    /** A date is picked whose imagery waits: no tiles of the date before load meanwhile, see `imageryTime`. */
    readonly imageryTimePending = this.footprintsService.requestTimePending;

    // Temporary comparison controls, enabled by the router's `debug` query parameter.
    readonly debug = input(false, {transform: booleanAttribute});
    readonly frontendReprojection = signal(false);
    readonly tileMatrixSet = computed<TMSId>(() => (this.debug() && this.frontendReprojection() ? 'Custom' : 'CustomWebMercator'));

    readonly mapTileLayer = computed(() => this.eodysseyLayerService.mapTileLayer());
    /**
     * The layer on the map, or the selected one hidden while nothing or the data availability is shown. A hidden layer loads no tiles, but tells
     * how far the zoom is from loading them, so the coverage of a date is not asked for far zoomed out.
     */
    readonly tileLayer = computed(() => {
        const onMap = this.mapTileLayer();
        if (onMap) {
            return {
                ...onMap,
                maxMapExtent: this.eodysseyLayerService.appliedMaxMapExtent(),
                isVisible: true,
            };
        }
        const preset = this.eodysseyLayerService.selectedPreset();
        return (
            preset && {
                dataConnectorId: preset.connectorId,
                layerId: preset.layerId,
                maxMapExtent: this.eodysseyLayerService.selectedMaxMapExtent(),
                isVisible: false,
            }
        );
    });
    /** Shared, so the panel can tell why the imagery does not show. */
    readonly zoomRequired = this.eodysseyLayerService.zoomRequired;
    private readonly mapSize = signal<readonly number[]>([0, 0]);
    private readonly mapRotation = signal(0);
    private readonly mapViewport = signal<MapViewport | undefined>(undefined);
    private readonly destroyRef = inject(DestroyRef);
    /** The layer whose data the map shows, with its region: the imagery, or the selected one while only its data availability is shown. */
    private readonly shownData = computed(() => {
        const layer = this.tileLayer();
        if (!layer || (!layer.isVisible && !this.footprintsService.overlayVisible())) return undefined;
        const variant = layer.isVisible ? this.eodysseyLayerService.appliedVariant() : this.eodysseyLayerService.selectedVariant();
        return variant && {dataConnectorId: layer.dataConnectorId, layerId: layer.layerId, variant};
    });
    private readonly dataBoundsRequest = computed(
        () => {
            const shown = this.shownData();
            const projection = this.mapViewport()?.projection.getCode();
            return shown && projection ? {dataConnectorId: shown.dataConnectorId, layerId: shown.layerId, projection} : undefined;
        },
        {equal: (a, b) => a?.dataConnectorId === b?.dataConnectorId && a?.layerId === b?.layerId && a?.projection === b?.projection},
    );
    /** Where the data of the shown layer can ever be on the map, see `loadDataBounds`. */
    private readonly dataBounds = resource({
        params: () => this.dataBoundsRequest(),
        loader: async ({params}): Promise<{layerId: string; dataConnectorId: string; bounds?: Extent}> => ({
            dataConnectorId: params.dataConnectorId,
            layerId: params.layerId,
            bounds: await this.loadDataBounds(params.dataConnectorId, params.layerId, params.projection),
        }),
    });
    /** The region whose data the map shows, if no data of it can ever be in the view. */
    private readonly outOfBoundsVariant = computed(() => {
        const shown = this.shownData();
        const viewport = this.mapViewport();
        const bounds = this.dataBounds.hasValue() ? this.dataBounds.value() : undefined;
        // the bounds of a layer shown before must not stand for the current one while its bounds load
        if (!shown || !viewport || bounds?.layerId !== shown.layerId || bounds.dataConnectorId !== shown.dataConnectorId) return undefined;
        return bounds.bounds && viewportOutsideBounds(bounds.bounds, viewport) ? shown.variant : undefined;
    });
    /** The exclusive map resolution cutoff shared by imagery and footprint polygons. */
    readonly maxResolution = computed(() => mapExtentMaxResolution(this.tileLayer()?.maxMapExtent, this.mapSize(), this.mapRotation()));
    /** Loadability at the raster's exact cutoff, also when the imagery is hidden. */
    readonly tilesLoadable = signal(false);
    /**
     * One notice at the top of the map: why it shows nothing, or that the app moved the date, each with its way out. A bar at
     * the edge, never over the middle, so the map never looks blocked: panning and zooming go on as usual.
     */
    readonly mapNotice = computed<MapNotice | undefined>(() => {
        const footprints = this.footprintsService;
        const time = footprints.time()?.start.valueOf();
        const unit = footprints.timeStep()?.durationUnit;
        const source = this.eodysseyLayerService.selectedDataSource()?.name ?? 'This data source';
        const moved = this.eodysseyLayerService.dateMoved();
        if (moved && time === moved.to) {
            return {
                icon: 'event',
                title: `Date moved to ${formatDate(moved.to, unit)}`,
                detail: `${source} has no data ${moved.direction === 1 ? 'after' : 'before'} it.`,
                // the date of the previous source, whose time step may differ: as a day, with its time if it has one
                action: {
                    label: `Back to ${formatDate(moved.from.start.valueOf(), moved.from.start.valueOf() % 86_400_000 ? 'minute' : undefined)}`,
                    run: (): void => void this.moveBack(),
                },
                close: (): void => this.eodysseyLayerService.dateMoved.set(undefined),
            };
        }
        const outOfBounds = this.outOfBoundsVariant();
        if (outOfBounds) {
            const layers = this.eodysseyLayerService;
            const centerKey = layers.mapCenterVariantKey();
            // a region of the imagery's data source, which another data source selected in the panel would not have
            const ofSelectedSource = !this.mapTileLayer() || layers.appliedDataSource()?.key === layers.selectedDataSource()?.key;
            const centerVariant =
                centerKey !== layers.selectedVariantKey() && ofSelectedSource
                    ? layers.currentVariants().find((variant) => variant.key === centerKey)
                    : undefined;
            return {
                icon: 'location_off',
                title: `No imagery of ${outOfBounds.name} here`,
                detail: 'The selected region does not reach this view.',
                action: centerVariant && {label: `Switch to ${centerVariant.name}`, run: (): void => layers.selectMapCenterVariant()},
            };
        }
        const shown = !!this.mapTileLayer() || footprints.overlayVisible();
        // the data has no dates there at all, e.g. after "Back to" a date of another source
        const outside = footprints.selectedOutsideData();
        if (shown && outside) {
            const date = formatDate(outside.step.time.start, unit);
            return {
                icon: 'event_busy',
                title: `${source} has no data ${outside.direction === 1 ? 'after' : 'before'} ${date}`,
                detail: 'Not here, and nowhere else on this date.',
                action: {label: `Show ${date}`, run: (): void => void this.projectService.setTime(new Time(outside.step.time.start))},
            };
        }
        // the dates of this view already tell, so zooming in would show nothing
        if (shown && footprints.selectedDateEmpty() && time !== undefined) {
            // kept dates of an earlier view may have scenes where this view has none
            const nearest = footprints.datesStale() ? undefined : this.nearestDateWithData();
            return {
                icon: 'event_busy',
                title: `No scenes here on ${formatDate(time, unit)}`,
                detail: 'Moving the map may show scenes of this date.',
                action: nearest && {
                    label: `Nearest date: ${formatDate(nearest.start.valueOf(), unit)}`,
                    run: (): void => void this.projectService.setTime(nearest),
                },
            };
        }
        const zoomIn = {label: 'Zoom in', run: (): void => this.zoomIn()};
        if (this.mapTileLayer() && this.zoomRequired()) {
            return {
                icon: 'zoom_in',
                title: 'The imagery shows from a closer zoom',
                detail: 'The map is too far out to load it.',
                action: zoomIn,
            };
        }
        // without a layer, e.g. while the presets of a newly selected region load, no zoom limit blocks the availability
        if (footprints.overlayVisible() && this.tileLayer() && (footprints.overlayTooLarge() || footprints.overlayBlocked())) {
            return {
                icon: 'zoom_in',
                title: 'The data availability shows from a closer zoom',
                detail: 'The map is too far out to tell where scenes are.',
                action: zoomIn,
            };
        }
        return undefined;
    });
    readonly tileLoading = signal(false);
    /** Also while the boxes of a date load, which can be before the tiles load and take a while for a view not seen before. */
    readonly isLoading = computed(
        () =>
            this.eodysseyLayerService.catalogueLoading() ||
            ((this.tileLoading() || this.imageryTimePending()) && !this.zoomRequired()) ||
            this.footprintsService.overlayLoading(),
    );

    private readonly readStatusService = inject(ReadStatusService);

    /** The processing graph of the shown layer, which the tile requests register as well. */
    private readonly mapTileProcessingGraphId = resource({
        params: () => this.mapTileLayer(),
        loader: ({params}): Promise<string> =>
            this.layersService.registerAndGetLayerProcessingGraphId(params.dataConnectorId, params.layerId),
    });

    /** Whether the tiles of the shown layer wait for reads that their data source rate limits. */
    readonly tilesRateLimited = this.readStatusService.throttled(
        computed(() => this.tileLoading() && !this.zoomRequired()),
        // without the id, e.g. if registering failed, there is just no hint
        computed(() => (this.mapTileProcessingGraphId.hasValue() ? this.mapTileProcessingGraphId.value() : undefined)),
    );

    readonly isLayersActive = isActive('/map/layers', this.router);
    readonly isComputeActive = isActive('/map/compute', this.router);
    readonly isDownloadActive = isActive('/map/download', this.router);
    readonly isAboutActive = isActive('/map/about', this.router);

    readonly MeasurementType = MeasurementType;

    readonly mapImageLoading = signal(false);

    constructor() {
        // imagery and footprints wait until panning, zooming and picking a date have rested; the other apps load at once
        this.mapService.requestDebounceMs.set(this.config.DELAYS.MAP_REQUEST_DEBOUNCE);
        this.destroyRef.onDestroy(() => this.mapService.requestDebounceMs.set(0));

        // The selected preset, so availability is shown before the visualization is applied. None while the presets of a
        // newly selected source or variant load: the layer on the map is still the previous one, whose dates must not stand
        // for the new one.
        effect(() => {
            const preset = this.eodysseyLayerService.selectedPreset();
            const layer = preset && {dataConnectorId: preset.connectorId, layerId: preset.layerId};
            this.footprintsService.layer.set(
                layer && {
                    key: `${layer.dataConnectorId}/${layer.layerId}`,
                    processingGraphId: (): Promise<UUID> =>
                        this.layersService.registerAndGetLayerProcessingGraphId(layer.dataConnectorId, layer.layerId),
                },
            );
        });
        // without a limit, the coverage of a date zoomed out would search the catalog over a large area
        effect(() => this.footprintsService.overlayBlocked.set(!this.tileLayer() || !this.tilesLoadable()));
        // OpenLayers checks this same exclusive cutoff in every frame, including during zoom animations.
        effect(() => this.footprintsService.overlayLayer.setMaxResolution(this.maxResolution()));

        // The step of the selected data source until it is applied, because the project keeps the step of the applied one.
        effect(() => {
            const source = this.eodysseyLayerService.selectedDataSource();
            const isNewSource = source !== this.eodysseyLayerService.dataSourceOfTime();
            this.footprintsService.timeStepOverride.set(isNewSource ? source?.defaultTimeStep : undefined);
        });

        afterRenderEffect({
            read: (onCleanup) => {
                // The container replaces its placeholder map when the project arrives.
                // A new view signals that we must observe the current map instance again.
                const view = this.mapService.view();
                const map = this.mapComponent().getMap();
                const updateViewport = (): void => {
                    const size = map.getSize();
                    this.mapViewport.set(
                        size && size[0] > 0 && size[1] > 0 && view.isDef()
                            ? {extent: view.calculateExtent(size), projection: view.getProjection()}
                            : undefined,
                    );
                };
                const updateSize = (): void => {
                    this.mapSize.set([...(map.getSize() ?? [0, 0])]);
                    updateViewport();
                };
                const updateRotation = (): void => {
                    this.mapRotation.set(view.getRotation());
                    updateViewport();
                };
                updateSize();
                this.mapRotation.set(view.getRotation());
                const listeners = [
                    map.on('change:size', updateSize),
                    view.on('change:rotation', updateRotation),
                    ...view.on(['change:center', 'change:resolution'], updateViewport),
                ];
                onCleanup(() => unByKey(listeners));
            },
        });
        afterNextRender({
            read: () => {
                this.mapService.registerMapComponent(this.mapComponent());

                // the map component is only available after the first render
                effect(
                    () =>
                        this.mapComponent().dataOverlayLayer.set(
                            this.footprintsService.overlayVisible() ? this.footprintsService.overlayLayer : undefined,
                        ),
                    {injector: this.injector},
                );

                this.zoomToGermany();

                this.onToolbarResize();
                const topToolbarObserver = new ResizeObserver(() => this.onToolbarResize());
                topToolbarObserver.observe(this.topToolbar().nativeElement);
                this.destroyRef.onDestroy(() => topToolbarObserver.disconnect());
            },
        });
    }

    /**
     * Zoom the map to the configured focus extent (Germany) once the project's
     * spatial reference is known. The extent is defined in WGS 84 and is
     * reprojected into the map's projection before fitting the view.
     */
    private zoomToGermany(): void {
        this.projectService.getSpatialReferenceOnce().subscribe((projection) => {
            const extent = this.spatialReferenceService.reprojectExtent(
                this.config.DEFAULTS.FOCUS_EXTENT,
                WGS_84.spatialReference,
                projection,
            );
            this.mapService.zoomTo(extent);
        });
    }

    onTileLoading(loading: boolean): void {
        this.tileLoading.set(loading);
    }

    onResize(): void {
        this.totalHeight.set(window.innerHeight);
    }

    onToolbarResize(): void {
        this.topToolbarHeight.set(this.topToolbar().nativeElement.offsetHeight);
    }

    idFromLayer(index: number, layer: Layer): string {
        return layer.id;
    }

    /**
     * Downloads the current map view as an image.
     */
    async downloadMapImage(): Promise<void> {
        if (this.mapImageLoading()) return;

        // the date of the imagery on the map, which waits for a picked date, see `imageryTime`
        const [currentDate] = (this.imageryTime()?.toString() ?? new Date().toISOString()).split('T');
        const currentLayer = this.layersReverse().at(-1)?.name ?? 'eodyssey-map';
        const citation = replaceCitationPlaceholders(
            this.eodysseyLayerService.appliedDataSource()?.citation ?? '',
            this.imageryTime() ?? new Date(),
        );

        this.mapImageLoading.set(true);

        try {
            const mapImage = await this.mapComponent().mapAsImage();
            const mapImageWithCitation = await addCitationToMapImage(mapImage, citation);
            const link = document.createElement('a');
            link.href = mapImageWithCitation;
            link.download = `${currentDate}_${currentLayer.replace(/[^\p{L}\p{N}._-]+/gu, '_')}.png`;
            link.click();
            link.remove();
        } finally {
            this.mapImageLoading.set(false);
        }
    }

    /**
     * Where the data of a layer can ever be on the map: the bounds of the result descriptor of the layer reprojected to the map, as the tiles
     * reproject it. Undefined for a layer without raster data.
     */
    private async loadDataBounds(dataConnectorId: string, layerId: string, mapProjection: string): Promise<Extent | undefined> {
        const layer = await this.layersService.getLayer(dataConnectorId, layerId);
        if (layer.processingGraph.type !== 'Raster') return undefined;
        const processingGraphId = await this.processingGraphsService.registerProcessingGraph({
            type: 'Raster',
            operator: {
                type: 'Reprojection',
                params: {targetSpatialReference: mapProjection, deriveOutSpec: 'dataBounds'},
                sources: {source: layer.processingGraph.operator},
            },
        });
        const metadata = await this.layersService.getProcessingGraphIdMetadata(processingGraphId);
        if (!(metadata instanceof RasterLayerMetadata)) return undefined;
        const bounds = metadata.spatialGrid.bbox();
        return [bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax];
    }

    /** The loaded date with scenes nearest to the selected one, the later one of two as near. */
    private nearestDateWithData(): Time | undefined {
        const now = this.footprintsService.time()?.start.valueOf();
        const later = this.footprintsService.dateWithData(1);
        const earlier = this.footprintsService.dateWithData(-1);
        if (now === undefined || !later || !earlier) return later ?? earlier;
        return later.start.valueOf() - now <= now - earlier.start.valueOf() ? later : earlier;
    }

    /**
     * Zooms in to the level where the imagery and the boxes load, see `maxResolution`, or one level where the boxes need too
     * many searches there.
     */
    private zoomIn(): void {
        const view = this.mapService.view();
        const zoom = zoomBelowResolution(view, this.maxResolution());
        if (zoom !== undefined && zoom > (view.getZoom() ?? Infinity)) view.setZoom(zoom);
        else this.mapComponent().zoomIn();
    }

    /** Selects the date again that a newly selected data source moved, see `mapNotice`. */
    private async moveBack(): Promise<void> {
        const moved = this.eodysseyLayerService.dateMoved();
        if (!moved) return;
        this.eodysseyLayerService.dateMoved.set(undefined);
        await this.projectService.setTime(moved.from);
    }
}

/** A notice on the map, see `MainComponent.mapNotice`. */
interface MapNotice {
    icon: string;
    title: string;
    detail?: string;
    action?: {label: string; run: () => void};
    /** Only for a notice of something that happened, not of a state, which goes by itself. */
    close?: () => void;
}

export interface LayerIdPair {
    dataConnectorId: string;
    layerId: string;
}

function replaceCitationPlaceholders(citation: string, currentTime: Time | Date): string {
    let year;
    if (currentTime instanceof Date) {
        year = currentTime.getFullYear().toString();
    } else {
        year = currentTime.toString().substring(0, 4);
    }
    return citation.replace('[Year]', year);
}
