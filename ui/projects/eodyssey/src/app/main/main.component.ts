import {A11yModule} from '@angular/cdk/a11y';
import {
    ChangeDetectionStrategy,
    Component,
    DestroyRef,
    afterRenderEffect,
    afterNextRender,
    booleanAttribute,
    computed,
    effect,
    untracked,
    inject,
    Injector,
    input,
    resource,
    signal,
    viewChild,
} from '@angular/core';
import {MatButtonModule} from '@angular/material/button';
import {MatButtonToggleModule} from '@angular/material/button-toggle';
import {MatIconModule} from '@angular/material/icon';
import {MatListModule} from '@angular/material/list';
import {MatMenuModule} from '@angular/material/menu';
import {MatProgressBarModule} from '@angular/material/progress-bar';
import {MatRadioModule} from '@angular/material/radio';
import {MatToolbarModule} from '@angular/material/toolbar';
import {MatTooltipModule} from '@angular/material/tooltip';
import {isActive, Router, RouterModule} from '@angular/router';
import {unByKey} from 'ol/Observable';
import {
    BINDING_QUERY_PREFIX,
    Layer,
    Time,
    UserService,
    UUID,
    bindingsFromQueryParameters,
    bindingsToQueryParameters,
} from '@geoengine/common';
import {
    FootprintsService,
    MapService,
    MapContainerComponent,
    OidcComponent,
    OlOgcApiMapTileLayerComponent,
    ReadStatusService,
    SpatialReferenceService,
    TMSId,
    WGS_84,
    mapImageDownload,
    mapImageFilename,
    whenDefined,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {viewportOutsideCoverage} from '../layers/coverage';
import type {MapViewport} from '../layers/coverage';
import {formatDate} from '../layers/format-date';
import {EOdysseyLayerService} from '../layers/layers.service';
import {MapStateService} from '../map-state.service';
import {mapExtentMaxResolution, zoomBelowResolution} from './map-extent';
import {addCitationToMapImage} from './map-image-export';
import {MeasureDirective, MeasurementType} from './measure.directive';
import {formatUrlDate, parseUrlDate} from './url-date';

@Component({
    selector: 'geoengine-main',
    templateUrl: './main.component.html',
    styleUrls: ['./main.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        A11yModule,
        MapContainerComponent,
        MatButtonModule,
        MatButtonToggleModule,
        MatIconModule,
        MatListModule,
        MatMenuModule,
        MatProgressBarModule,
        MatRadioModule,
        MatToolbarModule,
        MatTooltipModule,
        MeasureDirective,
        OidcComponent,
        OlOgcApiMapTileLayerComponent,
        RouterModule,
    ],
})
export class MainComponent {
    readonly config = inject(AppConfig);
    private readonly injector = inject(Injector);
    private readonly footprintsService = inject(FootprintsService);
    readonly mapState = inject(MapStateService);
    readonly userService = inject(UserService);
    private readonly mapService = inject(MapService);
    private readonly router = inject(Router);
    private readonly eodysseyLayerService = inject(EOdysseyLayerService);

    private readonly spatialReferenceService = inject(SpatialReferenceService);

    readonly mapComponent = viewChild.required(MapContainerComponent);

    readonly layersReverse = signal<Array<Layer>>([]);

    readonly sessionToken = this.userService.sessionToken;
    readonly isGuestUser = this.userService.isGuestUser;

    readonly spatialReference = this.mapState.spatialReference;
    readonly currentTime = this.mapState.time;
    /** The date of the imagery, which waits until picking dates has rested, see `FootprintsService.requestTime`. */
    readonly imageryTime = this.footprintsService.requestTime;
    /** A date is picked whose imagery waits: no tiles of the date before load meanwhile, see `imageryTime`. */
    readonly imageryTimePending = this.footprintsService.requestTimePending;

    /** The day of the router's `date` query parameter, e.g. `2026-04-08`, which the URL keeps in step with the selected date */
    readonly date = input<string>();
    /** The data source of the router's `source` query parameter, selected at the start and kept in step like `date` */
    readonly source = input<string>();
    /** The visualization preset of the router's `preset` query parameter, selected at the start and kept in step like `date` */
    readonly preset = input<string>();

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
                bindings: this.eodysseyLayerService.selectedBindings(),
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
    /**
     * The region whose data the map shows, if the view lies wholly outside its coverage: the region of the imagery, or the
     * selected one while only its data availability is shown.
     */
    private readonly outOfBoundsVariant = computed(() => {
        const layers = this.eodysseyLayerService;
        const variant = this.mapTileLayer()
            ? layers.appliedVariant()
            : this.footprintsService.overlayVisible()
              ? layers.selectedVariant()
              : undefined;
        const viewport = this.mapViewport();
        return variant?.coverage && viewport && viewportOutsideCoverage(variant.coverage, viewport) ? variant : undefined;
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
                    run: (): void => this.moveBack(),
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
                action: {label: `Show ${date}`, run: (): void => this.mapState.setTime(new Time(outside.step.time.start))},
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
                    run: (): void => this.mapState.setTime(nearest),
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
        loader: ({params}): Promise<string> => this.eodysseyLayerService.processingGraphId(params.dataConnectorId, params.layerId),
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

    readonly mapImage = mapImageDownload();

    constructor() {
        this.syncWithUrl();
        // imagery and footprints wait until panning, zooming and picking a date have rested; the other apps load at once
        this.mapService.requestDebounceMs.set(this.config.DELAYS.MAP_REQUEST_DEBOUNCE);
        this.destroyRef.onDestroy(() => this.mapService.requestDebounceMs.set(0));

        // The selected preset, so availability is shown before the visualization is applied. None while the presets of a
        // newly selected source or variant load: the layer on the map is still the previous one, whose dates must not stand
        // for the new one.
        effect(() => {
            const preset = this.eodysseyLayerService.selectedPreset();
            const layer = preset && {dataConnectorId: preset.connectorId, layerId: preset.layerId};
            // the dates and boxes of the data with the values of its parameters, once they are known: a request without
            // the bindings of required parameters fails
            const bindings = this.eodysseyLayerService.selectedBindings();
            this.footprintsService.layer.set(
                layer &&
                    bindings && {
                        key: `${layer.dataConnectorId}/${layer.layerId}`,
                        processingGraphId: (): Promise<UUID> =>
                            this.eodysseyLayerService.processingGraphId(layer.dataConnectorId, layer.layerId),
                        bindings,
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
            },
        });
    }

    /**
     * Zoom the map to the configured focus extent (Germany) once the project's
     * spatial reference is known. The extent is defined in WGS 84 and is
     * reprojected into the map's projection before fitting the view.
     */
    private zoomToGermany(): void {
        whenDefined(
            this.spatialReference,
            (projection) =>
                this.mapService.zoomTo(
                    this.spatialReferenceService.reprojectExtent(this.config.DEFAULTS.FOCUS_EXTENT, WGS_84.spatialReference, projection),
                ),
            {injector: this.injector},
        );
    }

    onTileLoading(loading: boolean): void {
        this.tileLoading.set(loading);
    }

    idFromLayer(index: number, layer: Layer): string {
        return layer.id;
    }

    /**
     * Downloads the current map view as an image.
     */
    async downloadMapImage(): Promise<void> {
        // the date of the imagery on the map, which waits for a picked date, see `imageryTime`
        const time = this.imageryTime();
        const citation = replaceCitationPlaceholders(this.eodysseyLayerService.appliedDataSource()?.citation ?? '', time ?? new Date());
        const filename = mapImageFilename(time?.toString(), this.layersReverse().at(-1)?.name, 'eodyssey-map');

        await this.mapImage.download(this.mapComponent(), filename, (mapImage) =>
            addCitationToMapImage(mapImage, citation, this.config.BRANDING.LOGO_ALT_URL),
        );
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

    /**
     * Selects the day, data source and preset of the URL at the start, and keeps the URL at what the map shows (without new
     * history entries), so that a reload or a shared link shows the same.
     *
     * The app reads the URL only at the start: afterwards the URL follows the selection, and a change of the URL from
     * outside the app (e.g. typed in the address bar) loads the app anew.
     */
    private syncWithUrl(): void {
        const startSelection = effect(() => {
            const time = parseUrlDate(this.date());
            const selection = {source: this.source(), preset: this.preset()};
            untracked(() => {
                if (time) this.mapState.setTime(time);
                this.eodysseyLayerService.requestStartSelection(selection);
                // the values of parameters, as texts until the layer's declarations tell their types
                const params = this.router.parseUrl(this.router.url).queryParams;
                this.eodysseyLayerService.requestStartBindings(bindingsFromQueryParameters(params));
            });
            startSelection.destroy();
        });
        // one navigation for all parameters, since a navigation cancels the one still running before it
        effect(() => {
            // a navigation of the app, e.g. to sign in, must not be cancelled; this effect runs again once it ends
            if (this.router.currentNavigation()) return;
            const queryParams: Record<string, string | null | undefined> = {
                date: formatUrlDate(this.mapState.time()),
                ...this.visualizationQueryParams(),
            };
            const bindings = this.bindingsQueryParams();
            untracked(() => {
                // the URL itself, since the inputs of the router only follow it
                const current = this.router.parseUrl(this.router.url).queryParamMap;
                if (bindings) {
                    // the bindings of the layer, and no more those of parameters that are not bound anymore
                    for (const key of current.keys) {
                        if (key.startsWith(BINDING_QUERY_PREFIX)) queryParams[key] = null;
                    }
                    Object.assign(queryParams, bindings);
                }
                const changed = Object.entries(queryParams).some(([key, value]) => value !== undefined && value !== current.get(key));
                if (!changed) return;
                void this.router.navigate([], {queryParams, queryParamsHandling: 'merge', replaceUrl: true});
            });
        });
    }

    /**
     * The `source` and `preset` query parameters of what the map shows: `null` removes the preset of a hidden visualization.
     * Both are left out (`undefined`) while the visualization loads, so that the start selection of the URL stays in it.
     */
    private visualizationQueryParams(): {source?: string; preset?: string | null} {
        const layers = this.eodysseyLayerService;
        if (layers.shown() === 'none') {
            const source = layers.selectedDataSource()?.key;
            return source ? {source, preset: null} : {};
        }
        const source = layers.appliedDataSource()?.key;
        const preset = layers.appliedPresetKey();
        return source && preset ? {source, preset} : {};
    }

    /**
     * The `param.*` query parameters of the bindings of the selected layer, or `undefined` while its parameters load, so
     * that values of the URL stay in it until they can be applied.
     */
    private bindingsQueryParams(): Record<string, string> | undefined {
        const layers = this.eodysseyLayerService;
        if (!layers.selectedPreset() || !layers.selectedParameters()) return undefined;
        return bindingsToQueryParameters(layers.selectedBindings()) ?? {};
    }

    /** Selects the date again that a newly selected data source moved, see `mapNotice`. */
    private moveBack(): void {
        const moved = this.eodysseyLayerService.dateMoved();
        if (!moved) return;
        this.eodysseyLayerService.dateMoved.set(undefined);
        this.mapState.setTime(moved.from);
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
