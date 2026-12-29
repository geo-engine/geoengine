import {
    ChangeDetectionStrategy,
    Component,
    computed,
    Directive,
    DestroyRef,
    OnDestroy,
    Signal,
    effect,
    inject,
    input,
    output,
    resource,
    untracked,
} from '@angular/core';
import type {EventsKey} from 'ol/events';
import OlFeature from 'ol/Feature';
import OlImageTile from 'ol/ImageTile';
import {Layer as OlLayer, Tile as OlLayerTile, Vector as OlLayerVector} from 'ol/layer';
import {unByKey} from 'ol/Observable';
import {get as olGetProj} from 'ol/proj';
import {Source as OlSource, TileWMS as OlTileWmsSource, Vector as OlVectorSource, OGCMapTile, TileDebug, ImageTile} from 'ol/source';
import TileGrid from 'ol/tilegrid/TileGrid';
import {NotificationService, UUID} from '@geoengine/common';
import {
    RasterColorizer,
    RasterSymbology,
    SpatialReference,
    Symbology,
    Time,
    VectorData,
    VectorSymbology,
    olExtentToTuple,
} from '@geoengine/common';
import {CoreConfig} from '../config.service';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {AbortableTileLayer} from './abortable-tile-layer';
import {MapState} from './map-state';
import {MapService} from './map.service';
import {
    TileDiagnostic,
    TileImageLike,
    TileInView,
    TileFrame,
    TileLoadState,
    TileLoader,
    currentViewport,
    tileExtentInViewProjection,
} from './tile-loader';

/**
 * The `ol-layer` component represents a single layer object of open layers.
 */
@Directive()
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export abstract class MapLayerComponent<OL extends OlLayer<OS, any>, OS extends OlSource, S extends Symbology> {
    protected readonly mapState = inject(MapState);

    /**
     * The id of the layer. Layers of a project are layers of the projects data connector with
     * the same id, which the project service also uses for their data and state.
     */
    readonly layerId = input.required<string>();
    readonly isVisible = input(true);
    readonly processingGraph = input<UUID>();
    readonly symbology = input<S>();

    /**
     * Event emitter that forces a redraw of the map.
     * Must be connected to the map component.
     */
    readonly mapRedraw = output();

    /** Emits when the layer has new data, e.g., the features of a vector layer */
    readonly dataLoaded = output<void>();

    protected config = inject(CoreConfig);

    protected source: OS;
    protected _mapLayer: OL;

    /** The loader whose requests are watched per rendered frame, see {@link watchViewport}. */
    private watchedLoader?: TileLoader;
    private unwatchViewport?: EventsKey | EventsKey[];

    /**
     * Setup of DI
     */
    // eslint-disable-next-line @angular-eslint/prefer-inject
    protected constructor(source: OS, layer: (_: OS) => OL) {
        this.source = source;
        this._mapLayer = layer(source);
    }

    /**
     * Return the open layers layer element that displays our layer type
     */
    get mapLayer(): OL {
        return this._mapLayer;
    }

    /**
     * Writes what a tile request did to the console, if `MAP.DEBUG_TILES` asks for it. Tiles that
     * never show up are hard to see otherwise, because OpenLayers silently turns a cancelled or
     * empty image into a tile it never requests again.
     */
    protected reportTileDiagnostic(diagnostic: TileDiagnostic): void {
        if (!this.config.MAP.DEBUG_TILES) {
            return;
        }

        console.warn(`[tiles:${this.layerId()}]`, diagnostic);
    }

    /**
     * Drops the reprojection that was built from a tile that just turned `ERROR`, so the next
     * frame builds a fresh one instead of reusing a failed or incomplete one.
     */
    protected invalidateTileReprojection(tile: OlImageTile): void {
        if (this._mapLayer instanceof AbortableTileLayer && this._mapLayer.getSource() === this.source) {
            this._mapLayer.invalidateAbortedTile(tile);
        }
    }

    /**
     * Cancels the tile requests of tiles the viewport does not want anymore, once per rendered
     * frame, as long as the given loader has requests in flight. Without a frame to run on there is
     * nothing to watch, so the loader gets its tiles cancelled when the movement ends.
     *
     * OpenLayers dispatches `postrender` after the renderer queued the frame's tiles and after
     * `moveend`, but before `handlePostRender` starts their requests, so an abort here is cheap.
     */
    protected watchViewport(loader: TileLoader, tileGrid: TileGrid): void {
        const map = this._mapLayer.getMapInternal();
        const source = this.source as unknown as TileImageLike; // only the raster components call this, and both use tile sources
        if (!map) {
            return;
        }
        if (this.watchedLoader === loader) {
            return;
        }
        this.unwatchViewportFrames();
        this.watchedLoader = loader;
        this.unwatchViewport = map.on('postrender', (event) => {
            const frame = event.frameState;
            if (!frame) {
                return;
            }
            const {extent, zoom} = currentViewport(source, frame as unknown as TileFrame, tileGrid);
            loader.cancelUnwanted(extent, zoom);
        });
    }

    /** Stops watching rendered frames. Pass the loader to only stop if it is the one being watched. */
    protected unwatchViewportFrames(loader?: TileLoader): void {
        if (loader !== undefined && this.watchedLoader !== loader) {
            return;
        }
        if (this.unwatchViewport) {
            unByKey(this.unwatchViewport);
        }
        this.unwatchViewport = undefined;
        this.watchedLoader = undefined;
    }

    /**
     * Return the extent of the layer in map units
     */
    abstract getExtent(): [number, number, number, number];

    /** Aborts, with the reason, when the queries of this layer are obsolete, see {@link MapState.createQueryAbortSignal} */
    protected queryAbortion(): AbortSignal {
        return this.mapState.createQueryAbortSignal(this.layerId());
    }
}

/**
 * This component reflects a vector layer on the map
 */
@Component({
    selector: 'geoengine-ol-vector-layer',
    template: '',
    providers: [{provide: MapLayerComponent, useExisting: OlVectorLayerComponent}],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class OlVectorLayerComponent extends MapLayerComponent<
    OlLayerVector<OlVectorSource<OlFeature>>,
    OlVectorSource<OlFeature>,
    VectorSymbology
> {
    override readonly symbology = input<VectorSymbology>();

    /** The features to show; the layer keeps the previous ones while this is `undefined` */
    readonly data = input<VectorData>();

    constructor() {
        super(
            new OlVectorSource({wrapX: false}),
            (source) =>
                new OlLayerVector({
                    source,
                    updateWhileAnimating: true,
                }),
        );

        effect(() => {
            const data = this.data();
            if (data === undefined) return;

            untracked(() => {
                this.source.clear(); // TODO: check if this is needed always...
                this.source.addFeatures(data.data);
                this.updateOlLayer({symbology: this.symbology()}); // FIXME: HACK until data is a part of a layer
                this.dataLoaded.emit();
            });
        });

        effect(() => {
            const isVisible = this.isVisible();
            untracked(() => this.updateOlLayer({isVisible}));
        });

        effect(() => {
            const symbology = this.symbology();
            untracked(() => this.updateOlLayer({symbology}));
        });
    }

    getExtent(): [number, number, number, number] {
        const extent = this.source.getExtent();
        if (!extent) {
            throw Error('Vector source has no extent');
        }
        return olExtentToTuple(extent);
    }

    private updateOlLayer(changes: {isVisible?: boolean; symbology?: VectorSymbology}): void {
        if (changes.isVisible !== undefined) {
            this.mapLayer.setVisible(this.isVisible());
            this.mapRedraw.emit();
        }

        const symbology = this.symbology();
        if (changes.symbology && symbology) {
            this.mapLayer.setStyle(symbology.createStyleFunction());
        }
    }
}

/**
 * This component reflects a raster processing graph on the map via WMS.
 *
 * The symbology is sent with every request, so it does not have to be stored.
 * Raster layers of a project use {@link OlOgcApiMapTileLayerComponent} instead.
 * Like it, the layer takes the time and projection as inputs and reports its load state as an output.
 */
@Component({
    selector: 'geoengine-ol-wms-layer',
    template: '',
    providers: [{provide: MapLayerComponent, useExisting: OlWmsLayerComponent}],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class OlWmsLayerComponent
    extends MapLayerComponent<OlLayerTile<OlTileWmsSource>, OlTileWmsSource, RasterSymbology>
    implements OnDestroy
{
    protected notificationService = inject(NotificationService);

    override readonly symbology = input<RasterSymbology>();

    readonly sessionToken = input<UUID>();
    readonly spatialReference = input.required<SpatialReference>();
    readonly time = input.required<Time>();

    /** Emits the load state of the tiles, see {@link TileLoader} */
    readonly loadState = output<TileLoadState>();

    /** Loads the tiles of the current source. */
    private loader?: TileLoader;

    private readonly srsString = computed(() => this.spatialReference().srsString);
    private readonly sameTime = computed(() => this.time(), {equal: (a, b) => a.isSame(b)});

    constructor() {
        super(
            new OlTileWmsSource({
                // empty for start
                params: {},
            }),
            (source) =>
                new AbortableTileLayer({
                    source,
                    opacity: 1,
                }),
        );

        // there is no way to change the projection of a source, so a new projection needs a new one
        effect(() => {
            this.srsString();
            untracked(() => this.initializeOrReplaceOlSource());
        });

        effect(() => {
            this.sameTime();
            untracked(() => {
                this.updateOlLayerTime();
                if (this.config.MAP.REFRESH_LAYERS_ON_CHANGE) {
                    this.source.refresh();
                }
            });
        });

        effect(() => {
            const isVisible = this.isVisible();
            untracked(() => this.updateOlLayer({isVisible}));
        });

        effect(() => {
            const symbology = this.symbology();
            untracked(() => this.updateOlLayer({symbology}));
        });

        effect(() => {
            const processingGraph = this.processingGraph();
            const sessionToken = this.sessionToken();
            untracked(() => this.updateOlLayer({processingGraph, sessionToken}));
        });
    }

    ngOnDestroy(): void {
        // abort all WMS tile requests that are still in flight
        this.unwatchViewportFrames();
        this.loader?.abortAll();
    }

    getExtent(): [number, number, number, number] {
        return olExtentToTuple(this._mapLayer.getExtent() ?? [0, 0, 0, 0]);
    }

    private updateOlLayer(changes: {isVisible?: boolean; symbology?: RasterSymbology; processingGraph?: UUID; sessionToken?: UUID}): void {
        if (this.source === undefined || this._mapLayer === undefined) {
            return;
        }

        if (changes.isVisible !== undefined) {
            this._mapLayer.setVisible(this.isVisible());
            this.mapRedraw.emit();
        }
        const symbology = this.symbology();
        if (changes.symbology && symbology) {
            this._mapLayer.setOpacity(symbology.opacity);

            this.source.updateParams({
                STYLES: this.stylesFromColorizer(symbology.rasterColorizer),
            });
        }
        if (changes.processingGraph !== undefined || changes.sessionToken !== undefined) {
            this.initializeOrReplaceOlSource();
        }

        if (this.config.MAP.REFRESH_LAYERS_ON_CHANGE) {
            this.source.refresh();
        }
    }

    private updateOlLayerTime(): void {
        const symbology = this.symbology();
        if (!symbology) return;

        this.source.updateParams({
            time: this.time().asRequestString(),
            STYLES: this.stylesFromColorizer(symbology.rasterColorizer),
        });
    }

    private initializeOrReplaceOlSource(): void {
        const symbology = this.symbology();
        const spatialReference = this.spatialReference();
        if (!symbology) return;

        // the tiles of the replaced source are not displayed anymore, so their requests can be dropped
        this.unwatchViewportFrames();
        this.loader?.abortAll();

        const source = new OlTileWmsSource({
            url: `${this.config.wmsBaseUrl}/${this.processingGraph()}`,
            params: {
                layers: this.processingGraph(),
                time: this.time().asRequestString(),
                STYLES: this.stylesFromColorizer(symbology.rasterColorizer),
                EXCEPTIONS: 'application/json',
            },
            projection: spatialReference.srsString,
            wrapX: false,
        });

        // The source is created in the layer's own projection, so its tile coordinates have to be
        // read from that grid and then transformed to the projection the viewport is in.
        const sourceProjection = source.getProjection()!;
        const tileGrid = source.getTileGridForProjection(sourceProjection);

        const loader: TileLoader = new TileLoader({
            authHeaders: (): Record<string, string> => ({Authorization: `Bearer ${this.sessionToken()}`}),
            abortWhen: (): AbortSignal => this.queryAbortion(),
            onTileError: (tile): void => this.invalidateTileReprojection(tile),
            onStateChange: (state): void => {
                if (state === 'loading') {
                    this.watchViewport(loader, tileGrid);
                } else {
                    this.unwatchViewportFrames(loader);
                }
                this.loadState.emit(state);
            },
            onError: (message, error): void => {
                this.notificationService.error(message, error);
            },
            onDiagnostic: (diagnostic): void => this.reportTileDiagnostic(diagnostic),
            tileExtentInView: (tile): TileInView => ({
                extent: tileExtentInViewProjection(tileGrid, tile, sourceProjection, olGetProj(spatialReference.srsString)!),
                zoom: tile.getTileCoord()[0],
            }),
        });
        this.loader = loader;
        source.setTileLoadFunction(loader.load);

        this.source = source;
        this.initializeOrUpdateOlMapLayer();
    }

    private stylesFromColorizer(colorizer: RasterColorizer): string {
        return 'custom:' + JSON.stringify(colorizer.toDict());
    }

    private initializeOrUpdateOlMapLayer(): void {
        const symbology = this.symbology();
        if (this._mapLayer) {
            this._mapLayer.setSource(this.source);
        } else if (symbology) {
            this._mapLayer = new AbortableTileLayer({
                source: this.source,
                opacity: symbology.opacity,
            });
        }
    }
}

/**
 * The link relation of the tiling scheme of an OGC API tile matrix set.
 */
const TILING_SCHEME_REL = 'http://www.opengis.net/def/rel/ogc/1.0/tiling-scheme';

/**
 * The CRS URIs that OpenLayers defines itself. It also makes projections for other URIs, e.g., of UTM zones,
 * but without extent and not equivalent to the registered projection of the map, so those are registered instead.
 */
const OL_BUILT_IN_CRS_URIS: ReadonlySet<string> = new Set([
    'http://www.opengis.net/def/crs/EPSG/0/4326',
    'http://www.opengis.net/def/crs/EPSG/0/3857',
    'http://www.opengis.net/def/crs/OGC/1.3/CRS84',
]);

/**
 * A short fingerprint of what determines the tiles of a project layer besides the data:
 * its processing graph and its symbology.
 */
export function tileVersion(processingGraphId: UUID | undefined, symbology: RasterSymbology | undefined): string {
    const json = JSON.stringify([processingGraphId ?? null, symbology?.toDict() ?? null]);

    // polynomial rolling hash, modulo the largest prime below 2^32
    const modulus = 4_294_967_291;
    let hash = 0;
    for (let i = 0; i < json.length; i++) {
        hash = (hash * 31 + json.charCodeAt(i)) % modulus;
    }
    return hash.toString(16);
}

/**
 * All TMS ids that are supported by the backend. The TMS id is used to request the correct tile matrix set from the backend.
 * `Custom` is the grid in the spatial reference of the data, and `Custom:{srs}` is the same grid in the spatial reference
 * `srs`, e.g., `Custom:EPSG:4326`. The backend reprojects the data only if it is in another spatial reference.
 */
export type TMSId = 'Custom' | 'CustomWebMercator' | 'WebMercatorQuad' | `Custom:${string}`;

/**
 * The tile matrix set for a map in `mapSpatialReference`, so that the backend delivers tiles in the projection of the
 * map and OpenLayers does not reproject them.
 */
export function tileMatrixSetOfMap(mapSpatialReference: SpatialReference): TMSId {
    const srsString = mapSpatialReference.srsString;
    return srsString === 'EPSG:3857' ? 'CustomWebMercator' : `Custom:${srsString}`;
}

/** A tile matrix set of one layer, in the version of its processing graph */
interface TileMatrixSetOfLayer {
    dataConnectorId: UUID;
    layerId: string;
    processingGraph?: UUID;
    tms: TMSId;
}

function isSameTileMatrixSetOfLayer(a: TileMatrixSetOfLayer | undefined, b: TileMatrixSetOfLayer): boolean {
    return (
        a?.dataConnectorId === b.dataConnectorId && a.layerId === b.layerId && a.processingGraph === b.processingGraph && a.tms === b.tms
    );
}

/** Whether the backend reprojects the layer into the tile matrix set `tms`, which it may not offer for every layer */
function isReprojectedByBackend(tms: TMSId): boolean {
    return tms === 'CustomWebMercator' || tms.startsWith('Custom:');
}

/**
 * The CRS of a tile matrix set, as OGC Two Dimensional Tile Matrix Set 2.0 allows it: a URI, or a definition
 * as PROJJSON (`wkt`), whose `id` names the CRS. The standard also allows an ISO 19115 `referenceSystem`,
 * which Geo Engine does not write.
 */
export type TilesCrs = string | {uri: string} | {wkt: ProjJsonIds | null};

/** The identifier of a PROJJSON definition: one `id`, or a list `ids` */
interface ProjJsonIds {
    id?: ProjJsonId;
    ids?: ProjJsonId[];
}

interface ProjJsonId {
    authority: string;
    code: string | number;
}

/** The URI of the CRS of a tile matrix set, unless it is a definition */
function uriOfTilesCrs(crs: TilesCrs | undefined): string | undefined {
    if (typeof crs === 'string') {
        return crs;
    }
    return crs && 'uri' in crs ? crs.uri : undefined;
}

/**
 * The SRS string of the CRS of a tile matrix set, e.g., `EPSG:32632` for the URI
 * `http://www.opengis.net/def/crs/EPSG/0/32632`, or `ESRI:102033` for a PROJJSON definition with that `id`
 */
export function srsStringOfTilesCrs(crs: TilesCrs | undefined): string | undefined {
    const uri = uriOfTilesCrs(crs);
    if (uri !== undefined) {
        const match = /\/def\/crs\/([^/]+)\/[^/]+\/([^/]+)$/.exec(uri);
        return match ? `${match[1]}:${match[2]}` : undefined;
    }
    const wkt = crs && typeof crs === 'object' && 'wkt' in crs ? crs.wkt : undefined;
    const id = wkt?.id ?? wkt?.ids?.[0];
    return id ? `${id.authority}:${id.code}` : undefined;
}

/**
 * This component renders a raster layer on the map by using the OGC API Map Tiles standard.
 */
@Component({
    selector: 'geoengine-ol-ogc-api-map-tile-layer',
    template: '',
    providers: [{provide: MapLayerComponent, useExisting: OlOgcApiMapTileLayerComponent}],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class OlOgcApiMapTileLayerComponent
    extends MapLayerComponent<AbortableTileLayer<OGCMapTile | TileDebug>, OGCMapTile | TileDebug | ImageTile, RasterSymbology>
    implements OnDestroy
{
    protected readonly notificationService = inject(NotificationService);
    protected readonly spatialReferenceService = inject(SpatialReferenceService);

    readonly dataConnectorId = input.required<UUID>();
    readonly sessionToken = input.required<UUID>();
    /** The projection of the map, which the layer needs to know which tiles are in view and to zoom to its extent */
    readonly spatialReference = input.required<SpatialReference>();
    readonly time = input.required<Time>();
    /**
     * The tile matrix set. A tile matrix set in another projection than the map's makes OpenLayers reproject the tiles,
     * so `tileMatrixSetOfMap` gives the one that matches the map.
     */
    readonly tmsId = input.required<TMSId>();
    /**
     * While it is true, no new tile requests start and cached imagery stays drawn, e.g. while a picked date waits to be
     * requested. A signal, so the layer reads it at every frame and request, not only after change detection.
     */
    readonly holdRequests = input<Signal<boolean>>();
    /** Exclusive visibility cutoff in map projection units per pixel; no limit when omitted, none loads at 0. */
    readonly maxResolution = input<number>();
    readonly zoomRequired = output<boolean>();
    /** Whether tiles load at the current zoom; unlike `zoomRequired`, false while the cutoff is 0. */
    readonly tilesLoadable = output<boolean>();
    private readonly mapService = inject(MapService);
    private readonly destroyRef = inject(DestroyRef);
    private readonly viewport = this.mapService.viewportSize;

    // Show tile debug info instead of the actual layer. This is useful for debugging tile loading issues.
    readonly debug = input(false);

    /** Emits `true` while any tile in this layer is loading, `false` when all tiles are loaded. */
    readonly loading = output<boolean>();

    /** Emits the load state of the tiles, e.g. to report it for a project layer. */
    readonly loadState = output<TileLoadState>();

    /**
     * A version of the processing graph and the symbology, if the processing graph is known.
     * It is part of the tile URLs, so that a changed layer does not use cached tiles.
     */
    private readonly layerVersion = computed(() => {
        const processingGraph = this.processingGraph();
        return processingGraph ? tileVersion(processingGraph, this.symbology()) : undefined;
    });

    /** Loads the tiles of the current source. */
    private loader?: TileLoader;

    /**
     * Ends the requests of the current source when the next one loads or the layer is destroyed.
     * `resource` only aborts the signal of a load that is still pending, but the tile requests of a
     * source start after its load has finished.
     */
    private sourceController?: AbortController;

    /**
     * The tile matrix set that the backend did not offer for the layer, with the layer it did not offer it for, so that
     * the next source of the same layer, e.g., at another time, asks for `Custom` right away.
     */
    private notOfferedTileMatrixSet?: TileMatrixSetOfLayer;

    readonly tileSource = resource({
        params: () => ({
            dataConnectorId: this.dataConnectorId(),
            layerId: this.layerId(),
            sessionToken: this.sessionToken(),
            spatialReference: this.spatialReference(),
            time: this.time(), // no way to just update `context` field in OGCMapTile…
            tmsId: this.tmsId(),
            layerVersion: this.layerVersion(),
        }),
        loader: async ({abortSignal: loadSignal, params}): Promise<OGCMapTile> => {
            this.sourceController?.abort();
            this.sourceController = new AbortController();
            const abortSignal = AbortSignal.any([loadSignal, this.sourceController.signal]);
            // `source` is assigned after the await below, so the closures that read it must only
            // run once the source exists. Hoisting avoids a temporal-dead-zone reference.
            // eslint-disable-next-line prefer-const -- assigned after the await; `const` would move it before the closures that need it
            let source: OGCMapTile;

            // The source reports its own projection, which the backend picked when it built the tile
            // matrix set, so its tile coordinates belong to that grid and not to the grid of the
            // projection the viewport is in.
            const sourceGrid = (): TileGrid => source.getTileGridForProjection(source.getProjection()!);

            // the abort signal covers both a changed set of params and the destruction of the layer
            const loader: TileLoader = new TileLoader({
                signal: abortSignal,
                canLoad: (): boolean => {
                    const view = this.mapService.view();
                    return !this._mapLayer.paused && view.isDef() && this._mapLayer.isVisible(view);
                },
                authHeaders: (): Record<string, string> => ({Authorization: `Bearer ${this.sessionToken()}`}),
                abortWhen: (): AbortSignal => this.queryAbortion(),
                onTileError: (tile): void => this.invalidateTileReprojection(tile),
                onStateChange: (state): void => {
                    if (this.destroyRef.destroyed) return;
                    if (state === 'loading') {
                        this.watchViewport(loader, sourceGrid());
                    } else {
                        this.unwatchViewportFrames(loader);
                    }
                    this.loading.emit(state === 'loading');
                    this.loadState.emit(state);
                },
                onError: (message, error): void => {
                    this.notificationService.error(message, error);
                },
                onDiagnostic: (diagnostic): void => this.reportTileDiagnostic(diagnostic),
                tileExtentInView: (tile): TileInView => ({
                    extent: tileExtentInViewProjection(
                        sourceGrid(),
                        tile,
                        source.getProjection()!,
                        olGetProj(this.spatialReference().srsString)!,
                    ),
                    zoom: tile.getTileCoord()[0],
                }),
            });
            this.loader = loader;

            const url = await this.tmsUrl(loader, abortSignal, params.tmsId);
            abortSignal.throwIfAborted();
            source = new OGCMapTile({
                url,
                context: {
                    datetime: this.time().asRequestString(),
                },
                wrapX: false, // wrapping does not work with our implementation
                interpolate: false, // Stops blurry tiles when zooming in.
                tileLoadFunction: loader.load,
            });

            return source;
        },
    });

    constructor() {
        super(
            new ImageTile({}), // use as placeholder until the actual source is loaded
            (_source) => {
                return new AbortableTileLayer();
            },
        );

        // Panning and zooming hold new requests until the view rests, see `MapService.requestDebounceMs`; cached
        // imagery stays drawable. A zoom also cancels running requests, whose tiles are of the wrong resolution.
        const destroyRef = inject(DestroyRef);
        this._mapLayer.requestsPaused = this.mapService.isViewPaused();
        destroyRef.onDestroy(
            this.mapService.onViewPauseChange((isPaused) => {
                this._mapLayer.requestsPaused = isPaused;
                this._mapLayer.changed();
            }),
        );
        destroyRef.onDestroy(this.mapService.onZoom(() => this.loader?.cancelPending('zoom resolution changed')));
        this._mapLayer.holdRequests = (): boolean => this.holdRequests()?.() ?? false;
        effect(() => {
            // held tiles are asked for again by the next frame once the hold ends
            this.holdRequests()?.();
            untracked(() => this._mapLayer.changed());
        });

        effect(() => {
            const source = this.tileSource.value();
            if (!source) return;

            this.source = this.debug() ? new TileDebug({source}) : source;
            this._mapLayer.setSource(this.source);
        });

        effect(() => {
            // a new source brings a new loader, which must start in the state of the current zoom
            this.tileSource.snapshot(); // unlike `value()`, it does not throw after a failed load
            const maxResolution = this.maxResolution() ?? Infinity;
            // The existing viewport stream emits at move end; canLoad gates queued requests live.
            const valid = maxResolution > 0;
            const blocked = valid && this.viewport().resolution >= maxResolution;
            this._mapLayer.setMaxResolution(maxResolution);
            this._mapLayer.setVisible(this.isVisible());
            this.loader?.setEnabled(valid && this.isVisible() && !blocked);
            this.zoomRequired.emit(blocked);
            this.tilesLoadable.emit(valid && !blocked);
        });

        effect(() => {
            const symbology = this.symbology();
            if (!symbology) return;

            this._mapLayer.setOpacity(symbology.opacity);
        });
    }

    /**
     * The tileset of the requested tile matrix set id, as a URL that the `OGCMapTile` source can read on its own.
     * OpenLayers reads it without authentication headers, so it has to be served as an object URL. The same applies to
     * the tiling scheme it links to.
     *
     * The backend does not offer `Custom:{srs}` or `CustomWebMercator` for a layer that it cannot reproject into that
     * projection, e.g., a map in a projection without an area of use. Then the tiles are those of `Custom`, which
     * OpenLayers reprojects.
     */
    private async tmsUrl(loader: TileLoader, abortSignal: AbortSignal, tms: TMSId): Promise<string> {
        if (!isReprojectedByBackend(tms)) {
            return this.requireDocument(await this.tilesetUrl(loader, abortSignal, tms), `tileset ${tms}`);
        }
        const tileMatrixSetOfLayer: TileMatrixSetOfLayer = {
            dataConnectorId: this.dataConnectorId(),
            layerId: this.layerId(),
            processingGraph: this.processingGraph(),
            tms,
        };
        if (!isSameTileMatrixSetOfLayer(this.notOfferedTileMatrixSet, tileMatrixSetOfLayer)) {
            const url = await this.tilesetUrl(loader, abortSignal, tms);
            if (url !== undefined) return url;
            this.notOfferedTileMatrixSet = tileMatrixSetOfLayer;
        }
        return this.requireDocument(await this.tilesetUrl(loader, abortSignal, 'Custom'), 'tileset Custom');
    }

    /** The tileset of `tms` as an object URL, see {@link tmsUrl}, or `undefined` if the backend does not offer it. */
    private async tilesetUrl(loader: TileLoader, abortSignal: AbortSignal, tms: TMSId): Promise<string | undefined> {
        const dataConnectorId = this.dataConnectorId();
        const layerId = this.layerId();
        const version = this.layerVersion();

        const tmsUrl = `${this.config.ogcApiBaseUrl}/${dataConnectorId}/${layerId}/collections/${layerId}/map/tiles/${tms}`;

        return loader.jsonUrl(tmsUrl, abortSignal, async (metadata) => {
            const links = (metadata as {links?: Array<{rel: string; href: string}>}).links ?? [];
            for (const link of links) {
                if (link.rel === TILING_SCHEME_REL) {
                    const tilingSchemeUrl = await loader.jsonUrl(link.href, abortSignal, async (tileMatrixSet) =>
                        this.useRegisteredCrs(tileMatrixSet),
                    );
                    link.href = this.requireDocument(tilingSchemeUrl, `tiling scheme ${link.href}`);
                } else if (version && link.href.includes('{datetime}')) {
                    link.href += `&v=${version}`;
                }
            }
        });
    }

    /** `url`, or an error notification and an exception if the backend does not have the `document`. */
    private requireDocument(url: string | undefined, document: string): string {
        if (url === undefined) {
            const message = `The ${document} of the layer does not exist.`;
            this.notificationService.error(message);
            throw new Error(message);
        }
        return url;
    }

    /**
     * OpenLayers knows only a few CRS by their URI, see {@link OL_BUILT_IN_CRS_URIS}. For any other
     * CRS of the tile matrix set, registers its projection and refers to it by its SRS string instead.
     */
    private async useRegisteredCrs(metadata: unknown): Promise<void> {
        const tileMatrixSet = metadata as {crs?: TilesCrs};
        const uri = uriOfTilesCrs(tileMatrixSet.crs);
        if (uri && OL_BUILT_IN_CRS_URIS.has(uri)) {
            tileMatrixSet.crs = uri;
            return;
        }
        const srsString = srsStringOfTilesCrs(tileMatrixSet.crs);
        if (!srsString) {
            return;
        }

        await this.spatialReferenceService.getSpatialReferenceSpecification(srsString);
        tileMatrixSet.crs = srsString;
    }

    getExtent(): [number, number, number, number] {
        return olExtentToTuple(this._mapLayer.getExtent() ?? [0, 0, 0, 0]);
    }

    ngOnDestroy(): void {
        this.unwatchViewportFrames();
        this.sourceController?.abort();
        this.loader?.abortAll();
    }
}
