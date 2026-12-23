import {signal, WritableSignal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import OlFeature from 'ol/Feature';
import OlPoint from 'ol/geom/Point';
import ImageTile from 'ol/ImageTile';
import {FrameState} from 'ol/Map';
import {fromLonLat, get as getProjection} from 'ol/proj';
import {register as olProj4Register} from 'ol/proj/proj4';
import ReprojTile from 'ol/reproj/Tile';
import OGCMapTile from 'ol/source/OGCMapTile';
import TileWMS from 'ol/source/TileWMS';
import Tile from 'ol/Tile';
import TileQueue, {getTilePriority} from 'ol/TileQueue';
import TileState from 'ol/TileState';
import View from 'ol/View';
import proj4 from 'proj4';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {
    BLACK,
    ColorBreakpoint,
    LinearGradient,
    NotificationService,
    RasterSymbology,
    SingleBandRasterColorizer,
    SpatialReference,
    Time,
    VectorData,
    WHITE,
} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../config.service';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {
    OlOgcApiMapTileLayerComponent,
    OlVectorLayerComponent,
    OlWmsLayerComponent,
    srsStringOfTilesCrs,
    tileMatrixSetOfMap,
    TilesCrs,
} from './map-layer.component';
import {MapState} from './map-state';
import {MapService} from './map.service';
import {TileLoadState} from './tile-loader';

/** Exercise the native renderer's protected queue-building step without drawing a canvas. */
interface TileEnqueuer {
    enqueueTiles(frame: FrameState, extent: number[], initialZ: number, tilesByZ: Record<number, Set<Tile>>, preload: number): void;
}

const resolutions = [16000, 8000, 4000, 2000, 1000, 500];
const tileset = {
    dataType: 'map',
    links: [{rel: 'item', type: 'image/png', href: 'https://tiles.test/{tileMatrix}/{tileRow}/{tileCol}.png'}],
    tileMatrixSet: {
        crs: 'http://www.opengis.net/def/crs/EPSG/0/3857',
        tileMatrices: resolutions.map((cellSize, index) => ({
            id: String(index),
            cellSize,
            pointOfOrigin: [0, 0],
            tileWidth: 512,
            tileHeight: 512,
            matrixWidth: 64,
            matrixHeight: 64,
        })),
    },
};

describe('OGC map tile resolution cutoff', () => {
    let fixture: ComponentFixture<OlOgcApiMapTileLayerComponent>;
    let mapService: MapService;
    let view: View;
    let source: OGCMapTile;
    let tileRequests: AbortSignal[];
    /** The reasons that abort the signals of `MapState.createQueryAbortSignal`, e.g. `time changed` when a date is picked. */
    /** The query abort signals handed out since the last abort */
    let queryAborts: Array<AbortController>;
    /** What the app passes as `holdRequests`, e.g. while a picked date waits. */
    let hold: WritableSignal<boolean>;
    const zoomRequired = vi.fn();
    const tilesLoadable = vi.fn();

    function publishViewport(currentView: View): void {
        mapService.setViewportSize({extent: [0, -512000, 512000, 0], resolution: currentView.getResolution() ?? Infinity});
    }

    async function setResolution(resolution: number, currentView: View = view): Promise<void> {
        currentView.setResolution(resolution);
        if (currentView === mapService.view()) publishViewport(currentView);
        if (!fixture.componentRef.hostView.destroyed) {
            fixture.detectChanges();
            await fixture.whenStable();
        }
    }

    function createLayer(): void {
        fixture = TestBed.createComponent(OlOgcApiMapTileLayerComponent);
        for (const [key, value] of Object.entries({
            dataConnectorId: 'provider',
            layerId: 'layer',
            sessionToken: 'token',
            spatialReference: new SpatialReference('EPSG:3857'),
            time: new Time(new Date('2026-04-01T00:00:00Z')),
            tmsId: 'CustomWebMercator',
            maxResolution: 1000,
            holdRequests: hold,
        })) {
            fixture.componentRef.setInput(key, value);
        }
        fixture.componentInstance.zoomRequired.subscribe(zoomRequired);
        fixture.componentInstance.tilesLoadable.subscribe(tilesLoadable);
        fixture.detectChanges();
    }

    function enqueueTiles(matrixIndex: number, preload = 0): {frame: FrameState; queue: TileQueue; tilesByZ: Record<number, Set<Tile>>} {
        const frame = {viewState: view.getState(), pixelRatio: 1, wantedTiles: {}} as FrameState;
        const queue = new TileQueue(
            (tile, sourceKey, center, resolution): number => getTilePriority(frame, tile, sourceKey, center, resolution),
            (): void => {
                // These tests drain the queue explicitly.
            },
        );
        frame.tileQueue = queue;
        const tilesByZ: Record<number, Set<Tile>> = {};
        const renderer = fixture.componentInstance.mapLayer.getRenderer() as unknown as TileEnqueuer;
        renderer.enqueueTiles(frame, [0, -512000, 512000, 0], matrixIndex, tilesByZ, preload);
        // Map.handlePostRender reprioritizes against the current frame before starting requests.
        queue.reprioritize();
        return {frame, queue, tilesByZ};
    }

    beforeEach(async () => {
        zoomRequired.mockReset();
        tileRequests = [];
        queryAborts = [];
        hold = signal(false);
        // OpenLayers reads the metadata object URL with XHR; retain its real grid parsing.
        vi.stubGlobal(
            'XMLHttpRequest',
            class extends EventTarget {
                readonly status = 200;
                readonly responseText = JSON.stringify(tileset);
                open(): void {
                    // Metadata is provided locally.
                }
                setRequestHeader(): void {
                    // Metadata is provided locally.
                }
                send(): void {
                    queueMicrotask(() => this.dispatchEvent(new Event('load')));
                }
            },
        );
        vi.stubGlobal(
            'fetch',
            vi.fn((url: string, init: RequestInit) => {
                if (!url.endsWith('.png')) return Promise.resolve({ok: true, json: (): Promise<unknown> => Promise.resolve(tileset)});
                tileRequests.push(init.signal!);
                return new Promise((_resolve, reject) => {
                    init.signal!.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
                });
            }),
        );
        vi.spyOn(URL, 'createObjectURL').mockReturnValue('https://tiles.test/metadata');
        vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);
        await TestBed.configureTestingModule({
            imports: [OlOgcApiMapTileLayerComponent],
            providers: [
                MapService,
                {provide: CoreConfig, useValue: {...DEFAULT_CORE_CONFIG, ogcApiBaseUrl: 'https://tiles.test/ogc'}},
                {
                    provide: MapState,
                    useValue: {
                        createQueryAbortSignal: (): AbortSignal => {
                            const controller = new AbortController();
                            queryAborts.push(controller);
                            return controller.signal;
                        },
                    },
                },
                {provide: NotificationService, useValue: {error: (): void => undefined}},
                {provide: SpatialReferenceService, useValue: {}},
            ],
        }).compileComponents();
        mapService = TestBed.inject(MapService);
        view = new View({center: [1000, -1000], resolution: 2000});
        mapService.setView(view);
        publishViewport(view);
        createLayer();
        await fixture.whenStable();
        source = fixture.componentInstance.mapLayer.getSource() as OGCMapTile;
        expect(source.getState()).toBe('ready');
    });

    afterEach(() => {
        fixture.destroy();
        vi.useRealTimers();
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
    });

    async function enableZoomDebounce(): Promise<void> {
        await setResolution(999);
        mapService.requestDebounceMs.set(400);
        fixture.detectChanges();
        await fixture.whenStable();
        source = fixture.componentInstance.mapLayer.getSource() as OGCMapTile;
        vi.useFakeTimers();
    }

    it('debounces imagery from the real OpenLayers queue until the final zoom settles', async () => {
        await enableZoomDebounce();
        const changed = vi.spyOn(fixture.componentInstance.mapLayer, 'changed');
        view.setResolution(800);
        const intermediate = enqueueTiles(4);
        intermediate.queue.loadMoreTiles(16, 16);
        await vi.advanceTimersByTimeAsync(300);
        expect(tileRequests).toHaveLength(0);

        view.setResolution(500);
        await vi.advanceTimersByTimeAsync(0);
        for (const tile of intermediate.tilesByZ[4]) expect(tile.getState()).toBe(TileState.IDLE);
        const final = enqueueTiles(5);
        final.queue.loadMoreTiles(16, 16);
        await vi.advanceTimersByTimeAsync(399);
        expect(tileRequests).toHaveLength(0);
        changed.mockClear();
        await vi.advanceTimersByTimeAsync(1);
        expect(changed).toHaveBeenCalledOnce();
        // The requested render queues the settled viewport again; no tile owns a waiting promise.
        enqueueTiles(5).queue.loadMoreTiles(16, 16);
        expect(tileRequests.length).toBeGreaterThan(0);
        const urls = vi
            .mocked(fetch)
            .mock.calls.map(([url]) => url)
            .filter((url): url is string => typeof url === 'string' && url.endsWith('.png'));
        expect(urls.every((url) => url.startsWith('https://tiles.test/5/'))).toBe(true);
    });

    it('holds imagery while panning with the mouse held and loads it after release and the delay', async () => {
        await enableZoomDebounce();
        view.beginInteraction();
        view.setCenter([2000, -2000]);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        await vi.advanceTimersByTimeAsync(1000);
        expect(tileRequests).toHaveLength(0);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('waits for the delay after the last step of a pan', async () => {
        await enableZoomDebounce();
        view.setCenter([2000, -2000]);
        await vi.advanceTimersByTimeAsync(300);
        view.setCenter([2100, -2100]);
        await vi.advanceTimersByTimeAsync(399);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(0);
        await vi.advanceTimersByTimeAsync(1);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('does not request the tiles of the date before again while a picked date waits', async () => {
        await enableZoomDebounce();
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
        // picking a date aborts the tiles of the date before at once, while the source of that date stays
        hold.set(true);
        const aborts = queryAborts;
        queryAborts = [];
        aborts.forEach((controller) => controller.abort('time changed'));
        expect(tileRequests[0].aborted).toBe(true);
        await vi.advanceTimersByTimeAsync(0);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);

        hold.set(false);
        fixture.detectChanges();
        await vi.advanceTimersByTimeAsync(0);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(2);
    });

    it('keeps an in-flight request of a tile when panning starts', async () => {
        await enableZoomDebounce();
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
        view.setCenter([2000, -2000]);
        expect(tileRequests[0].aborted).toBe(false);
    });

    it('keeps holding imagery through a pan started during the delay after a discrete zoom', async () => {
        await enableZoomDebounce();
        view.setResolution(800);
        await vi.advanceTimersByTimeAsync(200);
        view.beginInteraction();
        view.setCenter([2000, -2000]);
        await vi.advanceTimersByTimeAsync(1000);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(0);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('keeps the zoom gate through an imagery date change during a paused pinch', async () => {
        await enableZoomDebounce();
        view.beginInteraction();
        view.setResolution(800);
        fixture.componentRef.setInput('time', new Time(new Date('2026-04-02T00:00:00Z')));
        fixture.detectChanges();
        await vi.advanceTimersByTimeAsync(0);
        await fixture.whenStable();
        const previousSource = source;
        source = fixture.componentInstance.mapLayer.getSource() as OGCMapTile;
        expect(source).not.toBe(previousSource);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        await vi.advanceTimersByTimeAsync(1000);
        expect(tileRequests).toHaveLength(0);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('keeps shared loading slots available to another layer during a zoom pause', async () => {
        await enableZoomDebounce();
        view.setResolution(800);
        const {frame, queue} = enqueueTiles(4);
        queue.loadMoreTiles(16, 16);
        expect(queue.getTilesLoading()).toBe(0);
        const loadBasemap = vi.fn();
        const basemap = new ImageTile([4, 0, 0], TileState.IDLE, 'https://base.test/4/0/0.png', {}, loadBasemap);
        frame.wantedTiles['basemap'] = {[basemap.getKey()]: true};
        queue.enqueue([basemap, 'basemap', [0, 0], 1000]);
        queue.reprioritize();
        queue.loadMoreTiles(1, 1);
        expect(loadBasemap).toHaveBeenCalledOnce();
        expect(tileRequests).toHaveLength(0);
    });

    it('rejects an earlier frame queue when zooming begins and reloads the tile after settling', async () => {
        await enableZoomDebounce();
        const {queue, tilesByZ} = enqueueTiles(4);
        view.setResolution(800);
        queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(0);
        expect(queue.getTilesLoading()).toBe(0);
        for (const tile of tilesByZ[4]) expect(tile.getState()).toBe(TileState.IDLE);
        await vi.advanceTimersByTimeAsync(400);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('keeps cached imagery drawable during a zoom pause', async () => {
        await enableZoomDebounce();
        const cached = [...enqueueTiles(4).tilesByZ[4]][0] as ImageTile;
        cached.setImage(document.createElement('canvas'));
        view.setResolution(800);
        const {queue, tilesByZ} = enqueueTiles(4);
        expect(tilesByZ[4].has(cached)).toBe(true);
        expect(cached.getState()).toBe(TileState.LOADED);
        expect(queue.getCount()).toBe(0);
        expect(tileRequests).toHaveLength(0);
    });

    it('cancels an in-flight request on zoom and requests the tile again after settling', async () => {
        await enableZoomDebounce();
        const {queue} = enqueueTiles(4);
        queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
        view.setResolution(800);
        expect(tileRequests[0].aborted).toBe(true);
        await vi.advanceTimersByTimeAsync(400);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(2);
        expect(tileRequests[1].aborted).toBe(false);
    });

    it('disabling debounce during a zoom resumes without replacing the source', async () => {
        await enableZoomDebounce();
        view.setResolution(800);
        mapService.requestDebounceMs.set(0);
        TestBed.tick();
        expect(fixture.componentInstance.mapLayer.getSource()).toBe(source);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
    });

    it('does not start queued imagery after the layer is destroyed during zoom debounce', async () => {
        await enableZoomDebounce();
        view.setResolution(800);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        fixture.destroy();
        await vi.advanceTimersByTimeAsync(1000);
        expect(tileRequests).toHaveLength(0);
    });

    it('debounces a replacement view and removes the previous view listener', async () => {
        await enableZoomDebounce();
        vi.useRealTimers();
        const previousView = view;
        view = new View({center: [1000, -1000], resolution: 999});
        mapService.setView(view);
        publishViewport(view);
        fixture.detectChanges();
        await fixture.whenStable();
        vi.useFakeTimers();

        view.setResolution(800);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        await vi.advanceTimersByTimeAsync(399);
        expect(tileRequests).toHaveLength(0);
        await vi.advanceTimersByTimeAsync(1);
        enqueueTiles(4).queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(1);
        previousView.setResolution(500);
        expect(tileRequests[0].aborted).toBe(false);
    });

    it('keeps the layer and its source but loads no imagery above the cutoff', () => {
        expect(fixture.componentInstance.mapLayer.getVisible()).toBe(true);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        expect(tileRequests).toHaveLength(0);
    });

    it('uses maxResolution as the exclusive cutoff', async () => {
        await setResolution(1000.01);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        await setResolution(1000);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        expect(tilesLoadable).toHaveBeenLastCalledWith(false);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);
        await setResolution(999.99);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        expect(tilesLoadable).toHaveBeenLastCalledWith(true);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(true);
    });

    it('blocks an earlier frame queue after the view crosses maxResolution', async () => {
        await setResolution(999);
        const {queue, tilesByZ} = enqueueTiles(4);
        expect(queue.getCount()).toBeGreaterThan(0);
        await setResolution(2000);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);

        // The queued frame's wantedTiles still includes these tiles even though
        // the live view is outside maxResolution now.
        queue.reprioritize();
        expect(queue.getCount()).toBeGreaterThan(0);
        queue.loadMoreTiles(16, 16);

        expect(tileRequests).toHaveLength(0);
        for (const tile of tilesByZ[4]) expect(tile.getState()).toBe(TileState.IDLE);
    });

    it('rejects queued tiles during zoom-out before the viewport stream updates', async () => {
        await setResolution(999);
        const {queue, tilesByZ} = enqueueTiles(4);
        view.setResolution(2000);
        queue.loadMoreTiles(16, 16);
        expect(tileRequests).toHaveLength(0);
        for (const tile of tilesByZ[4]) expect(tile.getState()).toBe(TileState.IDLE);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        await setResolution(2000);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
    });

    it('cancels in-flight imagery on zoom-out and resumes the same tile on zoom-in', async () => {
        await setResolution(999);
        const tile = source.getTile(4, 0, 0, 1, getProjection('EPSG:3857')!);
        tile.load();
        expect(tileRequests).toHaveLength(1);
        await setResolution(2000);
        expect(tileRequests[0].aborted).toBe(true);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);
        await vi.waitFor(() => expect(tile.getState()).toBe(TileState.IDLE));
        await setResolution(999);
        tile.load();
        expect(tileRequests).toHaveLength(2);
        expect(tileRequests[1].aborted).toBe(false);
    });

    it('cancels imagery when hidden and rejects queued tiles until shown again', async () => {
        await setResolution(999);
        const tile = source.getTile(4, 0, 0, 1, getProjection('EPSG:3857')!);
        tile.load();
        fixture.componentRef.setInput('isVisible', false);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(tileRequests[0].aborted).toBe(true);
        await vi.waitFor(() => expect(tile.getState()).toBe(TileState.IDLE));
        tile.load();
        expect(tile.getState()).toBe(TileState.IDLE);
        expect(tileRequests).toHaveLength(1);
        fixture.componentRef.setInput('isVisible', true);
        fixture.detectChanges();
        await fixture.whenStable();
        tile.load();
        expect(tileRequests).toHaveLength(2);
    });

    it('tracks replacement views and ignores changes to the previous view', async () => {
        const replacement = new View({center: [1000, -1000], resolution: 999});
        mapService.setView(replacement);
        publishViewport(replacement);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        await setResolution(4000);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        await setResolution(2000, replacement);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
    });

    it('waits for a defined view and removes zoom listeners on destruction', async () => {
        const replacement = new View();
        mapService.setView(replacement);
        publishViewport(replacement);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        replacement.setCenter([1000, -1000]);
        await setResolution(999, replacement);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        fixture.destroy();
        const calls = zoomRequired.mock.calls.length;
        await setResolution(4000, replacement);
        expect(zoomRequired).toHaveBeenCalledTimes(calls);
    });

    it('recovers from a missing map size, showing the zoom prompt and then loading after zooming in', async () => {
        fixture.componentRef.setInput('maxResolution', 0);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);

        // The parent learns the real viewport size after asynchronous map initialization.
        fixture.componentRef.setInput('maxResolution', 1500);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        expect(fixture.componentInstance.mapLayer.getSource()).toBe(source);
        source.getTile(4, 0, 0, 1, getProjection('EPSG:3857')!).load();
        expect(tileRequests).toHaveLength(0);

        await setResolution(999);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        source.getTile(4, 0, 0, 1, getProjection('EPSG:3857')!).load();
        expect(tileRequests).toHaveLength(1);
    });

    it('uses a map resolution cutoff independently of the imagery matrix index', async () => {
        fixture.componentRef.setInput('maxResolution', 3000);
        fixture.detectChanges();
        await fixture.whenStable();
        await setResolution(2999);
        expect(fixture.componentInstance.mapLayer.getMaxResolution()).toBe(3000);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        const tile = source.getTile(3, 0, 0, 1, getProjection('EPSG:3857')!);
        tile.load();
        expect(tileRequests).toHaveLength(1);
        await setResolution(3000);
        expect(zoomRequired).toHaveBeenLastCalledWith(true);
        expect(tileRequests[0].aborted).toBe(true);
        const excluded = source.getTile(4, 1, 0, 1, getProjection('EPSG:3857')!);
        excluded.load();
        expect(tileRequests).toHaveLength(1);
        await setResolution(2999);
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
    });

    it('leaves sources without a zoom limit unrestricted', async () => {
        fixture.componentRef.setInput('maxResolution', undefined);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(zoomRequired).toHaveBeenLastCalledWith(false);
        expect(fixture.componentInstance.mapLayer.getMaxResolution()).toBe(Infinity);
        expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(true);
        source = fixture.componentInstance.mapLayer.getSource() as OGCMapTile;
        source.getTile(3, 0, 0, 1, getProjection('EPSG:3857')!).load();
        expect(tileRequests).toHaveLength(1);
    });
});

describe('OGC map tile projection switching', () => {
    let fixture: ComponentFixture<OlOgcApiMapTileLayerComponent>;
    /** The SRS of the native tiles, e.g., `EPSG:4326` */
    let nativeSrs: string;
    let nativeMatrixCount: number;
    /** The tile matrix sets that the backend does not offer for the layer, e.g., `Custom:EPSG:4326` */
    let notOffered: string[];
    let tileRequests: AbortSignal[];
    let revokeObjectUrl: ReturnType<typeof vi.spyOn>;
    let fetchMock: ReturnType<typeof vi.fn>;
    let notifyError: ReturnType<typeof vi.fn>;
    const baseUrl = 'https://example.com/ogc/data/layer';

    beforeEach(() => {
        nativeSrs = 'EPSG:4326';
        nativeMatrixCount = 1;
        notOffered = [];
        tileRequests = [];
        const documents = new Map<string, Blob>();
        vi.spyOn(URL, 'createObjectURL').mockImplementation((blob) => {
            const url = `blob:metadata-${documents.size}`;
            documents.set(url, blob as Blob);
            return url;
        });
        revokeObjectUrl = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);
        // OpenLayers reads the authenticated object URLs with XMLHttpRequest, separately from fetch.
        vi.stubGlobal(
            'XMLHttpRequest',
            class extends EventTarget {
                readonly status = 200;
                responseText = '';
                private url = '';
                open(_method: string, url: string): void {
                    this.url = url;
                }
                setRequestHeader(): void {
                    /* Object URL reads need no headers. */
                }
                send(): void {
                    void documents
                        .get(this.url)!
                        .text()
                        .then((text) => {
                            this.responseText = text;
                            this.dispatchEvent(new Event('load'));
                        });
                }
            },
        );
        fetchMock = vi.fn((url: string, init: RequestInit) => {
            if (url.includes('?datetime=')) {
                tileRequests.push(init.signal!);
                return new Promise((_resolve, reject) => {
                    init.signal!.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
                });
            }
            const tms = url.split('/').at(-1)!;
            if (notOffered.includes(tms)) {
                return Promise.resolve({ok: false, status: 404, blob: () => Promise.resolve(new Blob())});
            }
            const srs = tms === 'CustomWebMercator' ? 'EPSG:3857' : tms.startsWith('Custom:') ? tms.slice('Custom:'.length) : nativeSrs;
            const [authority, code] = srs.split(':');
            const epsg = authority === 'EPSG' ? Number(code) : undefined;
            // as the backend writes it: a URI for an EPSG code, any other CRS as PROJJSON with its `id`
            const crs: TilesCrs = epsg ? `http://www.opengis.net/def/crs/EPSG/0/${epsg}` : {wkt: {id: {authority, code: Number(code)}}};
            const metadata = url.includes('/tileMatrixSets/')
                ? {
                      id: tms,
                      crs,
                      orderedAxes: epsg === 4326 ? ['Lon', 'Lat'] : ['X', 'Y'],
                      tileMatrices: Array.from({length: tms === 'CustomWebMercator' ? 6 : nativeMatrixCount}, (_, index) => ({
                          id: String(index),
                          cellSize:
                              (epsg === 4326 ? 360 / 256 : epsg === 3857 ? 40075016.68557849 / (tms === 'Custom' ? 512 : 256) : 10000) /
                              2 ** index,
                          pointOfOrigin:
                              epsg === 4326 ? [-180, 90] : epsg === 3857 ? [-20037508.342789244, 20037508.342789244] : [-1000000, 11000000],
                          tileWidth: 256,
                          tileHeight: 256,
                          matrixWidth: 4 * 2 ** index,
                          matrixHeight: 4 * 2 ** index,
                      })),
                  }
                : {
                      dataType: 'map',
                      crs,
                      links: [
                          {rel: 'http://www.opengis.net/def/rel/ogc/1.0/tiling-scheme', href: `${baseUrl}/tileMatrixSets/${tms}`},
                          {
                              rel: 'item',
                              type: 'image/png',
                              href: `${baseUrl}/collections/layer/map/tiles/${tms}/{tileMatrix}/{tileRow}/{tileCol}?datetime={datetime}`,
                          },
                      ],
                  };
            return Promise.resolve({ok: true, json: () => Promise.resolve(metadata)});
        });
        vi.stubGlobal('fetch', fetchMock);
        notifyError = vi.fn();
        TestBed.configureTestingModule({
            imports: [OlOgcApiMapTileLayerComponent],
            providers: [
                MapService,
                {provide: CoreConfig, useValue: {...DEFAULT_CORE_CONFIG, ogcApiBaseUrl: 'https://example.com/ogc'}},
                {provide: MapState, useValue: {createQueryAbortSignal: vi.fn().mockReturnValue(new AbortController().signal)}},
                {provide: NotificationService, useValue: {error: notifyError}},
                {provide: SpatialReferenceService, useValue: {getSpatialReferenceSpecification: vi.fn().mockResolvedValue(undefined)}},
            ],
        });
        fixture = TestBed.createComponent(OlOgcApiMapTileLayerComponent);
        fixture.componentRef.setInput('dataConnectorId', 'data');
        fixture.componentRef.setInput('layerId', 'layer');
        fixture.componentRef.setInput('sessionToken', 'session');
        fixture.componentRef.setInput('spatialReference', new SpatialReference('EPSG:3857'));
        fixture.componentRef.setInput('time', new Time(new Date('2026-04-01T00:00:00Z')));
        fixture.componentRef.setInput('tmsId', 'CustomWebMercator');
    });

    afterEach(() => {
        fixture.destroy();
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
    });

    async function readySource(): Promise<NonNullable<ReturnType<OlOgcApiMapTileLayerComponent['tileSource']['value']>>> {
        fixture.detectChanges();
        await vi.waitFor(() => {
            fixture.detectChanges();
            expect(fixture.componentInstance.tileSource.value()?.getState()).toBe('ready');
        });
        return fixture.componentInstance.tileSource.value()!;
    }

    it.each([4326, 32632, 32755, 3857].flatMap((epsg) => [1, 6].map((matrices) => ({epsg, matrices}))))(
        'keeps the Web Mercator cutoff for EPSG:$epsg imagery with $matrices native matrices',
        async ({epsg, matrices}) => {
            nativeSrs = `EPSG:${epsg}`;
            nativeMatrixCount = matrices;
            const mapService = TestBed.inject(MapService);
            const cutoff = 40075016.68557849 / 256 / 2 ** 4;
            const view = new View({center: fromLonLat(epsg === 32755 ? [147, -30] : [9, 50]), resolution: cutoff * 2});
            mapService.setView(view);
            const zoomRequired = vi.fn();
            fixture.componentInstance.zoomRequired.subscribe(zoomRequired);
            fixture.componentRef.setInput('maxResolution', cutoff);

            async function setResolution(resolution: number): Promise<void> {
                view.setResolution(resolution);
                mapService.setViewportSize({extent: [0, 0, 1, 1], resolution});
                fixture.detectChanges();
                await fixture.whenStable();
            }

            await setResolution(cutoff * 2);
            await readySource();
            expect(fixture.componentInstance.mapLayer.getMaxResolution()).toBe(cutoff);
            expect(zoomRequired).toHaveBeenLastCalledWith(true);
            fixture.componentRef.setInput('tmsId', 'Custom');
            const nativeSource = await readySource();
            expect(nativeSource.getTileGrid()!.getMaxZoom()).toBe(matrices - 1);
            expect(fixture.componentInstance.mapLayer.getMaxResolution()).toBe(cutoff);
            expect(zoomRequired).toHaveBeenLastCalledWith(true);

            const tile = nativeSource.getTile(0, 0, 0, 1, nativeSource.getProjection()!);
            tile.load();
            expect(tileRequests).toHaveLength(0);
            await setResolution(cutoff);
            expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(false);
            await setResolution(cutoff / 2);
            expect(fixture.componentInstance.mapLayer.isVisible(view)).toBe(true);
            expect(zoomRequired).toHaveBeenLastCalledWith(false);
            tile.load();
            expect(tileRequests).toHaveLength(1);
            expect(tile.getState()).toBe(TileState.LOADING);
            await setResolution(cutoff * 2);
            expect(tileRequests[0].aborted).toBe(true);
            await vi.waitFor(() => expect(tile.getState()).toBe(TileState.IDLE));
            await setResolution(cutoff / 2);
            const projection = view.getProjection();
            const displayGrid = nativeSource.getTileGridForProjection(projection);
            const [z, x, y] = displayGrid.getTileCoordForCoordAndResolution(view.getCenter()!, view.getResolution()!);
            const displayTile = nativeSource.getTile(z, x, y, 1, projection);
            if (epsg !== 3857) expect(displayTile).toBeInstanceOf(ReprojTile);
            displayTile.load();
            expect(tileRequests.length).toBeGreaterThan(1);
            expect(tileRequests[1].aborted).toBe(false);

            fixture.componentRef.setInput('tmsId', 'CustomWebMercator');
            await readySource();
            expect(tileRequests[1].aborted).toBe(true);
            expect(fixture.componentInstance.mapLayer.getMaxResolution()).toBe(cutoff);
            await setResolution(cutoff * 2);
            expect(zoomRequired).toHaveBeenLastCalledWith(true);
        },
    );

    it.each([4326, 32632, 32633, 32755])('reloads native EPSG:%s tiles for OpenLayers reprojection and switches back', async (epsg) => {
        nativeSrs = `EPSG:${epsg}`;
        const backendSource = await readySource();
        expect(backendSource.getProjection()?.getCode()).toContain('3857');
        const metadataRequest = fetchMock.mock.calls[0] as [string, RequestInit];
        expect(metadataRequest[0]).toBe(`${baseUrl}/collections/layer/map/tiles/CustomWebMercator`);
        expect(metadataRequest[1].headers).toEqual({Authorization: 'Bearer session'});
        const previousSignal = metadataRequest[1].signal!;

        const getSpecification = vi.spyOn(TestBed.inject(SpatialReferenceService), 'getSpatialReferenceSpecification');
        fixture.componentRef.setInput('tmsId', 'Custom');
        const nativeSource = await readySource();
        // OpenLayers defines EPSG:4326 itself; UTM zones are registered, so their tiles match the map's projection
        if (epsg === 4326) {
            expect(getSpecification).not.toHaveBeenCalled();
        } else {
            expect(getSpecification).toHaveBeenCalledWith(`EPSG:${epsg}`);
        }
        expect(nativeSource).not.toBe(backendSource);
        expect(previousSignal.aborted).toBe(true);
        expect(revokeObjectUrl).toHaveBeenCalled();
        expect(nativeSource.getProjection()?.getCode()).toContain(String(epsg));
        const url = nativeSource.getTileUrlFunction()([0, 0, 0], 1, nativeSource.getProjection()!);
        expect(url).toContain('/map/tiles/Custom/0/0/0?datetime=2026-04-01');
        const viewProjection = getProjection('EPSG:3857')!;
        const center = fromLonLat(epsg === 32755 ? [147, -30] : [9, 50]);
        const [z, x, y] = nativeSource.getTileGridForProjection(viewProjection).getTileCoordForCoordAndZ(center, 5);
        const displayTile = nativeSource.getTile(z, x, y, 1, viewProjection);
        expect(displayTile).toBeInstanceOf(ReprojTile);
        expect(displayTile.getState()).not.toBe(TileState.EMPTY);

        fixture.componentRef.setInput('tmsId', 'CustomWebMercator');
        const restoredSource = await readySource();
        expect(restoredSource).not.toBe(nativeSource);
        expect(restoredSource.getProjection()?.getCode()).toContain('3857');
    });

    it('loads UTM imagery as tiles in the projection of an EPSG:4326 map, which OpenLayers does not reproject', async () => {
        nativeSrs = 'EPSG:32632';
        const getSpecification = vi.spyOn(TestBed.inject(SpatialReferenceService), 'getSpatialReferenceSpecification');
        fixture.componentRef.setInput('spatialReference', new SpatialReference('EPSG:4326'));
        fixture.componentRef.setInput('tmsId', tileMatrixSetOfMap(new SpatialReference('EPSG:4326')));

        const source = await readySource();

        expect(fetchMock.mock.calls[0][0]).toBe(`${baseUrl}/collections/layer/map/tiles/Custom:EPSG:4326`);
        expect(getSpecification).not.toHaveBeenCalled();
        expect(source.getProjection()?.getCode()).toContain('4326');
        const url = source.getTileUrlFunction()([0, 0, 0], 1, source.getProjection()!);
        expect(url).toContain('/map/tiles/Custom:EPSG:4326/0/0/0?datetime=2026-04-01');
        const viewProjection = getProjection('EPSG:4326')!;
        const [z, x, y] = source.getTileGridForProjection(viewProjection).getTileCoordForCoordAndZ([9, 50], 0);
        expect(source.getTile(z, x, y, 1, viewProjection)).not.toBeInstanceOf(ReprojTile);
    });

    it.each([
        {mapSrs: 'EPSG:4326', coordinate: [9, 50]},
        {mapSrs: 'EPSG:3857', coordinate: fromLonLat([9, 50])},
    ])(
        'loads native tiles for OpenLayers to reproject if the backend does not offer them in the projection of a map in $mapSrs',
        async ({mapSrs, coordinate}) => {
            const tms = tileMatrixSetOfMap(new SpatialReference(mapSrs));
            nativeSrs = 'EPSG:32632';
            notOffered = [tms];
            fixture.componentRef.setInput('spatialReference', new SpatialReference(mapSrs));
            fixture.componentRef.setInput('tmsId', tms);

            const source = await readySource();

            expect(fetchMock.mock.calls.map(([url]) => url as string).slice(0, 2)).toEqual([
                `${baseUrl}/collections/layer/map/tiles/${tms}`,
                `${baseUrl}/collections/layer/map/tiles/Custom`,
            ]);
            expect(notifyError).not.toHaveBeenCalled();
            expect(source.getProjection()?.getCode()).toContain('32632');
            const url = source.getTileUrlFunction()([0, 0, 0], 1, source.getProjection()!);
            expect(url).toContain('/map/tiles/Custom/0/0/0?datetime=2026-04-01');
            const viewProjection = getProjection(mapSrs)!;
            const [z, x, y] = source.getTileGridForProjection(viewProjection).getTileCoordForCoordAndZ(coordinate, 0);
            expect(source.getTile(z, x, y, 1, viewProjection)).toBeInstanceOf(ReprojTile);
        },
    );

    it('asks for the projection of the map only once per layer that the backend does not offer it for', async () => {
        nativeSrs = 'EPSG:32632';
        notOffered = ['CustomWebMercator'];
        const tilesetRequests = (): string[] =>
            fetchMock.mock.calls.map(([url]) => url as string).filter((url) => /\/map\/tiles\/[^/?]+$/.test(url));
        await readySource();
        fetchMock.mockClear();

        fixture.componentRef.setInput('time', new Time(new Date('2026-04-02T00:00:00Z')));
        await vi.waitFor(() => expect(tilesetRequests()).toEqual([`${baseUrl}/collections/layer/map/tiles/Custom`]));
        await readySource();
        fetchMock.mockClear();

        fixture.componentRef.setInput('layerId', 'other');
        await vi.waitFor(() =>
            expect(tilesetRequests()).toEqual([
                'https://example.com/ogc/data/other/collections/other/map/tiles/CustomWebMercator',
                'https://example.com/ogc/data/other/collections/other/map/tiles/Custom',
            ]),
        );
        expect(notifyError).not.toHaveBeenCalled();
    });

    it('registers the projection of native tiles in an ESRI CRS, which the backend defines as PROJJSON', async () => {
        nativeSrs = 'ESRI:102033';
        const getSpecification = vi
            .spyOn(TestBed.inject(SpatialReferenceService), 'getSpatialReferenceSpecification')
            .mockImplementation((srsString) => {
                // South America Albers Equal Area Conic, as the backend answers
                proj4.defs(
                    srsString,
                    '+proj=aea +lat_0=-32 +lon_0=-60 +lat_1=-5 +lat_2=-42 +x_0=0 +y_0=0 +ellps=aust_SA +units=m +no_defs +type=crs',
                );
                olProj4Register(proj4);
                return Promise.resolve(undefined as never);
            });

        fixture.componentRef.setInput('tmsId', 'Custom');
        const nativeSource = await readySource();

        expect(getSpecification).toHaveBeenCalledWith('ESRI:102033');
        expect(nativeSource.getProjection()?.getCode()).toBe('ESRI:102033');
        const viewProjection = getProjection('EPSG:3857')!;
        const [z, x, y] = nativeSource.getTileGridForProjection(viewProjection).getTileCoordForCoordAndZ(fromLonLat([-60, -22]), 5);
        expect(nativeSource.getTile(z, x, y, 1, viewProjection)).toBeInstanceOf(ReprojTile);
    });
});

describe('tileMatrixSetOfMap', () => {
    it('keeps the Web Mercator grid for a Web Mercator map and names the projection of any other map', () => {
        expect(tileMatrixSetOfMap(new SpatialReference('EPSG:3857'))).toBe('CustomWebMercator');
        expect(tileMatrixSetOfMap(new SpatialReference('EPSG:4326'))).toBe('Custom:EPSG:4326');
        expect(tileMatrixSetOfMap(new SpatialReference('EPSG:3035'))).toBe('Custom:EPSG:3035');
    });
});

describe('srsStringOfTilesCrs', () => {
    it('reads the authority and code of a CRS URI', () => {
        expect(srsStringOfTilesCrs('http://www.opengis.net/def/crs/EPSG/0/32632')).toBe('EPSG:32632');
        expect(srsStringOfTilesCrs({uri: 'http://www.opengis.net/def/crs/EPSG/0/32632'})).toBe('EPSG:32632');
        expect(srsStringOfTilesCrs('http://www.opengis.net/def/crs/IAU/2015/49900')).toBe('IAU:49900');
    });

    it('reads the id of a PROJJSON definition', () => {
        expect(srsStringOfTilesCrs({wkt: {id: {authority: 'ESRI', code: 102033}}})).toBe('ESRI:102033');
        expect(srsStringOfTilesCrs({wkt: {id: {authority: 'SR-ORG', code: '81'}}})).toBe('SR-ORG:81');
        expect(
            srsStringOfTilesCrs({
                wkt: {
                    ids: [
                        {authority: 'ESRI', code: 102033},
                        {authority: 'EPSG', code: 0},
                    ],
                },
            }),
        ).toBe('ESRI:102033');
    });

    it('has no SRS string for a CRS it cannot name', () => {
        expect(srsStringOfTilesCrs(undefined)).toBeUndefined();
        expect(srsStringOfTilesCrs('EPSG:4326')).toBeUndefined();
        expect(srsStringOfTilesCrs({wkt: {}})).toBeUndefined();
        expect(srsStringOfTilesCrs({wkt: null})).toBeUndefined();
    });
});

describe('vector layer data', () => {
    let fixture: ComponentFixture<OlVectorLayerComponent>;
    const time = new Time(new Date('2026-04-01T00:00:00Z'));
    const spatialReference = new SpatialReference('EPSG:3857');

    function vectorData(...coordinates: Array<[number, number]>): VectorData {
        return new VectorData(
            time,
            spatialReference,
            coordinates.map((coordinate) => new OlFeature(new OlPoint(coordinate))),
            [0, 0, 1, 1],
        );
    }

    beforeEach(async () => {
        await TestBed.configureTestingModule({
            imports: [OlVectorLayerComponent],
            providers: [
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: MapState, useValue: {}},
            ],
        }).compileComponents();
        fixture = TestBed.createComponent(OlVectorLayerComponent);
        fixture.componentRef.setInput('layerId', 'layer');
    });

    afterEach(() => fixture.destroy());

    function features(): number {
        return fixture.componentInstance.mapLayer.getSource()!.getFeatures().length;
    }

    it('shows the features of its data input and keeps them while the next data loads', async () => {
        const dataLoaded = vi.fn();
        fixture.componentInstance.dataLoaded.subscribe(dataLoaded);

        fixture.componentRef.setInput('data', vectorData([0, 0], [1, 1]));
        await fixture.whenStable();
        expect(features()).toBe(2);
        expect(dataLoaded).toHaveBeenCalledTimes(1);

        fixture.componentRef.setInput('data', undefined);
        await fixture.whenStable();
        expect(features()).toBe(2);

        fixture.componentRef.setInput('data', vectorData([0, 0]));
        await fixture.whenStable();
        expect(features()).toBe(1);
        expect(dataLoaded).toHaveBeenCalledTimes(2);
    });
});

describe('WMS layer inputs', () => {
    let fixture: ComponentFixture<OlWmsLayerComponent>;
    let queryAborts: Array<AbortController>;
    let tileRequests: Array<AbortSignal>;
    const symbology = new RasterSymbology(
        1,
        new SingleBandRasterColorizer(
            0,
            new LinearGradient([new ColorBreakpoint(0, BLACK), new ColorBreakpoint(1, WHITE)], BLACK, BLACK, BLACK),
        ),
    );

    function source(): TileWMS {
        return fixture.componentInstance.mapLayer.getSource()!;
    }

    beforeEach(async () => {
        queryAborts = [];
        tileRequests = [];
        vi.stubGlobal(
            'fetch',
            vi.fn((_url: string, init: RequestInit) => {
                tileRequests.push(init.signal!);
                return new Promise((_resolve, reject) => {
                    init.signal!.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError')));
                });
            }),
        );
        await TestBed.configureTestingModule({
            imports: [OlWmsLayerComponent],
            providers: [
                {provide: CoreConfig, useValue: {...DEFAULT_CORE_CONFIG, wmsBaseUrl: 'https://wms.test'}},
                {
                    provide: MapState,
                    useValue: {
                        createQueryAbortSignal: (): AbortSignal => {
                            const controller = new AbortController();
                            queryAborts.push(controller);
                            return controller.signal;
                        },
                    },
                },
                {provide: NotificationService, useValue: {error: (): void => undefined}},
            ],
        }).compileComponents();
        fixture = TestBed.createComponent(OlWmsLayerComponent);
        for (const [key, value] of Object.entries({
            layerId: 'layer',
            processingGraph: 'graph',
            sessionToken: 'token',
            symbology,
            spatialReference: new SpatialReference('EPSG:3857'),
            time: new Time(new Date('2026-04-01T00:00:00Z')),
        })) {
            fixture.componentRef.setInput(key, value);
        }
        await fixture.whenStable();
    });

    afterEach(() => {
        fixture.destroy();
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
    });

    it('requests the time of its input and keeps the source when only the time changes', async () => {
        const initialSource = source();
        expect((initialSource.getParams() as Record<string, unknown>)['time']).toBe('2026-04-01T00:00:00.000Z');

        fixture.componentRef.setInput('time', new Time(new Date('2026-05-01T00:00:00Z')));
        await fixture.whenStable();

        expect(source()).toBe(initialSource);
        expect((source().getParams() as Record<string, unknown>)['time']).toBe('2026-05-01T00:00:00.000Z');
    });

    it('replaces the source for a new projection, but not for the same projection again', async () => {
        const initialSource = source();

        fixture.componentRef.setInput('spatialReference', new SpatialReference('EPSG:3857'));
        await fixture.whenStable();
        expect(source()).toBe(initialSource);

        fixture.componentRef.setInput('spatialReference', new SpatialReference('EPSG:4326'));
        await fixture.whenStable();
        expect(source()).not.toBe(initialSource);
        expect(source().getProjection()?.getCode()).toBe('EPSG:4326');
    });

    it('reports its load state and stops loading once the queries of the layer are obsolete', async () => {
        const loadStates: Array<TileLoadState> = [];
        fixture.componentInstance.loadState.subscribe((state) => loadStates.push(state));

        const tile = source().getTile(0, 0, 0, 1, getProjection('EPSG:3857')!) as ImageTile;
        tile.load();
        await vi.waitFor(() => expect(tileRequests).toHaveLength(1));
        expect(loadStates).toContain('loading');

        queryAborts.forEach((controller) => controller.abort('time changed'));
        await vi.waitFor(() => expect(tileRequests[0].aborted).toBe(true));
        await vi.waitFor(() => expect(loadStates.at(-1)).not.toBe('loading'));
    });
});
