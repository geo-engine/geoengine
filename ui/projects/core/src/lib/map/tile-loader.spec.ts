// @vitest-environment jsdom

import {containsExtent} from 'ol/extent';
import ImageTile from 'ol/ImageTile';
import {FrameState} from 'ol/Map';
import {get as getProjection, transformExtent} from 'ol/proj';
import TileWMS from 'ol/source/TileWMS';
import Tile from 'ol/Tile';
import TileGrid from 'ol/tilegrid/TileGrid';
import TileQueue, {getTilePriority} from 'ol/TileQueue';
import TileState from 'ol/TileState';
import View from 'ol/View';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {GeoEngineError, olExtentToTuple} from '@geoengine/common';
import {AbortableTileLayer} from './abortable-tile-layer';
import {TileDiagnostic, TileFrame, TileInView, TileLoadState, TileLoader, currentViewport, tileExtentInViewProjection} from './tile-loader';

/** Exposes the renderer's protected tile lookup so tests can exercise its real caches without drawing a map. */
interface TileRendererAccess {
    getOrCreateTile(z: number, x: number, y: number, frameState: FrameState): Tile;
}

interface FakeTile {
    tile: ImageTile;
    setState: ReturnType<typeof vi.fn>;
    /** Stands in for `ImageTile.load`, which OpenLayers uses to re-request a tile. */
    load: ReturnType<typeof vi.fn>;
}

const makeTile = (image: HTMLImageElement | null = document.createElement('img'), tileCoord: number[] = [0, 0, 0]): FakeTile => {
    // The loader reads the tile state to tell a retry from a fresh request and to skip released
    // tiles, so the double has to keep track of it like OpenLayers does.
    let state: number = TileState.LOADING;
    const setState = vi.fn((next: number) => {
        if (state !== TileState.EMPTY) {
            state = next;
        }
    });
    const load = vi.fn();
    return {
        tile: {
            getTileCoord: () => tileCoord,
            getKey: () => tileCoord.join('/'),
            getImage: () => image,
            getState: () => state,
            setState,
            load,
        } as unknown as ImageTile,
        setState,
        load,
    };
};

/** Never resolves and rejects as soon as its request is aborted. Records the signals of all aborted requests. */
const hangingRequest = (signals: AbortSignal[], init: RequestInit): Promise<unknown> => {
    signals.push(init.signal!);
    return new Promise((_resolve, reject) =>
        init.signal!.addEventListener('abort', () => reject(new DOMException('Aborted', 'AbortError'))),
    );
};

const stubHangingFetch = (signals: AbortSignal[]): void => {
    vi.stubGlobal(
        'fetch',
        vi.fn((_url: string, init: RequestInit) => hangingRequest(signals, init)),
    );
};

const authHeaders = {Authorization: 'Bearer token'};

/** Makes the requests of tiles obsolete like a layer does: the queries after an abort get a new signal */
class Obsolescence {
    private controller = new AbortController();

    readonly signal = (): AbortSignal => this.controller.signal;

    abort(reason: string): void {
        this.controller.abort(reason);
        this.controller = new AbortController();
    }
}

/**
 * A stand-in for `Blob`, so that the tests do not depend on how a browser schedules its reads.
 * The real `Blob.text()` settles on the event loop in Chromium but on a microtask in jsdom, which
 * makes assertions that follow `advanceTimersByTimeAsync` pass in one and fail in the other.
 */
const mockBlob = (content: string, type: string): Blob =>
    ({type, size: content.length, text: (): Promise<string> => Promise.resolve(content)}) as unknown as Blob;

/** The parts of a `Response` the tile loader reads. */
interface MockResponse {
    readonly ok: boolean;
    readonly status: number;
    readonly blob: () => Promise<Blob>;
}

const imageResponse: MockResponse = {
    ok: true,
    status: 200,
    blob: (): Promise<Blob> => Promise.resolve(mockBlob('image', 'image/png')),
};

const unavailableResponse: MockResponse = {
    ok: false,
    status: 503,
    blob: (): Promise<Blob> => Promise.resolve(mockBlob('', '')),
};

/** The problem details body of the backend */
const problemDetails = (status: number, code: string, detail: string, retryable: boolean, requestId = 'request-1'): string =>
    JSON.stringify({
        type: `https://geoengine.io/errors/#${code}`,
        title: code,
        status,
        detail,
        causes: ['the cause'],
        retryable,
        requestId,
    });

/**
 * A response that is no tile but problem details with HTTP 200, as WMS answers a failed request: the body has the status of the
 * error.
 */
const problemDocument = (status: number, code: string, detail: string, retryable: boolean, requestId?: string): MockResponse => ({
    ok: true,
    status: 200,
    blob: (): Promise<Blob> =>
        Promise.resolve(mockBlob(problemDetails(status, code, detail, retryable, requestId), 'application/problem+json')),
});

/** The problem details of a query that the server cancelled, which the backend never marks as retryable */
const queryCanceled = (): MockResponse => problemDocument(499, 'query-canceled', 'Query canceled', false);

/** An error response of the backend with problem details */
const problemResponse = (status: number, code: string, detail: string, retryable: boolean): MockResponse => ({
    ok: false,
    status,
    blob: (): Promise<Blob> => Promise.resolve(mockBlob(problemDetails(status, code, detail, retryable), 'application/problem+json')),
});

describe('TileLoader', () => {
    let revokeObjectUrl: ReturnType<typeof vi.spyOn>;

    beforeEach(() => {
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
        vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:tile');
        revokeObjectUrl = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => undefined);
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('keeps a paused reprojection out of the loading queue and loads it on resume', () => {
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);
        const source = new TileWMS({url: 'https://example.com/wms', params: {LAYERS: 'test'}, projection: 'EPSG:4326', wrapX: false});
        const layer = new AbortableTileLayer({source});
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onTileError: (tile): void => layer.invalidateAbortedTile(tile),
        });
        source.setTileLoadFunction(loader.load);
        const view = new View({center: [0, 0], zoom: 2});
        const frame = {viewState: view.getState(), pixelRatio: 1, wantedTiles: {}} as FrameState;
        frame.tileQueue = new TileQueue(
            (tile, key, center, resolution): number => getTilePriority(frame, tile, key, center, resolution),
            (): void => undefined,
        );
        const renderer = layer.getRenderer()!;
        renderer.prepareFrame(frame);
        try {
            layer.requestsPaused = true;
            renderer.enqueueTiles(frame, view.calculateExtent([256, 256]), 2, {}, 0);
            frame.tileQueue.reprioritize();
            frame.tileQueue.loadMoreTiles(16, 16);
            expect(fetch).not.toHaveBeenCalled();
            expect(frame.tileQueue.getTilesLoading()).toBe(0);

            layer.requestsPaused = false;
            renderer.enqueueTiles(frame, view.calculateExtent([256, 256]), 2, {}, 0);
            frame.tileQueue.reprioritize();
            frame.tileQueue.loadMoreTiles(16, 16);
            expect(signals.length).toBeGreaterThan(0);
        } finally {
            loader.abortAll();
            layer.dispose();
        }
    });

    it('fetches the tile with the authentication headers and frees the object URL after loading', async () => {
        const fetchMock = vi.fn().mockResolvedValue({ok: true, status: 200, blob: () => Promise.resolve(mockBlob('image', 'image/png'))});
        vi.stubGlobal('fetch', fetchMock);

        const image = document.createElement('img');
        const {tile, setState} = makeTile(image);
        new TileLoader({authHeaders: (): Record<string, string> => authHeaders}).load(tile, 'https://example.com/tile');

        await vi.waitFor(() => expect(image.src).toContain('blob:tile'));

        expect(fetchMock).toHaveBeenCalledWith('https://example.com/tile', {
            headers: authHeaders,
            signal: expect.any(AbortSignal) as AbortSignal,
        });
        expect(setState).not.toHaveBeenCalled();

        image.dispatchEvent(new Event('load'));
        expect(revokeObjectUrl).toHaveBeenCalledWith('blob:tile');
    });

    it('makes an aborted tile loadable again', async () => {
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);

        const image = document.createElement('img');
        const {tile, setState} = makeTile(image);
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        loader.load(tile, 'https://example.com/tile');

        loader.abortAll();

        await vi.waitFor(() => expect(setState).toHaveBeenCalledWith(TileState.IDLE));
        expect(signals[0].aborted).toBe(true);
        expect(setState).toHaveBeenCalledWith(TileState.ERROR);
        expect(image.src).toBe('');
    });

    it('cancels pending retries without disposing the loader', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);
        const {tile, load, setState} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        load.mockImplementation(() => loader.load(tile, 'https://example.com/tile'));
        loader.load(tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);

        loader.cancelPending('view is below minimum tile matrix index');
        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(setState).toHaveBeenCalledWith(TileState.IDLE);

        loader.load(tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(2);
        loader.abortAll();
    });

    it('settles a waiting retry when disabled and allows a fresh visit after enabling', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);
        const obsolescence = new AbortController().signal;
        const unsubscribe = vi.spyOn(obsolescence, 'removeEventListener');
        const onStateChange = vi.fn();
        const {tile, load} = makeTile();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: (): AbortSignal => obsolescence,
            onStateChange,
        });
        load.mockImplementation(() => loader.load(tile, 'https://example.com/tile'));
        loader.load(tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);
        expect(onStateChange).toHaveBeenLastCalledWith('loading');
        loader.setEnabled(false);
        expect(onStateChange).toHaveBeenLastCalledWith('idle');
        expect(unsubscribe).toHaveBeenCalledTimes(1);
        await vi.advanceTimersByTimeAsync(10000);
        // A stale queue entry must also remain loadable without starting another request.
        loader.load(tile, 'https://example.com/tile');
        expect(tile.getState()).toBe(TileState.IDLE);
        expect(fetchMock).toHaveBeenCalledTimes(1);
        loader.setEnabled(true);
        loader.load(tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(2);
        loader.abortAll();
    });

    it('settles a retry rejected by live visibility before a viewport update', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);
        let visible = true;
        const obsolescence = new AbortController().signal;
        const unsubscribe = vi.spyOn(obsolescence, 'removeEventListener');
        const onStateChange = vi.fn();
        const {tile, load} = makeTile();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            canLoad: (): boolean => visible,
            abortWhen: (): AbortSignal => obsolescence,
            onStateChange,
        });
        load.mockImplementation(() => loader.load(tile, 'https://example.com/tile'));
        loader.load(tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);
        visible = false;
        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(tile.getState()).toBe(TileState.IDLE);
        expect(onStateChange).toHaveBeenLastCalledWith('idle');
        expect(unsubscribe).toHaveBeenCalledTimes(1);
        loader.abortAll();
    });

    it('retries a transient failure after a delay that grows with every attempt', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({ok: false, status: 503, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const {tile, setState, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        // OpenLayers re-requests a tile through `load`, which a retry does on its own
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(setState).toHaveBeenCalledWith(TileState.ERROR);

        // no request before the first delay elapsed
        await vi.advanceTimersByTimeAsync(999);
        expect(fetchMock).toHaveBeenCalledTimes(1);

        await vi.advanceTimersByTimeAsync(1);
        expect(fetchMock).toHaveBeenCalledTimes(2);

        // the second failure waits twice as long
        await vi.advanceTimersByTimeAsync(1999);
        expect(fetchMock).toHaveBeenCalledTimes(2);

        await vi.advanceTimersByTimeAsync(1);
        expect(fetchMock).toHaveBeenCalledTimes(3);
    });

    it('leaves a tile without content empty, without an error or another request', async () => {
        const fetchMock = vi.fn().mockResolvedValue({ok: true, status: 204, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);
        const onStateChange = vi.fn();
        const onError = vi.fn();

        const image = document.createElement('img');
        const {tile, setState} = makeTile(image);
        new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onStateChange, onError}).load(
            tile,
            'https://example.com/tile',
        );

        await vi.waitFor(() => expect(setState).toHaveBeenCalledWith(TileState.EMPTY));
        await vi.waitFor(() => expect(onStateChange).toHaveBeenLastCalledWith('idle'));
        expect(image.src).toBe('');
        expect(onError).not.toHaveBeenCalled();
        expect(fetchMock).toHaveBeenCalledTimes(1);
    });

    it('does not retry a request that is rejected as broken', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({ok: false, status: 404, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const {tile, setState, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(setState).toHaveBeenCalledWith(TileState.ERROR);

        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(1);
    });

    it('gives up on a tile that keeps failing transiently', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({ok: false, status: 503, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);

        const states: TileLoadState[] = [];
        const url = 'https://example.com/tile';
        const {tile, setState, load} = makeTile();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onStateChange: (state): void => {
                states.push(state);
            },
        });
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        // a tile waiting for its retry keeps the layer loading instead of flickering to idle
        expect(states).toEqual(['loading']);

        await vi.advanceTimersByTimeAsync(1000);
        expect(states).toEqual(['loading']);

        await vi.advanceTimersByTimeAsync(2000);

        // the last attempt is final, so the tile is not left in a loadable state
        expect(states).toEqual(['loading', 'error']);
        expect(setState).toHaveBeenLastCalledWith(TileState.ERROR);
        expect(fetchMock).toHaveBeenCalledTimes(3);

        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(3);
    });

    it('forgets the failed attempts of a tile that loads again', async () => {
        vi.useFakeTimers();
        const fetchMock = vi
            .fn()
            .mockResolvedValueOnce(unavailableResponse)
            .mockResolvedValueOnce(unavailableResponse)
            .mockResolvedValueOnce(imageResponse)
            .mockResolvedValueOnce(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const element = document.createElement('img');
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile(element);
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        await vi.advanceTimersByTimeAsync(1000);
        await vi.advanceTimersByTimeAsync(2000);
        expect(fetchMock).toHaveBeenCalledTimes(3);
        expect(element.src).toContain('blob:tile');

        // the budget is fresh again, so a later failure is retried instead of being final
        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(4);

        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(5);
    });

    it('starts a fresh attempt budget when a tile is requested again after an abort', async () => {
        vi.useFakeTimers();
        const signals: AbortSignal[] = [];
        const fetchMock = vi
            .fn()
            .mockResolvedValueOnce(unavailableResponse)
            .mockImplementationOnce((_url: string, init: RequestInit) => hangingRequest(signals, init))
            .mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const obsolete = new Obsolescence();
        const {tile, load} = makeTile();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
        });
        load.mockImplementation(() => loader.load(tile, url));

        // fail once, then have the retry aborted while it is in flight
        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(2);
        obsolete.abort('resolution changed');
        expect(signals[0].aborted).toBe(true);
        await vi.advanceTimersByTimeAsync(0);

        // the abort is not a failure of this visit, so the old failures are not carried over
        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(3);

        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(4);
    });

    it('reports a failure only once the tile is given up on', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValueOnce(queryCanceled()).mockResolvedValueOnce(imageResponse);
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(2);

        // the retry fixed the tile, so the user never sees an error that went away on its own
        expect(onError).not.toHaveBeenCalled();
    });

    it('does not retry after it is aborted', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({ok: false, status: 503, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(1);

        loader.abortAll();
        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(1);
    });

    it('does not retry a tile that became obsolete while it waited for its retry', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const obsolete = new Obsolescence();
        const {tile, load} = makeTile();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
        });
        load.mockImplementation(() => loader.load(tile, url));

        // the first attempt fails transiently, so the retry is now waiting
        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(1);

        // the tile leaves the viewport while it waits, and the retry is given up on
        obsolete.abort('tile extent left the viewport');
        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(1);
    });

    it('makes a real tile loadable again when its pending retry becomes obsolete', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const obsolete = new Obsolescence();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
        });
        const tile = new ImageTile([0, 0, 0], TileState.IDLE, 'https://example.com/tile', {}, loader.load);

        tile.load();
        await vi.advanceTimersByTimeAsync(0);
        expect(tile.getState()).toBe(TileState.ERROR);

        obsolete.abort('tile extent left the viewport');
        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(1);

        // OpenLayers only queues IDLE tiles when the user returns to this part of the map.
        expect(tile.getState()).toBe(TileState.IDLE);
    });

    it('releases its obsolescence watch when a retry tile is evicted', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const obsolescence = new AbortController().signal;
        const watch = vi.spyOn(obsolescence, 'addEventListener');
        const unwatch = vi.spyOn(obsolescence, 'removeEventListener');
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: (): AbortSignal => obsolescence,
        });
        const tile = new ImageTile([0, 0, 0], TileState.IDLE, 'https://example.com/tile', {}, loader.load);
        tile.load();
        await vi.advanceTimersByTimeAsync(0);
        expect(tile.getState()).toBe(TileState.ERROR);
        expect(watch).toHaveBeenCalledOnce();
        expect(unwatch).not.toHaveBeenCalled();

        tile.release();
        await vi.advanceTimersByTimeAsync(1000);

        expect(fetchMock).toHaveBeenCalledOnce();
        expect(unwatch).toHaveBeenCalledOnce();
        loader.abortAll();
    });

    it.each([200, 503])('does not revive a cancelled request while parsing a %s exception', async (status) => {
        vi.useFakeTimers();
        let finish!: (body: string) => void;
        const text = new Promise<string>((resolve) => {
            finish = resolve;
        });
        const readText = vi.fn().mockReturnValue(text);
        const fetchMock = vi.fn().mockResolvedValue({
            ok: status === 200,
            status,
            blob: (): Promise<Blob> => Promise.resolve({type: 'application/json', text: readText} as unknown as Blob),
        });
        vi.stubGlobal('fetch', fetchMock);

        const obsolete = new Obsolescence();
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
        });
        const tile = new ImageTile([0, 0, 0], TileState.IDLE, 'https://example.com/tile', {}, loader.load);
        tile.load();
        await vi.advanceTimersByTimeAsync(0);
        expect(readText).toHaveBeenCalledOnce();

        obsolete.abort('resolution changed');
        finish(problemDetails(499, 'query-canceled', 'Query canceled', false));
        await vi.advanceTimersByTimeAsync(10000);

        expect(fetchMock).toHaveBeenCalledOnce();
        expect(tile.getState()).toBe(TileState.IDLE);
        loader.abortAll();
    });

    it('recovers a reprojection cached during backoff after its source tiles successfully retry', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
        vi.stubGlobal('fetch', fetchMock);

        const source = new TileWMS({url: 'https://example.com/wms', params: {LAYERS: 'test'}, projection: 'EPSG:3857', wrapX: false});
        const layer = new AbortableTileLayer({source});
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onTileError: (tile): void => layer.invalidateAbortedTile(tile),
        });
        source.setTileLoadFunction(loader.load);

        const renderer = layer.getRenderer()!;
        // Tile lookup and prepareFrame only read the projection and pixel ratio from the frame.
        const frameState = {viewState: {projection: getProjection('EPSG:4326')!}, pixelRatio: 1} as FrameState;
        renderer.prepareFrame(frameState);
        const displayTile = (): Tile => (renderer as unknown as TileRendererAccess).getOrCreateTile(1, 1, 0, frameState);

        try {
            displayTile().load();
            await vi.advanceTimersByTimeAsync(0);
            expect(renderer.getTileCache().getCount()).toBe(0);

            // The next frame runs before the one-second retry delay has elapsed.
            const cachedDuringBackoff = displayTile();
            cachedDuringBackoff.load();
            await vi.advanceTimersByTimeAsync(0);
            expect(cachedDuringBackoff.getState()).toBe(TileState.ERROR);

            const sourceTiles: Array<ImageTile> = [];
            renderer.getSourceTileCache().forEach((tile: Tile | null) => {
                if (tile instanceof ImageTile) {
                    sourceTiles.push(tile);
                }
            });
            expect(sourceTiles.length).toBeGreaterThan(0);
            expect(fetchMock).toHaveBeenCalledTimes(sourceTiles.length);

            fetchMock.mockResolvedValue(imageResponse);
            await vi.advanceTimersByTimeAsync(1000);
            expect(fetchMock).toHaveBeenCalledTimes(2 * sourceTiles.length);

            // jsdom does not decode images; deliver the browser's load event to the real ImageTiles.
            // Reprojection source tiles render to a canvas in a real browser and settle on their own.
            for (const tile of sourceTiles) {
                const image = tile.getImage();
                if (!(image instanceof HTMLImageElement)) {
                    continue;
                }
                expect(tile.getState()).toBe(TileState.LOADING);
                expect(image.src).toContain('blob:tile');
                Object.defineProperties(image, {naturalWidth: {value: 256}, naturalHeight: {value: 256}});
                image.dispatchEvent(new Event('load'));
                expect(tile.getState()).toBe(TileState.LOADED);
            }

            // The renderer must return a recovered or loadable reprojection, rather than the cached failure.
            expect(displayTile().getState()).not.toBe(TileState.ERROR);
        } finally {
            loader.abortAll();
            layer.dispose();
        }
    });

    it('makes an aborted geographic reprojection loadable again when the source grid crosses the poles', async () => {
        vi.useFakeTimers();
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);

        const obsolete = new Obsolescence();
        const source = new TileWMS({url: 'https://example.com/wms', params: {LAYERS: 'test'}, projection: 'EPSG:4326', wrapX: false});
        const layer = new AbortableTileLayer({source});
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
            onTileError: (tile): void => layer.invalidateAbortedTile(tile),
        });
        source.setTileLoadFunction(loader.load);

        const renderer = layer.getRenderer()!;
        const frameState = {viewState: {projection: getProjection('EPSG:3857')!}, pixelRatio: 1} as FrameState;
        renderer.prepareFrame(frameState);
        const displayTile = (): Tile => (renderer as unknown as TileRendererAccess).getOrCreateTile(0, 0, 0, frameState);

        try {
            // The standard zoom-zero geographic grid extends below the valid latitude range.
            const sourceGrid = source.getTileGridForProjection(source.getProjection()!);
            expect(sourceGrid.getTileCoordExtent([0, 0, 0])).toEqual([-180, -270, 180, 90]);
            displayTile().load();
            expect(signals.length).toBeGreaterThan(0);

            obsolete.abort('resolution changed');
            await vi.advanceTimersByTimeAsync(0);
            expect(signals.every((signal) => signal.aborted)).toBe(true);
            renderer.getSourceTileCache().forEach((tile: Tile | null) => expect(tile?.getState()).toBe(TileState.IDLE));

            // The source is ready to load again, so its display tile must also be queueable.
            expect(displayTile().getState()).toBe(TileState.IDLE);
        } finally {
            loader.abortAll();
            layer.dispose();
        }
    });

    it('tells the caller about an aborted tile before the tile goes into ERROR', async () => {
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);

        const calls: string[] = [];
        const {tile, setState} = makeTile();
        setState.mockImplementation((state: number) => calls.push(`state:${state}`));
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onTileError: (): void => {
                calls.push('onTileError');
            },
        });
        loader.load(tile, 'https://example.com/tile');
        loader.abortAll();

        await vi.waitFor(() => expect(calls).toContain('onTileError'));
        // The hook must come first: a parent reprojection reacts to the state change synchronously.
        expect(calls[0]).toBe('onTileError');
        expect(calls).toContain(`state:${TileState.ERROR}`);
    });

    it('tells the caller about a tile that failed, not just one that was aborted', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({ok: false, status: 404, blob: () => Promise.resolve(mockBlob('', ''))});
        vi.stubGlobal('fetch', fetchMock);

        const onTileError = vi.fn();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onTileError});
        loader.load(makeTile().tile, 'https://example.com/tile');
        await vi.advanceTimersByTimeAsync(0);

        expect(onTileError).toHaveBeenCalled();
    });

    it('retries a problem that the backend marks as retryable', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(problemDocument(502, 'stac-unreachable', 'The STAC API is unreachable', true));
        vi.stubGlobal('fetch', fetchMock);

        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        expect(fetchMock).toHaveBeenCalledTimes(1);

        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(2);
    });

    it.each([
        ['a WMS exception with HTTP status 200', queryCanceled()],
        ['an error response with status 499', problemResponse(499, 'query-canceled', 'Query canceled', false)],
    ])('retries a query that the server cancelled, although it is not retryable, as %s', async (_, response) => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(response);
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(10000);

        // the attempts are limited, and only the last failure reaches the user
        expect(fetchMock).toHaveBeenCalledTimes(3);
        expect(onError).toHaveBeenCalledOnce();
    });

    it('marks a response that is not an image as tile error', async () => {
        vi.useFakeTimers();
        // a problem that is not retryable is not worth another try
        const fetchMock = vi.fn().mockResolvedValue(problemDocument(400, 'invalid-channel', 'requested channel: 7', false));
        vi.stubGlobal('fetch', fetchMock);

        const states: TileLoadState[] = [];
        const image = document.createElement('img');
        const url = 'https://example.com/tile';
        const {tile, setState, load} = makeTile(image);
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onStateChange: (state): void => {
                states.push(state);
            },
        });
        load.mockImplementation(() => loader.load(tile, url));
        loader.load(tile, url);

        await vi.advanceTimersByTimeAsync(10000);
        expect(states).toEqual(['loading', 'error']);
        expect(setState).toHaveBeenLastCalledWith(TileState.ERROR);
        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(image.src).toBe('');
    });

    it('reports the message of a problem once, not once per tile', async () => {
        let requests = 0;
        const fetchMock = vi.fn().mockImplementation(() => {
            requests += 1;
            // every request has its own id, which must not make the same problem a new one
            return Promise.resolve(problemDocument(404, 'unknown-processing-graph', 'no such workflow', false, `request-${requests}`));
        });
        vi.stubGlobal('fetch', fetchMock);

        const messages: string[] = [];
        const requestIds: Array<string | undefined> = [];
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onError: (message, error): void => {
                messages.push(message);
                requestIds.push(error.requestId);
            },
        });

        loader.load(makeTile().tile, 'https://example.com/1');
        loader.load(makeTile().tile, 'https://example.com/2');
        await vi.waitFor(() => expect(messages).toEqual(['no such workflow: the cause']));
        // the error that is shown is the first one of its kind, whose request id is offered
        expect(requestIds).toEqual(['request-1']);

        // a tile that loads again makes the next error visible again
        vi.stubGlobal(
            'fetch',
            vi.fn().mockResolvedValue({ok: true, status: 200, blob: () => Promise.resolve(mockBlob('image', 'image/png'))}),
        );
        loader.load(makeTile().tile, 'https://example.com/3');
        vi.stubGlobal('fetch', fetchMock);
        loader.load(makeTile().tile, 'https://example.com/4');
        await vi.waitFor(() => expect(messages).toEqual(['no such workflow: the cause', 'no such workflow: the cause']));
        expect(requestIds).toEqual(['request-1', 'request-3']);
    });

    it('retries a server error that is not retryable up to the budget and then reports it once per problem', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(problemResponse(500, 'internal', 'An internal error occurred.', false));
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        // two tiles fail with the same problem, which reaches the user only once
        for (const url of ['https://example.com/1', 'https://example.com/2']) {
            const {tile, load} = makeTile();
            load.mockImplementation(() => loader.load(tile, url));
            loader.load(tile, url);
        }

        await vi.advanceTimersByTimeAsync(2999);
        expect(fetchMock).toHaveBeenCalledTimes(4);
        // a failure that a retry may still fix is not reported yet
        expect(onError).not.toHaveBeenCalled();

        await vi.advanceTimersByTimeAsync(10000);
        expect(fetchMock).toHaveBeenCalledTimes(2 * 3);
        // the request id is reportable, which is what offers the action to copy it
        expect(onError).toHaveBeenCalledExactlyOnceWith(
            'An internal error occurred.: the cause',
            expect.objectContaining({requestId: 'request-1', reportableRequestId: 'request-1'}),
        );
    });

    it('does not retry a client error that is not retryable', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(problemResponse(400, 'invalid-channel', 'requested channel: 7', false));
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(10000);

        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(onError).toHaveBeenCalledExactlyOnceWith(
            'requested channel: 7: the cause',
            expect.objectContaining({status: 400, reportableRequestId: undefined}),
        );
    });

    it('offers the request id of a WMS exception with HTTP status 200 by the status of its problem', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue(problemDocument(500, 'internal', 'An internal error occurred.', false));
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(10000);

        // the status of the problem makes it a server error, which is retried although the response has status 200
        expect(fetchMock).toHaveBeenCalledTimes(3);
        expect(onError).toHaveBeenCalledExactlyOnceWith(
            'An internal error occurred.: the cause',
            expect.objectContaining({status: 500, requestId: 'request-1', reportableRequestId: 'request-1'}),
        );
    });

    it('retries a response without problem details by its status and reports it without its body', async () => {
        vi.useFakeTimers();
        const fetchMock = vi.fn().mockResolvedValue({
            ok: false,
            status: 502,
            statusText: 'Bad Gateway',
            blob: () => Promise.resolve(mockBlob('<html>proxy</html>', 'text/html')),
        });
        vi.stubGlobal('fetch', fetchMock);

        const onError = vi.fn();
        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});
        load.mockImplementation(() => loader.load(tile, url));

        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(10000);

        expect(fetchMock).toHaveBeenCalledTimes(3);
        expect(onError).toHaveBeenCalledExactlyOnceWith('The server answered with an unexpected response', expect.any(GeoEngineError));
    });

    it('does not request tiles once it is aborted', () => {
        const fetchMock = vi.fn();
        vi.stubGlobal('fetch', fetchMock);
        const controller = new AbortController();

        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, signal: controller.signal});
        loader.load(makeTile().tile, 'https://example.com/before');
        controller.abort();
        loader.load(makeTile().tile, 'https://example.com/after');

        expect(fetchMock).toHaveBeenCalledTimes(1);
    });

    it('cancels requests once the query of a tile is obsolete', () => {
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);
        const obsolete = new Obsolescence();

        new TileLoader({authHeaders: (): Record<string, string> => authHeaders, abortWhen: obsolete.signal}).load(
            makeTile().tile,
            'https://example.com/tile',
        );

        expect(signals[0].aborted).toBe(false);
        obsolete.abort('resolution changed');
        expect(signals[0].aborted).toBe(true);
    });

    it('gives up on a tile whose query is obsolete before its request starts', () => {
        const signals: AbortSignal[] = [];
        stubHangingFetch(signals);
        const onDiagnostic = vi.fn<(diagnostic: TileDiagnostic) => void>();
        const obsolescence = AbortSignal.abort('resolution changed');

        new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: (): AbortSignal => obsolescence,
            onDiagnostic,
        }).load(makeTile().tile, 'https://example.com/tile');

        expect(signals.every((signal) => signal.aborted)).toBe(true);
        expect(onDiagnostic).toHaveBeenCalledWith({event: 'aborted', tile: '0/0/0', reason: 'resolution changed'});
    });

    it('stops watching the query of a tile once the tile is loaded', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(imageResponse));
        const onDiagnostic = vi.fn<(diagnostic: TileDiagnostic) => void>();
        const obsolete = new Obsolescence();
        const image = document.createElement('img');

        new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            abortWhen: obsolete.signal,
            onDiagnostic,
        }).load(makeTile(image).tile, 'https://example.com/tile');
        await vi.waitFor(() => expect(image.src).toContain('blob:tile'));
        image.dispatchEvent(new Event('load'));

        obsolete.abort('resolution changed');

        expect(onDiagnostic).not.toHaveBeenCalledWith(expect.objectContaining({event: 'aborted'}));
    });

    it('watches the query of a tile only once across its retries', async () => {
        vi.useFakeTimers();
        const signals: AbortSignal[] = [];
        const fetchMock = vi
            .fn()
            .mockResolvedValueOnce(unavailableResponse)
            .mockImplementation((_url: string, init: RequestInit) => hangingRequest(signals, init));
        vi.stubGlobal('fetch', fetchMock);
        const onDiagnostic = vi.fn<(diagnostic: TileDiagnostic) => void>();
        const obsolete = new Obsolescence();

        const url = 'https://example.com/tile';
        const {tile, load} = makeTile();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, abortWhen: obsolete.signal, onDiagnostic});
        load.mockImplementation(() => loader.load(tile, url));

        // fail once, so that the retry watches the same query again
        loader.load(tile, url);
        await vi.advanceTimersByTimeAsync(0);
        await vi.advanceTimersByTimeAsync(1000);
        expect(fetchMock).toHaveBeenCalledTimes(2);

        obsolete.abort('resolution changed');

        expect(signals[0].aborted).toBe(true);
        expect(onDiagnostic.mock.calls.filter(([diagnostic]) => diagnostic.event === 'aborted')).toHaveLength(1);
    });

    it('reports the aggregated state of all tiles', async () => {
        stubHangingFetch([]);

        const states: TileLoadState[] = [];
        const loader = new TileLoader({
            authHeaders: (): Record<string, string> => authHeaders,
            onStateChange: (state): void => {
                states.push(state);
            },
        });

        loader.load(makeTile().tile, 'https://example.com/1');
        loader.load(makeTile().tile, 'https://example.com/2');
        expect(states).toEqual(['loading']);

        loader.abortAll();
        await vi.waitFor(() => expect(states).toEqual(['loading', 'idle']));
    });

    it('aborts all pending requests and frees metadata URLs', async () => {
        const signals: AbortSignal[] = [];
        vi.stubGlobal(
            'fetch',
            vi.fn((url: string, init: RequestInit) => {
                if (url.endsWith('/tms')) {
                    return Promise.resolve({ok: true, status: 200, json: () => Promise.resolve({links: []})});
                }
                return hangingRequest(signals, init);
            }),
        );
        vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:metadata');

        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
        const jsonUrl = await loader.jsonUrl('https://example.com/tms', new AbortController().signal);
        loader.load(makeTile().tile, 'https://example.com/tile');
        loader.abortAll();

        expect(jsonUrl).toBe('blob:metadata');
        expect(signals[0].aborted).toBe(true);
        expect(revokeObjectUrl).toHaveBeenCalledWith('blob:metadata');
    });

    it('returns no metadata URL for a document that does not exist, without reporting an error', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ok: false, status: 404, blob: () => Promise.resolve(mockBlob('', ''))}));
        const onError = vi.fn();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});

        await expect(loader.jsonUrl('https://example.com/tms', new AbortController().signal)).resolves.toBeUndefined();
        expect(onError).not.toHaveBeenCalled();
    });

    it('reports and throws other failures of a metadata request', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ok: false, status: 500, blob: () => Promise.resolve(mockBlob('', ''))}));
        const onError = vi.fn();
        const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders, onError});

        await expect(loader.jsonUrl('https://example.com/tms', new AbortController().signal)).rejects.toThrow('500');
        expect(onError).toHaveBeenCalledOnce();
    });

    describe('cancelUnwanted', () => {
        /** A tile that is in view at `[0, 0, 10, 10]` and of the given zoom level. */
        const visibleTile = (zoom: number): FakeTile => makeTile(undefined, [zoom, 0, 0]);

        it('cancels the requests of tiles that left the viewport', async () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const {tile, setState} = makeTile();
            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10], zoom: 3}),
            });
            loader.load(tile, 'https://example.com/tile');

            loader.cancelUnwanted([100, 100, 200, 200], 3);

            await vi.waitFor(() => expect(signals[0].aborted).toBe(true));
            await vi.waitFor(() => expect(setState).toHaveBeenCalledWith(TileState.IDLE));
        });

        it('keeps the requests of tiles that are still in the viewport', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10], zoom: 3}),
            });
            loader.load(makeTile().tile, 'https://example.com/tile');

            loader.cancelUnwanted([0, 0, 100, 100], 3);
            loader.cancelUnwanted([-100, -100, 100, 100], undefined);

            expect(signals[0].aborted).toBe(false);
        });

        it('cancels the requests of tiles whose zoom level was zoomed in', async () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10], zoom: 1}),
            });
            loader.load(makeTile().tile, 'https://example.com/tile');

            loader.cancelUnwanted([0, 0, 100, 100], 2);

            await vi.waitFor(() => expect(signals[0].aborted).toBe(true));
        });

        it('keeps the requests of tiles of the current and the next zoom level', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (tile): TileInView => ({extent: [0, 0, 10, 10], zoom: tile.getTileCoord()[0]}),
            });
            loader.load(makeTile(undefined, [2, 0, 0]).tile, 'https://example.com/current');
            loader.load(makeTile(undefined, [3, 0, 0]).tile, 'https://example.com/next');

            loader.cancelUnwanted([0, 0, 100, 100], 2);

            expect(signals.map((signal) => signal.aborted)).toEqual([false, false]);
        });

        it('does not cancel by zoom level when the zoom levels cannot be compared', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10]}),
            });
            loader.load(makeTile().tile, 'https://example.com/tile');

            loader.cancelUnwanted([0, 0, 100, 100], 5);

            expect(signals[0].aborted).toBe(false);
        });

        it('does not cancel a tile whose extent is unknown', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({authHeaders: (): Record<string, string> => authHeaders});
            loader.load(makeTile().tile, 'https://example.com/tile');

            loader.cancelUnwanted([100, 100, 200, 200], 0);

            expect(signals[0].aborted).toBe(false);
        });

        it('keeps a tile whose extent cannot be placed in the viewport', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [Infinity, Infinity, -Infinity, -Infinity], zoom: 5}),
            });
            loader.load(makeTile().tile, 'https://example.com/tile');

            loader.cancelUnwanted([0, 0, 100, 100], 5);

            expect(signals[0].aborted).toBe(false);
        });

        it('gives up on a pending retry of a zoom level that was zoomed in', async () => {
            vi.useFakeTimers();
            const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
            vi.stubGlobal('fetch', fetchMock);

            const url = 'https://example.com/tile';
            const {tile, load, setState} = visibleTile(1);
            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10], zoom: 1}),
            });
            load.mockImplementation(() => loader.load(tile, url));

            // the first attempt fails transiently, so the retry is now waiting
            loader.load(tile, url);
            await vi.advanceTimersByTimeAsync(0);
            expect(fetchMock).toHaveBeenCalledTimes(1);

            loader.cancelUnwanted([0, 0, 100, 100], 2);

            expect(setState).toHaveBeenCalledWith(TileState.IDLE);
            await vi.advanceTimersByTimeAsync(10000);
            expect(load).not.toHaveBeenCalled();
            expect(fetchMock).toHaveBeenCalledTimes(1);
        });

        it('keeps a pending retry of the current zoom level', async () => {
            vi.useFakeTimers();
            const fetchMock = vi.fn().mockResolvedValue(unavailableResponse);
            vi.stubGlobal('fetch', fetchMock);

            const url = 'https://example.com/tile';
            const {tile, load} = visibleTile(2);
            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                tileExtentInView: (): TileInView => ({extent: [0, 0, 10, 10], zoom: 2}),
            });
            load.mockImplementation(() => loader.load(tile, url));

            loader.load(tile, url);
            await vi.advanceTimersByTimeAsync(0);

            loader.cancelUnwanted([0, 0, 100, 100], 2);

            // the retry is not given up on, so it goes on retrying until the attempt budget runs out
            await vi.advanceTimersByTimeAsync(10000);
            expect(fetchMock.mock.calls.length).toBeGreaterThan(1);
        });

        it('reports the condition a request was cancelled for', () => {
            const signals: AbortSignal[] = [];
            stubHangingFetch(signals);

            const onDiagnostic = vi.fn<(diagnostic: TileDiagnostic) => void>();
            const loader = new TileLoader({
                authHeaders: (): Record<string, string> => authHeaders,
                // the tile at x=0 is still in the viewport, the one at x=1 left it
                tileExtentInView: (tile): TileInView => ({
                    extent: tile.getTileCoord()[1] === 0 ? [0, 0, 10, 10] : [1000, 1000, 1010, 1010],
                    zoom: 1,
                }),
                onDiagnostic,
            });
            loader.load(makeTile(undefined, [1, 0, 0]).tile, 'https://example.com/zoomed');
            loader.load(makeTile(undefined, [1, 1, 0]).tile, 'https://example.com/panned');

            loader.cancelUnwanted([0, 0, 100, 100], 3);

            expect(onDiagnostic.mock.calls.map(([diagnostic]) => diagnostic.reason)).toEqual([
                'zoom level was zoomed in',
                'tile extent left the viewport',
            ]);
        });
    });
});

describe('tileExtentInViewProjection', () => {
    const tileGrid = new TileGrid({origin: [0, 256], resolutions: [1], tileSize: 256});
    const tile = {getTileCoord: () => [0, 0, 0]} as unknown as ImageTile;

    it('leaves the extent alone when the layer and the view share a projection', () => {
        const projection = getProjection('EPSG:3857')!;
        expect(tileExtentInViewProjection(tileGrid, tile, projection, projection)).toEqual([0, 0, 256, 256]);
    });

    it('moves the extent into the projection the viewport is in', () => {
        const source = getProjection('EPSG:3857')!;
        const view = getProjection('EPSG:4326')!;
        // reading the coordinate from the grid of the view projection would answer in metres
        // instead of degrees, which is what made the abort fire for tiles still on screen
        expect(tileExtentInViewProjection(tileGrid, tile, source, view)).toEqual(transformExtent([0, 0, 256, 256], source, view, 8));
    });

    it('clips a geographic tile that crosses the poles before transforming it', () => {
        const geographicGrid = new TileGrid({origin: [-180, 90], resolutions: [360 / 256], tileSize: 256});
        const geographicTile = {getTileCoord: () => [0, 0, 0]} as unknown as ImageTile;
        const source = getProjection('EPSG:4326')!;
        const view = getProjection('EPSG:3857')!;

        expect(geographicGrid.getTileCoordExtent([0, 0, 0])).toEqual([-180, -270, 180, 90]);
        const transformed = tileExtentInViewProjection(geographicGrid, geographicTile, source, view);
        expect(transformed.every(Number.isFinite)).toBe(true);
        expect(transformed[1]).toBeGreaterThan(-Infinity);
        expect(transformed[3]).toBeLessThan(Infinity);
    });
});

describe('currentViewport', () => {
    const size = [800, 600];
    /** A Web Mercator source with the default grid, and a view in its own projection. */
    const setup = (): {source: TileWMS; grid: TileGrid} => {
        const source = new TileWMS({
            url: 'https://example.com/wms',
            params: {LAYERS: 'test'},
            projection: 'EPSG:3857',
        });
        const grid = source.getTileGridForProjection(source.getProjection()!);
        return {source, grid};
    };

    /** Builds the frame data `currentViewport` reads from a real view. */
    const frameOf = (view: View): TileFrame => ({
        extent: view.calculateExtent(size),
        viewState: view.getState(),
    });

    it('reports the extent of the view', () => {
        const {source, grid} = setup();
        const view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 156543.03392804097});

        const {extent} = currentViewport(source, frameOf(view), grid);

        // the same extent the view measures itself with, not an approximation of it
        expect(extent).toEqual(olExtentToTuple(view.calculateExtent(size)));
        expect(extent[0]).toBeLessThan(-60000000);
    });

    it('reports the zoom level of the view instead of its resolution', () => {
        const {source, grid} = setup();
        const view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 156543.03392804097});

        expect(currentViewport(source, frameOf(view), grid).zoom).toBe(0);
    });

    it('keeps the zoom level while the view moves within it', () => {
        const {source, grid} = setup();
        // a pinch produces a long series of resolutions inside one zoom level, and cancelling on
        // every one of them would abort the tiles the frame is about to ask for
        const view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 156543.03392804097});
        const zoomAt = (factor: number): number | undefined => {
            view.setResolution(156543.03392804097 * factor);
            return currentViewport(source, frameOf(view), grid).zoom;
        };

        const withinOneLevel = [1, 0.95, 0.9, 0.85, 0.8].map(zoomAt);

        expect(withinOneLevel.every((zoom) => Number.isInteger(zoom))).toBe(true);
        expect(new Set(withinOneLevel).size).toBe(1);
        // OpenLevels splits a level at the arithmetic mean of two resolutions, so leaving one
        // needs a resolution below 0.75 of it. Without such a change nothing is ever cancelled.
        expect(zoomAt(0.7)).not.toBe(withinOneLevel[0]);
    });

    it('leaves the zoom level out when the tile coordinates belong to another grid', () => {
        const {source, grid} = setup();
        // a view in another projection gets a default grid, whose zoom levels are not the ones of
        // the tile coordinates, so comparing them would cancel tiles that are on screen
        const view = new View({projection: 'EPSG:4326', center: [0, 0], resolution: 1});

        expect(currentViewport(source, frameOf(view), grid).zoom).toBeUndefined();
        expect(containsExtent(currentViewport(source, frameOf(view), grid).extent, view.calculateExtent(size))).toBe(true);
    });

    it('keeps native source tiles beyond the viewport that complete a reprojected display tile', () => {
        const source = new TileWMS({projection: 'EPSG:4326', params: {LAYERS: 'test'}});
        const grid = source.getTileGridForProjection(source.getProjection()!);
        const frame: TileFrame = {
            extent: [1, 1, 10, 10],
            viewState: {resolution: 1222.99245256282, projection: getProjection('EPSG:3857')!},
        };
        const {extent, zoom} = currentViewport(source, frame, grid);

        // This source tile is outside the visible rectangle but intersects the display tile that
        // contains it. Cancelling it would leave that reprojection incomplete and cause a loop.
        const neededSourceTile = [20, 20, 30, 30];
        expect(containsExtent(frame.extent, neededSourceTile)).toBe(false);
        expect(containsExtent(extent, neededSourceTile)).toBe(true);
        expect(extent[2]).toBeCloseTo(313086.06785608194);
        expect(extent[3]).toBeCloseTo(313086.06785608194);
        expect(zoom).toBeUndefined();
    });

    it('reports the coarser zoom level during a zoom-out animation', () => {
        const {source, grid} = setup();
        // z1 → z0: OpenLayers pre-queues z0 tiles for the destination extent, and they must not
        // be cancelled while the gesture is still heading there
        const view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 78271.51696402048});
        view.animate({resolution: 156543.03392804097, duration: 100});

        expect(currentViewport(source, frameOf(view), grid).zoom).toBe(0);
    });

    it('widens the extent to cover the destination of an animation', () => {
        const {source, grid} = setup();
        const frame: TileFrame = {
            extent: [0, 0, 10, 10],
            nextExtent: [0, 0, 20, 20],
            viewState: {resolution: 1, projection: source.getProjection()!},
        };

        expect(currentViewport(source, frame, grid).extent).toEqual([0, 0, 20, 20]);
    });
});
