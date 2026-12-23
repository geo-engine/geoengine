import type {NearestDirectionFunction} from 'ol/array';
import {createEmpty, extend, getIntersection, intersects as olIntersects, isEmpty} from 'ol/extent';
import ImageTile from 'ol/ImageTile';
import {equivalent, transformExtent, type Projection} from 'ol/proj';
import Tile from 'ol/Tile';
import TileGrid from 'ol/tilegrid/TileGrid';
import TileState from 'ol/TileState';
import {GeoEngineError, olExtentToTuple} from '@geoengine/common';
import {Extent} from './map.service';

export type TileLoadState = 'idle' | 'loading' | 'error';

/** How often a transient failure is retried before a tile is given up on. */
const MAX_TILE_ATTEMPTS = 3;

/** Delay before the first retry, multiplied by the attempt number. */
const RETRY_DELAY = 1000;

/** The client error statuses OpenLayers recommends retrying, for responses without problem details. */
const TRANSIENT_CLIENT_ERROR_STATUSES = new Set([408, 429]);

/** The lowest status of an error of the server or of an external service. */
const MIN_SERVER_ERROR_STATUS = 500;

/** The text of an error response without a message for the user, e.g., the HTML page of a proxy. */
const UNEXPECTED_RESPONSE_TEXT = 'The server answered with an unexpected response';

/**
 * Whether another request for a tile may succeed after the server answered with `exception` instead of the tile.
 *
 * The rule, within the bounded attempt budget of a tile:
 * - `retryable: true` and a cancelled query (499) are retried.
 * - An error of the server or of an external service (5xx, the status of the problem, which a WMS answers with HTTP status
 *   200) is retried even if it is not `retryable`: for a tile, `retryable: false` is final only below 500.
 *   The backend cannot tell a one-off failure, e.g., of the file system or of a GDAL worker, from a permanent one and marks
 *   such errors as not retryable, but a tile that is given up on after a one-off failure stays blank. A wasted retry only
 *   costs a request and a few seconds.
 * - Any other error is final, except a response without problem details whose status is one OpenLayers recommends retrying.
 *
 * The backend never marks a cancellation as retryable, since it cannot tell whether the caller cancelled it, and a retry
 * must not undo that. But a cancellation that reaches the loader was not its own, as an aborted request is never read: the
 * server gave up on the query by itself, e.g., at its request timeout or because it took the connection for closed. A new
 * request is a new query.
 */
function mayRetry(exception: GeoEngineError): boolean {
    const {status, retryable} = exception;
    if (retryable === true || exception.isCancelled) return true;
    if (status === undefined) return false;
    if (status >= MIN_SERVER_ERROR_STATUS) return true;
    return retryable === undefined && TRANSIENT_CLIENT_ERROR_STATUSES.has(status);
}

/** A request that did not produce a tile, and whether another attempt could still help. */
interface Failure {
    readonly transient: boolean;
    /** The error the server sent instead of a tile, if any. */
    readonly exception?: GeoEngineError;
}

/** The listener that gives up on the requests of a tile once its signal aborts */
interface ObsolescenceWatch {
    readonly signal: AbortSignal;
    readonly onObsolete: () => void;
}

/** A tile is done, waiting for its retry, or given up on. */
type LoadOutcome = 'ok' | 'retry' | 'failed';

/** The status of a tile without content, which OGC API Tiles allows for a tile without data */
const NO_CONTENT = 204;

/**
 * The two things that go wrong with a tile without any loader noticing.
 *
 * Both are emitted only when `onDiagnostic` is given. `aborted` says why a request was given up
 * on, which is the only way to tell a cancelled tile from a broken one. `decoded` reports the size
 * the browser actually decoded the image to, because OpenLayers turns an image that loads without
 * pixels into an `EMPTY` tile and never requests it again.
 */
export interface TileDiagnostic {
    readonly event: 'aborted' | 'decoded';
    readonly tile: string;
    /** For `aborted`, the condition that made the request obsolete. */
    readonly reason?: string;
    /** For `decoded`, the size of the decoded image. `0` means OpenLayers turns this into an `EMPTY` tile. */
    readonly naturalWidth?: number;
    readonly naturalHeight?: number;
    /** For `decoded`, the tile state after the image settled, see `TileState`. */
    readonly state?: number;
}

interface TileLoaderOptions {
    /** Checks live visibility before a queued request or retry starts, including during animations. */
    readonly canLoad?: () => boolean;

    /** Aborts all pending requests and frees all object URLs. Aborted when the source is replaced or the layer is destroyed. */
    readonly signal?: AbortSignal;

    /** Headers of every request, e.g. `{Authorization: 'Bearer …'}`. Read per request, so a new session applies to pending loads. */
    readonly authHeaders: () => Record<string, string>;

    /** Aborts, with the condition that made the tile obsolete as its reason, when a request should be given up on. */
    readonly abortWhen?: (tile: ImageTile) => AbortSignal;

    /**
     * Called before a tile is put into `ERROR` and before a retry or reset follows an error, so
     * dependent reprojections can be discarded. Must not change the tile state itself.
     */
    readonly onTileError?: (tile: ImageTile) => void;

    /** Emits the aggregated state of all tiles of this loader. */
    readonly onStateChange?: (state: TileLoadState) => void;

    /**
     * Emits the message of an exception document that the server answered instead of a tile, together with the error, e.g.,
     * to offer its request id.
     */
    readonly onError?: (message: string, error: GeoEngineError) => void;

    /** Reports the two failures a tile load can hide. Only for debugging, see {@link TileDiagnostic}. */
    readonly onDiagnostic?: (diagnostic: TileDiagnostic) => void;

    /**
     * The extent of a tile in the projection the viewport is in, and its zoom level if it can be
     * compared to the zoom level of the viewport. Only needed for {@link cancelUnwanted}.
     */
    readonly tileExtentInView?: (tile: ImageTile) => TileInView;
}

/**
 * Where a tile sits in the view, as far as {@link TileLoader.cancelUnwanted} can tell.
 *
 * `zoom` is the tile's zoom level in the grid its coordinates belong to. Whether that level is
 * comparable to the viewport's zoom is decided by {@link currentViewport}, which reports `undefined`
 * for the viewport zoom when the grids differ.
 */
export interface TileInView {
    readonly extent: Extent;
    readonly zoom?: number;
}

/**
 * The extent of a tile in map units. Used to determine whether a tile request is still of interest.
 */
export const tileExtent = (tileGrid: TileGrid, tile: ImageTile): Extent => tileGrid.getTileCoordExtent(tile.getTileCoord()) as Extent;

/**
 * Transforms an extent after clipping it to the source projection's valid domain. A geographic
 * tile grid can extend past the poles, and transforming those coordinates can produce invalid
 * bounds that cannot be used for viewport intersection tests.
 */
export const transformExtentBetweenProjections = (extent: Extent, sourceProjection: Projection, targetProjection: Projection): Extent => {
    const sourceExtent = sourceProjection.getExtent();
    if (!sourceExtent) {
        return transformExtent(extent, sourceProjection, targetProjection, 8) as Extent;
    }

    const clipped = getIntersection(extent, sourceExtent) as Extent;
    if (isEmpty(clipped)) {
        return createEmpty() as Extent;
    }
    return transformExtent(clipped, sourceProjection, targetProjection, 8) as Extent;
};

/**
 * The extent of a tile in the projection the viewport is in, which is what
 * {@link TileLoader.cancelUnwanted} compares against.
 *
 * The tile coordinate has to be read from the grid of the source projection. Asking for the grid of
 * the view projection silently hands out a default grid whenever the two differ, and the coordinate
 * means nothing in it: such an extent either aborts tiles that are still on screen or never aborts
 * tiles that left it.
 */
export const tileExtentInViewProjection = (
    tileGrid: TileGrid,
    tile: ImageTile,
    sourceProjection: Projection,
    viewProjection: Projection,
): Extent => {
    const extent = tileExtent(tileGrid, tile);
    return equivalent(sourceProjection, viewProjection)
        ? extent
        : transformExtentBetweenProjections(extent, sourceProjection, viewProjection);
};

/**
 * The members of an image tile source that the viewport computation reads. `ol/source/TileImage`
 * is deprecated and its replacement `ol/source/ImageTile` is a different class tree, so neither
 * type fits all actual sources (WMS, OGC); this duck type describes only the members they share.
 */
export interface TileImageLike {
    readonly zDirection?: number | NearestDirectionFunction;
    getTileGridForProjection(projection: Projection): TileGrid;
}

/**
 * The frame data the viewport computation reads, a subset of OpenLayers' `FrameState`.
 * Duck-typed so the `MapEvent`'s `frameState` passes without a cast.
 */
export interface TileFrame {
    extent: Array<number>;
    nextExtent?: Array<number> | undefined;
    viewState: {
        resolution: number;
        nextResolution?: number | undefined;
        projection: Projection;
    };
}

/**
 * The viewport as OpenLayers sees it in the frame it is about to queue the tiles of.
 *
 * `zoom` is `undefined` unless the grid OpenLayers measures the view resolution in is the grid the
 * tile coordinates belong to, which a reprojected source does not guarantee. It is a zoom level and
 * never a resolution, so a movement within one zoom level does not cancel anything. Reprojected
 * sources need the extent of complete display tiles, including their portions outside the viewport.
 *
 * While an animation runs, `nextExtent` and `nextResolution` describe the destination the frame is
 * heading to. The extent is widened to cover both, and the zoom threshold is the coarser of current
 * and target, so the tiles OpenLayers pre-queues for the next level of a zoom-out are never cancelled.
 */
export const currentViewport = (source: TileImageLike, frame: TileFrame, tileGrid: TileGrid): {extent: Extent; zoom?: number} => {
    const {viewState} = frame;
    const next = viewState.nextResolution;
    const threshold = next !== undefined && Number.isFinite(next) ? Math.max(viewState.resolution, next) : viewState.resolution;
    const viewGrid = source.getTileGridForProjection(viewState.projection);
    let wanted = frame.nextExtent ? extend([...frame.extent], frame.nextExtent) : frame.extent;
    if (viewGrid !== tileGrid) {
        // Reprojection needs source tiles for the whole display tile, including the part beyond
        // the viewport. Cancelling those edge tiles makes OpenLayers request them again forever.
        const zoom = viewGrid.getZForResolution(threshold, source.zDirection);
        const range = viewGrid.getTileRangeForExtentAndZ(wanted, zoom);
        wanted = extend(
            viewGrid.getTileCoordExtent([zoom, range.minX, range.minY]),
            viewGrid.getTileCoordExtent([zoom, range.maxX, range.maxY]),
        );
    }
    return {
        extent: olExtentToTuple(wanted),
        zoom: viewGrid === tileGrid ? viewGrid.getZForResolution(threshold, source.zDirection) : undefined,
    };
};

/**
 * Loads the tiles of an OpenLayers tile source with `fetch` and serves them as object URLs.
 *
 * OpenLayers would load tiles as plain `<img>` requests, which cannot carry an `Authorization`
 * header and cannot be cancelled. Cancelling frees the resources of the (potentially expensive)
 * backend query on the server, which is why requests are aborted whenever they become obsolete.
 *
 * A loader belongs to exactly one source instance. Create a new one whenever the source is
 * replaced and abort the previous one.
 */
export class TileLoader {
    /**
     * The requests in flight per tile, so that a single one can be given up on without touching the
     * others. OpenLayers never loads a tile twice at a time, so one entry per tile is enough.
     */
    private readonly inFlight = new Map<ImageTile, {tileInView?: TileInView; controller: AbortController}>();

    private readonly objectUrls = new Set<string>();

    /** Pending retry timers per tile, so that an obsolete loader does not request tiles anymore. */
    private readonly retries = new Map<ImageTile, ReturnType<typeof setTimeout>>();

    /**
     * The obsolescence watch of a tile, kept alive across the retries of one visit. Without it a
     * tile that leaves the viewport while it waits for its retry would still be requested.
     */
    private readonly obsolescenceWatches = new Map<ImageTile, ObsolescenceWatch>();

    /** Tiles with a request in flight or a retry waiting, which is what makes the loader `loading`. */
    private readonly outstanding = new Set<ImageTile>();

    /** Failed attempts per tile, so that a transient failure can be retried a few times. */
    private readonly attempts = new WeakMap<ImageTile, number>();

    private enabled = true;

    private failures = 0;
    private lastError?: string;

    constructor(private readonly options: TileLoaderOptions) {
        this.options.signal?.addEventListener('abort', () => this.abortAll());
    }

    /**
     * An OpenLayers `tileLoadFunction`. Fetches the tile and hands it to the tile as object URL,
     * as OpenLayers only renders what a tile has assigned to its image element.
     */
    readonly load = (olTile: Tile, src: string): void => {
        const tile = olTile as ImageTile;
        if (this.options.signal?.aborted) {
            // This loader is obsolete (the source was replaced or the layer destroyed), but
            // OpenLayers re-requests tiles that end up `IDLE`. Marking it `ERROR` stops that
            // instead of firing a request that nobody would ever abort.
            this.options.onTileError?.(tile);
            tile.setState(TileState.ERROR);
            return;
        }

        if (!this.enabled || this.options.canLoad?.() === false) {
            this.cancelRetry(tile);
            this.options.onTileError?.(tile);
            tile.setState(TileState.ERROR);
            tile.setState(TileState.IDLE);
            if (this.outstanding.has(tile)) this.settle(tile, false);
            return;
        }

        const controller = new AbortController();
        this.inFlight.set(tile, {tileInView: this.options.tileExtentInView?.(tile), controller});

        // A tile that is still counted as outstanding is the retry of a request that failed, so it
        // keeps the attempt budget of the request it follows. Any other call is a fresh visit and
        // gets a new budget.
        const retry = this.outstanding.has(tile);
        if (!retry) {
            this.attempts.delete(tile);
        }

        const wasIdle = this.outstanding.size === 0;
        this.outstanding.add(tile);
        if (wasIdle) {
            this.state('loading');
        }

        // The watch outlives the attempt it was created for, so that a tile which becomes obsolete
        // while it waits for its retry is not requested again. Each attempt replaces it, which also
        // keeps the handler pointed at the controller of the running request.
        const obsolescence = this.options.abortWhen?.(tile);
        if (obsolescence) {
            const onObsolete = (): void => {
                this.diagnostic({event: 'aborted', tile: tile.getKey(), reason: String(obsolescence.reason)});
                // A tile that waits for its retry is not in flight anymore, but it must still be
                // given up on: its request is over and nothing else would stop the retry.
                this.cancelRetry(tile);
                controller.abort();
            };
            this.unwatchObsolescence(tile);
            obsolescence.addEventListener('abort', onObsolete, {once: true});
            this.obsolescenceWatches.set(tile, {signal: obsolescence, onObsolete});
            if (obsolescence.aborted) {
                onObsolete();
            }
        }

        void this.request(tile, src, controller.signal).then((outcome) => {
            // a tile that was loaded again in the meantime owns its entry now, so it must not be removed
            if (this.inFlight.get(tile)?.controller === controller) {
                this.inFlight.delete(tile);
            }

            if (outcome !== 'retry') {
                this.settle(tile, outcome === 'failed');
            }
        });
    };

    /**
     * Fetches a JSON document and returns it as an object URL that can be read without
     * authentication headers, for sources that read their metadata themselves.
     * The URL is freed by {@link abortAll}.
     *
     * A document that does not exist (404) is `undefined` without an error message, so that the caller can fall back to
     * another one or report it. Any other failure is reported and thrown.
     */
    async jsonUrl(url: string, signal: AbortSignal, transform?: (metadata: unknown) => Promise<void>): Promise<string | undefined> {
        const response = await this.fetch(url, signal);
        if (response.status === 404) {
            return undefined;
        }
        if (!response.ok) {
            // There is no retry for metadata, so the failure is final from the start.
            this.reportError(await this.readException(response, await response.blob()));
            throw new Error(`Request failed with status ${response.status}: ${url}`);
        }

        const metadata = (await response.json()) as unknown;

        await transform?.(metadata);

        this.throwIfAborted(signal);

        const objectUrl = URL.createObjectURL(new Blob([JSON.stringify(metadata)], {type: 'application/json'}));
        this.objectUrls.add(objectUrl);
        return objectUrl;
    }

    /**
     * Aborts all pending requests and retries, and frees all object URLs of this loader.
     */
    abortAll(): void {
        for (const {controller} of this.inFlight.values()) {
            controller.abort();
        }
        this.inFlight.clear();

        for (const tile of [...this.obsolescenceWatches.keys()]) {
            this.unwatchObsolescence(tile);
        }

        for (const timer of this.retries.values()) {
            clearTimeout(timer);
        }
        // A tile that only waits for its retry is done without another request, and one whose
        // request was aborted is settled by that request. Both keep the loader from staying
        // `loading` forever.
        for (const tile of this.retries.keys()) {
            this.settle(tile, false);
        }
        this.retries.clear();

        for (const objectUrl of this.objectUrls) {
            URL.revokeObjectURL(objectUrl);
        }
        this.objectUrls.clear();
    }

    /**
     * Cancels the work of the tiles the viewport does not want anymore, so that an interaction does
     * not pay for queries nobody will look at. Call this once per rendered frame while loading.
     *
     * `viewportExtent` is the extent the frame wants to draw and `currentZoom` the coarsest zoom
     * level it needs, both in the projection of the viewport. `currentZoom` is `undefined` when it
     * cannot be compared to the zoom levels of the tiles, see {@link TileInView}.
     *
     * A tile is unwanted when it left the viewport or when the view zoomed past its zoom level.
     * Finer tiles survive zooming out and so do the tiles OpenLayers pre-queues for the next zoom
     * level of an animation, so a wanted tile is never cancelled because of a level it does not
     * belong to. An empty extent means the tile cannot be placed in the viewport, so it is kept.
     */
    cancelUnwanted(viewportExtent: Extent, currentZoom: number | undefined): void {
        for (const [tile, request] of this.inFlight) {
            const {extent, zoom} = request.tileInView ?? {};
            if (extent && !isEmpty(extent) && !olIntersects(extent, viewportExtent)) {
                this.cancel(tile, 'tile extent left the viewport');
            } else if (currentZoom !== undefined && zoom !== undefined && zoom < currentZoom) {
                this.cancel(tile, 'zoom level was zoomed in');
            }
        }
        // A tile that waits for its retry has no request left to abort, and its zoom level is the
        // only thing that can be told without the extent it was requested for.
        for (const tile of this.retries.keys()) {
            if (currentZoom !== undefined && tile.getTileCoord()[0] < currentZoom) {
                this.cancel(tile, 'zoom level was zoomed in');
            }
        }
    }

    /**
     * Suspends imagery while retaining loaded tiles and metadata. Also rejects tiles from an
     * earlier frame's queue, which may drain after OpenLayers stops rendering the layer.
     */
    setEnabled(enabled: boolean): void {
        this.enabled = enabled;
        if (!enabled) this.cancelPending('layer is outside its visibility or resolution restriction');
    }

    /** Cancels requests and retries while retaining loaded tiles and metadata URLs for reuse. */
    cancelPending(reason: string): void {
        for (const tile of this.outstanding) {
            this.cancel(tile, reason);
        }
    }

    /** Gives up on one tile, reporting the condition the way a request that became obsolete does. */
    private cancel(tile: ImageTile, reason: string): void {
        this.diagnostic({event: 'aborted', tile: tile.getKey(), reason});
        this.cancelRetry(tile);
        this.inFlight.get(tile)?.controller.abort();
    }

    private async request(tile: ImageTile, src: string, signal: AbortSignal): Promise<LoadOutcome> {
        try {
            const response = await this.fetch(src, signal);
            this.throwIfAborted(signal);
            if (!response.ok) {
                const blob = await response.blob();
                this.throwIfAborted(signal);
                const exception = await this.readException(response, blob);
                this.throwIfAborted(signal);
                return this.fail(tile, {transient: mayRetry(exception), exception});
            }

            if (response.status === NO_CONTENT) {
                // The tile has no content, e.g., because the layer lies outside of the area of use of
                // the map's projection. OpenLayers draws nothing for an `EMPTY` tile and does not
                // request it again.
                tile.setState(TileState.EMPTY);
                this.attempts.delete(tile);
                return 'ok';
            }

            const blob = await response.blob();
            this.throwIfAborted(signal);
            const result = await this.assignImage(tile, response, blob);
            this.throwIfAborted(signal);
            if (result !== 'ok') {
                return this.fail(tile, result);
            }

            this.attempts.delete(tile);
            return 'ok';
        } catch {
            if (signal.aborted) {
                // The request is obsolete, but the tile may be needed again. OpenLayers only
                // re-requests `IDLE` tiles and `setState` rejects `LOADING` to `IDLE`, so the
                // tile has to pass through `ERROR`.
                this.options.onTileError?.(tile);
                tile.setState(TileState.ERROR);
                tile.setState(TileState.IDLE);
                return 'ok';
            }

            // anything that is not a refused request is a problem of the connection
            return this.fail(tile, {transient: true});
        }
    }

    /** Turns an abort that raced with an asynchronous response read into the normal abort path. */
    private throwIfAborted(signal: AbortSignal): void {
        if (signal.aborted) {
            throw new DOMException('Aborted', 'AbortError');
        }
    }

    /**
     * Marks a tile as failed and returns what the caller should do next. OpenLayers never
     * re-requests `ERROR` tiles, so a transient failure is retried by this loader after a delay,
     * up to {@link MAX_TILE_ATTEMPTS} tries.
     */
    private fail(tile: ImageTile, failure: Failure): LoadOutcome {
        const attempts = (this.attempts.get(tile) ?? 0) + 1;
        this.attempts.set(tile, attempts);

        // Both an abort and a failure put a tile into `ERROR`, which is what makes a parent
        // reprojection give up on it, so both have to invalidate that reprojection.
        this.options.onTileError?.(tile);
        tile.setState(TileState.ERROR);

        // A tile that was released in the meantime is gone from the display, so there is nothing
        // to finish and nothing to count.
        if (tile.getState() === TileState.EMPTY) {
            return 'ok';
        }

        if (!failure.transient || attempts >= MAX_TILE_ATTEMPTS) {
            // Reporting only once the tile is given up on keeps a failure that a retry fixes from
            // reaching the user as an error that went away on its own.
            if (failure.exception) {
                this.reportError(failure.exception);
            }
            return 'failed';
        }

        // The tile stays in `ERROR` on purpose: OpenLayers re-requests `IDLE` tiles on the
        // very next frame, which would defeat the delay. A tile that left the viewport is
        // released as `EMPTY`, so its pending retry does nothing.
        const timer = setTimeout(() => {
            this.retries.delete(tile);
            if (tile.getState() !== TileState.ERROR) {
                this.settle(tile, false);
                return;
            }
            // A display reprojection can be recreated during backoff from the ERROR source tile.
            // Drop it again before starting the retry so it cannot remain cached after recovery.
            this.options.onTileError?.(tile);
            tile.load();
        }, attempts * RETRY_DELAY);
        this.retries.set(tile, timer);
        return 'retry';
    }

    /**
     * Drops a retry that is still waiting and finishes the tile. Used when the tile became
     * obsolete: the request is over and only the timer is left, so nothing else would settle it.
     */
    private cancelRetry(tile: ImageTile): void {
        const timer = this.retries.get(tile);
        if (timer === undefined) {
            return;
        }
        clearTimeout(timer);
        this.retries.delete(tile);
        // OpenLayers queues IDLE tiles again when they return to view. ERROR tiles are terminal,
        // so release this failed visit back to IDLE after cancelling its pending retry.
        if (tile.getState() === TileState.ERROR) {
            this.options.onTileError?.(tile);
            tile.setState(TileState.IDLE);
        }
        this.settle(tile, false);
    }

    /** Fetches with authentication headers. The body of a refused request is read by its caller. */
    private async fetch(url: string, signal: AbortSignal): Promise<Response> {
        return fetch(url, {headers: this.options.authHeaders(), signal});
    }

    /** Returns how the tile should be treated after it got the given blob. */
    private async assignImage(tile: ImageTile, response: Response, blob: Blob): Promise<'ok' | Failure> {
        const image = tile.getImage() as HTMLImageElement | null;
        if (!image) {
            // the tile was dropped from the cache while the request was in flight
            return 'ok';
        }

        if (!blob.type.startsWith('image/')) {
            // A successful response is not necessarily a tile, e.g., an exception document.
            const exception = await this.readException(response, blob);
            return {transient: mayRetry(exception), exception};
        }

        this.lastError = undefined;

        if (image.src.startsWith('blob:')) {
            URL.revokeObjectURL(image.src);
        }

        const objectUrl = URL.createObjectURL(blob);
        image.addEventListener('load', () => URL.revokeObjectURL(objectUrl), {once: true});
        image.addEventListener('error', () => URL.revokeObjectURL(objectUrl), {once: true});
        image.src = objectUrl;

        // A blob can be a valid image and still decode to nothing, which OpenLayers reports as
        // `EMPTY` and never requests again. Nothing above can see that, so it is watched here.
        if (this.options.onDiagnostic) {
            const decoded = (): void =>
                this.diagnostic({
                    event: 'decoded',
                    tile: tile.getKey(),
                    naturalWidth: image.naturalWidth,
                    naturalHeight: image.naturalHeight,
                    state: tile.getState() as number,
                });
            image.addEventListener('load', decoded, {once: true});
            image.addEventListener('error', decoded, {once: true});
        }

        return 'ok';
    }

    private state(state: TileLoadState): void {
        this.options.onStateChange?.(state);
    }

    /** Stops watching whether the requests of a tile are obsolete */
    private unwatchObsolescence(tile: ImageTile): void {
        const watch = this.obsolescenceWatches.get(tile);
        watch?.signal.removeEventListener('abort', watch.onObsolete);
        this.obsolescenceWatches.delete(tile);
    }

    /**
     * Records that a tile is done, counts a final failure, and reports the aggregate state once no
     * tile is left. A tile waiting for its retry is still outstanding, so the loader stays
     * `loading` across the backoff instead of flickering.
     */
    private settle(tile: ImageTile, failed: boolean): void {
        this.failures += failed ? 1 : 0;
        this.outstanding.delete(tile);
        this.unwatchObsolescence(tile);

        if (this.outstanding.size === 0) {
            const state = this.failures > 0 ? 'error' : 'idle';
            this.failures = 0;
            this.state(state);
        }
    }

    private diagnostic(diagnostic: TileDiagnostic): void {
        this.options.onDiagnostic?.(diagnostic);
    }

    /** Parses the error, usually problem details, that a server answered instead of a tile. */
    private async readException(response: Response, blob: Blob): Promise<GeoEngineError> {
        const {status, statusText} = response;
        return GeoEngineError.fromResponseBody(await blob.text(), {status, statusText});
    }

    /**
     * Surfaces the message of an error response, i.e., the problem details of the backend.
     * Repeating the same message for every failing tile would flood the user with
     * notifications, so it is reported once until a tile loads again.
     * The request id differs for every tile, so it is not part of the comparison; the error that is reported is the first
     * one of its kind, so its request id is the one to report.
     */
    private reportError(exception: GeoEngineError): void {
        const message = exception.toText(UNEXPECTED_RESPONSE_TEXT);
        const key = [exception.message, ...exception.causes].join(': ');
        if (key !== this.lastError) {
            this.lastError = key;
            this.options.onError?.(message, exception);
        }
    }
}
