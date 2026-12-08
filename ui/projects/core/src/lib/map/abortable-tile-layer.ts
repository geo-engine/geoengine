import {intersects} from 'ol/extent';
import ImageTile from 'ol/ImageTile';
import TileLayer from 'ol/layer/Tile';
import type {FrameState} from 'ol/Map';
import {equivalent} from 'ol/proj';
import CanvasTileLayerRenderer from 'ol/renderer/canvas/TileLayer';
import ReprojTile from 'ol/reproj/Tile';
import TileSource from 'ol/source/Tile';
import type Tile from 'ol/Tile';
import {getUid} from 'ol/util';
import {Extent} from './map.service';
import {transformExtentBetweenProjections} from './tile-loader';

/** Keeps cancelled source tiles from leaving failed or incomplete reprojections in the display cache. */
class AbortableTileLayerRenderer<L extends TileLayer & {readonly paused: boolean}> extends CanvasTileLayerRenderer<L> {
    override enqueueTiles(frame: FrameState, extent: number[], z: number, tilesByZ: Record<number, Set<Tile>>, preload: number): void {
        super.enqueueTiles(frame, extent, z, tilesByZ, preload);
        const layer = this.getLayer();
        const source = layer.getRenderSource();
        if (layer.paused && source) {
            // Keep cached/fallback imagery drawable. The map's queue reprioritization drops
            // unwanted requests before they occupy shared loading slots.
            frame.wantedTiles[getUid(source)] = {};
        }
    }

    /**
     * Discards the reprojections that were built from the given source tile.
     *
     * A `ReprojTile` treats a source tile that turns `ERROR` as final: with no usable source left
     * it goes `ERROR` itself, and with only some of them left it reprojects what it has and caches
     * the partial result as `LOADED`. Neither is ever requested again, which is what leaves a hole
     * on screen. Removing the cached tile makes the next frame build a fresh reprojection.
     *
     * Only the display cache is touched, so the source tiles themselves stay cached and are not
     * re-requested. Does nothing when the source and the view share a projection, because then
     * OpenLayers uses plain image tiles that have no reprojection to discard.
     */
    invalidateAbortedTile(tile: ImageTile): void {
        const source = this.getLayer().getSource();
        const projection = this.renderedProjection;
        // `TileImage` and its subclasses (`OGCMapTile`, `TileWMS`) are the only sources that can
        // wrap tiles in a `ReprojTile`. Checking for the methods avoids importing the deprecated
        // `TileImage` class just for an `instanceof`.
        // TODO: on the next OL major bump, check whether `TileWMS`/`OGCMapTile` still use
        // `ReprojTile`. If they switch to the `DataTileSource` tree and no longer wrap, the
        // eviction below becomes a no-op and this whole file can go.
        if (!projection || !source || !('getTileGridForProjection' in source)) {
            return;
        }

        const sourceProjection = source.getProjection();
        if (!sourceProjection || equivalent(sourceProjection, projection)) {
            return;
        }

        const sourceGrid = source.getTileGridForProjection(sourceProjection);
        const extent = transformExtentBetweenProjections(
            sourceGrid.getTileCoordExtent(tile.tileCoord) as Extent,
            sourceProjection,
            projection,
        );
        const displayGrid = source.getTileGridForProjection(projection);

        // ReprojTile treats the transient ERROR during cancellation as final. Discard its
        // cached result before notifying the source tile's listeners, so the next frame
        // constructs a new reprojection. Keep other tiles and the source cache intact.
        const cache = this.getTileCache();
        const keys: string[] = [];
        cache.forEach((cachedTile, key) => {
            if (
                cachedTile instanceof ReprojTile &&
                cachedTile.key === tile.key &&
                intersects(extent, displayGrid.getTileCoordExtent(cachedTile.tileCoord))
            ) {
                keys.push(key);
            }
        });
        for (const key of keys) {
            // pop() also resets both ends of a one-entry OpenLayers cache.
            const removed = cache.getCount() === 1 ? cache.pop() : cache.remove(key);
            removed.dispose();
        }
    }
}

export class AbortableTileLayer<S extends TileSource> extends TileLayer<S> {
    /** Suppresses new imagery requests while preserving cached tiles for rendering. */
    requestsPaused = false;
    /** Also suppresses them while it returns true; read live, at every frame and request. */
    holdRequests?: () => boolean;

    /** Whether new requests wait, see `requestsPaused` and `holdRequests`. */
    get paused(): boolean {
        return this.requestsPaused || (this.holdRequests?.() ?? false);
    }

    override createRenderer(): CanvasTileLayerRenderer<this> {
        return new AbortableTileLayerRenderer(this, {cacheSize: this.getCacheSize()});
    }

    invalidateAbortedTile(tile: ImageTile): void {
        if (this.hasRenderer()) {
            (this.getRenderer() as AbortableTileLayerRenderer<this>).invalidateAbortedTile(tile);
            this.changed();
        }
    }
}
