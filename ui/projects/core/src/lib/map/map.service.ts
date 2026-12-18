import {effect, Injectable, linkedSignal, signal, Signal} from '@angular/core';
import OlControl from 'ol/control/Control';
import {containsExtent as olExtentContainsExtent, getIntersection as olExtentGetIntersection} from 'ol/extent';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {Type as OlGeometryType} from 'ol/geom/Geometry';
import {createBox, GeometryFunction} from 'ol/interaction/Draw';
import OlLayerVector from 'ol/layer/Vector';
import {Vector as OlSourceVector} from 'ol/source';
import OlView from 'ol/View';
import {olExtentToTuple} from '@geoengine/common';
import {MapContainerComponent} from './map-container/map-container.component';
import {ViewDebounce} from './view-debounce';

/**
 * The viewport combines…
 *  * the extent in map units,
 *  * the resolution in pixels per map unit and
 *  * the (optional) maximum allowed extent
 */
export interface ViewportSize {
    extent: Extent;
    resolution: number;
    maxExtent?: [number, number, number, number];
}

const viewPortsSizesAreSame = (vps1: ViewportSize, vps2: ViewportSize): boolean =>
    vps1.extent === vps2.extent && vps1.resolution === vps2.resolution && vps1.maxExtent === vps2.maxExtent;
/**
 * The extent is defined as [min x, min y, max x, max y] map units
 */
export type Extent = [number, number, number, number];

/**
 * Is the extent of `vps1` contained in the extent of `vps2`?
 */
const extentContains = (vps1: ViewportSize, vps2: ViewportSize): boolean => {
    const e1 = vps1.maxExtent ? olExtentGetIntersection(vps1.extent, vps1.maxExtent) : vps1.extent;
    const e2 = vps2.maxExtent ? olExtentGetIntersection(vps2.extent, vps2.maxExtent) : vps2.extent;
    return olExtentContainsExtent(e1, e2);
};

/**
 * Checks for equality of the resolution component of two `ViewportSize`s
 */
const resolutionChanged = (vps1: ViewportSize, vps2: ViewportSize): boolean => vps1.resolution !== vps2.resolution;

/**
 * The map service provides means to work with a registered map component.
 */
@Injectable()
export class MapService {
    private readonly _viewportSize = signal<ViewportSize>({extent: [0, 0, 0, 0], resolution: 1}, {equal: viewPortsSizesAreSame});

    /** The visible extent and the resolution of the map, which changes when the map leaves the last extent or zooms */
    readonly viewportSize = this._viewportSize.asReadonly();

    private mapComponent?: MapContainerComponent;
    private readonly _isGrid = signal(false);
    private readonly viewSignal = signal<OlView>(
        new OlView({
            zoom: 0,
        }),
    );

    /** The current map view, including replacements after a projection change. */
    readonly view = this.viewSignal.asReadonly();

    /** Whether the map is in grid mode (one layer per tile) or displays all layers on one tile */
    readonly isGrid = this._isGrid.asReadonly();

    /**
     * How long the view must rest after panning or zooming before map data requests resume. Zero, the default, loads
     * at once and leaves the map as it was. Set by an app that wants it, e.g. EOdyssey.
     */
    readonly requestDebounceMs = signal(0);
    private readonly _isViewPaused = signal(false);
    /** Whether map requests are paused because the view pans or zooms, see `requestDebounceMs` and `ViewDebounce`. */
    readonly isViewPaused = this._isViewPaused.asReadonly();

    /**
     * The viewport for data requests: like `viewportSize`, but a viewport of a panning or zooming view waits until the
     * view rests, see `requestDebounceMs`.
     */
    readonly settledViewport: Signal<ViewportSize> = linkedSignal<{viewport: ViewportSize; isPaused: boolean}, ViewportSize>({
        source: () => ({viewport: this.viewportSize(), isPaused: this.isViewPaused()}),
        computation: ({viewport, isPaused}, previous) => (isPaused && previous ? previous.value : viewport),
        equal: viewPortsSizesAreSame,
    });

    /** Called on every resolution change while requests are debounced */
    private readonly zoomListeners = new Set<() => void>();
    /** Called when `isViewPaused` changes */
    private readonly pauseListeners = new Set<(isPaused: boolean) => void>();

    constructor() {
        effect((onCleanup) => {
            const delay = this.requestDebounceMs();
            const view = this.view();
            if (delay <= 0) return;

            const debounce = new ViewDebounce(view, delay, (pause) => {
                if (pause) {
                    this.setViewPaused(true);
                    if (pause === 'zoom') this.zoomListeners.forEach((listener) => listener());
                    return;
                }
                // moveend may arrive on the next frame after the gesture ends.
                // Publish the final viewport before any requests resume.
                this.mapComponent?.emitViewportSize();
                this.setViewPaused(false);
            });
            onCleanup(() => {
                debounce.dispose();
                this.setViewPaused(false);
            });
        });
    }

    /**
     * Calls `listener` synchronously whenever `isViewPaused` changes, so that map layers hold or resume their requests
     * before the next frame. Returns a function that removes the listener.
     */
    onViewPauseChange(listener: (isPaused: boolean) => void): () => void {
        this.pauseListeners.add(listener);
        return (): void => {
            this.pauseListeners.delete(listener);
        };
    }

    /**
     * Calls `listener` synchronously on every resolution change while requests are debounced, so loaders can cancel
     * obsolete requests. Returns a function that removes the listener.
     */
    onZoom(listener: () => void): () => void {
        this.zoomListeners.add(listener);
        return (): void => {
            this.zoomListeners.delete(listener);
        };
    }

    private setViewPaused(isPaused: boolean): void {
        if (this._isViewPaused() === isPaused) return;
        this._isViewPaused.set(isPaused);
        this.pauseListeners.forEach((listener) => listener(isPaused));
    }

    /**
     * Define if the map is in grid mode (one layer per tile) or if it displays
     * all layers on one tile.
     */
    public setGrid(isGrid: boolean): void {
        this._isGrid.set(isGrid);
    }

    /**
     * This service only works if a map component is registered here upfront.
     */
    public registerMapComponent(mapComponent: MapContainerComponent): void {
        this.mapComponent = mapComponent;
    }

    public getLayerOverlay(): Signal<OlLayerVector<OlSourceVector<OlFeature<OlGeometry>>> | undefined> {
        const mapComponent = this.mapComponent;
        if (!mapComponent) return signal(undefined);
        return mapComponent.overlayLayer.asReadonly();
    }

    public startDrawInteraction(
        drawType: OlGeometryType,
        drawSingleFeature = false,
        geometryFunction?: GeometryFunction,
        endDrawCallback?: (feature: OlFeature<OlGeometry>) => void,
    ): void {
        if (!this.mapComponent) {
            throw new Error('no MapComponent registered');
        }
        this.mapComponent.startDrawInteraction(drawType, drawSingleFeature, geometryFunction, endDrawCallback);
    }

    public startBoxDrawInteraction(endDrawCallback?: (feature: OlFeature<OlGeometry>) => void): void {
        if (!this.mapComponent) {
            throw new Error('no MapComponent registered');
        }
        this.mapComponent.startDrawInteraction('Circle', true, createBox(), endDrawCallback);
    }

    /**
     * Returns whether the map currently has a draw interaction
     */
    // TODO: decide to use or loose it
    public isDrawInteractionAttached(): boolean {
        if (!this.mapComponent) {
            return false;
        }

        return this.mapComponent.isDrawInteractionAttached();
    }

    /**
     * Stops a draw interaction on the map and returns the output vector as result
     */
    public endDrawInteraction(): OlSourceVector<OlFeature> | undefined {
        if (!this.mapComponent) {
            throw new Error('no MapComponent registered');
        }
        return this.mapComponent.endDrawInteraction();
    }

    /**
     * Changes the viewport of the map
     */
    setViewportSize(newViewportSize: ViewportSize): void {
        if (newViewportSize.extent.length !== 4 || newViewportSize.resolution <= 0) {
            throw Error('Corrupt Viewport Size');
        }

        const oldViewportSize = this._viewportSize();

        if (resolutionChanged(oldViewportSize, newViewportSize) || !extentContains(oldViewportSize, newViewportSize)) {
            // TODO: buffer extent to query more data
            // ol.extent.buffer(newViewportSize.extent, Math.max(w, h) * 0.5);
            let newExtent = newViewportSize.extent;

            if (newViewportSize.maxExtent) {
                newExtent = olExtentToTuple(olExtentGetIntersection(newExtent, newViewportSize.maxExtent));
            }

            newViewportSize.extent = newExtent;

            this._viewportSize.set(newViewportSize);
        }
    }

    /**
     * Adds a control to the registered map, e.g., a scale line, until `removeControl` removes it
     */
    addControl(control: OlControl): void {
        this.mapComponent?.addControl(control);
    }

    removeControl(control: OlControl): void {
        this.mapComponent?.removeControl(control);
    }

    /**
     * Trigger a zoom event at the map to an extent, animated over `duration` milliseconds if given
     */
    zoomTo(boundingBox: Extent, duration?: number): void {
        if (!this.mapComponent) {
            return;
        }

        this.mapComponent.zoomTo(boundingBox, duration);
    }

    /**
     * Set the current view
     */
    setView(view: OlView): void {
        this.viewSignal.set(view);
    }

    /**
     * Return the current view
     */
    getView(): OlView {
        return this.view();
    }
}
