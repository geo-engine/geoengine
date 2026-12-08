import {effect, Injectable, signal, Signal} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {containsExtent as olExtentContainsExtent, getIntersection as olExtentGetIntersection} from 'ol/extent';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {Type as OlGeometryType} from 'ol/geom/Geometry';
import {createBox, GeometryFunction} from 'ol/interaction/Draw';
import OlLayerVector from 'ol/layer/Vector';
import {Vector as OlSourceVector} from 'ol/source';
import OlView from 'ol/View';
import {BehaviorSubject, combineLatest, Observable} from 'rxjs';
import {distinctUntilChanged, filter, map} from 'rxjs/operators';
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
    private viewportSize$ = new BehaviorSubject<ViewportSize>({
        extent: [0, 0, 0, 0],
        resolution: 1,
    });

    private mapComponent?: MapContainerComponent;
    private isGridStream = new BehaviorSubject(false);
    private readonly viewSignal = signal<OlView>(
        new OlView({
            zoom: 0,
        }),
    );

    /** The current map view, including replacements after a projection change. */
    readonly view = this.viewSignal.asReadonly();

    /**
     * How long the view must rest after panning or zooming before map data requests resume. Zero, the default, loads
     * at once and leaves the map as it was. Set by an app that wants it, e.g. EOdyssey.
     */
    readonly requestDebounceMs = signal(0);
    /** Paused while the view pans or zooms, see `ViewDebounce`. */
    private readonly viewPause = new BehaviorSubject(false);
    /** Paused while the view zooms; emits on every resolution change. */
    private readonly zoomPause = new BehaviorSubject(false);
    private zoomAbortController = new AbortController();
    readonly viewPaused = toSignal(this.viewPause, {requireSync: true});
    readonly zoomPaused = toSignal(this.zoomPause, {requireSync: true});

    constructor() {
        effect((onCleanup) => {
            const delay = this.requestDebounceMs();
            const view = this.view();
            if (delay <= 0) return;

            const debounce = new ViewDebounce(view, delay, (pause) => {
                if (pause === 'zoom') this.zoomAbortController.abort();
                if (pause) {
                    if (!this.viewPause.value) this.viewPause.next(true);
                    if (pause === 'zoom') this.zoomPause.next(true);
                    return;
                }
                // moveend may arrive on the next frame after the gesture ends.
                // Publish the final viewport before any requests resume.
                this.mapComponent?.emitViewportSize();
                this.resume();
            });
            onCleanup(() => {
                debounce.dispose();
                this.resume();
            });
        });
    }

    private resume(): void {
        if (this.zoomAbortController.signal.aborted) this.zoomAbortController = new AbortController();
        if (this.viewPause.value) this.viewPause.next(false);
        if (this.zoomPause.value) this.zoomPause.next(false);
    }

    /** Emits whether map requests are paused because the view pans or zooms. */
    getViewPauseStream(): Observable<boolean> {
        return this.viewPause.asObservable();
    }

    /** Emits synchronously on every resolution change, so loaders also cancel within one zoom level. */
    getZoomPauseStream(): Observable<boolean> {
        return this.zoomPause.asObservable();
    }

    /** Cancels viewport queries immediately on zoom, even before resource effects run. Renewed on resume. */
    getZoomAbortSignal(): AbortSignal {
        return this.zoomAbortController.signal;
    }

    /**
     * Returns events that indicate if the map is in grid or default mode
     */
    public get isGrid$(): Observable<boolean> {
        return this.isGridStream;
    }

    /**
     * Define if the map is in grid mode (one layer per tile) or if it displays
     * all layers on one tile.
     */
    public setGrid(isGrid: boolean): void {
        this.isGridStream.next(isGrid);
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

        const oldViewportSize = this.viewportSize$.value;

        if (resolutionChanged(oldViewportSize, newViewportSize) || !extentContains(oldViewportSize, newViewportSize)) {
            // TODO: buffer extent to query more data
            // ol.extent.buffer(newViewportSize.extent, Math.max(w, h) * 0.5);
            let newExtent = newViewportSize.extent;

            if (newViewportSize.maxExtent) {
                newExtent = olExtentToTuple(olExtentGetIntersection(newExtent, newViewportSize.maxExtent));
            }

            newViewportSize.extent = newExtent;

            this.viewportSize$.next(newViewportSize);
        }
    }

    /**
     * Returns the current viewport of the map
     */
    getViewportSize(): ViewportSize {
        return this.viewportSize$.value;
    }

    /**
     * Returns events that indicate the viewport upon changes of the map
     * Initially emits the current viewport
     */
    getViewportSizeStream(): Observable<ViewportSize> {
        return this.viewportSize$.pipe(distinctUntilChanged(viewPortsSizesAreSame));
    }

    /**
     * The viewport for data requests: like `getViewportSizeStream`, but a viewport of a panning or zooming view waits
     * until the view rests, see `requestDebounceMs`. Initially emits the current viewport.
     */
    getSettledViewportStream(): Observable<ViewportSize> {
        return combineLatest([this.getViewportSizeStream(), this.viewPause]).pipe(
            filter(([, paused]) => !paused),
            map(([viewport]) => viewport),
            distinctUntilChanged(viewPortsSizesAreSame),
        );
    }

    /**
     * Trigger a zoom event at the map to an extent
     */
    zoomTo(boundingBox: Extent): void {
        if (!this.mapComponent) {
            return;
        }

        this.mapComponent.zoomTo(boundingBox);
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
