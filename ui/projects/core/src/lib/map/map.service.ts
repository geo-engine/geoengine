import {Injectable, signal, Signal} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import OlControl from 'ol/control/Control';
import {containsExtent as olExtentContainsExtent, getIntersection as olExtentGetIntersection} from 'ol/extent';
import OlFeature from 'ol/Feature';
import OlGeometry from 'ol/geom/Geometry';
import {Type as OlGeometryType} from 'ol/geom/Geometry';
import {createBox, GeometryFunction} from 'ol/interaction/Draw';
import OlLayerVector from 'ol/layer/Vector';
import {Vector as OlSourceVector} from 'ol/source';
import OlView from 'ol/View';
import {BehaviorSubject, Observable} from 'rxjs';
import {distinctUntilChanged} from 'rxjs/operators';
import {olExtentToTuple} from '@geoengine/common';
import {MapContainerComponent} from './map-container/map-container.component';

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

    /** The visible extent and the resolution of the map, which changes when the map leaves the last extent or zooms */
    readonly viewportSize: Signal<ViewportSize> = toSignal(this.getViewportSizeStream(), {requireSync: true});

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
