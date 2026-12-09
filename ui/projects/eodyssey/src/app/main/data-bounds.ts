import {getWidth, intersects} from 'ol/extent';
import type {Extent} from 'ol/extent';
import type Projection from 'ol/proj/Projection';

export interface MapViewport {
    extent: Extent;
    projection: Projection;
}

/**
 * The view shows no part of `bounds`, in any of the worlds a wrapping map repeats. `bounds` are in the map projection, e.g. those of the
 * result descriptor of the layer reprojected to the map. A touching edge counts as overlap.
 */
export function viewportOutsideBounds(bounds: Extent, viewport: MapViewport): boolean {
    const {extent, projection} = viewport;
    const worldWidth = projection.canWrapX() ? getWidth(projection.getExtent()) : 0;
    const shifts = worldWidth ? [-worldWidth, 0, worldWidth] : [0];
    return shifts.every((shift) => !intersects(bounds, [extent[0] + shift, extent[1], extent[2] + shift, extent[3]]));
}
