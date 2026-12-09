import {getIntersection, getWidth, intersects} from 'ol/extent';
import type {Extent} from 'ol/extent';
import Polygon from 'ol/geom/Polygon';
import {get as getProjection, getTransform} from 'ol/proj';
import type {ProjectionLike} from 'ol/proj';
import type Projection from 'ol/proj/Projection';

export interface MapViewport {
    extent: Extent;
    projection: Projection;
}

/** Points per edge, so the outline follows the edges of the bounds where they curve in the map projection. */
const EDGE_STOPS = 64;

/**
 * Where data of a layer can ever be on the map, as an outline in the map projection: the bounds of its result descriptor,
 * clipped to the area of use of its spatial reference like the backend clips them when it reprojects to the map. These
 * are the bounds the data could have, not those of the data loaded so far. Undefined if no data can be on the map at all.
 */
export function dataBoundsOutline(
    bounds: Extent,
    areaOfUse: Extent,
    dataProjection: ProjectionLike,
    mapProjection: ProjectionLike,
): Polygon | undefined {
    if (!intersects(bounds, areaOfUse)) return undefined;
    const [minX, minY, maxX, maxY] = getIntersection(bounds, areaOfUse);
    const corners = [
        [minX, minY],
        [maxX, minY],
        [maxX, maxY],
        [minX, maxY],
        [minX, minY],
    ];
    const transform = getTransform(dataProjection, mapProjection);
    const map = getProjection(mapProjection);
    if (!transform || !map) return undefined;
    // bounds that cross the antimeridian come back in two pieces, which must stay one ring next to each other
    const worldWidth = map.canWrapX() ? getWidth(map.getExtent()) : 0;
    const ring: number[][] = [];
    for (let corner = 0; corner < 4; corner++) {
        const [[x0, y0], [x1, y1]] = [corners[corner], corners[corner + 1]];
        for (let stop = 0; stop < EDGE_STOPS; stop++) {
            const t = stop / EDGE_STOPS;
            const [x, y] = transform([x0 + (x1 - x0) * t, y0 + (y1 - y0) * t]);
            const previous = ring.at(-1)?.[0] ?? x;
            ring.push([worldWidth ? x - Math.round((x - previous) / worldWidth) * worldWidth : x, y]);
        }
    }
    ring.push(ring[0]);
    return ring.flat().every(Number.isFinite) ? new Polygon([ring]) : undefined;
}

/** The view shows no part of the outline, in any of the worlds a wrapping map repeats. A touching edge counts as overlap. */
export function viewportOutsideBounds(outline: Polygon, viewport: MapViewport): boolean {
    const {extent, projection} = viewport;
    const worldWidth = projection.canWrapX() ? getWidth(projection.getExtent()) : 0;
    const shifts = worldWidth ? [-worldWidth, 0, worldWidth] : [0];
    return shifts.every((shift) => !outline.intersectsExtent([extent[0] + shift, extent[1], extent[2] + shift, extent[3]]));
}
