import {Extent, getWidth} from 'ol/extent';
import {ProjectionLike, fromLonLat, getPointResolution, get as getProjection} from 'ol/proj';

export interface PlaceSearchResult {
    /** The name with its parents, e.g. “Marburg, Hesse, Germany” */
    readonly label: string;
    readonly name: string;
    /** The kind of place, e.g. “town” or “country” */
    readonly type: string;
    readonly lon: number;
    readonly lat: number;
    /** A zoom level for showing the place, for tiles of 512 pixels in EPSG:3857 */
    readonly zoom: number;
}

/**
 * The extent in `projection` that shows the place on a map of `size` pixels as large as at `zoom`.
 * The zoom levels of the geocoder are for tiles of 512 pixels in EPSG:3857, so `zoom` stands for the ground resolution at the place.
 */
export function placeExtent(
    place: Pick<PlaceSearchResult, 'lon' | 'lat' | 'zoom'>,
    size: [number, number],
    projection: ProjectionLike,
): Extent {
    const webMercator = getProjection('EPSG:3857');
    if (!webMercator) {
        throw new Error('EPSG:3857 is unknown');
    }
    // at zoom 0, one tile of 512 pixels shows the whole width of EPSG:3857
    const webMercatorResolution = getWidth(webMercator.getExtent()) / (512 * 2 ** place.zoom);
    const groundResolution = getPointResolution(webMercator, webMercatorResolution, fromLonLat([place.lon, place.lat], webMercator), 'm');

    const center = fromLonLat([place.lon, place.lat], projection);
    const resolution = groundResolution / getPointResolution(projection, 1, center, 'm');
    const halfWidth = (size[0] * resolution) / 2;
    const halfHeight = (size[1] * resolution) / 2;
    return [center[0] - halfWidth, center[1] - halfHeight, center[0] + halfWidth, center[1] + halfHeight];
}
