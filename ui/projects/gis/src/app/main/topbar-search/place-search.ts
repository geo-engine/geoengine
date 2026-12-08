import {Extent, getWidth} from 'ol/extent';
import {ProjectionLike, fromLonLat, getPointResolution, get as getProjection} from 'ol/proj';
import {Geocoder} from '../../app-config-structure';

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

/** The fewest characters the geocoder searches for */
export const MIN_PLACE_QUERY_LENGTH = 2;

interface GeocoderResponse {
    readonly features: Array<{
        readonly geometry: {readonly coordinates: [number, number]};
        readonly properties: {
            readonly name: string;
            readonly label: string;
            readonly subtype: string;
            readonly class?: string | null;
            readonly zoom: number;
        };
    }>;
}

/** Whether the geocoder can be used, i.e., it has an API key. */
export const geocoderAvailable = (geocoder: Geocoder): boolean => !!geocoder.API_KEY;

/**
 * The places whose name matches `query`, those near `center` (lon, lat) first.
 * There are none without an API key, for short queries or if the request fails, so that the search of operators still works.
 */
export async function searchPlaces(
    geocoder: Geocoder,
    query: string,
    center: [number, number] | undefined,
    abortSignal?: AbortSignal,
): Promise<Array<PlaceSearchResult>> {
    const q = query.trim();
    if (!geocoderAvailable(geocoder) || q.length < MIN_PLACE_QUERY_LENGTH) {
        return [];
    }

    const params = new URLSearchParams({q, lang: geocoder.LANGUAGE, limit: geocoder.LIMIT.toString()});
    if (center) {
        params.set('lon', center[0].toFixed(4));
        params.set('lat', center[1].toFixed(4));
    }

    try {
        const response = await fetch(`${geocoder.URL}?${params.toString()}`, {
            headers: [['X-API-Key', geocoder.API_KEY]],
            signal: abortSignal,
        });
        if (!response.ok) {
            throw new Error(`Geocoder responded with HTTP ${response.status}`);
        }
        const {features} = (await response.json()) as GeocoderResponse;
        return features.map(({geometry, properties}) => ({
            label: properties.label,
            name: properties.name,
            type: properties.class ?? properties.subtype,
            lon: geometry.coordinates[0],
            lat: geometry.coordinates[1],
            zoom: properties.zoom,
        }));
    } catch (error) {
        if (abortSignal?.aborted) {
            throw error; // a newer query replaced this one
        }
        console.warn('Place search failed', error);
        return [];
    }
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
