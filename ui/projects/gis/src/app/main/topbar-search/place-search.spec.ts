import {getCenter, getHeight, getWidth} from 'ol/extent';
import {fromLonLat, getPointResolution} from 'ol/proj';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {placeExtent, searchPlaces} from './place-search';
import {Geocoder} from '../../app-config-structure';

const geocoder: Geocoder = {
    URL: 'https://example.com/geocode/functions/geo.search/items',
    API_KEY: 'secret',
    LANGUAGE: 'en',
    LIMIT: 3,
};

const marburg = {
    type: 'Feature',
    geometry: {type: 'Point', coordinates: [8.77, 50.81]},
    properties: {name: 'Marburg', label: 'Marburg, Hesse, Germany', subtype: 'locality', class: 'town', zoom: 12},
};

const mockFetch = (response: Response | {reject: Error}): ReturnType<typeof vi.fn> => {
    const fetch = vi.fn(() => (response instanceof Response ? Promise.resolve(response) : Promise.reject(response.reject)));
    vi.stubGlobal('fetch', fetch);
    return fetch;
};

const jsonResponse = (body: unknown, status = 200): Response => new Response(JSON.stringify(body), {status});

describe('searchPlaces', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
    });

    it('asks the geocoder with the settings of the config and the key in a header', async () => {
        const fetch = mockFetch(jsonResponse({type: 'FeatureCollection', features: [marburg]}));

        const places = await searchPlaces(geocoder, ' Marbu ', [8.7, 50.8]);

        expect(places).toEqual([{label: 'Marburg, Hesse, Germany', name: 'Marburg', type: 'town', lon: 8.77, lat: 50.81, zoom: 12}]);
        const [url, init] = fetch.mock.calls[0] as unknown as [string, RequestInit];
        const params = new URL(url).searchParams;
        expect(url.startsWith(geocoder.URL + '?')).toBe(true);
        expect(Object.fromEntries(params)).toEqual({q: 'Marbu', lang: 'en', limit: '3', lon: '8.7000', lat: '50.8000'});
        expect(new Headers(init.headers).get('X-API-Key')).toBe('secret');
    });

    it('falls back to the subtype if a place has no class', async () => {
        mockFetch(jsonResponse({features: [{...marburg, properties: {...marburg.properties, class: null}}]}));

        const [place] = await searchPlaces(geocoder, 'Marbu', undefined);

        expect(place.type).toBe('locality');
    });

    it('does not ask without a key or for less than two characters', async () => {
        const fetch = mockFetch(jsonResponse({features: [marburg]}));

        expect(await searchPlaces({...geocoder, API_KEY: ''}, 'Marbu', undefined)).toEqual([]);
        expect(await searchPlaces(geocoder, ' M ', undefined)).toEqual([]);
        expect(fetch).not.toHaveBeenCalled();
    });

    it('finds nothing if the request fails', async () => {
        vi.spyOn(console, 'warn').mockImplementation(() => undefined);

        mockFetch(jsonResponse({}, 403));
        expect(await searchPlaces(geocoder, 'Marbu', undefined)).toEqual([]);

        mockFetch({reject: new TypeError('Failed to fetch')});
        expect(await searchPlaces(geocoder, 'Marbu', undefined)).toEqual([]);
    });

    it('rejects if a newer query aborted it', async () => {
        const controller = new AbortController();
        controller.abort();
        const abortError = Object.assign(new Error('Aborted'), {name: 'AbortError'});
        mockFetch({reject: abortError});

        await expect(searchPlaces(geocoder, 'Marbu', undefined, controller.signal)).rejects.toBe(abortError);
    });
});

describe('placeExtent', () => {
    const place = {lon: 8.77, lat: 50.81, zoom: 12};

    it('is centered on the place in the projection of the map', () => {
        for (const projection of ['EPSG:3857', 'EPSG:4326']) {
            const center = getCenter(placeExtent(place, [800, 600], projection));

            const [x, y] = fromLonLat([place.lon, place.lat], projection);
            expect(center[0]).toBeCloseTo(x);
            expect(center[1]).toBeCloseTo(y);
        }
    });

    it('covers the map at the resolution of the zoom level for tiles of 512 pixels in EPSG:3857', () => {
        // at zoom 0, a single tile of 512 pixels shows the whole world
        const world = placeExtent({lon: 0, lat: 0, zoom: 0}, [512, 256], 'EPSG:3857');
        expect(getWidth(world)).toBeCloseTo(2 * 20037508.34, 0);
        expect(getHeight(world)).toBeCloseTo(20037508.34, 0);

        const zoomed = placeExtent({lon: 0, lat: 0, zoom: 3}, [512, 256], 'EPSG:3857');
        expect(getWidth(zoomed)).toBeCloseTo(getWidth(world) / 8);
    });

    it('shows the same ground distance in every projection', () => {
        const groundWidth = (projection: string): number => {
            const extent = placeExtent(place, [800, 600], projection);
            const resolution = getWidth(extent) / 800;
            return getPointResolution(projection, resolution, getCenter(extent), 'm') * 800;
        };

        expect(groundWidth('EPSG:4326') / groundWidth('EPSG:3857')).toBeCloseTo(1, 4);
    });
});
