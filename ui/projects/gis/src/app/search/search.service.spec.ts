import {TestBed} from '@angular/core/testing';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {CollectionItem, LayerCollection} from '@geoengine/api-client';
import {LAYER_DB_PROVIDER_ID, LAYER_DB_ROOT_COLLECTION_ID, LayersService} from '@geoengine/common';
import {OperatorListButtonGroups} from '@geoengine/core';
import {SearchService} from './search.service';
import {Search} from '../app-config-structure';
import {AppConfig} from '../app-config.service';

const settings: Search = {
    OPERATORS: {LIMIT: 1},
    LAYERS: {LIMIT: 2, REQUEST_LIMIT: 20},
    PLACES: {URL: 'https://example.com/geocode/functions/geo.search/items', API_KEY: 'secret', LANGUAGE: 'en', LIMIT: 3},
};

const layer = (name: string): CollectionItem => ({
    type: 'layer',
    id: {providerId: LAYER_DB_PROVIDER_ID, layerId: name.toLowerCase()},
    name,
    description: `${name} layer`,
});

const collection = (name: string): CollectionItem => ({
    type: 'collection',
    id: {providerId: LAYER_DB_PROVIDER_ID, collectionId: name.toLowerCase()},
    name,
    description: '',
});

const marburg = {
    type: 'Feature',
    geometry: {type: 'Point', coordinates: [8.77, 50.81]},
    properties: {name: 'Marburg', label: 'Marburg, Hesse, Germany', subtype: 'locality', class: 'town', zoom: 12},
};

const abortError = (): Error => Object.assign(new Error('Aborted'), {name: 'AbortError'});
const abortedSignal = (): AbortSignal => {
    const controller = new AbortController();
    controller.abort();
    return controller.signal;
};

const mockFetch = (response: Response | {reject: Error}): ReturnType<typeof vi.fn> => {
    const fetch = vi.fn(() => (response instanceof Response ? Promise.resolve(response) : Promise.reject(response.reject)));
    vi.stubGlobal('fetch', fetch);
    return fetch;
};

const jsonResponse = (body: unknown, status = 200): Response => new Response(JSON.stringify(body), {status});

const setUp = (
    options: {search?: Search; layers?: Array<CollectionItem> | {reject: Error}} = {},
): {service: SearchService; layersSearch: ReturnType<typeof vi.fn>} => {
    const layers = options.layers ?? [];
    const layersSearch = vi.fn(() =>
        'reject' in layers
            ? Promise.reject(layers.reject)
            : Promise.resolve({items: layers, id: {providerId: '', collectionId: ''}, name: '', description: ''} as LayerCollection),
    );
    TestBed.configureTestingModule({
        providers: [
            {provide: AppConfig, useValue: {SEARCH: options.search ?? settings}},
            {provide: LayersService, useValue: {search: layersSearch}},
        ],
    });
    return {service: TestBed.inject(SearchService), layersSearch};
};

describe('SearchService', () => {
    afterEach(() => {
        vi.unstubAllGlobals();
        vi.restoreAllMocks();
        TestBed.resetTestingModule();
    });

    describe('operators', () => {
        it('limits the operators as the config says', () => {
            const {service} = setUp();
            const operator = (name: string): OperatorListButtonGroups[0]['list'][0] => ({
                component: class {},
                type: {NAME: name, ICON_URL: ''},
                description: '',
            });

            const results = service.operators([{name: 'Raster', list: [operator('Raster Scaling'), operator('Raster Stacker')]}], 'raster');

            expect(results.map((r) => r.operator.type.NAME)).toEqual(['Raster Scaling']);
        });
    });

    describe('layers', () => {
        it('searches the whole Data Catalog by name with the request limit of the config', async () => {
            const {service, layersSearch} = setUp({layers: [layer('Ports')]});

            await service.layers(' port ');

            expect(layersSearch).toHaveBeenCalledWith(
                {
                    provider: LAYER_DB_PROVIDER_ID,
                    collection: LAYER_DB_ROOT_COLLECTION_ID,
                    searchType: 'fulltext',
                    searchString: 'port',
                    limit: 20,
                    offset: 0,
                },
                expect.anything(),
            );
        });

        it('keeps only layers, at most the limit of the config', async () => {
            const {service} = setUp({layers: [collection('Harbours'), layer('Ports'), layer('Airports'), layer('Seaports')]});

            expect(await service.layers('port')).toEqual([
                {id: {providerId: LAYER_DB_PROVIDER_ID, layerId: 'ports'}, name: 'Ports', description: 'Ports layer'},
                {id: {providerId: LAYER_DB_PROVIDER_ID, layerId: 'airports'}, name: 'Airports', description: 'Airports layer'},
            ]);
        });

        it('does not search for an empty query', async () => {
            const {service, layersSearch} = setUp({layers: [layer('Ports')]});

            expect(await service.layers('  ')).toEqual([]);
            expect(layersSearch).not.toHaveBeenCalled();
        });

        it('finds nothing if the request fails', async () => {
            vi.spyOn(console, 'warn').mockImplementation(() => undefined);
            const {service} = setUp({layers: {reject: new Error('Forbidden')}});

            expect(await service.layers('port')).toEqual([]);
        });

        it('rejects if a newer query aborted it', async () => {
            const error = abortError();
            const {service} = setUp({layers: {reject: error}});

            await expect(service.layers('port', abortedSignal())).rejects.toBe(error);
        });
    });

    describe('places', () => {
        it('asks the geocoder with the settings of the config and the key in a header', async () => {
            const fetch = mockFetch(jsonResponse({type: 'FeatureCollection', features: [marburg]}));
            const {service} = setUp();

            const places = await service.places(' Marbu ', [8.7, 50.8]);

            expect(places).toEqual([{label: 'Marburg, Hesse, Germany', name: 'Marburg', type: 'town', lon: 8.77, lat: 50.81, zoom: 12}]);
            const [url, init] = fetch.mock.calls[0] as unknown as [string, RequestInit];
            expect(url.startsWith(settings.PLACES.URL + '?')).toBe(true);
            expect(Object.fromEntries(new URL(url).searchParams)).toEqual({
                q: 'Marbu',
                lang: 'en',
                limit: '3',
                lon: '8.7000',
                lat: '50.8000',
            });
            expect(new Headers(init.headers).get('X-API-Key')).toBe('secret');
        });

        it('falls back to the subtype if a place has no class', async () => {
            mockFetch(jsonResponse({features: [{...marburg, properties: {...marburg.properties, class: null}}]}));
            const {service} = setUp();

            const [place] = await service.places('Marbu', undefined);

            expect(place.type).toBe('locality');
        });

        it('does not ask without a key or for less than two characters', async () => {
            const fetch = mockFetch(jsonResponse({features: [marburg]}));

            const withoutKey = setUp({search: {...settings, PLACES: {...settings.PLACES, API_KEY: ''}}}).service;
            expect(withoutKey.isPlacesSearchEnabled).toBe(false);
            expect(await withoutKey.places('Marbu', undefined)).toEqual([]);
            TestBed.resetTestingModule();

            const {service} = setUp();
            expect(service.isPlacesSearchEnabled).toBe(true);
            expect(await service.places(' M ', undefined)).toEqual([]);

            expect(fetch).not.toHaveBeenCalled();
        });

        it('finds nothing if the request fails', async () => {
            vi.spyOn(console, 'warn').mockImplementation(() => undefined);
            const {service} = setUp();

            mockFetch(jsonResponse({}, 403));
            expect(await service.places('Marbu', undefined)).toEqual([]);

            mockFetch({reject: new TypeError('Failed to fetch')});
            expect(await service.places('Marbu', undefined)).toEqual([]);
        });

        it('rejects if a newer query aborted it', async () => {
            const error = abortError();
            mockFetch({reject: error});
            const {service} = setUp();

            await expect(service.places('Marbu', undefined, abortedSignal())).rejects.toBe(error);
        });
    });
});
