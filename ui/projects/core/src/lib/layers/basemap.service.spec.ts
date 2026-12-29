import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {
    Basemaps,
    CoreConfig,
    DEFAULT_CORE_CONFIG,
    FALLBACK_BASEMAP,
    FALLBACK_BASEMAP_NAME,
    VectorTiles,
    withApiKey,
    Wms,
} from '../config.service';
import {
    allowedBasemapProjections,
    availableBasemaps,
    BasemapService,
    checkBasemaps,
    defaultBasemapName,
    ShownBasemap,
    shownBasemap,
} from './basemap.service';

const VALID_CRS = ['EPSG:4326', 'EPSG:3857', 'EPSG:32632'];

const MVT: VectorTiles = {
    TYPE: 'MVT',
    URL: 'https://example.com/{epsg}/{z}/{x}/{y}.pbf',
    STYLE_URL: 'https://example.com/style.json',
    SOURCE: 'ne',
    // eslint-disable-next-line @typescript-eslint/naming-convention
    LAYER_EXTENTS: {'EPSG:3857': [-1, -1, 1, 1]},
    MAX_ZOOM: 22,
    ATTRIBUTION: '',
};

const MVT_WITH_REQUIRED_KEY: VectorTiles = {...MVT, API_KEY: '', API_KEY_REQUIRED: true};
const MVT_WITH_KEY: VectorTiles = {...MVT_WITH_REQUIRED_KEY, API_KEY: 'secret'};

const WMS: Wms = {
    TYPE: 'WMS',
    URL: 'https://example.com/wms',
    LAYER: 'layer',
    VERSION: '1.3.0',
    FORMAT: 'image/png',
    PROJECTIONS: ['EPSG:4326'],
    ATTRIBUTION: '',
};

describe('allowedBasemapProjections', () => {
    it('takes the projections of vector tiles from their layer extents', () => {
        expect(allowedBasemapProjections(MVT, VALID_CRS)).toEqual(['EPSG:3857']);
    });

    it('takes the projections of a WMS from its configuration', () => {
        expect(allowedBasemapProjections(WMS, VALID_CRS)).toEqual(['EPSG:4326']);
    });

    it('allows every valid projection for a FlatGeobuf, which the browser reprojects', () => {
        expect(allowedBasemapProjections(FALLBACK_BASEMAP, VALID_CRS)).toEqual(VALID_CRS);
    });
});

describe('shownBasemap', () => {
    const first: Wms = {...WMS, PROJECTIONS: ['EPSG:4326', 'EPSG:3857']};
    const basemaps: Basemaps = {first, tiles: MVT, wms: WMS};
    const show = (selectedName: string, srsString: string, unreachable: Array<string> = []): ShownBasemap =>
        shownBasemap({selectedName, basemaps, unreachable: new Set(unreachable), validCrs: VALID_CRS}, srsString);

    it('shows the selected basemap in a projection that it is available in', () => {
        expect(show('tiles', 'EPSG:3857')).toEqual({name: 'tiles', basemap: MVT});
    });

    it('shows the fallback in a projection that the selected basemap is not available in, and names the selected one', () => {
        expect(show('tiles', 'EPSG:4326')).toEqual({
            name: FALLBACK_BASEMAP_NAME,
            basemap: FALLBACK_BASEMAP,
            unavailable: {name: 'tiles', reason: 'projection'},
        });
    });

    it('shows the next basemap if the selected one could not be reached', () => {
        expect(show('first', 'EPSG:3857', ['first'])).toEqual({
            name: 'tiles',
            basemap: MVT,
            unavailable: {name: 'first', reason: 'unreachable'},
        });
    });

    it('skips basemaps that are not available in the projection or could not be reached', () => {
        expect(show('first', 'EPSG:4326', ['first']).name).toBe('wms');
        expect(show('first', 'EPSG:3857', ['first', 'tiles']).name).toBe(FALLBACK_BASEMAP_NAME);
    });

    it('continues at the top of the list', () => {
        expect(show('wms', 'EPSG:4326', ['wms']).name).toBe('first');
    });

    it('shows the local basemap last, even if it is in the list', () => {
        const withLocal: Basemaps = {[FALLBACK_BASEMAP_NAME]: FALLBACK_BASEMAP, a: WMS, b: WMS};
        const showOfThese = (unreachable: Array<string>): string =>
            shownBasemap({selectedName: 'b', basemaps: withLocal, unreachable: new Set(unreachable), validCrs: VALID_CRS}, 'EPSG:4326')
                .name;
        expect(showOfThese(['b'])).toBe('a');
        expect(showOfThese(['a', 'b'])).toBe(FALLBACK_BASEMAP_NAME);
    });
});

describe('BasemapService', () => {
    const NATURAL_EARTH = 'Natural Earth Countries 10m';
    const BLUE_MARBLE = 'Blue Marble (DLR EOC Basemap)';

    beforeEach(() => {
        localStorage.clear();
        vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        TestBed.configureTestingModule({providers: [{provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG}]});
    });

    afterEach(() => {
        localStorage.clear();
        vi.restoreAllMocks();
    });

    it('replaces an unreachable basemap, but keeps the selection and its preference', () => {
        const service = TestBed.inject(BasemapService);
        service.selectBasemap(BLUE_MARBLE);
        TestBed.tick();
        const preferences = {...localStorage};
        expect(Object.values(preferences)).toContain(BLUE_MARBLE);

        service.reportUnreachable(BLUE_MARBLE);
        TestBed.tick();

        expect(service.shownBasemap('EPSG:3857').name).not.toBe(BLUE_MARBLE);
        expect(service.selectedBasemapName()).toBe(BLUE_MARBLE);
        expect({...localStorage}).toEqual(preferences);
    });

    it('tries a basemap again when it is selected again', () => {
        const service = TestBed.inject(BasemapService);
        service.reportUnreachable(NATURAL_EARTH);
        expect(service.shownBasemap('EPSG:3857').name).toBe(BLUE_MARBLE);

        service.selectBasemap(NATURAL_EARTH);
        expect(service.shownBasemap('EPSG:3857')).toEqual({name: NATURAL_EARTH, basemap: DEFAULT_CORE_CONFIG.MAP.BASEMAPS[NATURAL_EARTH]});
    });

    it('never gives up the local basemap', () => {
        const service = TestBed.inject(BasemapService);
        service.reportUnreachable(FALLBACK_BASEMAP_NAME);
        expect(service.unreachableBasemaps().size).toBe(0);
    });
});

describe('checkBasemaps', () => {
    it('accepts the default basemaps', () => {
        expect(() => checkBasemaps(DEFAULT_CORE_CONFIG.MAP.BASEMAPS, DEFAULT_CORE_CONFIG.MAP.DEFAULT_BASEMAP)).not.toThrow();
    });

    it('accepts a FlatGeobuf as the default basemap', () => {
        const basemaps: Basemaps = {local: FALLBACK_BASEMAP};
        expect(() => checkBasemaps(basemaps, 'local')).not.toThrow();
    });

    it('rejects a default basemap that is not in the list', () => {
        expect(() => checkBasemaps({mvt: MVT}, 'local')).toThrow('Default basemap is not in basemap list');
    });

    it('accepts a default basemap that requires a missing API key, which is replaced by the local one', () => {
        expect(() => checkBasemaps({mvt: MVT_WITH_REQUIRED_KEY}, 'mvt')).not.toThrow();
    });
});

describe('availableBasemaps', () => {
    it('leaves out basemaps that require a missing API key', () => {
        expect(Object.keys(availableBasemaps({mvt: MVT, required: MVT_WITH_REQUIRED_KEY, wms: WMS}, 'mvt'))).toEqual(['mvt', 'wms']);
    });

    it('keeps basemaps that require an API key if it is set', () => {
        const basemaps: Basemaps = {required: MVT_WITH_KEY};
        expect(availableBasemaps(basemaps, 'required')).toEqual(basemaps);
    });

    it('offers Natural Earth but not Overture Lite by default, because there is no API key', () => {
        const names = Object.keys(availableBasemaps(DEFAULT_CORE_CONFIG.MAP.BASEMAPS, DEFAULT_CORE_CONFIG.MAP.DEFAULT_BASEMAP));
        expect(names).toContain('Natural Earth Countries 10m');
        expect(names).not.toContain('Overture Lite');
    });
});

describe('default basemap that requires a missing API key', () => {
    const basemaps: Basemaps = {required: MVT_WITH_REQUIRED_KEY, wms: WMS};

    it('is replaced by the local basemap in the list', () => {
        expect(availableBasemaps(basemaps, 'required')).toEqual({[FALLBACK_BASEMAP_NAME]: FALLBACK_BASEMAP, wms: WMS});
    });

    it('is replaced by the local basemap as the default', () => {
        expect(defaultBasemapName(basemaps, 'required')).toBe(FALLBACK_BASEMAP_NAME);
    });

    it('stays the default if its API key is set', () => {
        expect(defaultBasemapName({required: MVT_WITH_KEY}, 'required')).toBe('required');
    });
});

describe('withApiKey', () => {
    it('leaves the URL unchanged without a key', () => {
        expect(withApiKey('https://example.com/{z}/{x}/{y}.pbf', undefined)).toBe('https://example.com/{z}/{x}/{y}.pbf');
        expect(withApiKey('https://example.com/{z}/{x}/{y}.pbf', '')).toBe('https://example.com/{z}/{x}/{y}.pbf');
    });

    it('starts the query with the key', () => {
        expect(withApiKey('https://example.com/{z}/{x}/{y}.pbf', 'abc')).toBe('https://example.com/{z}/{x}/{y}.pbf?key=abc');
    });

    it('appends the key to an existing query', () => {
        expect(withApiKey('https://example.com/style.json?lang=en', 'abc')).toBe('https://example.com/style.json?lang=en&key=abc');
    });

    it('replaces a key that the URL already has', () => {
        expect(withApiKey('https://example.com/{z}/{x}/{y}.pbf?key=old', 'abc')).toBe('https://example.com/{z}/{x}/{y}.pbf?key=abc');
        expect(withApiKey('https://example.com/style.json?key=old&lang=en', 'abc')).toBe('https://example.com/style.json?key=abc&lang=en');
        expect(withApiKey('https://example.com/style.json?lang=en&key=old', 'abc')).toBe('https://example.com/style.json?lang=en&key=abc');
    });

    it('keeps parameters that only end with key', () => {
        expect(withApiKey('https://example.com/style.json?monkey=1', 'abc')).toBe('https://example.com/style.json?monkey=1&key=abc');
    });

    it('encodes the key', () => {
        expect(withApiKey('https://example.com/style.json', 'a&b=c')).toBe('https://example.com/style.json?key=a%26b%3Dc');
    });
});
