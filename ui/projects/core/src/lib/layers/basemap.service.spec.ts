import {describe, expect, it} from 'vitest';
import {Basemaps, DEFAULT_CORE_CONFIG, FALLBACK_BASEMAP, VectorTiles, Wms} from '../config.service';
import {FALLBACK_BASEMAP_NAME, allowedBasemapProjections, checkBasemaps, shownBasemap} from './basemap.service';

const VALID_CRS = ['EPSG:4326', 'EPSG:3857', 'EPSG:32632'];

const MVT: VectorTiles = {
    TYPE: 'MVT',
    URL: 'https://example.com/{epsg}/{z}/{x}/{y}.pbf',
    STYLE_URL: 'assets/mvt/ne-ge.json',
    SOURCE: 'ne',
    // eslint-disable-next-line @typescript-eslint/naming-convention
    LAYER_EXTENTS: {'EPSG:3857': [-1, -1, 1, 1]},
    MAX_ZOOM: 22,
    ATTRIBUTION: '',
};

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
    it('shows the selected basemap in a projection that it is available in', () => {
        expect(shownBasemap('Tiles', MVT, 'EPSG:3857', VALID_CRS)).toEqual({name: 'Tiles', basemap: MVT});
    });

    it('shows the fallback in a projection that the selected basemap is not available in, and names the selected one', () => {
        expect(shownBasemap('Tiles', MVT, 'EPSG:4326', VALID_CRS)).toEqual({
            name: FALLBACK_BASEMAP_NAME,
            basemap: FALLBACK_BASEMAP,
            unavailableName: 'Tiles',
        });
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
});
