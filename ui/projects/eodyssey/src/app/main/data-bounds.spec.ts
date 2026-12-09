import {get as getProjection, transformExtent} from 'ol/proj';
import {register} from 'ol/proj/proj4';
import proj4 from 'proj4';
import {beforeAll, describe, expect, it} from 'vitest';
import {dataBoundsOutline, viewportOutsideBounds} from './data-bounds';

/** The projected area of use that the backend reports for the extent of a northern UTM zone. */
const NORTHERN_ZONE_AREA_OF_USE = [166_021.44, 0, 833_978.56, 9_329_005.18];
/** The grid of the EDV mappings, which covers all UTM coordinates of a zone. */
const FULL_UTM_GRID = [0, 0, 1_000_000, 10_000_000];

describe('data bounds', () => {
    beforeAll(() => {
        proj4.defs('EPSG:32601', '+proj=utm +zone=1 +datum=WGS84 +units=m +no_defs');
        proj4.defs('EPSG:32632', '+proj=utm +zone=32 +datum=WGS84 +units=m +no_defs');
        register(proj4);
    });

    const outsideIn = (srs: string, lonLatExtent: number[]): boolean => {
        const projection = getProjection('EPSG:3857')!;
        const outline = dataBoundsOutline(FULL_UTM_GRID, NORTHERN_ZONE_AREA_OF_USE, srs, projection)!;
        return viewportOutsideBounds(outline, {extent: transformExtent(lonLatExtent, 'EPSG:4326', projection), projection});
    };

    it('reaches past the longitudes of the UTM zone away from the equator', () => {
        // zone 32 spans 6° E to 12° E, and its area of use reaches 834 km easting, about 13.6° E at 51° N
        expect(outsideIn('EPSG:32632', [12.5, 50.5, 13.4, 51.5])).toBe(false);
        expect(outsideIn('EPSG:32632', [14.5, 50.5, 16, 51.5])).toBe(true);
        expect(outsideIn('EPSG:32632', [4.5, 50.5, 5.5, 51.5])).toBe(false);
        expect(outsideIn('EPSG:32632', [0, 50.5, 2, 51.5])).toBe(true);
        // the projected area of use starts at the zone's own longitudes at the equator
        expect(outsideIn('EPSG:32632', [12.05, 0.1, 12.5, 0.5])).toBe(true);
        expect(outsideIn('EPSG:32632', [11.5, 0.1, 12.5, 0.5])).toBe(false);
        // below the equator, where the northern zone has no data
        expect(outsideIn('EPSG:32632', [8, -2, 10, -1])).toBe(true);
    });

    it('finds the bounds in every world a wrapping map repeats', () => {
        // zone 1 reaches past the antimeridian at high latitudes, to about 174° E at 70° N
        expect(outsideIn('EPSG:32601', [176, 69.5, 178, 70.5])).toBe(false);
        expect(outsideIn('EPSG:32601', [-185, 69.5, -183, 70.5])).toBe(false);
        expect(outsideIn('EPSG:32601', [160, 69.5, 165, 70.5])).toBe(true);
    });

    it('has no bounds where the data lies outside the area of use', () => {
        expect(dataBoundsOutline([900_000, 0, 1_000_000, 100_000], NORTHERN_ZONE_AREA_OF_USE, 'EPSG:32632', 'EPSG:3857')).toBeUndefined();
    });
});
