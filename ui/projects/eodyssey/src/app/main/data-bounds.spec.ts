import {get as getProjection, transformExtent} from 'ol/proj';
import {describe, expect, it} from 'vitest';
import {viewportOutsideBounds} from './data-bounds';

const WEB_MERCATOR = getProjection('EPSG:3857')!;
const WORLD_WIDTH = 2 * 20_037_508.342789244;

/** Web Mercator bounds from longitudes and latitudes, without wrapping them. */
const mercator = ([west, south, east, north]: number[]): number[] => {
    const [, minY, , maxY] = transformExtent([0, south, 1, north], 'EPSG:4326', WEB_MERCATOR);
    const x = (lon: number): number => (lon / 360) * WORLD_WIDTH;
    return [x(west), minY, x(east), maxY];
};

const outside = (bounds: number[], lonLatView: number[]): boolean =>
    viewportOutsideBounds(mercator(bounds), {extent: mercator(lonLatView), projection: WEB_MERCATOR});

describe('data bounds', () => {
    // the result descriptor of the Sentinel-2 UTM 32N layer reprojected to EPSG:3857
    const UTM_32N = [-17.58, 0, 35.58, 84.01];

    it('finds views outside the bounds', () => {
        expect(outside(UTM_32N, [12.5, 50.5, 13.4, 51.5])).toBe(false);
        expect(outside(UTM_32N, [-10, 50, -9, 51])).toBe(false);
        expect(outside(UTM_32N, [40, 50, 41, 51])).toBe(true);
        expect(outside(UTM_32N, [8, -2, 10, -1])).toBe(true);
    });

    it('counts a touching edge as overlap', () => {
        expect(outside(UTM_32N, [35.58, 50, 37, 51])).toBe(false);
    });

    it('finds the bounds in every world a wrapping map repeats', () => {
        // a region that reaches past the antimeridian
        const acrossAntimeridian = [170, 60, 190, 80];
        expect(outside(acrossAntimeridian, [-175, 69, -174, 70])).toBe(false);
        expect(outside(acrossAntimeridian, [185, 69, 186, 70])).toBe(false);
        expect(outside(UTM_32N, [365, 50, 366, 51])).toBe(false);
        expect(outside(acrossAntimeridian, [160, 69, 165, 70])).toBe(true);
    });
});
