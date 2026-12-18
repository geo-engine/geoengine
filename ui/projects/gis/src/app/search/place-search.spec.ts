import {getCenter, getHeight, getWidth} from 'ol/extent';
import {fromLonLat, getPointResolution} from 'ol/proj';
import {describe, expect, it} from 'vitest';
import {placeExtent} from './place-search';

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
