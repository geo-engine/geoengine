import {describe, expect, it} from 'vitest';
import {mapImageFilename} from './map-image-filename';

describe('mapImageFilename', () => {
    it('combines the date of the project time and the project name', () => {
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', 'Vegetation Hessen 2024')).toBe('2014-04-01_Vegetation_Hessen_2024.png');
    });

    it('falls back to "map" without a usable name', () => {
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', undefined)).toBe('2014-04-01_map.png');
        expect(mapImageFilename('2014-04-01T12:00:00.000Z', '???')).toBe('2014-04-01_map.png');
    });
});
