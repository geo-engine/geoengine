import {describe, expect, it} from 'vitest';
import {extentToBbox, formatExtent, formatMapCoordinate, formatResolution} from './map-info.component';

describe('formatMapCoordinate', () => {
    it('shows degrees with four fraction digits', () => {
        expect(formatMapCoordinate([8.68213, 50.11092], 'EPSG:4326', true)).toBe('EPSG:4326 · 8.6821, 50.1109');
    });

    it('shows meters without fraction digits', () => {
        expect(formatMapCoordinate([966493.4, 6465749.6], 'EPSG:3857', false)).toBe('EPSG:3857 · 966493, 6465750');
    });
});

describe('formatResolution', () => {
    it('shows four significant digits', () => {
        expect(formatResolution(152.87405, 'm')).toBe('152.9 m/px');
        expect(formatResolution(2445.984905, 'm')).toBe('2446 m/px');
    });

    it('shows degrees with their symbol', () => {
        expect(formatResolution(0.00137329101, 'degrees')).toBe('0.001373 °/px');
    });
});

describe('formatExtent', () => {
    it('removes the trailing zeros that all numbers share', () => {
        expect(formatExtent([600000.5, 5600000.25, 1200000, 6400000], false)).toEqual({
            xMin: '600000.50',
            yMin: '5600000.25',
            xMax: '1200000.00',
            yMax: '6400000.00',
        });
        expect(formatExtent([600000, 5600000.5, 1200000, 6400000], false)).toEqual({
            xMin: '600000.0',
            yMin: '5600000.5',
            xMax: '1200000.0',
            yMax: '6400000.0',
        });
    });

    it('removes the decimal point without fraction', () => {
        expect(formatExtent([-180, -90, 180, 90], true)).toEqual({xMin: '-180', yMin: '-90', xMax: '180', yMax: '90'});
    });

    it('shows degrees with four fraction digits', () => {
        expect(formatExtent([8.682134, 50.110921, 9.5, 51.25], true)).toEqual({
            xMin: '8.6821',
            yMin: '50.1109',
            xMax: '9.5000',
            yMax: '51.2500',
        });
    });
});

describe('extentToBbox', () => {
    it('keeps the full precision', () => {
        expect(extentToBbox([8.682134567, 50.110921, 9.5, 51.25])).toBe('8.682134567,50.110921,9.5,51.25');
    });
});
