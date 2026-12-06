import {describe, expect, it} from 'vitest';
import {formatMapCoordinate} from './map-scale.component';

describe('formatMapCoordinate', () => {
    it('shows degrees with four fraction digits', () => {
        expect(formatMapCoordinate([8.68213, 50.11092], 'EPSG:4326', true)).toBe('EPSG:4326 · 8.6821, 50.1109');
    });

    it('shows meters without fraction digits', () => {
        expect(formatMapCoordinate([966493.4, 6465749.6], 'EPSG:3857', false)).toBe('EPSG:3857 · 966493, 6465750');
    });
});
