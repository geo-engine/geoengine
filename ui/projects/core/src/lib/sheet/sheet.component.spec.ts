import {describe, expect, it} from 'vitest';
import {sheetHeightPercentage} from './sheet.component';

describe('sheetHeightPercentage', () => {
    it('is the percentage of the map height', () => {
        expect(sheetHeightPercentage(300, 900)).toBeCloseTo(1 / 3);
    });

    it('keeps the limits of the height', () => {
        expect(sheetHeightPercentage(50, 900)).toBeCloseTo(200 / 900);
        expect(sheetHeightPercentage(2000, 900)).toBeCloseTo(2 / 3);
    });

    it('is zero without a map', () => {
        expect(sheetHeightPercentage(300, 0)).toBe(0);
    });
});
