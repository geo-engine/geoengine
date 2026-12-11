import {describe, expect, it} from 'vitest';
import {gridColumns, resolutionsUpToZoom, viewPaddingEquals} from './map-utils';

describe('gridColumns', () => {
    it('shows one map in one column', () => {
        expect(gridColumns(1, 1600, 900)).toBe(1);
    });

    it('puts more maps side by side in a wide container than in a tall one', () => {
        expect(gridColumns(4, 1600, 400)).toBe(4);
        expect(gridColumns(4, 1000, 1000)).toBe(2);
        expect(gridColumns(4, 400, 1600)).toBe(1);
    });
});

describe('viewPaddingEquals', () => {
    it('compares all sides', () => {
        expect(viewPaddingEquals([0, 352, 292, 0], [0, 352, 292, 0])).toBe(true);
        expect(viewPaddingEquals([0, 352, 292, 0], [0, 352, 0, 0])).toBe(false);
    });
});

describe('resolutionsUpToZoom', () => {
    it('continues the resolutions of the tile grid by halving them', () => {
        expect(resolutionsUpToZoom([8, 4], 4)).toEqual([8, 4, 2, 1, 0.5]);
    });

    it('keeps only the zoom levels up to the maximum', () => {
        expect(resolutionsUpToZoom([8, 4, 2, 1], 1)).toEqual([8, 4]);
    });

    it('returns no resolutions if the tile grid has none', () => {
        expect(resolutionsUpToZoom([], 4)).toEqual([]);
    });
});
