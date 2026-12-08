import {describe, expect, it} from 'vitest';
import {resolutionsUpToZoom} from './map-utils';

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
