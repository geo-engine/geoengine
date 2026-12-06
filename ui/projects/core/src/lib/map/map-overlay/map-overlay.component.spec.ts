import {describe, expect, it} from 'vitest';
import {mapOverlayBottomHeight, mapOverlayEndWidth, mapOverlayViewPadding} from './map-overlay.component';

describe('mapOverlayViewPadding', () => {
    it('has no padding without panels', () => {
        expect(mapOverlayViewPadding(0, 0, 12)).toEqual([0, 0, 0, 0]);
    });

    it('covers the panel at the top end with its distance to the edge', () => {
        expect(mapOverlayViewPadding(340, 0, 12)).toEqual([0, 352, 0, 0]);
    });

    it('covers the bottom panel with its distance to the edge', () => {
        expect(mapOverlayViewPadding(0, 280, 12)).toEqual([0, 0, 292, 0]);
        expect(mapOverlayViewPadding(340, 280, 12)).toEqual([0, 352, 292, 0]);
    });
});

describe('mapOverlayEndWidth', () => {
    it('is zero for an empty panel', () => {
        expect(mapOverlayEndWidth(0, 12)).toBe(0);
    });
});

describe('mapOverlayBottomHeight', () => {
    it('is zero without a bottom panel', () => {
        expect(mapOverlayBottomHeight(0, 12)).toBe(0);
    });
});
