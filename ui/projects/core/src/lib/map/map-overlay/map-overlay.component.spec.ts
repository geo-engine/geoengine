import {describe, expect, it} from 'vitest';
import {mapOverlayBottomHeight, mapOverlayEndWidth, MapOverlaySize, mapOverlayViewPadding} from './map-overlay.component';

describe('mapOverlayViewPadding', () => {
    const map: MapOverlaySize = {width: 1600, height: 900};

    it('has no padding without panels', () => {
        expect(mapOverlayViewPadding(0, 0, 12, map)).toEqual([0, 0, 0, 0]);
    });

    it('covers the panel at the top end with its distance to the edge', () => {
        expect(mapOverlayViewPadding(340, 0, 12, map)).toEqual([0, 352, 0, 0]);
    });

    it('covers the bottom panel with its distance to the edge', () => {
        expect(mapOverlayViewPadding(0, 280, 12, map)).toEqual([0, 0, 292, 0]);
        expect(mapOverlayViewPadding(340, 280, 12, map)).toEqual([0, 352, 292, 0]);
    });

    it('covers at most half of a small map', () => {
        expect(mapOverlayViewPadding(340, 280, 12, {width: 360, height: 500})).toEqual([0, 180, 250, 0]);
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
