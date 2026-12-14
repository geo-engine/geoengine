import {describe, expect, it} from 'vitest';
import {axisLabelLimit, isIgnoredVegaWarning} from './vega-viewer.component';

describe('axisLabelLimit', () => {
    it('scales with the chart height', () => {
        expect(axisLabelLimit(140)).toBe(70);
    });

    it('is capped at the Vega-Lite default', () => {
        expect(axisLabelLimit(1000)).toBe(200);
    });
});

describe('isIgnoredVegaWarning', () => {
    it('ignores that a dimension given by the rows does not fit', () => {
        expect(isIgnoredVegaWarning('Dropping "fit-y" because spec has discrete height.')).toBe(true);
        expect(isIgnoredVegaWarning('Dropping "fit" because spec has discrete width and height.')).toBe(true);
    });

    it('keeps other warnings', () => {
        expect(isIgnoredVegaWarning('Infinite extent for field "value": [Infinity, -Infinity]')).toBe(false);
        expect(isIgnoredVegaWarning(undefined)).toBe(false);
    });
});
