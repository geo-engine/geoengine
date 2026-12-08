import {describe, expect, it} from 'vitest';
import {gridColumns} from './map-utils';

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
