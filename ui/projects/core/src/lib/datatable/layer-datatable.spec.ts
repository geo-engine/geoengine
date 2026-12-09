import {describe, expect, it} from 'vitest';
import {datatableSubtitle} from './layer-datatable';

describe('datatableSubtitle', () => {
    it('counts the features', () => {
        expect(datatableSubtitle(13, 0)).toBe('13 features');
        expect(datatableSubtitle(1, 0)).toBe('1 feature');
        expect(datatableSubtitle(0, 0)).toBe('0 features');
    });

    it('counts the selected features', () => {
        expect(datatableSubtitle(13, 1)).toBe('13 features · 1 selected');
    });
});
