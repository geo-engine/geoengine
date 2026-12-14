import {describe, expect, it} from 'vitest';
import {suggestDatasetName} from './upload.component';

describe('suggestDatasetName', () => {
    it('replaces characters that a dataset name must not contain', () => {
        expect(suggestDatasetName('Ports in Germany (2024)')).toBe('Ports_in_Germany__2024_');
        expect(suggestDatasetName('ndvi_2014')).toBe('ndvi_2014');
    });
});
