import {describe, expect, it} from 'vitest';
import {RasterDataTypes} from '@geoengine/common';
import {outputDataTypeOptions} from './output-data-types';

describe('outputDataTypeOptions', () => {
    it('lists all data types and marks the one of the input', () => {
        const options = outputDataTypeOptions(RasterDataTypes.Float32);

        expect(options.map((option) => option.dataType)).toEqual(RasterDataTypes.ALL_DATATYPES);
        expect(options.filter((option) => option.isLikeInput).map((option) => option.dataType)).toEqual([RasterDataTypes.Float32]);
    });

    it('marks no data type without an input', () => {
        expect(outputDataTypeOptions(undefined).some((option) => option.isLikeInput)).toBe(false);
    });
});
