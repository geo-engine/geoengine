import {describe, expect, it} from 'vitest';
import {RasterLayerMetadata} from '@geoengine/common';
import {columnNameErrors, defaultColumnNames} from './raster-vector-join.component';

/** The metadata of a raster with the given bands, which is all the column names need */
function raster(...bandNames: Array<string>): RasterLayerMetadata {
    return {bands: bandNames.map((name) => ({name}))} as unknown as RasterLayerMetadata;
}

describe('defaultColumnNames', () => {
    const rasters = [raster('ndvi'), raster('red', 'green')];

    it('proposes a suffix per raster and a name per band', () => {
        expect(defaultColumnNames('default', rasters)).toEqual([]);
        expect(defaultColumnNames('suffix', rasters)).toEqual(['_0', '_1']);
        expect(defaultColumnNames('names', rasters)).toEqual(['ndvi', 'red', 'green']);
    });
});

describe('columnNameErrors', () => {
    it('accepts new and distinct column names', () => {
        expect(columnNameErrors('names', ['ndvi', 'red'], [raster('ndvi', 'red')], ['id'])).toEqual([undefined, undefined]);
        expect(columnNameErrors('suffix', ['_0', '_1'], [raster('band'), raster('band')], ['band'])).toEqual([undefined, undefined]);
    });

    it('rejects empty names', () => {
        expect(columnNameErrors('names', [' '], [raster('ndvi')], [])).toEqual(['The name must be non-empty']);
    });

    it('rejects names of existing columns, also with suffixes', () => {
        expect(columnNameErrors('names', ['id'], [raster('ndvi')], ['id'])).toEqual(['Conflict with existing column names']);
        expect(columnNameErrors('suffix', ['_x'], [raster('band')], ['band_x'])).toEqual(['Conflict with existing column names']);
    });

    it('rejects duplicate names, also with suffixes', () => {
        expect(columnNameErrors('names', ['a', 'a'], [raster('x', 'y')], [])).toEqual(['Duplicate Name', 'Duplicate Name']);
        expect(columnNameErrors('suffix', ['_0', '_0'], [raster('band'), raster('band')], [])).toEqual([
            'Duplicate Name',
            'Duplicate Name',
        ]);
    });
});
