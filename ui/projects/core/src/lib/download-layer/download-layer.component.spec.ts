import {describe, expect, it} from 'vitest';
import {RasterResultDescriptor} from '@geoengine/api-client';
import {SpatialReference} from '@geoengine/common';
import {sourceResolution} from './download-layer.component';

const resultDescriptor = {
    spatialReference: 'EPSG:4326',
    spatialGrid: {spatialGrid: {geoTransform: {originCoordinate: {x: -180, y: 90}, xPixelSize: 0.1, yPixelSize: -0.2}}},
} as RasterResultDescriptor;

describe('sourceResolution', () => {
    it('takes the pixel size of the raster', () => {
        expect(sourceResolution(SpatialReference.fromSrsString('EPSG:4326'), resultDescriptor)).toEqual({x: 0.1, y: 0.2});
    });

    it('fails in another projection', () => {
        expect(() => sourceResolution(SpatialReference.fromSrsString('EPSG:3857'), resultDescriptor)).toThrow(/EPSG:4326/);
    });
});
