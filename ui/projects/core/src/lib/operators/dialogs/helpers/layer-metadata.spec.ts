import {ApplicationRef, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {describe, expect, it, vi} from 'vitest';
import {
    LayerMetadata,
    PointSymbology,
    SpatialReference,
    VectorColumnDataTypes,
    VectorDataTypes,
    VectorLayer,
    VectorLayerMetadata,
} from '@geoengine/common';
import {layerMetadataResource, vectorColumns} from './layer-metadata';

const metadata = new VectorLayerMetadata(
    VectorDataTypes.MultiPoint,
    SpatialReference.fromSrsString('EPSG:4326'),
    {name: VectorColumnDataTypes.Text, population: VectorColumnDataTypes.Int, area: VectorColumnDataTypes.Float},
    {},
);

const layer = new VectorLayer({
    id: 'points',
    name: 'Points',
    processingGraphId: 'points-graph',
    isLegendVisible: false,
    isVisible: true,
    symbology: PointSymbology.fromPointSymbologyDict({
        type: 'point',
        radius: {type: 'static', value: 5},
        stroke: {width: {type: 'static', value: 1}, color: {type: 'static', color: [0, 0, 0, 255]}},
        fillColor: {type: 'static', color: [255, 0, 0, 255]},
    }),
});

describe('vectorColumns', () => {
    it('lists all columns', () => {
        expect(vectorColumns(metadata)).toEqual(['name', 'population', 'area']);
    });

    it('lists the columns of the data types', () => {
        expect(vectorColumns(metadata, [VectorColumnDataTypes.Int, VectorColumnDataTypes.Float])).toEqual(['population', 'area']);
    });

    it('is empty without vector metadata', () => {
        expect(vectorColumns(undefined)).toEqual([]);
    });
});

describe('layerMetadataResource', () => {
    async function loaded(): Promise<void> {
        await TestBed.inject(ApplicationRef).whenStable();
    }

    it('loads the metadata of the selected layer', async () => {
        const selected = signal<VectorLayer | null>(null);
        const layerMetadata = vi.fn((): Promise<LayerMetadata> => Promise.resolve(metadata));
        const metadataResource = TestBed.runInInjectionContext(() => layerMetadataResource({layerMetadata}, selected));

        await loaded();
        expect(metadataResource.value()).toBeUndefined();
        expect(layerMetadata).not.toHaveBeenCalled();

        selected.set(layer);
        await loaded();
        expect(metadataResource.value()).toBe(metadata);
        expect(layerMetadata).toHaveBeenCalledWith(layer);
    });

    it('is undefined if the metadata cannot be loaded', async () => {
        const layerMetadata = vi.fn((): Promise<LayerMetadata> => Promise.reject(new Error('no metadata')));
        const metadataResource = TestBed.runInInjectionContext(() => layerMetadataResource({layerMetadata}, () => layer));

        await loaded();
        expect(metadataResource.value()).toBeUndefined();
        expect(metadataResource.error()).toBeUndefined();
    });
});
