import {describe, expect, it} from 'vitest';
import {ProcessingGraph} from '@geoengine/api-client';
import {GeoEngineError, SpatialReference, VectorDataTypes, VectorLayerMetadata} from '@geoengine/common';
import {createClusteredPointLayerQueryWorkflow, createSimplifiedLinesOrPolygonsLayerQueryWorkflow} from './layer-query-workflows';

const WGS84 = SpatialReference.fromSrsString('EPSG:4326');
const WEB_MERCATOR = SpatialReference.fromSrsString('EPSG:3857');

const layerGraph: ProcessingGraph = {
    type: 'Vector',
    operator: {type: 'OgrSource', params: {data: 'ne_10m_ports'}},
};

const metadata = new VectorLayerMetadata(VectorDataTypes.MultiPoint, WGS84, {}, {});

/** The error of the backend for a failed `OgrSource` below the operators that the app put on top */
const failedSource = (...wrappingOperators: Array<string>): GeoEngineError =>
    new GeoEngineError('unknown-dataset-name', 'Unknown dataset', {
        operator: {
            name: 'OgrSource',
            path: wrappingOperators.map(() => 0),
            ancestors: wrappingOperators.map((name) => ({name})),
        },
    });

describe('layer query workflows', () => {
    it('describe the clustering on top of the processing graph of the layer', async () => {
        const {processingGraph, wrapping} = createClusteredPointLayerQueryWorkflow(layerGraph, metadata, WGS84, 1);

        expect(processingGraph.operator.type).toBe('VisualPointClustering');
        expect(wrapping.operators).toEqual([{name: 'VisualPointClustering', sourceIndex: 0}]);

        const unwrapped = (await wrapping.unwrapError(failedSource('VisualPointClustering'))) as GeoEngineError;
        expect(unwrapped.operator).toEqual({name: 'OgrSource', path: [], ancestors: []});
    });

    it('describe the reprojection below the clustering for another projection of the map', async () => {
        const {processingGraph, wrapping} = createClusteredPointLayerQueryWorkflow(layerGraph, metadata, WEB_MERCATOR, 1);

        expect(processingGraph.operator.type).toBe('VisualPointClustering');
        expect(wrapping.operators).toEqual([
            {name: 'VisualPointClustering', sourceIndex: 0},
            {name: 'Reprojection', sourceIndex: 0},
        ]);

        const unwrapped = (await wrapping.unwrapError(failedSource('VisualPointClustering', 'Reprojection'))) as GeoEngineError;
        expect(unwrapped.operator).toEqual({name: 'OgrSource', path: [], ancestors: []});
    });

    it('describe the simplification on top of the processing graph of the layer', () => {
        const {processingGraph, wrapping} = createSimplifiedLinesOrPolygonsLayerQueryWorkflow(layerGraph, metadata, WEB_MERCATOR, 1);

        expect(processingGraph.operator.type).toBe('LineSimplification');
        expect(wrapping.operators.map(({name}) => name)).toEqual(['LineSimplification', 'Reprojection']);
    });
});
