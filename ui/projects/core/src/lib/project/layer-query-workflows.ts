import {ClusteringTime, GeoJson, LineSimplification, ProcessingGraph, RasterOperator, VectorOperator} from '@geoengine/api-client';
import {
    ClusteredPointSymbology,
    LayerMetadata,
    PointSymbology,
    SpatialReference,
    VectorColumnDataTypes,
    VectorLayerMetadata,
} from '@geoengine/common';

/**
 * Copies the time of each feature into its properties, so that the data table shows it as columns.
 */
export function addTimeToProperties(x: GeoJson): void {
    x['features'].forEach((element: Record<string, Record<string, string>>) => {
        const start: string = element['when']['start'];
        const end: string = element['when']['end'];
        element['properties']['_____table__start'] = start;
        element['properties']['_____table__end'] = end;
    });
}

/**
 * In order to visually cluster points depending on the symbology, we need to create a temporary workflow
 * This puts a new operator on top of the actual workflow.
 */
export function createClusteredPointLayerQueryWorkflow(
    workflow: ProcessingGraph,
    metadata: VectorLayerMetadata,
    mapSpatialReference: SpatialReference,
    resolution: number,
    time: ClusteringTime,
): ProcessingGraph {
    if (workflow.type !== 'Vector') {
        throw new Error('Cannot create clustered point layer for a non-Vector processing graph.');
    }

    const columnAggregates: Record<
        string,
        {
            columnName: string;
            aggregateType: 'meanNumber' | 'stringSample' | 'null';
        }
    > = {};

    for (const [columnName, dataType] of metadata.dataTypes.entries()) {
        let aggregateType: 'meanNumber' | 'stringSample' | 'null';
        switch (dataType) {
            case VectorColumnDataTypes.Category:
            case VectorColumnDataTypes.Float:
            case VectorColumnDataTypes.Int:
                aggregateType = 'meanNumber';
                break;
            case VectorColumnDataTypes.Text:
            case VectorColumnDataTypes.DateTime:
                aggregateType = 'stringSample';
                break;
            default:
                aggregateType = 'null';
        }

        columnAggregates[columnName] = {
            columnName,
            aggregateType,
        };
    }

    return {
        type: 'Vector',
        operator: {
            type: 'VisualPointClustering',
            params: {
                minRadiusPx: PointSymbology.DEFAULT_POINT_RADIUS,
                deltaPx: ClusteredPointSymbology.DELTA_PX,
                resolution,
                radiusColumn: ClusteredPointSymbology.RADIUS_COLUMN,
                countColumn: ClusteredPointSymbology.COUNT_COLUMN,
                columnAggregates,
                time,
                // the table shows when the points of a circle were recorded, clipped to the time slice
                circleTime: 'points',
            },
            sources: {
                vector: createProjectedOperator(workflow.operator, metadata, mapSpatialReference),
            },
        },
    };
}

/**
 * In order to visualize simplified lines and polygons, we need to create a temporary workflow.
 * This puts a new operator on top of the actual workflow.
 */
export function createSimplifiedLinesOrPolygonsLayerQueryWorkflow(
    workflow: ProcessingGraph,
    metadata: VectorLayerMetadata,
    mapSpatialReference: SpatialReference,
    resolution: number,
): ProcessingGraph {
    if (workflow.type === 'Plot') {
        throw new Error('Cannot create simplified lines or polygons layer for a Plot processing graph.');
    }

    return {
        type: 'Vector',
        operator: {
            type: 'LineSimplification',
            params: {
                algorithm: 'douglasPeucker',
                epsilon: resolution, // derived by query resolution
            },
            sources: {
                vector: createProjectedOperator(workflow.operator, metadata, mapSpatialReference),
            },
        } as LineSimplification,
    };
}

/**
 * Creates a projected operator if the layer has not the target spatial reference.
 */
function createProjectedOperator<Operator extends RasterOperator | VectorOperator>(
    inputOperator: Operator,
    metadata: LayerMetadata,
    targetSpatialReference: SpatialReference,
): Operator {
    if (metadata.spatialReference.equals(targetSpatialReference)) {
        return inputOperator;
    }

    return {
        type: 'Reprojection',
        params: {
            targetSpatialReference: targetSpatialReference.srsString,
        },
        sources: {
            source: inputOperator,
        },
    } as Operator;
}
