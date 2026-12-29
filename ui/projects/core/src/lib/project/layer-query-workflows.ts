import {GeoJson, LineSimplification, ProcessingGraph, RasterOperator, VectorOperator, VisualPointClustering} from '@geoengine/api-client';
import {
    ClusteredPointSymbology,
    LayerMetadata,
    OperatorWrapping,
    PointSymbology,
    SpatialReference,
    VectorColumnDataTypes,
    VectorLayerMetadata,
    WrappedProcessingGraph,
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
 * The result says which operators it put on top, so that errors can name the failed operator in the actual workflow.
 */
export function createClusteredPointLayerQueryWorkflow(
    workflow: ProcessingGraph,
    metadata: VectorLayerMetadata,
    mapSpatialReference: SpatialReference,
    resolution: number,
): WrappedProcessingGraph {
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

    const projected = createProjectedOperator(workflow.operator, metadata, mapSpatialReference);
    const operator: VisualPointClustering = {
        type: 'VisualPointClustering',
        params: {
            minRadiusPx: PointSymbology.DEFAULT_POINT_RADIUS,
            deltaPx: ClusteredPointSymbology.DELTA_PX,
            resolution,
            radiusColumn: ClusteredPointSymbology.RADIUS_COLUMN,
            countColumn: ClusteredPointSymbology.COUNT_COLUMN,
            columnAggregates,
        },
        sources: {
            vector: projected.operator,
        },
    };
    return {
        processingGraph: {type: 'Vector', operator},
        wrapping: projected.wrapping.wrappedIn(operator),
    };
}

/**
 * In order to visualize simplified lines and polygons, we need to create a temporary workflow.
 * This puts a new operator on top of the actual workflow.
 * The result says which operators it put on top, so that errors can name the failed operator in the actual workflow.
 */
export function createSimplifiedLinesOrPolygonsLayerQueryWorkflow(
    workflow: ProcessingGraph,
    metadata: VectorLayerMetadata,
    mapSpatialReference: SpatialReference,
    resolution: number,
): WrappedProcessingGraph {
    if (workflow.type !== 'Vector') {
        throw new Error('Cannot create simplified lines or polygons layer for a non-Vector processing graph.');
    }

    const projected = createProjectedOperator(workflow.operator, metadata, mapSpatialReference);
    const operator: LineSimplification = {
        type: 'LineSimplification',
        params: {
            algorithm: 'douglasPeucker',
            epsilon: resolution, // derived by query resolution
        },
        sources: {
            vector: projected.operator,
        },
    };
    return {
        processingGraph: {type: 'Vector', operator},
        wrapping: projected.wrapping.wrappedIn(operator),
    };
}

/** An operator with the operators that the app put on top of the operator it was derived from */
interface WrappedOperator<Operator extends RasterOperator | VectorOperator> {
    readonly operator: Operator;
    readonly wrapping: OperatorWrapping;
}

/**
 * Creates a projected operator if the layer has not the target spatial reference.
 */
function createProjectedOperator<Operator extends RasterOperator | VectorOperator>(
    inputOperator: Operator,
    metadata: LayerMetadata,
    targetSpatialReference: SpatialReference,
): WrappedOperator<Operator> {
    if (metadata.spatialReference.equals(targetSpatialReference)) {
        return {operator: inputOperator, wrapping: OperatorWrapping.NONE};
    }

    const operator = {
        type: 'Reprojection',
        params: {
            targetSpatialReference: targetSpatialReference.srsString,
        },
        sources: {
            source: inputOperator,
        },
    } as Operator;
    return {operator, wrapping: OperatorWrapping.NONE.wrappedIn(operator)};
}
