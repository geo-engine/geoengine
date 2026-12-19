import {describe, expect, it} from 'vitest';
import {FailedOperator, ProblemDetails, ResponseError} from '@geoengine/api-client';
import {GeoEngineError} from './errors';
import {OperatorWrapping} from './operator-wrapping';

const clustering = OperatorWrapping.NONE.wrappedIn({type: 'VisualPointClustering'});
const clusteringAndReprojection = OperatorWrapping.NONE.wrappedIn({type: 'Reprojection'}).wrappedIn({type: 'VisualPointClustering'});

/** `ColumnRangeFilter` at the second input of `PointInPolygonFilter`, the root of the processing graph of the layer */
const failedInLayer: FailedOperator = {name: 'ColumnRangeFilter', input: 2, path: [1], ancestors: [{name: 'PointInPolygonFilter'}]};

const columnDoesNotExist = (operator?: FailedOperator): GeoEngineError =>
    new GeoEngineError('column-does-not-exist', 'Column does not exist', {status: 400, operator});

describe('OperatorWrapping', () => {
    it('strips the clustering on top of the processing graph of the layer', async () => {
        const error = columnDoesNotExist({
            name: 'ColumnRangeFilter',
            input: 2,
            path: [0, 1],
            ancestors: [{name: 'VisualPointClustering'}, {name: 'PointInPolygonFilter'}],
        });

        const unwrapped = (await clustering.unwrapError(error)) as GeoEngineError;

        expect(unwrapped.operator).toEqual(failedInLayer);
        expect(unwrapped.toText('')).toBe('Column does not exist (Failed operator: PointInPolygonFilter → ColumnRangeFilter (input 2))');
        expect(unwrapped.code).toBe('column-does-not-exist');
        expect(unwrapped.status).toBe(400);
    });

    it('strips the clustering and the reprojection on top of the processing graph of the layer', async () => {
        const error = columnDoesNotExist({
            name: 'ColumnRangeFilter',
            input: 2,
            path: [0, 0, 1],
            ancestors: [{name: 'VisualPointClustering'}, {name: 'Reprojection'}, {name: 'PointInPolygonFilter'}],
        });

        const unwrapped = (await clusteringAndReprojection.unwrapError(error)) as GeoEngineError;

        expect(unwrapped.operator).toEqual(failedInLayer);
        expect(unwrapped.failedOperatorLine).toBe('Failed operator: PointInPolygonFilter → ColumnRangeFilter (input 2)');
    });

    it('names no operator if a wrapping operator failed', async () => {
        const inClustering = columnDoesNotExist({name: 'VisualPointClustering', path: [], ancestors: []});
        const inReprojection = columnDoesNotExist({name: 'Reprojection', path: [0], ancestors: [{name: 'VisualPointClustering'}]});

        for (const error of [inClustering, inReprojection]) {
            const unwrapped = (await clusteringAndReprojection.unwrapError(error)) as GeoEngineError;
            expect(unwrapped.operator).toBeUndefined();
            expect(unwrapped.failedOperatorLine).toBeUndefined();
            expect(unwrapped.toText('')).toBe('Column does not exist');
        }
    });

    it('names no operator if the root of the processing graph of the layer failed', async () => {
        const error = columnDoesNotExist({name: 'PointInPolygonFilter', path: [0], ancestors: [{name: 'VisualPointClustering'}]});

        const unwrapped = (await clustering.unwrapError(error)) as GeoEngineError;

        expect(unwrapped.operator).toEqual({name: 'PointInPolygonFilter', path: [], ancestors: []});
        expect(unwrapped.failedOperatorLine).toBeUndefined();
    });

    it('leaves an error without a failed operator unchanged', async () => {
        const error = columnDoesNotExist();
        expect(await clustering.unwrapError(error)).toBe(error);

        const notAGeoEngineError = new Error('Failed to fetch');
        expect(await clustering.unwrapError(notAGeoEngineError)).toBe(notAGeoEngineError);
    });

    it('leaves an error unchanged if the ancestors do not start with the wrapping operators', async () => {
        const otherRoot = columnDoesNotExist({
            name: 'ColumnRangeFilter',
            input: 2,
            path: [0, 1],
            ancestors: [{name: 'LineSimplification'}, {name: 'PointInPolygonFilter'}],
        });
        const otherSource = columnDoesNotExist({
            name: 'ColumnRangeFilter',
            path: [1, 0],
            ancestors: [{name: 'VisualPointClustering'}, {name: 'PointInPolygonFilter'}],
        });
        const withoutReprojection = columnDoesNotExist({
            name: 'ColumnRangeFilter',
            input: 2,
            path: [0, 1],
            ancestors: [{name: 'VisualPointClustering'}, {name: 'PointInPolygonFilter'}],
        });

        expect(await clustering.unwrapError(otherRoot)).toBe(otherRoot);
        expect(await clustering.unwrapError(otherSource)).toBe(otherSource);
        expect(await clusteringAndReprojection.unwrapError(withoutReprojection)).toBe(withoutReprojection);
    });

    it('leaves every error unchanged without wrapping operators', async () => {
        const error = columnDoesNotExist(failedInLayer);
        expect(await OperatorWrapping.NONE.unwrapError(error)).toBe(error);
    });

    it('reads the failed operator of a response of the backend', async () => {
        const problem: ProblemDetails = {
            type: 'https://geoengine.io/errors/#column-does-not-exist',
            title: 'Bad Request',
            status: 400,
            detail: 'Column does not exist',
            retryable: false,
            requestId: 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d',
            operator: {
                name: 'ColumnRangeFilter',
                input: 2,
                path: [0, 1],
                ancestors: [{name: 'VisualPointClustering'}, {name: 'PointInPolygonFilter'}],
            },
        };
        const response = new Response(JSON.stringify(problem), {status: 400, headers: [['content-type', 'application/problem+json']]});

        const unwrapped = await GeoEngineError.from(await clustering.unwrapError(new ResponseError(response)));

        expect(unwrapped.operator).toEqual(failedInLayer);
        expect(unwrapped.requestId).toBe(problem.requestId);
    });
});
