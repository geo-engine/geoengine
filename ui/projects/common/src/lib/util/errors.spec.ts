import {describe, expect, it} from 'vitest';
import {FailedOperator, FetchError, ProblemDetails, ResponseError} from '@geoengine/api-client';
import {GeoEngineError, errorMessagePart, operatorBreadcrumb, parseProblemDetails, problemCode} from './errors';

const REQUEST_ID = 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d';

const unknownBand: ProblemDetails = {
    type: 'https://geoengine.io/errors/#unknown-band',
    title: 'Unknown band',
    status: 400,
    detail: 'Could not initialize the operator',
    causes: ['Unknown band nir'],
    retryable: false,
    requestId: REQUEST_ID,
    operator: {
        name: 'GdalSource',
        path: [0, 0],
        ancestors: [{name: 'RasterTypeConversion'}, {name: 'Expression'}],
    },
};

const rootOperator: FailedOperator = {name: 'Expression', path: [], ancestors: []};

const ambiguousOperator: FailedOperator = {
    name: 'GdalSource',
    input: 1,
    path: [1, 0],
    ancestors: [{name: 'RasterStacker'}, {name: 'Expression', input: 2}],
};

const internal: ProblemDetails = {
    type: 'https://geoengine.io/errors/#internal',
    title: 'Internal server error',
    status: 500,
    detail: 'An internal error occurred. Please report the request id to the administrator.',
    retryable: false,
    requestId: REQUEST_ID,
};

function problemResponse(problem: ProblemDetails, statusText = ''): Response {
    return new Response(JSON.stringify(problem), {
        status: problem.status,
        statusText,
        headers: [
            ['content-type', 'application/problem+json'],
            ['x-request-id', problem.requestId],
        ],
    });
}

describe('GeoEngineError.from', () => {
    it('takes the problem details of a backend error response', async () => {
        const error = await GeoEngineError.from(new ResponseError(problemResponse(unknownBand, 'Bad Request')));

        expect(error.code).toBe('unknown-band');
        expect(error.message).toBe('Could not initialize the operator');
        expect(error.detail).toBe('Could not initialize the operator');
        expect(error.causes).toEqual(['Unknown band nir']);
        expect(error.requestId).toBe(REQUEST_ID);
        expect(error.retryable).toBe(false);
        expect(error.operator).toEqual(unknownBand.operator);
        expect(error.response).toEqual({status: 400, statusText: 'Bad Request'});
        expect(error.status).toBe(400);
    });

    it('leaves the body of the response readable for others', async () => {
        const response = problemResponse(unknownBand);

        await GeoEngineError.from(new ResponseError(response));

        expect(await response.json()).toEqual(unknownBand);
    });

    it('describes a response without problem details by its status and keeps the request id of the header', async () => {
        const response = new Response('<html>Bad Gateway</html>', {
            status: 502,
            statusText: 'Bad Gateway',
            headers: [['x-request-id', REQUEST_ID]],
        });
        const error = await GeoEngineError.from(new ResponseError(response));

        expect(error.code).toBe('502');
        expect(error.causes).toEqual([]);
        expect(error.requestId).toBe(REQUEST_ID);
        expect(error.retryable).toBeUndefined();
        expect(error.response).toEqual({status: 502, statusText: 'Bad Gateway'});
    });

    it('does not take a body in another format for problem details', async () => {
        const response = new Response(JSON.stringify({error: 'NotFound', message: 'Not Found'}), {status: 404, statusText: 'Not Found'});
        const error = await GeoEngineError.from(new ResponseError(response));

        expect(error.code).toBe('404');
        expect(error.toText('fallback')).toBe('fallback');
    });

    it('has no response for a request that did not reach the backend', async () => {
        const error = await GeoEngineError.from(new FetchError(new TypeError('Failed to fetch'), 'The request failed'));

        expect(error.code).toBe('FetchError');
        expect(error.response).toBeUndefined();
        expect(error.requestId).toBeUndefined();
    });
});

describe('GeoEngineError.toText', () => {
    it('shows the detail and the causes of a problem in one line, without the request id', async () => {
        expect(await GeoEngineError.toText(new ResponseError(problemResponse({...unknownBand, operator: undefined})), 'fallback')).toBe(
            'Could not initialize the operator: Unknown band nir',
        );
    });

    it('shows the neutral detail of an internal error without the request id', async () => {
        expect(await GeoEngineError.toText(new ResponseError(problemResponse(internal)), 'fallback')).toBe(
            'An internal error occurred. Please report the request id to the administrator.',
        );
    });

    it('falls back to the default message if the response has no problem details', async () => {
        const response = new Response('not json', {status: 500});
        expect(await GeoEngineError.toText(new ResponseError(response), 'fallback')).toBe('fallback');

        const withRequestId = new Response('not json', {status: 502, headers: [['x-request-id', REQUEST_ID]]});
        expect(await GeoEngineError.toText(new ResponseError(withRequestId), 'fallback')).toBe('fallback');
    });

    it('uses the message of other errors', async () => {
        expect(await GeoEngineError.toText(new Error('error message'), 'fallback')).toBe('error message');
        expect(await GeoEngineError.toText(undefined, 'fallback')).toBe('fallback');
    });

    it('uses the default message if the request did not reach the server', async () => {
        const error = new FetchError(
            new TypeError('Failed to fetch'),
            'The request failed and the interceptors did not return an alternative response',
        );
        expect(await GeoEngineError.toText(error, 'Could not load the layers')).toBe('Could not load the layers');
    });
});

describe('GeoEngineError.parts', () => {
    const parserSentence = 'The variable `y` was not defined. Available variables: `x`';
    const parserFrame = ' --> 1:9\n  |\n1 | 1 * x + y\n  |         ^';

    it('marks the messages that contain line breaks as multi-line', () => {
        const error = GeoEngineError.fromProblem({...unknownBand, detail: parserSentence, causes: [parserFrame]});

        expect(error.parts).toEqual([
            {text: parserSentence, multiLine: false},
            {text: parserFrame, multiLine: true},
        ]);
    });

    it('does not take a trailing line break for a multi-line message', () => {
        expect(errorMessagePart('Unknown band nir\n')).toEqual({text: 'Unknown band nir\n', multiLine: false});
    });

    it('collapses the line breaks in the one-line text, e.g., of a snack bar', () => {
        const error = GeoEngineError.fromProblem({...unknownBand, detail: parserSentence, causes: [parserFrame]});

        expect(error.text).toBe('The variable `y` was not defined. Available variables: `x`: --> 1:9 | 1 | 1 * x + y | ^');
        expect(error.text).not.toContain('\n');
    });

    it('has only the default message if the error has no helpful message', async () => {
        const error = await GeoEngineError.from(new FetchError(new TypeError('Failed to fetch'), 'The request failed'));

        expect(error.toParts('fallback')).toEqual([{text: 'fallback', multiLine: false}]);
    });
});

describe('GeoEngineError.reportableRequestId', () => {
    it('offers the request id of errors of the server and of external services', async () => {
        expect((await GeoEngineError.from(new ResponseError(problemResponse(internal)))).reportableRequestId).toBe(REQUEST_ID);

        const external = GeoEngineError.fromProblem({...internal, type: 'https://geoengine.io/errors/#stac-unreachable', status: 502});
        expect(external.reportableRequestId).toBe(REQUEST_ID);

        const withoutProblem = new Response('<html>Bad Gateway</html>', {status: 502, headers: [['x-request-id', REQUEST_ID]]});
        expect((await GeoEngineError.from(new ResponseError(withoutProblem))).reportableRequestId).toBe(REQUEST_ID);
    });

    it('does not offer the request id of errors that the user can fix', async () => {
        const error = await GeoEngineError.from(new ResponseError(problemResponse(unknownBand)));

        expect(error.requestId).toBe(REQUEST_ID);
        expect(error.reportableRequestId).toBeUndefined();
    });

    it('decides on the status of the problem, not of a response with HTTP status 200, e.g., of WMS', () => {
        const wmsException = GeoEngineError.fromResponseBody(JSON.stringify(internal), {status: 200, statusText: 'OK'});

        expect(wmsException.response?.status).toBe(200);
        expect(wmsException.status).toBe(500);
        expect(wmsException.reportableRequestId).toBe(REQUEST_ID);

        const wmsInvalidInput = GeoEngineError.fromResponseBody(JSON.stringify(unknownBand), {status: 200, statusText: 'OK'});
        expect(wmsInvalidInput.status).toBe(400);
        expect(wmsInvalidInput.reportableRequestId).toBeUndefined();
    });

    it('has none for errors without a response', async () => {
        expect((await GeoEngineError.from(new Error('error message'))).reportableRequestId).toBeUndefined();
    });
});

describe('GeoEngineError.isCancelled', () => {
    it('is true for the status of a cancelled operation, also in a response with HTTP status 200', () => {
        const cancelled: ProblemDetails = {
            type: 'https://geoengine.io/errors/#query-canceled',
            title: 'Query canceled',
            status: 499,
            detail: 'Query canceled',
            retryable: false,
            requestId: REQUEST_ID,
        };

        expect(GeoEngineError.fromProblem(cancelled).isCancelled).toBe(true);
        expect(GeoEngineError.fromResponseBody(JSON.stringify(cancelled), {status: 200, statusText: 'OK'}).isCancelled).toBe(true);
        expect(GeoEngineError.fromProblem(internal).isCancelled).toBe(false);
    });
});

describe('problemCode', () => {
    it('is the fragment of the problem type', () => {
        expect(problemCode('https://geoengine.io/errors/#unknown-dataset-name')).toBe('unknown-dataset-name');
    });

    it('is the last path segment of a problem type without fragment', () => {
        expect(problemCode('https://example.com/problems/out-of-credit')).toBe('out-of-credit');
        expect(problemCode('about:blank')).toBe('about:blank');
    });
});

describe('parseProblemDetails', () => {
    it('reads problem details and nothing else', () => {
        expect(parseProblemDetails(JSON.stringify(unknownBand))).toEqual(unknownBand);
        expect(parseProblemDetails('<html></html>')).toBeUndefined();
        expect(parseProblemDetails(JSON.stringify({error: 'NotFound', message: 'Not Found'}))).toBeUndefined();
        expect(parseProblemDetails(JSON.stringify({...unknownBand, causes: [1]}))).toBeUndefined();
    });
});

describe('GeoEngineError.failedOperatorLine', () => {
    it('names the operators from the root down to a failed operator below the root', () => {
        const error = GeoEngineError.fromProblem(unknownBand);

        expect(error.failedOperatorLine).toBe('Failed operator: RasterTypeConversion → Expression → GdalSource');
        expect(error.toText('fallback')).toBe(
            'Could not initialize the operator: Unknown band nir (Failed operator: RasterTypeConversion → Expression → GdalSource)',
        );
        expect(error.toParts('fallback').map((part) => part.text)).toEqual(['Could not initialize the operator', 'Unknown band nir']);
    });

    it('names no operator if the root operator failed', () => {
        const error = GeoEngineError.fromProblem({...unknownBand, operator: rootOperator});

        expect(error.failedOperatorLine).toBeUndefined();
        expect(error.toText('fallback')).toBe('Could not initialize the operator: Unknown band nir');
    });

    it('names no operator if an older backend sends only the path', () => {
        const {operator: _operator, ...withoutOperator} = unknownBand;
        const olderProblem = {...withoutOperator, operatorPath: '[0, 1]'};
        const error = GeoEngineError.fromResponseBody(JSON.stringify(olderProblem), {status: 400, statusText: 'Bad Request'});

        expect(error.operator).toBeUndefined();
        expect(error.failedOperatorLine).toBeUndefined();
        expect(error.toText('fallback')).toBe('Could not initialize the operator: Unknown band nir');
    });

    it('numbers the inputs of operators whose siblings have the same name', () => {
        expect(operatorBreadcrumb(ambiguousOperator)).toBe('RasterStacker → Expression (input 2) → GdalSource (input 1)');
    });
});
