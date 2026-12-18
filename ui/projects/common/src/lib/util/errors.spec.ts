import {describe, expect, it} from 'vitest';
import {FetchError, ResponseError} from '@geoengine/api-client';
import {GeoEngineError} from './errors';

describe('GeoEngineError.from', () => {
    it('takes the code, the message and the status of a backend error response', async () => {
        const response = new Response(JSON.stringify({error: 'Unauthorized', message: 'no session'}), {
            status: 401,
            statusText: 'Unauthorized',
        });

        const error = await GeoEngineError.from(new ResponseError(response));

        expect(error.code).toBe('Unauthorized');
        expect(error.message).toBe('no session');
        expect(error.response).toEqual({status: 401, statusText: 'Unauthorized'});
    });

    it('leaves the body of the response readable for others', async () => {
        const response = new Response(JSON.stringify({error: 'Some', message: 'backend message'}), {status: 400});

        await GeoEngineError.from(new ResponseError(response));

        expect(await response.json()).toEqual({error: 'Some', message: 'backend message'});
    });

    it('describes a response without an error of the backend by its status', async () => {
        const error = await GeoEngineError.from(new ResponseError(new Response('not json', {status: 502, statusText: 'Bad Gateway'})));

        expect(error.code).toBe('502');
        expect(error.response).toEqual({status: 502, statusText: 'Bad Gateway'});
    });

    it('has no response for a request that did not reach the backend', async () => {
        const error = await GeoEngineError.from(new FetchError(new TypeError('Failed to fetch'), 'The request failed'));

        expect(error.code).toBe('FetchError');
        expect(error.response).toBeUndefined();
    });
});

describe('GeoEngineError.toText', () => {
    it('uses the message of a backend error response', async () => {
        const response = new Response(JSON.stringify({error: 'Some', message: 'backend message'}), {status: 400});
        expect(await GeoEngineError.toText(new ResponseError(response), 'fallback')).toBe('backend message');
    });

    it('falls back to the default message if the response has no message', async () => {
        const response = new Response('not json', {status: 500});
        expect(await GeoEngineError.toText(new ResponseError(response), 'fallback')).toBe('fallback');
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
