import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {UploadProgress, xhrFetch} from './xhr-fetch';

/** A stand-in for `XMLHttpRequest` that the test drives by hand */
class FakeXhr {
    static last?: FakeXhr;

    method?: string;
    url?: string;
    body?: unknown;
    headers: Record<string, string> = {};
    withCredentials = false;
    responseType = '';
    status = 0;
    statusText = '';
    response: unknown = null;
    responseHeaders = '';
    aborted = false;
    upload: {onprogress?: (event: {lengthComputable: boolean; loaded: number; total: number}) => void} = {};
    onload?: () => void;
    onerror?: () => void;
    ontimeout?: () => void;
    onabort?: () => void;

    constructor() {
        FakeXhr.last = this;
    }

    open(method: string, url: string): void {
        this.method = method;
        this.url = url;
    }

    setRequestHeader(key: string, value: string): void {
        this.headers[key] = value;
    }

    getAllResponseHeaders(): string {
        return this.responseHeaders;
    }

    send(body: unknown): void {
        this.body = body;
    }

    abort(): void {
        this.aborted = true;
    }

    respond(status: number, body: string, headers = ''): void {
        this.status = status;
        this.response = new TextEncoder().encode(body).buffer;
        this.responseHeaders = headers;
        this.onload?.();
    }
}

describe('xhrFetch', () => {
    beforeEach(() => {
        FakeXhr.last = undefined;
        vi.stubGlobal('XMLHttpRequest', FakeXhr);
    });

    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('sends the request and resolves with the response', async () => {
        const body = new FormData();
        const response = xhrFetch(() => undefined)('https://example.com/api/upload', {
            method: 'POST',
            // eslint-disable-next-line @typescript-eslint/naming-convention
            headers: {Authorization: 'Bearer token', 'User-Agent': 'OpenAPI-Generator/typescript'},
            body,
        });

        const xhr = FakeXhr.last!;
        expect(xhr.method).toBe('POST');
        expect(xhr.url).toBe('https://example.com/api/upload');
        expect(xhr.headers['authorization']).toBe('Bearer token');
        expect(xhr.headers['user-agent']).toBeUndefined();
        expect(xhr.body).toBe(body);

        xhr.respond(200, '{"id":"upload-id"}', 'Content-Type: application/json\r\nX-Test: a: b\r\n');

        const result = await response;
        expect(result.status).toBe(200);
        expect(result.headers.get('content-type')).toBe('application/json');
        expect(result.headers.get('x-test')).toBe('a: b');
        expect(await result.json()).toEqual({id: 'upload-id'});
    });

    it('reports the progress of the upload', () => {
        const progress: Array<UploadProgress> = [];
        void xhrFetch((p) => progress.push(p))('https://example.com/api/upload', {method: 'POST'});

        const xhr = FakeXhr.last!;
        xhr.upload.onprogress?.({lengthComputable: false, loaded: 1, total: 0});
        xhr.upload.onprogress?.({lengthComputable: true, loaded: 5, total: 10});

        expect(progress).toEqual([{loaded: 5, total: 10}]);
    });

    it('resolves a response without body for 204', async () => {
        const response = xhrFetch(() => undefined)('https://example.com/api/x', {method: 'DELETE'});
        FakeXhr.last!.respond(204, '');

        expect((await response).status).toBe(204);
    });

    it('rejects on a network error', async () => {
        const response = xhrFetch(() => undefined)('https://example.com/api/x');
        FakeXhr.last!.onerror?.();

        await expect(response).rejects.toThrow(TypeError);
    });

    it('aborts the request with the signal', async () => {
        const controller = new AbortController();
        const response = xhrFetch(() => undefined)('https://example.com/api/x', {signal: controller.signal});

        controller.abort();

        await expect(response).rejects.toThrow();
        expect(FakeXhr.last!.aborted).toBe(true);
    });

    it('rejects when the browser aborts the request or it times out', async () => {
        const aborted = xhrFetch(() => undefined)('https://example.com/api/x');
        FakeXhr.last!.onabort?.();
        await expect(aborted).rejects.toThrow('The request was aborted');

        const timedOut = xhrFetch(() => undefined)('https://example.com/api/x');
        FakeXhr.last!.ontimeout?.();
        await expect(timedOut).rejects.toThrow(TypeError);
    });

    it('stops listening to the signal once the request is done', async () => {
        const controller = new AbortController();
        const removeEventListener = vi.spyOn(controller.signal, 'removeEventListener');
        const response = xhrFetch(() => undefined)('https://example.com/api/x', {signal: controller.signal});

        FakeXhr.last!.respond(200, '{}');
        await response;

        expect(removeEventListener).toHaveBeenCalledWith('abort', expect.any(Function));
        controller.abort();
        expect(FakeXhr.last!.aborted).toBe(false);
    });
});
