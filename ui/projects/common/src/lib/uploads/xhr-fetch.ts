import {FetchAPI} from '@geoengine/api-client';

/** The bytes of a request body that are sent so far */
export interface UploadProgress {
    loaded: number;
    total: number;
}

/**
 * Headers that the browser sets itself: `fetch` drops them silently, but `XMLHttpRequest` logs an error for each.
 * The API client sets a `User-Agent`, for example.
 */
const FORBIDDEN_HEADERS = new Set([
    'accept-charset',
    'accept-encoding',
    'connection',
    'content-length',
    'cookie',
    'date',
    'expect',
    'host',
    'keep-alive',
    'origin',
    'referer',
    'te',
    'trailer',
    'transfer-encoding',
    'upgrade',
    'user-agent',
    'via',
]);

/** Status codes whose response must not have a body */
const NULL_BODY_STATUS = new Set([101, 103, 204, 205, 304]);

/**
 * A `fetch` that sends the request with an `XMLHttpRequest` and reports the progress of the upload.
 *
 * `fetch` cannot report how much of a request body is sent, so the API client gets this as its `fetchApi` for uploads.
 */
export function xhrFetch(onUploadProgress: (progress: UploadProgress) => void): FetchAPI {
    return (input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> =>
        new Promise<Response>((resolve, reject) => {
            const signal = init.signal;
            if (signal?.aborted) {
                reject(abortReason(signal));
                return;
            }

            const xhr = new XMLHttpRequest();
            xhr.open(init.method ?? 'GET', input instanceof Request ? input.url : input.toString());
            new Headers(init.headers).forEach((value, key) => {
                if (!FORBIDDEN_HEADERS.has(key) && !key.startsWith('sec-') && !key.startsWith('proxy-')) {
                    xhr.setRequestHeader(key, value);
                }
            });
            xhr.withCredentials = init.credentials === 'include';
            xhr.responseType = 'arraybuffer';

            xhr.upload.onprogress = (event): void => {
                if (event.lengthComputable) {
                    onUploadProgress({loaded: event.loaded, total: event.total});
                }
            };
            const onAbort = (): void => {
                xhr.abort();
                reject(abortReason(signal));
            };
            const settle = (settleWith: () => void) => (): void => {
                signal?.removeEventListener('abort', onAbort);
                settleWith();
            };
            xhr.onload = settle(() => {
                const body = NULL_BODY_STATUS.has(xhr.status) ? null : (xhr.response as ArrayBuffer);
                resolve(
                    new Response(body, {
                        status: xhr.status,
                        statusText: xhr.statusText,
                        headers: parseHeaders(xhr.getAllResponseHeaders()),
                    }),
                );
            });
            // like `fetch`, which rejects with a `TypeError` if the request does not complete
            xhr.onerror = settle(() => reject(new TypeError('Network request failed')));
            xhr.ontimeout = settle(() => reject(new TypeError('Network request timed out')));
            // aborted by the browser, or by the signal, which rejected already
            xhr.onabort = settle(() => reject(abortReason()));
            signal?.addEventListener('abort', onAbort, {once: true});

            xhr.send((init.body as XMLHttpRequestBodyInit | null | undefined) ?? null);
        });
}

/** The reason of an aborted request, like `fetch` rejects with it */
function abortReason(signal?: AbortSignal | null): Error {
    return signal?.reason instanceof Error ? signal.reason : new DOMException('The request was aborted', 'AbortError');
}

/** Parses the headers of `XMLHttpRequest.getAllResponseHeaders()` */
function parseHeaders(rawHeaders: string): Headers {
    const headers = new Headers();
    for (const line of rawHeaders.trim().split(/[\r\n]+/)) {
        const separator = line.indexOf(':');
        if (separator > 0) {
            headers.append(line.slice(0, separator).trim(), line.slice(separator + 1).trim());
        }
    }
    return headers;
}
