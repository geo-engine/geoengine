import {ErrorResponse, FetchError, ResponseError} from '@geoengine/api-client';
import {errorMessage} from './conversions';

/**
 * Error when getting an unexpected result type.
 */
export class UnexpectedResultType extends Error {
    constructor() {
        super('Unexpected Result Type');
    }
}

/** The HTTP response of the backend to a failed request */
export interface ErrorHttpResponse {
    readonly status: number;
    readonly statusText: string;
}

interface GeoEngineErrorOptions {
    /** The response of the backend, if it answered */
    readonly response?: ErrorHttpResponse;
    /** Whether the message tells the user what went wrong, e.g., not for a request that did not reach the backend */
    readonly isMessageHelpful?: boolean;
}

/**
 * An error of the Geo Engine, e.g., the error response of the backend to a request.
 *
 * Its `name` is the code of the error, e.g., `Unauthorized`.
 * Use {@link GeoEngineError.from} to describe any error of a request alike.
 */
export class GeoEngineError extends Error {
    /** The response of the backend, if it answered */
    readonly response?: ErrorHttpResponse;
    private readonly isMessageHelpful: boolean;

    constructor(error: string, message: string, {response, isMessageHelpful = true}: GeoEngineErrorOptions = {}) {
        super(message);
        this.name = error;
        this.response = response;
        this.isMessageHelpful = isMessageHelpful;
    }

    /** The code of the error, e.g., `Unauthorized` */
    get code(): string {
        return this.name;
    }

    static fromDict(dict: ErrorResponse, response?: ErrorHttpResponse): GeoEngineError {
        return new GeoEngineError(dict.error, dict.message, {response});
    }

    /**
     * Describes any error as a Geo Engine error:
     * - the error response of the backend with its code and message, if the API client failed with a `ResponseError`
     * - the status of a response without an error of the backend in its body
     * - the name and message of any other error, e.g., of a request that did not reach the backend (`FetchError`)
     *
     * It reads a copy of the body of the response, so that it stays readable for others.
     */
    static async from(error: unknown): Promise<GeoEngineError> {
        if (error instanceof GeoEngineError) return error;
        if (error instanceof ResponseError) {
            const {status, statusText} = error.response;
            const body = await errorResponseBody(error);
            const response = {status, statusText};
            return body
                ? GeoEngineError.fromDict(body, response)
                : new GeoEngineError(`${status}`, statusText, {response, isMessageHelpful: false});
        }
        // it has no helpful message, e.g., `Failed to fetch`
        if (error instanceof FetchError) return new GeoEngineError(error.name, error.message, {isMessageHelpful: false});

        const message = errorMessage(error, '');
        return new GeoEngineError(error instanceof Error ? error.name : 'Error', message, {isMessageHelpful: message !== ''});
    }

    /** The message for the user of an error of unknown type, see {@link GeoEngineError.from} and {@link GeoEngineError#toText} */
    static async toText(error: unknown, defaultMessage: string): Promise<string> {
        return (await GeoEngineError.from(error)).toText(defaultMessage);
    }

    /** The message for the user, or `defaultMessage` if the error has no helpful one, e.g., when the backend was not reachable */
    toText(defaultMessage: string): string {
        return this.isMessageHelpful ? this.message : defaultMessage;
    }
}

/** The error response of the backend in the body of a `ResponseError`, or `undefined` if it has none */
async function errorResponseBody(error: ResponseError): Promise<ErrorResponse | undefined> {
    const body: unknown = await error.response
        .clone()
        .json()
        .catch(() => undefined);
    return isErrorResponse(body) ? body : undefined;
}

function isErrorResponse(body: unknown): body is ErrorResponse {
    return (
        typeof body === 'object' &&
        body !== null &&
        'error' in body &&
        'message' in body &&
        typeof body.error === 'string' &&
        typeof body.message === 'string'
    );
}
