import {FailedOperator, FetchError, OperatorAncestor, ProblemDetails, ResponseError} from '@geoengine/api-client';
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

/** The header in which the backend sends the id of a request */
const REQUEST_ID_HEADER = 'x-request-id';

/** The lowest status of an error of the server or of an external service, whose request id the user is asked to report */
const MIN_SERVER_ERROR_STATUS = 500;

/** The status of an operation that was cancelled, the non-standard `499 Client Closed Request` */
const CANCELLED_STATUS = 499;

interface GeoEngineErrorOptions {
    /** The response of the backend, if it answered */
    readonly response?: ErrorHttpResponse;
    /** The status of the error, if it differs from the status of the response, e.g., the `status` of problem details */
    readonly status?: number;
    /** Whether the message tells the user what went wrong, e.g., not for a request that did not reach the backend */
    readonly isMessageHelpful?: boolean;
    /** The causes of the message, the most direct cause first */
    readonly causes?: ReadonlyArray<string>;
    /** The id of the request in the log of the backend */
    readonly requestId?: string;
    /** Whether retrying the same request may succeed, if the backend said so */
    readonly retryable?: boolean;
    /** The operator of the submitted processing graph that failed, if the backend named it */
    readonly operator?: FailedOperator;
}

/**
 * One message of an error: its detail or one of its causes.
 *
 * A multi-line message, e.g., the output of the expression parser that points at a column with a caret, is preformatted:
 * it keeps its line breaks and indentation and is shown in a fixed-width font.
 * A single-line message is shown as normal text.
 */
export interface ErrorMessagePart {
    readonly text: string;
    readonly multiLine: boolean;
}

/** The part of a message, multi-line if it contains a line break */
export function errorMessagePart(text: string): ErrorMessagePart {
    return {text, multiLine: /\r?\n/.test(text.trimEnd())};
}

/** The separator of the operators from the root operator of a processing graph down to a failed operator */
const BREADCRUMB_SEPARATOR = ' → ';

/** An operator of a breadcrumb, e.g., `GdalSource`, or `GdalSource (input 2)` if a sibling has the same name */
function breadcrumbLevel({name, input}: OperatorAncestor): string {
    return typeof input === 'number' ? `${name} (input ${input})` : name;
}

/**
 * The operators from the root operator of a processing graph down to a failed operator,
 * e.g., `RasterTypeConversion → Expression → GdalSource`.
 */
export function operatorBreadcrumb(operator: FailedOperator): string {
    return [...operator.ancestors, operator].map(breadcrumbLevel).join(BREADCRUMB_SEPARATOR);
}

/** A message in one line: the line breaks and indentation of a multi-line message collapse into single spaces */
function singleLine(part: ErrorMessagePart): string {
    return part.multiLine ? part.text.replace(/\s+/g, ' ').trim() : part.text;
}

/**
 * An error of the Geo Engine, e.g., the error response of the backend to a request.
 *
 * The backend answers with problem details of [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457).
 * Their `detail` is the `message` of the error, and the last path segment of their `type` its {@link GeoEngineError#code},
 * e.g., `unknown-dataset-name`.
 * Use {@link GeoEngineError.from} to describe any error of a request alike.
 */
export class GeoEngineError extends Error {
    /** The response of the backend, if it answered */
    readonly response?: ErrorHttpResponse;
    /**
     * The status of the error, or `undefined` if the backend did not answer.
     *
     * It is the `status` of the problem details, which may differ from the status of the response: a failed WMS request
     * answers with HTTP status 200 and problem details that name the status of the error.
     * Without problem details, it is the status of the response.
     */
    readonly status?: number;
    /** The causes of the message, the most direct cause first */
    readonly causes: ReadonlyArray<string>;
    /** The id of the request in the log of the backend, to report to an administrator */
    readonly requestId?: string;
    /** Whether retrying the same request may succeed, or `undefined` if the backend did not say */
    readonly retryable?: boolean;
    /** The operator of the submitted processing graph that failed, if the backend named it */
    readonly operator?: FailedOperator;
    private readonly isMessageHelpful: boolean;

    constructor(
        code: string,
        message: string,
        {response, status, isMessageHelpful = true, causes = [], requestId, retryable, operator}: GeoEngineErrorOptions = {},
    ) {
        super(message);
        this.name = code;
        this.response = response;
        this.status = status ?? response?.status;
        this.isMessageHelpful = isMessageHelpful;
        this.causes = causes;
        this.requestId = requestId;
        this.retryable = retryable;
        this.operator = operator;
    }

    /** The same error with another failed operator, or none, e.g., relative to a processing graph that the app wrapped */
    withOperator(operator: FailedOperator | undefined): GeoEngineError {
        return new GeoEngineError(this.code, this.message, {
            response: this.response,
            status: this.status,
            isMessageHelpful: this.isMessageHelpful,
            causes: this.causes,
            requestId: this.requestId,
            retryable: this.retryable,
            operator,
        });
    }

    /** The code of the error, e.g., `unknown-dataset-name` for a problem of the backend */
    get code(): string {
        return this.name;
    }

    /** What happened, i.e., the `detail` of a problem of the backend, without its causes, e.g., ``The variable `y` was not defined`` */
    get detail(): string {
        return this.message;
    }

    /** The detail and the causes, the most direct cause first, each with whether it is multi-line */
    get parts(): ReadonlyArray<ErrorMessagePart> {
        return [this.message, ...this.causes].map(errorMessagePart);
    }

    /**
     * The message with its causes in one line, e.g., for a snack bar: ``The variable `y` was not defined: --> 1:9 | …``.
     * The line breaks of multi-line messages are collapsed.
     */
    get text(): string {
        return this.parts.map(singleLine).join(': ');
    }

    /**
     * The line that names the failed operator, e.g., `Failed operator: RasterTypeConversion → Expression → GdalSource`,
     * or `undefined` if the error occurred in no operator or in the root operator of the processing graph.
     *
     * The root operator is the one that the user edits or submits, so naming it adds nothing.
     */
    get failedOperatorLine(): string | undefined {
        if (!this.operator?.ancestors.length) return undefined;
        return `Failed operator: ${operatorBreadcrumb(this.operator)}`;
    }

    /**
     * The request id that the user should report to an administrator, or `undefined` if the user can fix the error themselves.
     *
     * Only errors of the server and of external services (status 5xx) ask to report the request id, e.g., the neutral text of
     * an internal error "Please report the request id to the administrator.", so only they offer it.
     * Other errors, e.g., a wrong password or a typo in an expression, keep their text short.
     * It is decided by the {@link GeoEngineError#status} of the error, not of the response, which is 200 for an exception of WMS.
     */
    get reportableRequestId(): string | undefined {
        if (this.status === undefined || this.status < MIN_SERVER_ERROR_STATUS) return undefined;
        return this.requestId;
    }

    /** Whether the backend answered that the operation was cancelled (status 499) */
    get isCancelled(): boolean {
        return this.status === CANCELLED_STATUS;
    }

    /** The error of a problem details response of the backend */
    static fromProblem(problem: ProblemDetails, response?: ErrorHttpResponse): GeoEngineError {
        return new GeoEngineError(problemCode(problem.type), problem.detail, {
            response: response ?? {status: problem.status, statusText: problem.title},
            status: typeof problem.status === 'number' ? problem.status : undefined,
            causes: problem.causes ?? [],
            requestId: problem.requestId,
            retryable: problem.retryable,
            operator: problem.operator ?? undefined,
        });
    }

    /**
     * The error of a response of the backend with the given body, which may be problem details.
     * A body that is no problem details object, e.g., the HTML page of a proxy, gives an error with the status as its code.
     */
    static fromResponseBody(body: string, response: ErrorHttpResponse, requestId?: string): GeoEngineError {
        const problem = parseProblemDetails(body);
        if (problem) return GeoEngineError.fromProblem(problem, response);
        return new GeoEngineError(`${response.status}`, response.statusText, {response, requestId, isMessageHelpful: false});
    }

    /**
     * Describes any error as a Geo Engine error:
     * - the problem details of the backend, if the API client failed with a `ResponseError`
     * - the status of a response without problem details in its body
     * - the name and message of any other error, e.g., of a request that did not reach the backend (`FetchError`)
     *
     * It reads a copy of the body of the response, so that it stays readable for others.
     */
    static async from(error: unknown): Promise<GeoEngineError> {
        if (error instanceof GeoEngineError) return error;
        if (error instanceof ResponseError) {
            const {status, statusText, headers} = error.response;
            const body = await error.response
                .clone()
                .text()
                .catch(() => '');
            return GeoEngineError.fromResponseBody(body, {status, statusText}, headers.get(REQUEST_ID_HEADER) ?? undefined);
        }
        // it has no helpful message, e.g., `Failed to fetch`
        if (error instanceof FetchError) return new GeoEngineError(error.name, error.message, {isMessageHelpful: false});

        const message = errorMessage(error, '');
        return new GeoEngineError(error instanceof Error ? error.name : 'Error', message, {isMessageHelpful: message !== ''});
    }

    /** The text for the user of an error of unknown type, see {@link GeoEngineError.from} and {@link GeoEngineError#toText} */
    static async toText(error: unknown, defaultMessage: string): Promise<string> {
        return (await GeoEngineError.from(error)).toText(defaultMessage);
    }

    /**
     * The text for the user with the causes in one line, or `defaultMessage` if the error has no helpful message,
     * e.g., when the backend was not reachable.
     * It ends with the failed operator if it is not the root operator, see {@link GeoEngineError#failedOperatorLine},
     * e.g., ``The variable `B` was not defined (Failed operator: RasterTypeConversion → Expression)``.
     * It never contains the request id; see {@link GeoEngineError#reportableRequestId}.
     */
    toText(defaultMessage: string): string {
        if (!this.isMessageHelpful) return defaultMessage;
        const operatorLine = this.failedOperatorLine;
        return operatorLine ? `${this.text} (${operatorLine})` : this.text;
    }

    /**
     * The parts for the user, or only `defaultMessage` if the error has no helpful message, see {@link GeoEngineError#toText}.
     * The failed operator is no part of the message: a multi-line view shows it in a line of its own,
     * see {@link GeoEngineError#failedOperatorLine}.
     */
    toParts(defaultMessage: string): ReadonlyArray<ErrorMessagePart> {
        return this.isMessageHelpful ? this.parts : [errorMessagePart(defaultMessage)];
    }
}

/**
 * The code of a problem type, i.e., its fragment, e.g., `unknown-dataset-name` of `https://geoengine.io/errors/#unknown-dataset-name`,
 * or the last path segment of a type without fragment
 */
export function problemCode(type: string): string {
    const hash = type.indexOf('#');
    if (hash >= 0 && hash < type.length - 1) {
        return type.slice(hash + 1);
    }
    const segments = type.split('/').filter((segment) => segment !== '');
    return segments.at(-1) ?? type;
}

/** The problem details in a response body, or `undefined` if it has none */
export function parseProblemDetails(body: string): ProblemDetails | undefined {
    try {
        const problem: unknown = JSON.parse(body);
        return isProblemDetails(problem) ? problem : undefined;
    } catch {
        return undefined;
    }
}

function isProblemDetails(body: unknown): body is ProblemDetails {
    return (
        typeof body === 'object' &&
        body !== null &&
        'type' in body &&
        'detail' in body &&
        typeof body.type === 'string' &&
        typeof body.detail === 'string' &&
        (!('causes' in body) ||
            body.causes === undefined ||
            (Array.isArray(body.causes) && body.causes.every((c) => typeof c === 'string')))
    );
}
