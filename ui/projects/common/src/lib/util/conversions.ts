import {utc} from 'moment';
import {Feature as OlFeature} from 'ol';
import {Extent as OlExtent} from 'ol/extent';
import OlFormatGeoJson from 'ol/format/GeoJSON';
import OlGeometry from 'ol/geom/Geometry';
import {BoundingBox2D as BBoxDict, FetchError, ResponseError} from '@geoengine/api-client';
import {Time} from '../time/time.model';

/**
 * Converts an `OlExtent` to an extent as a tuple of four numbers.
 * Throws an error if something went wrong.
 */
export const olExtentToTuple = (extent: OlExtent): [number, number, number, number] => {
    if (extent?.length !== 4) {
        throw Error('OlExtent must be of size 4');
    }
    return [extent[0], extent[1], extent[2], extent[3]];
};

export const extentToBboxDict = ([minx, miny, maxx, maxy]: [number, number, number, number]): BBoxDict => ({
    lowerLeftCoordinate: {
        x: minx,
        y: miny,
    },
    upperRightCoordinate: {
        x: maxx,
        y: maxy,
    },
});

export const bboxDictToExtent = (extent: BBoxDict): [number, number, number, number] => {
    const minx = extent.lowerLeftCoordinate.x;
    const miny = extent.lowerLeftCoordinate.y;
    const maxx = extent.upperRightCoordinate.x;
    const maxy = extent.upperRightCoordinate.y;

    return [minx, miny, maxx, maxy];
};

/**
 * Convert a unix timestamp in ms to an ISO timestamp string.
 */
export const unixTimestampToIsoString = (unixTimestamp: number): string => utc(unixTimestamp).toISOString();

export function hashCode(str: string): number {
    // java String#hashCode
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
        hash = str.charCodeAt(i) + ((hash << 5) - hash); // eslint-disable-line no-bitwise
    }
    return hash;
}

// TODO: use a faster hash function
export function featureToHash(feature: OlFeature<OlGeometry>): number {
    const jsonObj = new OlFormatGeoJson().writeFeatureObject(feature);
    // Only the geometry is hashed, the properties are left out on purpose.
    const {properties, ...jsonObjWithoutProperties} = jsonObj;
    const json = JSON.stringify(properties ? jsonObjWithoutProperties : jsonObj);

    return hashCode(json);
}

/**
 * Extracts a human-readable message from an error of unknown type, including the message of a backend error response.
 *
 * It reads the body of a `ResponseError` of the API client and falls back to `errorMessage` for all other errors.
 * A request that did not reach the server (`FetchError`) has no helpful message, so it gives the `defaultMessage`.
 */
export async function errorToText(error: unknown, defaultMessage: string): Promise<string> {
    if (error instanceof FetchError) {
        return defaultMessage;
    }
    if (!(error instanceof ResponseError)) {
        return errorMessage(error, defaultMessage);
    }
    const errorJson = (await error.response
        .clone()
        .json()
        .catch(() => ({}))) as {message?: string};

    return errorJson.message ?? defaultMessage;
}

/**
 * The code of a backend error response, e.g., `Unauthorized`, or `undefined` if the error is no backend error response.
 */
export async function backendErrorCode(error: unknown): Promise<string | undefined> {
    if (!(error instanceof ResponseError)) {
        return undefined;
    }
    const errorJson = (await error.response
        .clone()
        .json()
        .catch(() => ({}))) as {error?: unknown};

    return typeof errorJson.error === 'string' ? errorJson.error : undefined;
}

/**
 * Extracts a human-readable message from an error of unknown type.
 *
 * It uses, in this order, the error itself if it is a string, the message of an error response body (`error.error.message`),
 * the `message` of the error, and finally the `defaultMessage`.
 */
export function errorMessage(error: unknown, defaultMessage = 'Unknown error'): string {
    if (typeof error === 'string') {
        return error;
    }

    if (typeof error === 'object' && error !== null) {
        const {error: body, message} = error as {error?: {message?: unknown}; message?: unknown};
        const bodyMessage = typeof body === 'object' && body !== null ? body.message : undefined;

        if (typeof bodyMessage === 'string') {
            return bodyMessage;
        }
        if (typeof message === 'string') {
            return message;
        }
    }

    return defaultMessage;
}

// we use this non-breaking hyphen to avoid line breaks in the time format
export const NON_BREAKING_HYPHEN = '‑';

/**
 * Checks if the `timeSteps` contain information about months or days.
 * For instance, for the steps 2019-01-01, 2019-02-01, 2019-03-01, the format would be 'YYYY-MM'.
 */
export function estimateTimeFormat(timeSteps: Array<Time>): string {
    let useMonth = false;
    let useDay = false;
    for (const timeStep of timeSteps) {
        // in range [1, 31]
        if (timeStep.start.date() > 1) {
            useDay = useMonth = true;
            break;
        }
        // in range [0, 11]
        if (timeStep.start.month() > 0) {
            useMonth = true;
            // we cannot break, it could still be that we need to use days
        }
    }

    if (useDay) {
        return `YYYY${NON_BREAKING_HYPHEN}MM${NON_BREAKING_HYPHEN}DD`;
    } else if (useMonth) {
        return `YYYY${NON_BREAKING_HYPHEN}MM`;
    } else {
        return 'YYYY'; // default: yearly
    }
}

/**
 * Used as filter argument for T | undefined
 */
export function isDefined<T>(arg: T | null | undefined): arg is T {
    return arg !== null && arg !== undefined;
}
