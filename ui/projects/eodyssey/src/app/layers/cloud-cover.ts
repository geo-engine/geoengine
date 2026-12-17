import type {LayerParameters} from '@geoengine/common';

/**
 * The maximum cloud cover of a layer, in percent. The backend binds it into the graph of a layer that declares it, see
 * the "Layer parameters" of the layer docs. This file is the only place that names the parameter.
 */

/** A maximum cloud cover of 100 % filters nothing: the layer is requested without the parameter. */
export const NO_CLOUD_COVER_FILTER = 100;

/** The metadata key with which a layer declares that it takes the maximum cloud cover. */
export const CLOUD_COVER_DECLARATION = 'bind.maxCloudCover';

/** Whether the metadata of a layer declares the maximum cloud cover. */
export function declaresCloudCover(metadata: Readonly<Record<string, string>> | undefined): boolean {
    return metadata?.[CLOUD_COVER_DECLARATION] !== undefined;
}

/**
 * The parameters to request a layer with: none at 100 % or for a layer that does not declare the maximum cloud cover,
 * since the backend refuses the parameter for such a layer.
 */
export function cloudCoverParameters(maxCloudCover: number, declared: boolean): LayerParameters {
    return declared && maxCloudCover < NO_CLOUD_COVER_FILTER ? {maxCloudCover} : {};
}

/** The maximum cloud cover in the parameters of a layer, or undefined if they filter nothing. */
export function cloudCoverOf(parameters: LayerParameters): number | undefined {
    return parameters.maxCloudCover ?? undefined;
}

/** A maximum cloud cover in percent, e.g. from the URL or the input field, or undefined if it is none. */
export function parseCloudCover(value: string | null | undefined): number | undefined {
    if (value === null || value === undefined || value.trim() === '') return undefined;
    const parsed = Number(value);
    return Number.isFinite(parsed) && parsed >= 0 && parsed <= NO_CLOUD_COVER_FILTER ? parsed : undefined;
}

/** The value of the `cloudCover` query parameter of the app: none (`null`) at 100 %. */
export function formatUrlCloudCover(maxCloudCover: number): string | null {
    return maxCloudCover < NO_CLOUD_COVER_FILTER ? String(maxCloudCover) : null;
}

/** The parameters of a layer as a query string, e.g. `?maxCloudCover=20`, or empty without parameters. */
export function layerParametersQuery(parameters: LayerParameters): string {
    const query = new URLSearchParams();
    for (const [key, value] of Object.entries(parameters).sort(([a], [b]) => a.localeCompare(b))) {
        if (value !== undefined && value !== null) query.set(key, String(value));
    }
    const text = query.toString();
    return text ? `?${text}` : '';
}
