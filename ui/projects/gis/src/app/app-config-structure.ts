import {CoreConfigStructure} from '@geoengine/core';

export interface Components {
    readonly PLAYBACK: {
        readonly AVAILABLE: boolean;
    };
    readonly MAP_RESOLUTION_EXTENT_OVERLAY: {
        readonly AVAILABLE: boolean;
    };
    readonly TASKS: {
        readonly AVAILABLE: boolean;
    };
}

/** The place search of the [Geo Engine basemaps](https://github.com/geo-engine/basemaps) server, which needs an API key. */
export interface Geocoder {
    /** The `geo.search/items` endpoint */
    readonly URL: string;
    /** Without a key, the search of the top bar only finds operators. */
    readonly API_KEY: string;
    /** The language of the names of places */
    readonly LANGUAGE: 'de' | 'en';
    /** The maximum number of places, at most 20 */
    readonly LIMIT: number;
}

export interface Routes {
    readonly MANAGER: boolean;
}

/** The configuration of the GIS and its flavors. */
export interface AppConfigStructure extends CoreConfigStructure {
    readonly COMPONENTS: Components;
    readonly ROUTES: Routes;
    readonly GEOCODER: Geocoder;
}
