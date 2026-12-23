import {CoreConfigStructure, MapInfoMode} from '@geoengine/core';

export interface Components {
    readonly PLAYBACK: {
        readonly AVAILABLE: boolean;
    };
    /** The scale or resolution with the coordinates of the pointer in a corner of the map */
    readonly MAP_INFO: {
        /** Whether it shows the scale or the resolution of a pixel with the visible extent, until the user switches it */
        readonly DEFAULT_MODE: MapInfoMode;
    };
    readonly TASKS: {
        readonly AVAILABLE: boolean;
    };
}

/** The search of the top bar */
export interface Search {
    readonly OPERATORS: OperatorSearch;
    readonly LAYERS: LayerSearch;
    readonly PLACES: PlaceSearch;
}

export interface OperatorSearch {
    /** The maximum number of operators */
    readonly LIMIT: number;
}

/** The search of layers in all collections of the Data Catalog */
export interface LayerSearch {
    /** The maximum number of layers */
    readonly LIMIT: number;
    /**
     * How many matching items of the catalog to ask the backend for.
     * The backend lists matching collections before matching layers, so this should be larger than `LIMIT`.
     */
    readonly REQUEST_LIMIT: number;
}

/** The geocoder of the [Geo Engine basemaps](https://github.com/geo-engine/basemaps) server, which needs an API key. */
export interface PlaceSearch {
    /** The `geo.search/items` endpoint */
    readonly URL: string;
    /** Without a key, the search does not find places. */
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
    readonly SEARCH: Search;
}
