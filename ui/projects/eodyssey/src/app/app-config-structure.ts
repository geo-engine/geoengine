import {CoreConfigStructure} from '@geoengine/core';

type CoreDelays = CoreConfigStructure['DELAYS'];

/** The delays of EOdyssey. */
export interface AppDelays extends CoreDelays {
    /**
     * How long panning, zooming and picking a date must rest before imagery and footprints are requested, in
     * milliseconds, see `MapService.requestDebounceMs`. The first load does not wait; zero loads at once.
     */
    readonly MAP_REQUEST_DEBOUNCE: number;
}

/** How the data-source navigation shortens long lists of data sources in a category. */
export interface DataSourceNavigation {
    /** The number of data sources a shortened list shows. */
    readonly VISIBLE_SOURCES: number;
    /** A list is only shortened if at least this many data sources would be hidden. */
    readonly MIN_HIDDEN_SOURCES: number;
}

/** The configuration of EOdyssey. */
export interface AppConfigStructure extends CoreConfigStructure {
    readonly DELAYS: AppDelays;
    readonly DATA_SOURCE_NAVIGATION: DataSourceNavigation;
}
