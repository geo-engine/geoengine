import {CoreConfigStructure} from '@geoengine/core';

/** How the data-source navigation shortens long lists of data sources in a category. */
export interface DataSourceNavigation {
    /** The number of data sources a shortened list shows. */
    readonly VISIBLE_SOURCES: number;
    /** A list is only shortened if at least this many data sources would be hidden. */
    readonly MIN_HIDDEN_SOURCES: number;
}

/** The configuration of EOdyssey. */
export interface AppConfigStructure extends CoreConfigStructure {
    readonly DATA_SOURCE_NAVIGATION: DataSourceNavigation;
}
