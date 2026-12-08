import {Injectable} from '@angular/core';
import {mergeDeepOverrideLists} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '@geoengine/core';
import {AppConfigStructure, Components, Routes, Search} from './app-config-structure';
import {APP_FLAVOR} from './flavor';

const GIS_CONFIG_DEFAULTS = mergeDeepOverrideLists(DEFAULT_CORE_CONFIG, {
    COMPONENTS: {
        PLAYBACK: {
            AVAILABLE: false,
        },
        REGISTRATION: {
            AVAILABLE: true,
        },
        MAP_RESOLUTION_EXTENT_OVERLAY: {
            AVAILABLE: false,
        },
        TASKS: {
            AVAILABLE: true,
        },
    },
    BRANDING: {
        LOGO_URL: 'assets/geoengine.svg',
        LOGO_ICON_URL: 'assets/geoengine-favicon-white.svg',
        LOGO_ALT_URL: 'assets/geoengine-white.svg',
        PAGE_TITLE: 'Geo Engine',
    },
    ROUTES: {
        MANAGER: true,
    },
    SEARCH: {
        OPERATORS: {
            LIMIT: 8,
        },
        LAYERS: {
            LIMIT: 5,
            REQUEST_LIMIT: 20,
        },
        PLACES: {
            URL: 'https://basemap.geoengine.io/geocode/functions/geo.search/items',
            API_KEY: '',
            LANGUAGE: 'en',
            LIMIT: 5,
        },
    },
}) as AppConfigStructure;

/** The configuration that only the flavor of this build uses, see {@link AppFlavor.flavorConfigDefaults}. */
export type FlavorConfig = (typeof APP_FLAVOR)['flavorConfigDefaults'];

const APP_CONFIG_DEFAULTS = {
    ...mergeDeepOverrideLists(GIS_CONFIG_DEFAULTS, APP_FLAVOR.configDefaults),
    FLAVOR: APP_FLAVOR.flavorConfigDefaults,
};

@Injectable()
export class AppConfig extends CoreConfig {
    protected override config!: AppConfigStructure & {readonly FLAVOR: FlavorConfig};

    get COMPONENTS(): Components {
        return this.config.COMPONENTS;
    }

    get ROUTES(): Routes {
        return this.config.ROUTES;
    }

    get SEARCH(): Search {
        return this.config.SEARCH;
    }

    get FLAVOR(): FlavorConfig {
        return this.config.FLAVOR;
    }

    override load(): Promise<void> {
        return super.load(APP_CONFIG_DEFAULTS);
    }
}
