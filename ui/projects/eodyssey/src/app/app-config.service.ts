import {Injectable} from '@angular/core';
import {mergeDeepOverrideLists} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '@geoengine/core';
import {AppConfigStructure, AppDelays, DataSourceNavigation} from './app-config-structure';

export const APP_CONFIG_DEFAULTS = mergeDeepOverrideLists(
    {...DEFAULT_CORE_CONFIG, DELAYS: {...DEFAULT_CORE_CONFIG.DELAYS, MAP_REQUEST_DEBOUNCE: 750}},
    {
        BRANDING: {
            LOGO_URL: 'assets/eodyssey-logo.svg',
            LOGO_ICON_URL: 'assets/eodyssey-icon.svg',
            LOGO_ALT_URL: 'assets/eodyssey-logo-negative.svg',
            PAGE_TITLE: 'EOdyssey | CODE-DE Lab',
        },
        DEFAULTS: {
            PROJECT: {
                NAME: 'Default',
                // today; the first data source moves it to its last date if its data ends earlier
                TIME: new Date(new Date().setUTCHours(0, 0, 0, 0)).toISOString(),
                TIMESTEP: '1 day',
                PROJECTION: 'EPSG:3857',
            },
            FOCUS_EXTENT: [6.98865807458, 47.3024876979, 15.0169958839, 54.983104153],
        },
        MAP: {
            DRAWING: {
                DRAW_STYLE: {
                    STROKE_COLOR: 'rgba(255, 130, 37, 0.8)',
                    STROKE_CONTRAST_COLOR: '#FFFFFF',
                    FILL_COLOR: 'rgba(255, 130, 37, 0.1)',
                    WIDTH: 2,
                    IMAGE_WIDTH: 4,
                    DASH_PATTERN: [8, 8],
                },
                AFTER_DRAW_STYLE: {
                    STROKE_COLOR: 'rgba(255, 130, 37, 1)',
                    STROKE_CONTRAST_COLOR: '#FFFFFF',
                    FILL_COLOR: 'rgba(255, 130, 37, 0.2)',
                    WIDTH: 2,
                    IMAGE_WIDTH: 4,
                    DASH_PATTERN: [8, 8],
                },
            },
        },
        DATA_SOURCE_NAVIGATION: {
            VISIBLE_SOURCES: 5,
            MIN_HIDDEN_SOURCES: 3,
        },
    },
) as AppConfigStructure;

@Injectable()
export class AppConfig extends CoreConfig {
    protected override config!: AppConfigStructure;

    override get DELAYS(): AppDelays {
        return this.config.DELAYS;
    }

    get DATA_SOURCE_NAVIGATION(): DataSourceNavigation {
        return this.config.DATA_SOURCE_NAVIGATION;
    }

    override load(): Promise<void> {
        return super.load(APP_CONFIG_DEFAULTS);
    }
}
