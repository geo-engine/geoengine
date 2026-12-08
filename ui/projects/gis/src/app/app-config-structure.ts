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

export interface Routes {
    readonly MANAGER: boolean;
}

/** The configuration of the GIS and its flavors. */
export interface AppConfigStructure extends CoreConfigStructure {
    readonly COMPONENTS: Components;
    readonly ROUTES: Routes;
}
