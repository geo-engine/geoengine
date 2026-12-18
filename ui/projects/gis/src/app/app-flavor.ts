import {DeepPartial} from '@geoengine/common';
import {NavigationButton} from '@geoengine/core';
import {AppConfigStructure} from './app-config-structure';

/**
 * Extends the GIS for a flavor, e.g. VAT (`ng build gis --configuration vat`).
 *
 * A flavor is the GIS with its own branding and additions, like the product flavors of Android builds.
 * The build configuration of a flavor replaces `flavor.ts` with its own file (`fileReplacements` in `angular.json`).
 * So the code of a flavor is only compiled into its own build and never into the plain GIS.
 */
export interface AppFlavor<FlavorConfig extends object = Record<string, never>> {
    /**
     * Configuration defaults that override those of the GIS.
     * The `assets/config.json` of a deployment is still applied on top of them.
     */
    readonly configDefaults: DeepPartial<AppConfigStructure>;

    /**
     * Defaults of the configuration that only the flavor uses, in the section `FLAVOR` of the configuration.
     * The `assets/config.json` of a deployment can override them, e.g. `{"FLAVOR": {"GFBIO_COLLECTIONS": {…}}}` for VAT.
     */
    readonly flavorConfigDefaults: FlavorConfig;

    /** Buttons that are appended to those of the GIS in its navigation, e.g. the help panel of VAT. */
    readonly additionalNavigationButtons: ReadonlyArray<NavigationButton>;

    /**
     * Runs when the main view is created, in its injection context, e.g. to open dialogs depending on query parameters.
     * Anything that needs the rendered view, e.g., a dialog, waits for it with `afterNextRender`.
     * It gets the section `FLAVOR` of the loaded configuration.
     */
    readonly initialize?: (flavorConfig: FlavorConfig) => void;
}
