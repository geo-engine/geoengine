import {NavigationButton} from '@geoengine/core';

/**
 * Extends the GIS for a build variant, e.g. VAT (`ng build gis --configuration vat`).
 *
 * The build configuration of a variant replaces `variant.ts` with its own file (`fileReplacements` in `angular.json`).
 * So the code of a variant is only compiled into its own build and never into the plain GIS.
 */
export interface AppVariant {
    /**
     * Configuration defaults that override those of the GIS.
     * The `assets/config.json` of a deployment is still applied on top of them.
     */
    readonly configDefaults: Record<string, unknown>;

    /** Buttons that are appended to the navigation of the GIS. */
    readonly navigationButtons: ReadonlyArray<NavigationButton>;

    /** Runs once the map view is initialized, in its injection context, e.g. to open dialogs depending on query parameters. */
    readonly initialize?: () => void;
}
