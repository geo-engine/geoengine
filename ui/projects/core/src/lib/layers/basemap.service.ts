import {computed, effect, inject, Injectable, Signal, signal, WritableSignal} from '@angular/core';
import {
    Basemap,
    basemapRequiresMissingKey,
    Basemaps,
    CoreConfig,
    FALLBACK_BASEMAP,
    FALLBACK_BASEMAP_NAME,
    VectorTiles,
    Wms,
} from '../config.service';

const PATH_PREFIX = window.location.pathname.replace(/\//g, '_').replace(/-/g, '_'); // TODO: de-duplicate with user service?
const STORAGE_KEY = 'basemap';

interface NamedBasemap extends Basemap {
    name: string;
}

@Injectable({providedIn: 'root'})
export class BasemapService {
    protected readonly config = inject(CoreConfig);

    protected readonly selectedBasemap: WritableSignal<NamedBasemap>;
    /** The name of the selected basemap */
    readonly selectedBasemapName: Signal<string> = computed(() => this.selectedBasemap().name);

    public readonly basemapProjections: Signal<Array<string>> = computed(() => {
        const currentBasemap = this.selectedBasemap();
        return allowedBasemapProjections(currentBasemap, this.config.MAP.VALID_CRS);
    });

    constructor() {
        checkBasemaps(this.config.MAP.BASEMAPS, this.config.MAP.DEFAULT_BASEMAP);

        const defaultBasemap = this.defaultBasemapName;
        if (defaultBasemap !== this.config.MAP.DEFAULT_BASEMAP) {
            console.warn(`The default basemap "${this.config.MAP.DEFAULT_BASEMAP}" needs an API key, so the local basemap is used instead`);
        }

        const preferredBasemap = loadBasemapPreferenceFromBrowser();

        let basemap: NamedBasemap = {
            name: defaultBasemap,
            ...this.basemaps[defaultBasemap],
        };

        if (preferredBasemap && this.basemaps[preferredBasemap]) {
            basemap = {
                name: preferredBasemap,
                ...this.basemaps[preferredBasemap],
            };
        }

        this.selectedBasemap = signal<NamedBasemap>(basemap);

        effect(() => {
            const currentBasemap = this.selectedBasemap();

            if (!currentBasemap || currentBasemap.name === defaultBasemap) {
                return removeBasemapPreferenceInBrowser();
            }

            saveBasemapPreferenceInBrowser(currentBasemap.name);
        });
    }

    get basemap(): Signal<Basemap> {
        return this.selectedBasemap.asReadonly();
    }

    /** The configured basemaps, without those that need an API key that is not configured. */
    get basemaps(): Basemaps {
        return availableBasemaps(this.config.MAP.BASEMAPS, this.config.MAP.DEFAULT_BASEMAP);
    }

    /** The configured default basemap, or the local one if the default needs an API key that is not configured. */
    get defaultBasemapName(): string {
        return defaultBasemapName(this.config.MAP.BASEMAPS, this.config.MAP.DEFAULT_BASEMAP);
    }

    selectBasemap(name: string): void {
        const basemap = this.basemaps[name];
        if (!basemap) {
            throw new Error(`Basemap ${name} is not defined in the configuration`);
        }

        this.selectedBasemap.set({
            name,
            ...basemap,
        });
    }
}

/** minimum type checking
 *
 *  TODO: proper type parsing/checking
 */
export function checkBasemaps(basemaps: Basemaps, defaultBasemap: string): void {
    if (!defaultBasemap) {
        throw new Error('CONFIG ERROR: Default basemap undefined');
    }

    if (!basemaps[defaultBasemap]) {
        throw new Error('CONFIG ERROR: Default basemap is not in basemap list');
    }

    for (const basemap of Object.values(basemaps)) {
        const BASEMAP_TYPES = ['WMS', 'MVT', 'FGB'];
        if (!BASEMAP_TYPES.includes(basemap.TYPE)) {
            throw new Error(`CONFIG ERROR: Basemap type ${basemap.TYPE} is not supported (supported types: ${BASEMAP_TYPES.join(', ')})`);
        }
    }
}

/**
 * `basemaps` without those that need an API key that is not configured.
 * If that leaves out the default basemap, the local {@link FALLBACK_BASEMAP} takes its place.
 */
export function availableBasemaps(basemaps: Basemaps, defaultBasemap: string): Basemaps {
    const available = Object.fromEntries(Object.entries(basemaps).filter(([_name, basemap]) => !basemapRequiresMissingKey(basemap)));

    if (!available[defaultBasemap]) {
        return {[FALLBACK_BASEMAP_NAME]: FALLBACK_BASEMAP, ...available};
    }

    return available;
}

/** `defaultBasemap`, or the name of the local {@link FALLBACK_BASEMAP} if `defaultBasemap` needs an API key that is not configured. */
export function defaultBasemapName(basemaps: Basemaps, defaultBasemap: string): string {
    return basemapRequiresMissingKey(basemaps[defaultBasemap]) ? FALLBACK_BASEMAP_NAME : defaultBasemap;
}

function saveBasemapPreferenceInBrowser(preferredBasemap: string): void {
    localStorage.setItem(PATH_PREFIX + STORAGE_KEY, preferredBasemap);
}

const loadBasemapPreferenceFromBrowser = (): string | undefined => localStorage.getItem(PATH_PREFIX + STORAGE_KEY) ?? undefined;

function removeBasemapPreferenceInBrowser(): void {
    localStorage.removeItem(PATH_PREFIX + STORAGE_KEY);
}

/** The projections in which `basemap` is available, out of `validCrs` for basemaps that the browser reprojects. */
export function allowedBasemapProjections(basemap: Basemap, validCrs: Array<string>): Array<string> {
    switch (basemap.TYPE) {
        case 'MVT': {
            const vectorTilesBasemap = basemap as VectorTiles;
            return Object.keys(vectorTilesBasemap.LAYER_EXTENTS);
        }
        case 'WMS': {
            const wmsBasemap = basemap as Wms;
            return wmsBasemap.PROJECTIONS;
        }
        case 'FGB':
            return validCrs;
    }
}

/** The basemap that the map shows: the selected one, or the fallback if the selected one is not available in the projection. */
export interface ShownBasemap {
    readonly name: string;
    readonly basemap: Basemap;
    /** The name of the selected basemap if the map shows the fallback instead */
    readonly unavailableName?: string;
}

/** The basemap that the map shows in `srsString` for the selected `basemap`, see `ShownBasemap`. */
export function shownBasemap(name: string, basemap: Basemap, srsString: string, validCrs: Array<string>): ShownBasemap {
    if (allowedBasemapProjections(basemap, validCrs).includes(srsString)) {
        return {name, basemap};
    }

    return {name: FALLBACK_BASEMAP_NAME, basemap: FALLBACK_BASEMAP, unavailableName: name};
}
