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

    private readonly unreachable = signal<ReadonlySet<string>>(new Set());
    /** The names of the basemaps that could not be reached since the last selection of a basemap */
    readonly unreachableBasemaps: Signal<ReadonlySet<string>> = this.unreachable.asReadonly();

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

    /** The basemap that the map shows in `srsString`, which is another one if the selected one is not available */
    shownBasemap(srsString: string): ShownBasemap {
        return shownBasemap(
            {
                selectedName: this.selectedBasemapName(),
                basemaps: this.basemaps,
                unreachable: this.unreachable(),
                validCrs: this.config.MAP.VALID_CRS,
            },
            srsString,
        );
    }

    /**
     * Makes the map show another basemap instead of `name`, until the user selects a basemap or reloads the app.
     * The selection of the user stays as it is.
     */
    reportUnreachable(name: string): void {
        // the local basemap is the last resort, so there is nothing to replace it with
        if (name === FALLBACK_BASEMAP_NAME || this.unreachable().has(name)) {
            return;
        }

        console.warn(`The basemap "${name}" could not be reached, so the map shows another one instead`);
        this.unreachable.update((names) => new Set([...names, name]));
    }

    /** Selects the basemap `name`. All basemaps get another chance to load, so selecting the same one again retries it. */
    selectBasemap(name: string): void {
        const basemap = this.basemaps[name];
        if (!basemap) {
            throw new Error(`Basemap ${name} is not defined in the configuration`);
        }

        this.unreachable.set(new Set());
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

/** Why the map does not show the selected basemap */
export type BasemapUnavailableReason = 'projection' | 'unreachable';

/** A selected basemap that the map cannot show */
export interface UnavailableBasemap {
    readonly name: string;
    readonly reason: BasemapUnavailableReason;
}

/** The basemap that the map shows: the selected one, or another one if the selected one is not available. */
export interface ShownBasemap {
    readonly name: string;
    readonly basemap: Basemap;
    /** The selected basemap if the map shows another one instead */
    readonly unavailable?: UnavailableBasemap;
}

/** What decides which basemap the map shows, see `shownBasemap` */
export interface BasemapChoice {
    /** The name of the selected basemap, which is one of `basemaps` */
    readonly selectedName: string;
    readonly basemaps: Basemaps;
    /** The names of the basemaps that could not be reached */
    readonly unreachable: ReadonlySet<string>;
    readonly validCrs: Array<string>;
}

/**
 * The basemap that the map shows in `srsString`.
 *
 * If the selected one is not available in the projection, this is the local {@link FALLBACK_BASEMAP}.
 * If the selected one could not be reached, this is the next one of the list that is available, and the local one if there is none.
 */
export function shownBasemap(choice: BasemapChoice, srsString: string): ShownBasemap {
    const {selectedName, basemaps, unreachable, validCrs} = choice;
    const isInProjection = (name: string): boolean => allowedBasemapProjections(basemaps[name], validCrs).includes(srsString);

    const localBasemap = {name: FALLBACK_BASEMAP_NAME, basemap: FALLBACK_BASEMAP};

    if (unreachable.has(selectedName)) {
        const nextName = namesAfter(selectedName, Object.keys(basemaps)).find(
            (name) => name !== FALLBACK_BASEMAP_NAME && !unreachable.has(name) && isInProjection(name),
        );
        const nextBasemap = nextName === undefined ? localBasemap : {name: nextName, basemap: basemaps[nextName]};
        return {...nextBasemap, unavailable: {name: selectedName, reason: 'unreachable'}};
    }

    if (!isInProjection(selectedName)) {
        return {...localBasemap, unavailable: {name: selectedName, reason: 'projection'}};
    }

    return {name: selectedName, basemap: basemaps[selectedName]};
}

/** The other `names`, starting after `name` and continuing with those before it */
function namesAfter(name: string, names: Array<string>): Array<string> {
    const index = names.indexOf(name);
    return [...names.slice(index + 1), ...names.slice(0, index)];
}
