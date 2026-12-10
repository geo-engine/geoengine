import {Binding, Injectable, Signal, computed, signal} from '@angular/core';
import {ComponentReference} from '../util/lazy-component';

/**
 * A component to display in the sheet below the map
 */
export interface SheetContent {
    /** The component, which a `LazyComponent` loads when the sheet shows it */
    readonly component: ComponentReference;
    /** The inputs of the component, e.g., `inputBinding('layer', () => layer)` */
    readonly bindings: Array<Binding>;
    /** Identifies the content among the contents with the same component, e.g., the id of the layer of a data table */
    readonly id?: string;
    readonly name: Signal<string>;
    /** A short description next to the name, e.g., the number of features */
    readonly subtitle: Signal<string | undefined>;
}

/**
 * The content of the sheet below the map, e.g., the data table of a layer.
 * The sheet shows one content at a time: showing a content replaces the previous one.
 */
@Injectable({
    providedIn: 'root',
})
export class SheetService {
    private readonly shown = signal<ShownSheetContent | undefined>(undefined);

    /** The content of the sheet, if any */
    readonly content: Signal<SheetContent | undefined> = computed(() => {
        const shown = this.shown();
        return shown && !shown.isRemoved() ? shown.content : undefined;
    });

    /**
     * Shows a component in the sheet instead of the current one.
     * If the sheet already shows the same component with the same `id`, it keeps it.
     * The name and the subtitle may change, e.g., with the name of a layer.
     * The sheet empties as soon as `isRemoved` is true, e.g., when the layer of a data table is removed.
     */
    show(config: {
        readonly component: ComponentReference;
        readonly bindings?: Array<Binding>;
        readonly id?: string;
        readonly name: string | Signal<string>;
        readonly subtitle?: Signal<string | undefined>;
        readonly isRemoved?: Signal<boolean>;
    }): void {
        const current = this.content();
        if (current?.component === config.component && current.id === config.id) {
            return;
        }

        const {component, bindings = [], id, name, subtitle = NO_SUBTITLE, isRemoved = NOT_REMOVED} = config;
        this.shown.set({
            content: {
                component,
                bindings,
                id,
                name: typeof name === 'string' ? signal(name).asReadonly() : name,
                subtitle,
            },
            isRemoved,
        });
    }

    /** Empties the sheet */
    close(): void {
        this.shown.set(undefined);
    }
}

/** A content of the sheet, with whether it is removed */
interface ShownSheetContent {
    readonly content: SheetContent;
    readonly isRemoved: Signal<boolean>;
}

const NO_SUBTITLE: Signal<string | undefined> = signal(undefined).asReadonly();
const NOT_REMOVED: Signal<boolean> = signal(false).asReadonly();
