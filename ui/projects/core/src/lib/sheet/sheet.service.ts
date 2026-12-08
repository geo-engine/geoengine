import {ComponentType} from '@angular/cdk/portal';
import {Injectable, signal} from '@angular/core';
import {NEVER, Observable, of, Subscription} from 'rxjs';

/**
 * A component to display in the sheet below the map
 */
export interface SheetContent {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    component: ComponentType<any>; // TODO: figure out how to type this
    name: Observable<string>;
    /** A short description next to the name, e.g., the number of features */
    subtitle?: Observable<string>;
    inputs: SheetInputs;
    /**
     * It checks whether the inputs of two contents with the same component are equal.
     */
    equals: (a: SheetInputs, b: SheetInputs) => boolean;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type SheetInputs = Record<string, any>;

/**
 * The content of the sheet below the map, e.g., the data table of a layer.
 * The sheet shows one content at a time: showing a content replaces the previous one.
 */
@Injectable({
    providedIn: 'root',
})
export class SheetService {
    private readonly _content = signal<SheetContent | undefined>(undefined);

    /** The content of the sheet, if any */
    readonly content = this._content.asReadonly();

    private removeTriggerSubscription = Subscription.EMPTY;

    /**
     * Shows a component in the sheet instead of the current one.
     * If the sheet already shows the same component with equal inputs, it keeps it.
     * The sheet closes when `removeTrigger` emits, e.g., when the layer of a data table is removed.
     */
    show<T>(config: {
        readonly name: string | Observable<string>;
        readonly subtitle?: Observable<string>;
        readonly component: ComponentType<T>;
        readonly inputs?: SheetInputs;
        readonly equals?: (a: SheetInputs, b: SheetInputs) => boolean;
        readonly removeTrigger?: Observable<void>;
    }): void {
        const inputs = config.inputs ?? {};
        const equals = config.equals ?? ((a, b): boolean => a === b);

        const current = this._content();
        if (current?.component === config.component && equals(current.inputs, inputs)) {
            return;
        }

        this.removeTriggerSubscription.unsubscribe();

        const name = typeof config.name === 'string' ? of(config.name) : config.name;
        this._content.set({name, subtitle: config.subtitle, component: config.component, inputs, equals});

        // subscribe last, since the trigger may fire at once
        this.removeTriggerSubscription = (config.removeTrigger ?? NEVER).subscribe(() => this.close());
    }

    /** Empties the sheet */
    close(): void {
        this.removeTriggerSubscription.unsubscribe();
        this._content.set(undefined);
    }
}
