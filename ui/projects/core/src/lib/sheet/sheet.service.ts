import {ComponentType} from '@angular/cdk/portal';
import {Binding, Injectable, Signal, signal} from '@angular/core';
import {NEVER, Observable, Subscription, isObservable} from 'rxjs';

/**
 * A component to display in the sheet below the map
 */
export interface SheetContent {
    readonly component: ComponentType<unknown>;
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
    private readonly _content = signal<SheetContent | undefined>(undefined);

    /** The content of the sheet, if any */
    readonly content = this._content.asReadonly();

    /** The subscriptions of the current content, to its name, its subtitle and its remove trigger */
    private contentSubscription = Subscription.EMPTY;

    /**
     * Shows a component in the sheet instead of the current one.
     * If the sheet already shows the same component with the same `id`, it keeps it.
     * The name and the subtitle may change, e.g., with the name of a layer; the sheet follows them while it shows the
     * content. It closes when `removeTrigger` emits, e.g., when the layer of a data table is removed.
     */
    show(config: {
        readonly component: ComponentType<unknown>;
        readonly bindings?: Array<Binding>;
        readonly id?: string;
        readonly name: string | Observable<string>;
        readonly subtitle?: Observable<string>;
        readonly removeTrigger?: Observable<void>;
    }): void {
        const current = this._content();
        if (current?.component === config.component && current.id === config.id) {
            return;
        }

        this.contentSubscription.unsubscribe();
        const subscription = new Subscription();
        this.contentSubscription = subscription;

        const name = signal(isObservable(config.name) ? '' : config.name);
        const subtitle = signal<string | undefined>(undefined);

        this._content.set({
            component: config.component,
            bindings: config.bindings ?? [],
            id: config.id,
            name: name.asReadonly(),
            subtitle: subtitle.asReadonly(),
        });

        if (isObservable(config.name)) {
            subscription.add(config.name.subscribe((value) => name.set(value)));
        }
        if (config.subtitle) {
            subscription.add(config.subtitle.subscribe((value) => subtitle.set(value)));
        }
        // subscribe last, since the trigger may fire at once
        subscription.add((config.removeTrigger ?? NEVER).subscribe(() => this.close()));
    }

    /** Empties the sheet */
    close(): void {
        this.contentSubscription.unsubscribe();
        this._content.set(undefined);
    }
}
