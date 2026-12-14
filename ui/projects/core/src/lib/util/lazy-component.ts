import {ComponentType} from '@angular/cdk/portal';

/**
 * A component that is loaded on demand, so that its code and its libraries are not part of the start of the app.
 *
 * Keep one instance per component, e.g., as a constant:
 * the panels and the sheet recognize their content by its component, also before it is loaded.
 */
export class LazyComponent {
    private loaded?: Promise<ComponentType<unknown>>;

    constructor(private readonly loader: () => Promise<ComponentType<unknown>>) {}

    /** Loads the component once. After a failure, e.g., without a network, the next call tries again. */
    load(): Promise<ComponentType<unknown>> {
        this.loaded ??= this.loader().catch((error: unknown) => {
            this.loaded = undefined;
            throw error;
        });
        return this.loaded;
    }
}

/**
 * A `LazyComponent` that loads the component of `loader`.
 * Its calls are free of side effects for the bundler, so that an app that does not use one leaves out its component.
 */
/* @__NO_SIDE_EFFECTS__ */
export function lazyComponent(loader: () => Promise<ComponentType<unknown>>): LazyComponent {
    return new LazyComponent(loader);
}

/** A component, or a component that is loaded on demand */
export type ComponentReference = ComponentType<unknown> | LazyComponent;

/** The component of `reference`, which it loads first if it is a `LazyComponent` */
export async function resolveComponent(reference: ComponentReference): Promise<ComponentType<unknown>> {
    return reference instanceof LazyComponent ? reference.load() : reference;
}
