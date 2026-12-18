import {CreateEffectOptions, EffectRef, effect, untracked} from '@angular/core';

/**
 * Calls `callback` once with the first value of `source` that is defined, outside of the reactive context.
 * Ends then, or with the injector of the options, e.g., when the component is destroyed before.
 */
export function whenDefined<T>(
    source: () => T | undefined,
    callback: (value: T) => void,
    options?: Pick<CreateEffectOptions, 'injector'>,
): EffectRef {
    const ref = effect(() => {
        const value = source();
        if (value === undefined) return;

        ref.destroy();
        untracked(() => callback(value));
    }, options);
    return ref;
}
