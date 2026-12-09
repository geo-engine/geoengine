import {Directive, computed, input, signal} from '@angular/core';

@Directive({
    selector: '[geoengineAutocompleteSelect]',
    exportAs: 'geoengineAutocompleteSelect',
})
export class AutocompleteSelectDirective<T> {
    readonly allValues = input<Array<T>>([], {alias: 'geoengineAutocompleteSelectAllValues'});
    readonly searchPredicate = input<AutocompleteSelectPredicateFunction<T>>(DEFAULT_PREDICATE_FN, {
        alias: 'geoengineAutocompleteSelectSearchPredicate',
    });

    /** The search term */
    readonly filter = signal('');

    readonly filteredValues = computed(() => {
        const searchTerm = this.filter().toLowerCase();
        const allValues = this.allValues();
        if (!searchTerm) {
            return allValues;
        }
        const searchPredicate = this.searchPredicate();
        return allValues.filter((value: T) => searchPredicate(searchTerm, value));
    });
}

export type AutocompleteSelectPredicateFunction<T> = (filter: string, element: T) => boolean;

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export const DEFAULT_PREDICATE_FN: AutocompleteSelectPredicateFunction<any> = (filter: string, element: any): boolean =>
    JSON.stringify(element).toLowerCase().includes(filter);
