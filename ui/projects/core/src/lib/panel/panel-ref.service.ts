import {Injectable, OutputEmitterRef, signal} from '@angular/core';

/**
 * This service lets the content of the panel set the title and the search of the panel container.
 */
@Injectable()
export class PanelRef {
    private readonly _title = signal<string | undefined>(undefined);
    private readonly _search = signal<OutputEmitterRef<string> | undefined>(undefined);

    /** The title of the panel, from the `PanelHeaderComponent` of its content */
    readonly title = this._title.asReadonly();

    /** The output that receives the search term, from the `PanelSearchComponent` of the content, if it has one */
    readonly search = this._search.asReadonly();

    setTitle(title: string | undefined): void {
        this._title.set(title);
    }

    /**
     * Shows the search field in the panel container, which emits its term to `searchString`
     */
    setSearch(searchString: OutputEmitterRef<string> | undefined): void {
        this._search.set(searchString);
    }

    /**
     * Emits the search term to the search of the content, if it has one
     */
    searchTerm(term: string): void {
        this._search()?.emit(term);
    }
}
