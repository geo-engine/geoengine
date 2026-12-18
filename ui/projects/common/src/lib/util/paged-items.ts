import {signal} from '@angular/core';

/**
 * The items of a list that loads them page by page from the backend, e.g., for a virtual scroll viewport.
 *
 * It loads one page after the other, so that a page starts after the items of the pages before.
 */
export class PagedItems<T> {
    private readonly _items = signal<Array<T>>([]);
    /** The items of all pages loaded so far */
    readonly items = this._items.asReadonly();

    private readonly _isLoading = signal(false);
    /** Whether a page is loading */
    readonly isLoading = this._isLoading.asReadonly();

    private hasMore = true;
    /** Changes on `reset`, so that the pages of the list before are dropped */
    private generation = 0;

    /**
     * @param fetchPage loads the items from `offset` on, at most `limit` of them
     * @param pageSize the number of items of a page, which the backend limits
     */
    constructor(
        private readonly fetchPage: (offset: number, limit: number) => Promise<Array<T>>,
        readonly pageSize = 20,
    ) {}

    /** Loads pages until there are at least `count` items or the list has no more. It does nothing while a page loads. */
    async loadUntil(count: number): Promise<void> {
        if (this._isLoading()) return;

        const generation = this.generation;
        this._isLoading.set(true);
        try {
            while (this.hasMore && this._items().length < count) {
                const page = await this.fetchPage(this._items().length, this.pageSize);
                if (generation !== this.generation) return;

                this._items.update((items) => [...items, ...page]);
                this.hasMore = page.length >= this.pageSize;
            }
        } finally {
            if (generation === this.generation) {
                this._isLoading.set(false);
            }
        }
    }

    /** Loads the next page */
    async loadMore(): Promise<void> {
        await this.loadUntil(this._items().length + this.pageSize);
    }

    /** Empties the list, so that it loads from the start again */
    reset(): void {
        this.generation++;
        this.hasMore = true;
        this._items.set([]);
        this._isLoading.set(false);
    }
}
