import {describe, expect, it, vi} from 'vitest';
import {PagedItems} from './paged-items';

/** A backend with `total` numbered items */
function backend(total: number): (offset: number, limit: number) => Promise<Array<number>> {
    return vi.fn((offset: number, limit: number) =>
        Promise.resolve(Array.from({length: Math.max(0, Math.min(limit, total - offset))}, (_, i) => offset + i)),
    );
}

describe('PagedItems', () => {
    it('loads pages until it has enough items', async () => {
        const fetchPage = backend(100);
        const pages = new PagedItems(fetchPage, 10);

        await pages.loadUntil(25);

        expect(pages.items()).toEqual(Array.from({length: 30}, (_, i) => i));
        expect(fetchPage).toHaveBeenCalledTimes(3);
        expect(fetchPage).toHaveBeenLastCalledWith(20, 10);
        expect(pages.isLoading()).toBe(false);
    });

    it('loads the next page', async () => {
        const pages = new PagedItems(backend(100), 10);

        await pages.loadMore();
        await pages.loadMore();

        expect(pages.items().length).toBe(20);
    });

    it('stops at the end of the list', async () => {
        const fetchPage = backend(15);
        const pages = new PagedItems(fetchPage, 10);

        await pages.loadUntil(100);
        await pages.loadMore();

        expect(pages.items().length).toBe(15);
        expect(fetchPage).toHaveBeenCalledTimes(2);
    });

    it('loads nothing more while a page loads', async () => {
        const fetchPage = backend(100);
        const pages = new PagedItems(fetchPage, 10);

        const first = pages.loadMore();
        expect(pages.isLoading()).toBe(true);
        await pages.loadMore();
        await first;

        expect(fetchPage).toHaveBeenCalledTimes(1);
    });

    it('drops a page of the list before a reset', async () => {
        let resolvePage: (items: Array<number>) => void = () => undefined;
        const pages = new PagedItems<number>(
            () =>
                new Promise((resolve) => {
                    resolvePage = resolve;
                }),
            10,
        );

        const loading = pages.loadMore();
        pages.reset();
        resolvePage([1, 2, 3]);
        await loading;

        expect(pages.items()).toEqual([]);
        expect(pages.isLoading()).toBe(false);
    });

    it('stops loading on an error', async () => {
        const pages = new PagedItems<number>(() => Promise.reject(new Error('failed')), 10);

        await expect(pages.loadMore()).rejects.toThrow('failed');
        expect(pages.isLoading()).toBe(false);
    });
});
