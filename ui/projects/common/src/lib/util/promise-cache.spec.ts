import {describe, expect, it, vi} from 'vitest';
import {PromiseCache} from './promise-cache';

describe('PromiseCache', () => {
    it('shares one promise per key', async () => {
        const cache = new PromiseCache<string, number>(4);
        const load = vi.fn(() => Promise.resolve(1));

        const first = cache.get('a', load);
        const second = cache.get('a', load);

        expect(second).toBe(first);
        expect(await second).toBe(1);
        expect(load).toHaveBeenCalledTimes(1);
    });

    it('forgets a promise that rejects, so the next call loads again', async () => {
        const cache = new PromiseCache<string, number>(4);
        await expect(cache.get('a', () => Promise.reject(new Error('down')))).rejects.toThrow('down');
        await Promise.resolve();

        expect(cache.has('a')).toBe(false);
        expect(await cache.get('a', () => Promise.resolve(2))).toBe(2);
    });

    it('rejects if the load throws', async () => {
        const cache = new PromiseCache<string, number>(4);
        await expect(
            cache.get('a', () => {
                throw new Error('no session');
            }),
        ).rejects.toThrow('no session');
        expect(cache.has('a')).toBe(false);
    });

    it('keeps only the most recently used entries', () => {
        const cache = new PromiseCache<string, number>(2);
        void cache.get('a', () => Promise.resolve(1));
        void cache.get('b', () => Promise.resolve(2));
        // `a` is used again, so `b` is the oldest
        void cache.get('a', () => Promise.resolve(1));
        void cache.get('c', () => Promise.resolve(3));

        expect(cache.size).toBe(2);
        expect(cache.has('a')).toBe(true);
        expect(cache.has('b')).toBe(false);
        expect(cache.has('c')).toBe(true);
    });
});
