import {describe, expect, it} from 'vitest';
import {Waiters} from './waiters';

describe('Waiters', () => {
    it('resolves all waiting promises with the value', async () => {
        const waiters = new Waiters<number>();
        const first = waiters.wait();
        const second = waiters.wait();

        waiters.resolve(42);

        expect(await first).toBe(42);
        expect(await second).toBe(42);
    });

    it('lets later waiters wait for the next value', async () => {
        const waiters = new Waiters<number>();
        waiters.resolve(1);

        const later = waiters.wait();
        waiters.resolve(2);

        expect(await later).toBe(2);
    });
});
