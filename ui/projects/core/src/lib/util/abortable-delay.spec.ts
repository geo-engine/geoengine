import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {abortableDelay} from './abortable-delay';

describe('abortableDelay', () => {
    beforeEach(() => vi.useFakeTimers());
    afterEach(() => vi.useRealTimers());

    it('resolves after the delay', async () => {
        let resolved = false;
        void abortableDelay(100, new AbortController().signal).then(() => (resolved = true));

        await vi.advanceTimersByTimeAsync(99);
        expect(resolved).toBe(false);
        await vi.advanceTimersByTimeAsync(1);
        expect(resolved).toBe(true);
    });

    it('rejects with the reason of the abort', async () => {
        const controller = new AbortController();
        const delay = abortableDelay(100, controller.signal);

        controller.abort('time changed');

        await expect(delay).rejects.toBe('time changed');
    });

    it('rejects at once if the signal is aborted already', async () => {
        await expect(abortableDelay(100, AbortSignal.abort('gone'))).rejects.toBe('gone');
    });
});
