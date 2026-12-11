import {ChangeDetectionStrategy, Component} from '@angular/core';
import {describe, expect, it, vi} from 'vitest';
import {LazyComponent, resolveComponent} from './lazy-component';

@Component({
    selector: 'geoengine-test-lazy-content',
    template: '',
    changeDetection: ChangeDetectionStrategy.OnPush,
})
class TestContentComponent {}

describe('LazyComponent', () => {
    it('loads its component only once', async () => {
        const loader = vi.fn(() => Promise.resolve(TestContentComponent));
        const lazy = new LazyComponent(loader);

        expect(await lazy.load()).toBe(TestContentComponent);
        expect(await lazy.load()).toBe(TestContentComponent);
        expect(loader).toHaveBeenCalledOnce();
    });

    it('loads again after a failure', async () => {
        const loader = vi.fn().mockRejectedValueOnce(new Error('offline')).mockResolvedValue(TestContentComponent);
        const lazy = new LazyComponent(loader);

        await expect(lazy.load()).rejects.toThrow('offline');
        expect(await lazy.load()).toBe(TestContentComponent);
        expect(loader).toHaveBeenCalledTimes(2);
    });
});

describe('resolveComponent', () => {
    it('returns a component as it is', async () => {
        expect(await resolveComponent(TestContentComponent)).toBe(TestContentComponent);
    });

    it('loads a lazy component', async () => {
        expect(await resolveComponent(new LazyComponent(() => Promise.resolve(TestContentComponent)))).toBe(TestContentComponent);
    });
});
