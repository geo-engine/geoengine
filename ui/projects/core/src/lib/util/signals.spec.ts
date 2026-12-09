import {Injector, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {describe, expect, it, vi} from 'vitest';
import {whenDefined} from './signals';

describe('whenDefined', () => {
    function run(source: () => number | undefined, callback: (value: number) => void): void {
        whenDefined(source, callback, {injector: TestBed.inject(Injector)});
        TestBed.tick();
    }

    it('calls back once with the first defined value', () => {
        const source = signal<number | undefined>(undefined);
        const callback = vi.fn();
        run(source, callback);
        expect(callback).not.toHaveBeenCalled();

        source.set(1);
        TestBed.tick();
        source.set(2);
        TestBed.tick();

        expect(callback).toHaveBeenCalledExactlyOnceWith(1);
    });

    it('calls back at once with a value that is defined already', () => {
        const callback = vi.fn();
        run(() => 0, callback);
        expect(callback).toHaveBeenCalledExactlyOnceWith(0);
    });

    it('does not track the signals that the callback reads', () => {
        const source = signal<number | undefined>(1);
        const other = signal(1);
        const callback = vi.fn(() => other());
        run(source, callback);

        other.set(2);
        TestBed.tick();

        expect(callback).toHaveBeenCalledOnce();
    });
});
