import {Injector, runInInjectionContext, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import moment from 'moment';
import {describe, expect, it} from 'vitest';
import {SpatialReference, Time} from '@geoengine/common';
import {QueryAbortSignals, QueryConditions} from './query-abort-signals';

describe('QueryAbortSignals', () => {
    const time = (day: string): Time => new Time(moment.utc(day));

    function setUp(conditions: QueryConditions): {
        queryAbortSignals: QueryAbortSignals;
        conditions: ReturnType<typeof signal<QueryConditions>>;
    } {
        const conditionsSignal = signal<QueryConditions>(conditions);
        const queryAbortSignals = runInInjectionContext(TestBed.inject(Injector), () => new QueryAbortSignals(conditionsSignal));
        return {queryAbortSignals, conditions: conditionsSignal};
    }

    it('should reuse the signal of a layer while the conditions stay the same', () => {
        const {queryAbortSignals} = setUp({time: time('2024-01-01'), sessionToken: 'a'});

        expect(queryAbortSignals.create('layer')).toBe(queryAbortSignals.create('layer'));
    });

    it('should abort the signals once the time changes, with the reason', () => {
        const {queryAbortSignals, conditions} = setUp({time: time('2024-01-01'), sessionToken: 'a'});
        const abortSignal = queryAbortSignals.create('layer');

        conditions.set({time: time('2024-01-02'), sessionToken: 'a'});
        TestBed.tick();

        expect(abortSignal.aborted).toBe(true);
        expect(abortSignal.reason).toBe('time changed');
    });

    it('should abort the signals once the projection changes, but not for an equal one', () => {
        const {queryAbortSignals, conditions} = setUp({time: time('2024-01-01'), spatialReference: new SpatialReference('EPSG:3857')});
        const abortSignal = queryAbortSignals.create('layer');

        conditions.set({time: time('2024-01-01'), spatialReference: new SpatialReference('EPSG:3857')});
        TestBed.tick();
        expect(abortSignal.aborted).toBe(false);

        conditions.set({time: time('2024-01-01'), spatialReference: new SpatialReference('EPSG:4326')});
        TestBed.tick();
        expect(abortSignal.aborted).toBe(true);
        expect(abortSignal.reason).toBe('spatial reference changed');
    });

    it('should hand out a new signal when the conditions changed before the effect ran', () => {
        const {queryAbortSignals, conditions} = setUp({time: time('2024-01-01'), sessionToken: 'a'});
        const first = queryAbortSignals.create('layer');

        conditions.set({time: time('2024-01-01'), sessionToken: 'b'});
        const second = queryAbortSignals.create('layer');

        expect(first.aborted).toBe(true);
        expect(first.reason).toBe('session changed');
        expect(second).not.toBe(first);
        expect(second.aborted).toBe(false);
    });

    it('should abort only the signals of a removed layer', () => {
        const {queryAbortSignals} = setUp({time: time('2024-01-01')});
        const removed = queryAbortSignals.create('removed');
        const kept = queryAbortSignals.create('kept');

        queryAbortSignals.abortLayer('removed', 'layer removed');

        expect(removed.reason).toBe('layer removed');
        expect(kept.aborted).toBe(false);
    });
});
