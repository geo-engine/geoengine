import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {describe, expect, it} from 'vitest';
import {Time, UserService} from '@geoengine/common';
import {AppConfig} from './app-config.service';
import {EodysseyMapStateService} from './map-state.service';

describe('EodysseyMapStateService', () => {
    function setUp(time = '2026-04-01T00:00:00.000Z'): {
        mapState: EodysseyMapStateService;
        sessionToken: ReturnType<typeof signal<string>>;
    } {
        const sessionToken = signal('session');
        TestBed.configureTestingModule({
            providers: [
                EodysseyMapStateService,
                {
                    provide: AppConfig,
                    useValue: {
                        DEFAULTS: {PROJECT: {TIME: time, TIMESTEP: '1 day', PROJECTION: 'EPSG:3857'}},
                        TIME: {ALLOW_RANGES: false},
                    },
                },
                {provide: UserService, useValue: {sessionToken}},
            ],
        });
        return {mapState: TestBed.inject(EodysseyMapStateService), sessionToken};
    }

    it('starts with the configured time, time step and projection, whatever a project of the GIS has', () => {
        const {mapState} = setUp();

        expect(mapState.time().start.valueOf()).toBe(Date.UTC(2026, 3, 1));
        expect(mapState.timeStepDuration()).toEqual({durationAmount: 1, durationUnit: 'day'});
        expect(mapState.spatialReference().srsString).toBe('EPSG:3857');
        expect(mapState.selectedFeature()).toEqual({feature: undefined});
    });

    it('refuses an invalid configured time, instead of querying without a time', () => {
        expect(() => setUp('2026-13-01')).toThrow('The configured default time is invalid: 2026-13-01');
    });

    it('selects valid times only', () => {
        const {mapState} = setUp();

        mapState.setTime(new Time(Date.UTC(2026, 3, 8)));
        expect(mapState.time().start.valueOf()).toBe(Date.UTC(2026, 3, 8));

        mapState.setTime(new Time(Number.NaN));
        expect(mapState.time().start.valueOf()).toBe(Date.UTC(2026, 3, 8));
    });

    it('keeps the time signal unchanged for the same time, so that nothing reloads', () => {
        const {mapState} = setUp();
        const before = mapState.time();

        mapState.setTime(new Time(Date.UTC(2026, 3, 1)));

        expect(mapState.time()).toBe(before);
    });

    it('aborts the queries of a layer once the time or the session changes', () => {
        const {mapState, sessionToken} = setUp();
        const first = mapState.createQueryAbortSignal('layer');

        mapState.setTime(new Time(Date.UTC(2026, 3, 8)));
        TestBed.tick();
        expect(first.reason).toBe('time changed');

        const second = mapState.createQueryAbortSignal('layer');
        sessionToken.set('other session');
        TestBed.tick();
        expect(second.reason).toBe('session changed');
    });
});
