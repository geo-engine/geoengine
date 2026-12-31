import {describe, expect, it} from 'vitest';
import {Time} from '@geoengine/common';
import {clusteringTimeOfMap} from './clustering-time';

const time = (start: string, end?: string): Time => new Time(start, end);

describe('clusteringTimeOfMap', () => {
    it('uses slices of whole months', () => {
        expect(clusteringTimeOfMap(time('2014-01-01T00:00:00Z', '2014-02-01T00:00:00Z'))).toEqual({
            type: 'regular',
            step: {granularity: 'months', step: 1},
            reference: 0,
        });
        expect(clusteringTimeOfMap(time('2014-02-15T06:00:00Z', '2015-02-15T06:00:00Z'))).toEqual({
            type: 'regular',
            step: {granularity: 'months', step: 12},
            reference: Date.UTC(1970, 1, 15, 6),
        });
    });

    it('uses slices with the length of the time', () => {
        expect(clusteringTimeOfMap(time('2014-01-01T12:00:00Z', '2014-01-02T12:00:00Z'))).toEqual({
            type: 'regular',
            step: {granularity: 'days', step: 1},
            reference: Date.UTC(1970, 0, 1, 12),
        });
        // months have no 31st in general
        expect(clusteringTimeOfMap(time('2014-01-31T00:00:00Z', '2014-02-28T00:00:00Z'))).toMatchObject({
            step: {granularity: 'days', step: 28},
        });
    });

    it('has a slice that is exactly the time of the map', () => {
        for (const [start, end] of [
            ['2014-01-01T12:34:56.789Z', '2014-01-01T17:00:00Z'],
            ['1931-05-03T00:00:00Z', '1931-05-10T00:00:00Z'],
            ['2014-01-31T00:00:00Z', '2014-02-28T00:00:00Z'],
        ]) {
            const mapTime = time(start, end);
            const length = mapTime.end.valueOf() - mapTime.start.valueOf();
            const slices = clusteringTimeOfMap(mapTime);

            if (slices.type !== 'regular') {
                throw new Error('expected regular slices');
            }
            const units = {days: 86_400_000, hours: 3_600_000, minutes: 60_000, seconds: 1000, millis: 1, months: NaN, years: NaN};
            expect(slices.step.step * units[slices.step.granularity]).toBe(length);
            expect(Math.abs((mapTime.start.valueOf() - Number(slices.reference)) % length)).toBe(0);
        }
    });

    it('keeps the slices while the time moves step by step', () => {
        for (const [mapTime, unit] of [
            [time('1969-11-01T00:00:00Z', '1969-12-01T00:00:00Z'), 'month'],
            [time('1969-12-30T00:00:00Z', '1969-12-31T00:00:00Z'), 'day'],
            [time('2014-02-28T00:00:00Z', '2015-02-28T00:00:00Z'), 'year'],
        ] as const) {
            for (const steps of [1, 2, 25]) {
                expect(clusteringTimeOfMap(mapTime.add(steps, unit))).toEqual(clusteringTimeOfMap(mapTime));
            }
        }
    });

    it('uses the same slices for all instants', () => {
        const slices = {type: 'regular', step: {granularity: 'millis', step: 1}};

        expect(clusteringTimeOfMap(time('2014-01-01T00:00:00Z'))).toEqual(slices);
        expect(clusteringTimeOfMap(time('2020-05-05T05:05:05Z'))).toEqual(slices);
    });

    it('handles unlimited times', () => {
        const all = time('2014-01-01T00:00:00Z').timeBounds();

        expect(clusteringTimeOfMap(all)).toEqual({type: 'allFeatures'});
        expect(clusteringTimeOfMap(new Time(all.start, '2014-01-01T00:00:00Z'))).toEqual({type: 'queryInterval'});
    });

    it('falls back to the query time if no step has the length', () => {
        expect(clusteringTimeOfMap(time('2014-01-01T00:00:00.001Z', '2014-06-01T00:00:00Z'))).toEqual({type: 'queryInterval'});
    });
});
