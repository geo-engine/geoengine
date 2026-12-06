import {describe, expect, it} from 'vitest';
import {Time} from '@geoengine/common';
import {compactTimeString} from './compact-time';

describe('compactTimeString', () => {
    it('shows only the date at midnight', () => {
        expect(compactTimeString(new Time('2014-04-01T00:00:00Z'), 'en-US')).toBe('Apr 1, 2014');
        expect(compactTimeString(new Time('2014-04-01T00:00:00Z'), 'de-DE')).toBe('1. Apr. 2014');
    });

    it('shows the time of the day in UTC without zero seconds', () => {
        expect(compactTimeString(new Time('2014-04-01T12:30:00Z'), 'en-GB')).toBe('1 Apr 2014, 12:30 UTC');
    });

    it('shows seconds if there are any', () => {
        expect(compactTimeString(new Time('2014-04-01T12:30:15Z'), 'en-GB')).toBe('1 Apr 2014, 12:30:15 UTC');
    });

    it('shows the common parts of an interval once', () => {
        // `Intl` puts thin spaces around the dash
        const interval = compactTimeString(new Time('2014-04-01T00:00:00Z', '2014-05-01T00:00:00Z'), 'en-GB');
        expect(interval.replace(/\s/g, ' ')).toBe('1 Apr – 1 May 2014');
    });

    it('shows unbounded intervals', () => {
        const unbounded = new Time('2014-04-01T00:00:00Z').timeBounds();
        expect(compactTimeString(unbounded, 'en-GB')).toBe('−∞ – ∞');
        expect(compactTimeString(new Time(unbounded.start, '2014-05-01T00:00:00Z'), 'en-GB')).toBe('−∞ – 1 May 2014');
    });
});
