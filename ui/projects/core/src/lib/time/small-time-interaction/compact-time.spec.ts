import {describe, expect, it} from 'vitest';
import {Time} from '@geoengine/common';
import {compactTimeString} from './compact-time';

// The expected texts come from `Intl` with the parts that each case needs, since the exact texts depend on the ICU data of
// the runtime, e.g., its spaces. Only the shortest form in `en-US` is checked literally.
const DATE: Intl.DateTimeFormatOptions = {year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC'};
const MINUTES: Intl.DateTimeFormatOptions = {...DATE, hour: '2-digit', minute: '2-digit', timeZoneName: 'short'};
const SECONDS: Intl.DateTimeFormatOptions = {...MINUTES, second: '2-digit'};

function format(instant: string, options: Intl.DateTimeFormatOptions, locale: string): string {
    return new Intl.DateTimeFormat(locale, options).format(new Date(instant));
}

describe('compactTimeString', () => {
    it('shows only the date at midnight', () => {
        expect(compactTimeString(new Time('2014-04-01T00:00:00Z'), 'en-US')).toBe('Apr 1, 2014');
        expect(compactTimeString(new Time('2014-04-01T00:00:00Z'), 'de-DE')).toBe(format('2014-04-01T00:00:00Z', DATE, 'de-DE'));
    });

    it('shows the time of the day in UTC without zero seconds', () => {
        expect(compactTimeString(new Time('2014-04-01T12:30:00Z'), 'en-GB')).toBe(format('2014-04-01T12:30:00Z', MINUTES, 'en-GB'));
    });

    it('shows seconds if there are any', () => {
        expect(compactTimeString(new Time('2014-04-01T12:30:15Z'), 'en-GB')).toBe(format('2014-04-01T12:30:15Z', SECONDS, 'en-GB'));
    });

    it('shows the common parts of an interval once', () => {
        const start = new Date('2014-04-01T00:00:00Z');
        const end = new Date('2014-05-01T00:00:00Z');
        expect(compactTimeString(new Time(start.toISOString(), end.toISOString()), 'en-GB')).toBe(
            new Intl.DateTimeFormat('en-GB', DATE).formatRange(start, end),
        );
    });

    it('shows unbounded intervals', () => {
        const unbounded = new Time('2014-04-01T00:00:00Z').timeBounds();
        expect(compactTimeString(unbounded, 'en-GB')).toBe('−∞ – ∞');
        expect(compactTimeString(new Time(unbounded.start, '2014-05-01T00:00:00Z'), 'en-GB')).toBe(
            `−∞ – ${format('2014-05-01T00:00:00Z', DATE, 'en-GB')}`,
        );
    });
});
