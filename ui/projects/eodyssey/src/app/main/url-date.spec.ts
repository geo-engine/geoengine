import {describe, expect, it} from 'vitest';
import {Time} from '@geoengine/common';
import {formatUrlDate, parseUrlDate} from './url-date';

describe('url date', () => {
    it('parses a day as the start of that UTC day', () => {
        expect(parseUrlDate('2026-04-08')?.start.valueOf()).toBe(Date.UTC(2026, 3, 8));
    });

    it('ignores missing, malformed and impossible days', () => {
        expect(parseUrlDate(undefined)).toBeUndefined();
        expect(parseUrlDate('')).toBeUndefined();
        expect(parseUrlDate('08.04.2026')).toBeUndefined();
        expect(parseUrlDate('2026-02-30')).toBeUndefined();
    });

    it('formats the UTC day of a time, whatever its hour', () => {
        expect(formatUrlDate(new Time(Date.UTC(2026, 3, 8, 23, 30)))).toBe('2026-04-08');
    });

    it('reads back what it writes', () => {
        expect(formatUrlDate(parseUrlDate('2025-12-31')!)).toBe('2025-12-31');
    });
});
