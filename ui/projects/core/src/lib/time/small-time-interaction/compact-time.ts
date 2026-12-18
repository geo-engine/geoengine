import {Time} from '@geoengine/common';

const DATE_OPTIONS: Intl.DateTimeFormatOptions = {year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC'};
const MINUTE_OPTIONS: Intl.DateTimeFormatOptions = {...DATE_OPTIONS, hour: '2-digit', minute: '2-digit', timeZoneName: 'short'};
const SECOND_OPTIONS: Intl.DateTimeFormatOptions = {...MINUTE_OPTIONS, second: '2-digit'};

/**
 * The time as short as possible in the format of the locale: without the time of the day at midnight, without seconds if
 * they are zero, and with the common parts of an interval only once.
 * The data is in UTC, so it shows UTC as well, instead of shifting midnight to another day.
 */
export function compactTimeString(time: Time, locale?: string): string {
    const start = time.start.valueOf();
    const end = time.end.valueOf();

    try {
        if (time.type === 'TimePoint') {
            return formatInstant(start, locale);
        }
        if (time.isStartMin() || time.isEndMax()) {
            const startString = time.isStartMin() ? '−∞' : formatInstant(start, locale);
            const endString = time.isEndMax() ? '∞' : formatInstant(end, locale);
            return `${startString} – ${endString}`;
        }
        return new Intl.DateTimeFormat(locale, formatOptions([start, end])).formatRange(start, end);
    } catch {
        // outside of the range of dates in JavaScript
        return time.toString();
    }
}

function formatInstant(instant: number, locale: string | undefined): string {
    return new Intl.DateTimeFormat(locale, formatOptions([instant])).format(instant);
}

function formatOptions(instants: Array<number>): Intl.DateTimeFormatOptions {
    const millisOfDay = (instant: number): number => ((instant % 86_400_000) + 86_400_000) % 86_400_000;

    if (instants.every((instant) => millisOfDay(instant) === 0)) {
        return DATE_OPTIONS;
    }
    if (instants.every((instant) => millisOfDay(instant) % 60_000 === 0)) {
        return MINUTE_OPTIONS;
    }
    return SECOND_OPTIONS;
}
