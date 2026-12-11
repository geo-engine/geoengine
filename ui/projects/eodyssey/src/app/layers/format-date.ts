import {Time} from '@geoengine/common';

/** A date as precise as the time step of the data, e.g. "2024" for yearly data. Days without a time step. */
export function formatDate(timeMs: number, unit?: string): string {
    const formats: Record<string, string> = {year: 'YYYY', month: 'MM.YYYY', hour: 'DD.MM.YYYY HH:mm', minute: 'DD.MM.YYYY HH:mm'};
    const singular = unit?.replace(/s$/, '');
    const format = singular === 'second' || singular === 'millisecond' ? 'DD.MM.YYYY HH:mm:ss' : formats[singular ?? ''];
    return new Time(timeMs).start.format(format ?? 'DD.MM.YYYY');
}
