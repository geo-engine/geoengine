import moment from 'moment';
import {Time} from '@geoengine/common';

const URL_DATE_FORMAT = 'YYYY-MM-DD';

/** The day of the `date` query parameter, e.g. `2026-04-08`, or `undefined` if it is missing or no valid day */
export function parseUrlDate(value: string | undefined): Time | undefined {
    if (!value) return undefined;
    const day = moment.utc(value, URL_DATE_FORMAT, true);
    return day.isValid() ? new Time(day.valueOf()) : undefined;
}

/** The (UTC) day of a time for the `date` query parameter, see `parseUrlDate` */
export function formatUrlDate(time: Time): string {
    return time.start.clone().utc().format(URL_DATE_FORMAT);
}
