import {ClusteringTime, TimeGranularity} from '@geoengine/api-client';
import {Time} from '@geoengine/common';

/** The units of a fixed length, from the longest to the shortest, in milliseconds */
const FIXED_UNITS: Array<{granularity: TimeGranularity; length: number}> = [
    {granularity: 'days', length: 24 * 60 * 60 * 1000},
    {granularity: 'hours', length: 60 * 60 * 1000},
    {granularity: 'minutes', length: 60 * 1000},
    {granularity: 'seconds', length: 1000},
    {granularity: 'millis', length: 1},
];

/** The largest number of units in a step of the backend */
const MAX_STEP = 2 ** 32 - 1;

/** The last day that all months have */
const LAST_COMMON_DAY = 28;

/**
 * The time slices for clustering the points of a map, of which one is exactly the time of the map.
 *
 * The slices are the same for all times that are a multiple of their length apart.
 * So the processing graph stays the same while the time moves step by step.
 */
export function clusteringTimeOfMap(time: Time): ClusteringTime {
    if (time.isStartMin() && time.isEndMax()) {
        return {type: 'allFeatures'};
    }
    if (time.type === 'TimePoint') {
        return {type: 'regular', step: {granularity: 'millis', step: 1}};
    }

    return monthSlices(time) ?? fixedLengthSlices(time) ?? {type: 'queryInterval'};
}

/** Slices of whole months, if the time consists of them */
function monthSlices(time: Time): ClusteringTime | undefined {
    const months = time.end.diff(time.start, 'months');
    // adding months to a later day can end up at another day
    const isWholeMonths = months > 0 && time.start.date() <= LAST_COMMON_DAY && time.start.clone().add(months, 'months').isSame(time.end);
    if (!isWholeMonths || hasOpenEnd(time)) {
        return undefined;
    }

    const monthsSince1970 = (time.start.year() - 1970) * 12 + time.start.month();
    const firstMonth = modulo(monthsSince1970, months);
    const reference = time.start.clone().subtract(monthsSince1970 - firstMonth, 'months');

    return {type: 'regular', step: {granularity: 'months', step: months}, reference: reference.valueOf()};
}

/** Slices with the length of the time, if a step of the backend can represent it */
function fixedLengthSlices(time: Time): ClusteringTime | undefined {
    const start = time.start.valueOf();
    const length = time.end.valueOf() - start;

    const unit = FIXED_UNITS.find((fixedUnit) => length % fixedUnit.length === 0);
    if (!unit || length / unit.length > MAX_STEP || hasOpenEnd(time)) {
        return undefined;
    }

    return {
        type: 'regular',
        step: {granularity: unit.granularity, step: length / unit.length},
        reference: modulo(start, length),
    };
}

function hasOpenEnd(time: Time): boolean {
    return time.isStartMin() || time.isEndMax();
}

/** The remainder that is never negative, e.g., for times before 1970 */
function modulo(value: number, divisor: number): number {
    return ((value % divisor) + divisor) % divisor;
}
