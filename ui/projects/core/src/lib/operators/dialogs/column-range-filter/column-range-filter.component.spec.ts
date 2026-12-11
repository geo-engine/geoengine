import {describe, expect, it} from 'vitest';
import {fulfilledByKey} from './column-range-filter.component';

describe('fulfilledByKey', () => {
    it('keeps the values of the fulfilled results and leaves out the rejected ones', () => {
        const results: Array<PromiseSettledResult<number>> = [
            {status: 'fulfilled', value: 1},
            {status: 'rejected', reason: new Error('no histogram')},
            {status: 'fulfilled', value: 3},
        ];

        expect(fulfilledByKey(['a', 'b', 'c'], results)).toEqual(
            new Map([
                ['a', 1],
                ['c', 3],
            ]),
        );
    });
});
