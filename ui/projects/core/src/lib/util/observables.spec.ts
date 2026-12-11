import {firstValueFrom, toArray} from 'rxjs';
import {describe, expect, it} from 'vitest';
import {emptyOnError} from './observables';

describe('emptyOnError', () => {
    it('emits the value of the promise', async () => {
        await expect(firstValueFrom(emptyOnError(Promise.resolve(1)).pipe(toArray()))).resolves.toEqual([1]);
    });

    it('completes without a value if the promise rejects', async () => {
        await expect(firstValueFrom(emptyOnError(Promise.reject(new Error('failed'))).pipe(toArray()))).resolves.toEqual([]);
    });
});
