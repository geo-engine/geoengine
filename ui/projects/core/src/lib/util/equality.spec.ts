import {describe, expect, it} from 'vitest';
import {optionalEquals} from './equality';

describe('optionalEquals', () => {
    const sameLength = optionalEquals((a: string, b: string) => a.length === b.length);

    it('compares two values by the given function', () => {
        expect(sameLength('ab', 'cd')).toBe(true);
        expect(sameLength('ab', 'cde')).toBe(false);
    });

    it('treats two missing values as the same', () => {
        expect(sameLength(undefined, undefined)).toBe(true);
    });

    it('treats a missing value as different from a value', () => {
        expect(sameLength('ab', undefined)).toBe(false);
        expect(sameLength(undefined, 'ab')).toBe(false);
    });
});
