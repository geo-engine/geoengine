import {describe, expect, it} from 'vitest';
import {estimateTaskCount} from './task-list.component';

describe('estimateTaskCount', () => {
    it('counts the tasks of the last page', () => {
        expect(estimateTaskCount(0, 15, 3)).toBe(3);
        expect(estimateTaskCount(2, 15, 15)).toBe(45);
    });

    it('marks that there is a next page', () => {
        expect(estimateTaskCount(0, 15, 16)).toBe(15.5);
        expect(estimateTaskCount(1, 15, 16)).toBe(30.5);
    });
});
