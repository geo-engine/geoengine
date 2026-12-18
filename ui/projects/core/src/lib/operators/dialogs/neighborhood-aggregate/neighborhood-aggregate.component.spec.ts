import {describe, expect, it} from 'vitest';
import {increaseMatrix, decreaseMatrix, neighborhoodError, rotateMatrixClockwise} from './neighborhood-aggregate.component';

describe('RasterKernel', () => {
    it('increases a matrix', () => {
        expect(increaseMatrix([[1]])).toEqual([
            [0, 0, 0],
            [0, 1, 0],
            [0, 0, 0],
        ]);

        expect(
            increaseMatrix([
                [1, 2, 3],
                [4, 5, 6],
                [7, 8, 9],
            ]),
        ).toEqual([
            [0, 0, 0, 0, 0],
            [0, 1, 2, 3, 0],
            [0, 4, 5, 6, 0],
            [0, 7, 8, 9, 0],
            [0, 0, 0, 0, 0],
        ]);
    });

    it('decreases a matrix', () => {
        expect(
            decreaseMatrix([
                [0, 0, 0],
                [0, 1, 0],
                [0, 0, 0],
            ]),
        ).toEqual([[1]]);

        expect(decreaseMatrix([[1]])).toEqual([[1]]);

        expect(
            decreaseMatrix([
                [9, 9, 9, 9, 9],
                [9, 1, 2, 3, 9],
                [9, 3, 4, 5, 9],
                [9, 5, 6, 7, 9],
                [9, 9, 9, 9, 9],
            ]),
        ).toEqual([
            [1, 2, 3],
            [3, 4, 5],
            [5, 6, 7],
        ]);
    });

    it('rotates a matrix', () => {
        expect(
            rotateMatrixClockwise([
                [1, 2, 3],
                [4, 5, 6],
                [7, 8, 9],
            ]),
        ).toEqual([
            [7, 4, 1],
            [8, 5, 2],
            [9, 6, 3],
        ]);

        expect(rotateMatrixClockwise([[1]])).toEqual([[1]]);
    });
});

describe('neighborhoodError', () => {
    const dimensions = {x: 3, y: 3};

    it('accepts an odd matrix with values', () => {
        expect(neighborhoodError('weightsMatrix', [[1, 2, 3]], dimensions)).toBeUndefined();
        expect(neighborhoodError('rectangle', [], dimensions)).toBeUndefined();
    });

    it('rejects empty, even and incomplete neighborhoods', () => {
        expect(neighborhoodError('weightsMatrix', [], dimensions)).toBe('Dimensions must not be empty');
        expect(neighborhoodError('rectangle', [], {x: null, y: 3})).toBe('Dimensions must not be empty');
        expect(neighborhoodError('rectangle', [], {x: -3, y: 3})).toBe('Dimensions must be positive');
        expect(neighborhoodError('rectangle', [], {x: 2.5, y: 3})).toBe('Dimensions must be integer values');
        expect(neighborhoodError('weightsMatrix', [[1, 2]], dimensions)).toBe('Dimensions must be odd');
        expect(neighborhoodError('weightsMatrix', [[1, null, 3]], dimensions)).toBe('Some values are missing or no numbers');
    });
});
