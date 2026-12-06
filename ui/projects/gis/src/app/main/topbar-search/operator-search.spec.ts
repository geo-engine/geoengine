import {describe, expect, it} from 'vitest';
import {OperatorListButtonGroups} from '@geoengine/core';
import {searchOperators} from './operator-search';

class DummyComponent {}

const operator = (name: string, description: string): OperatorListButtonGroups[0]['list'][0] => ({
    component: DummyComponent,
    type: {NAME: name, ICON_URL: ''},
    description,
});

const groups: OperatorListButtonGroups = [
    {
        name: 'Plots',
        list: [operator('Histogram', 'Create a histogram from vector or raster data'), operator('Box Plot', 'Box plot your data')],
    },
    {
        name: 'Raster',
        list: [operator('Raster Scaling', 'Scale raster values'), operator('Expression', 'Calculate a raster from a formula')],
    },
];

const names = (query: string, limit?: number): Array<string> => searchOperators(groups, query, limit).map((r) => r.operator.type.NAME);

describe('searchOperators', () => {
    it('finds nothing for an empty query', () => {
        expect(names('  ')).toEqual([]);
    });

    it('ignores the case and lists matches by name before matches by description', () => {
        expect(names('RASTER')).toEqual(['Raster Scaling', 'Expression', 'Histogram']);
    });

    it('keeps the group of an operator', () => {
        expect(searchOperators(groups, 'box')).toEqual([{group: 'Plots', operator: groups[0].list[1]}]);
    });

    it('limits the results', () => {
        expect(names('a', 2)).toHaveLength(2);
    });
});
