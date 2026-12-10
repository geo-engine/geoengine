import {describe, expect, it} from 'vitest';
import {pageTitle} from './page-title';

describe('pageTitle', () => {
    it('puts the project name first', () => {
        expect(pageTitle('Geo Engine', 'Ports', 'Default')).toBe('Ports · Geo Engine');
    });

    it('omits the default project and missing names', () => {
        expect(pageTitle('Geo Engine', 'Default', 'Default')).toBe('Geo Engine');
        expect(pageTitle('Geo Engine', undefined, 'Default')).toBe('Geo Engine');
        expect(pageTitle('Geo Engine', '  ', 'Default')).toBe('Geo Engine');
    });
});
