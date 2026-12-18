import {describe, expect, it} from 'vitest';
import {isWebLink} from './provenance-table.component';

describe('isWebLink', () => {
    it('accepts web pages', () => {
        expect(isWebLink('https://www.naturalearthdata.com/downloads/')).toBe(true);
        expect(isWebLink('http://example.org')).toBe(true);
    });

    it('rejects other URIs and text', () => {
        expect(isWebLink(undefined)).toBe(false);
        expect(isWebLink('')).toBe(false);
        expect(isWebLink('javascript:alert(1)')).toBe(false);
        expect(isWebLink('urn:isbn:0451450523')).toBe(false);
        expect(isWebLink('see the website')).toBe(false);
    });
});
