import {describe, expect, it} from 'vitest';
import {DEFAULT_CORE_CONFIG} from '../../../config.service';
import {attributionHtml, attributionText} from './attribution';

const OSM = '© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a> (ODbL)';

describe('attributionText', () => {
    it('keeps the text of links without their tags', () => {
        expect(attributionText(OSM)).toBe('© OpenStreetMap contributors (ODbL)');
    });

    it('keeps plain text', () => {
        expect(attributionText("2004 NASA's Earth Observatory, © 2025 DLR EOC")).toBe("2004 NASA's Earth Observatory, © 2025 DLR EOC");
    });

    it('decodes entities and collapses white space', () => {
        expect(attributionText('  A &amp; B\n  <em>C</em>  ')).toBe('A & B C');
    });

    it('has no tags for any default basemap', () => {
        for (const basemap of Object.values(DEFAULT_CORE_CONFIG.MAP.BASEMAPS)) {
            expect(attributionText(basemap.ATTRIBUTION)).not.toMatch(/[<>]/);
        }
    });
});

describe('attributionHtml', () => {
    it('opens links in a new tab', () => {
        const link = parse(attributionHtml(OSM)).querySelector('a');

        expect(link?.getAttribute('href')).toBe('https://www.openstreetmap.org/copyright');
        expect(link?.getAttribute('target')).toBe('_blank');
        expect(link?.getAttribute('rel')).toBe('noopener noreferrer');
        expect(link?.textContent).toBe('OpenStreetMap contributors');
    });

    it('keeps the text around the links', () => {
        expect(parse(attributionHtml(OSM)).textContent).toBe('© OpenStreetMap contributors (ODbL)');
    });

    it('leaves plain text as it is', () => {
        expect(attributionHtml('Made with Natural Earth.')).toBe('Made with Natural Earth.');
    });
});

function parse(html: string): HTMLElement {
    return new DOMParser().parseFromString(html, 'text/html').body;
}
