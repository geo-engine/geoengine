import {TestBed} from '@angular/core/testing';
import {MAT_DIALOG_DATA} from '@angular/material/dialog';
import {describe, expect, it} from 'vitest';
import {BasemapAttributionComponent, BasemapAttributionData} from './basemap-attribution.component';

describe('BasemapAttributionComponent', () => {
    function render(data: BasemapAttributionData): HTMLElement {
        TestBed.configureTestingModule({providers: [{provide: MAT_DIALOG_DATA, useValue: data}]});
        const fixture = TestBed.createComponent(BasemapAttributionComponent);
        fixture.detectChanges();
        return fixture.nativeElement as HTMLElement;
    }

    it('renders the links of the attribution instead of their markup', () => {
        const element = render({
            name: 'Overture Lite',
            attribution: '© <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a> (ODbL)',
        });

        const paragraph = element.querySelector('mat-dialog-content p');
        expect(paragraph?.textContent).toBe('© OpenStreetMap contributors (ODbL)');

        const link = paragraph?.querySelector('a');
        expect(link?.getAttribute('href')).toBe('https://www.openstreetmap.org/copyright');
        expect(link?.getAttribute('target')).toBe('_blank');
    });

    it('removes unsafe markup', () => {
        const element = render({name: 'Evil', attribution: 'text<img src="x" onerror="alert(1)"><script>alert(2)</script>'});

        const paragraph = element.querySelector('mat-dialog-content p');
        expect(paragraph?.querySelector('script')).toBeNull();
        expect(paragraph?.querySelector('img')?.getAttribute('onerror')).toBeNull();
        expect(paragraph?.textContent).toBe('text');
    });
});
