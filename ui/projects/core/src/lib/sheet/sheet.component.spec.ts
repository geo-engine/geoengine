import {ChangeDetectionStrategy, Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it} from 'vitest';
import {LayoutService} from '../layout.service';
import {SheetComponent, sheetHeightPercentage} from './sheet.component';
import {SheetContent} from './sheet.service';

let createdContents = 0;

@Component({
    selector: 'geoengine-test-sheet-content',
    template: 'content',
    changeDetection: ChangeDetectionStrategy.OnPush,
})
class TestContentComponent {
    constructor() {
        createdContents++;
    }
}

describe('sheetHeightPercentage', () => {
    it('is the percentage of the map height', () => {
        expect(sheetHeightPercentage(300, 900)).toBeCloseTo(1 / 3);
    });

    it('keeps the limits of the height', () => {
        expect(sheetHeightPercentage(50, 900)).toBeCloseTo(200 / 900);
        expect(sheetHeightPercentage(2000, 900)).toBeCloseTo(2 / 3);
    });

    it('is zero without a map', () => {
        expect(sheetHeightPercentage(300, 0)).toBe(0);
    });
});

describe('SheetComponent', () => {
    beforeEach(() => {
        createdContents = 0;
        TestBed.configureTestingModule({providers: [LayoutService]});
    });

    it('keeps its content while it is collapsed', () => {
        const fixture = TestBed.createComponent(SheetComponent);
        const content: SheetContent = {component: TestContentComponent, bindings: [], name: signal('Test'), subtitle: signal(undefined)};
        fixture.componentRef.setInput('content', content);
        const host = fixture.nativeElement as HTMLElement;
        const section = (): HTMLElement | null => host.querySelector('section');
        fixture.detectChanges();

        fixture.componentRef.setInput('expanded', false);
        fixture.detectChanges();
        expect(section()?.hidden).toBe(true);

        fixture.componentRef.setInput('expanded', true);
        fixture.detectChanges();
        expect(section()?.hidden).toBe(false);
        expect(section()?.textContent).toContain('content');
        expect(createdContents).toBe(1);
    });
});
