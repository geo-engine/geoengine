import {ChangeDetectionStrategy, Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it} from 'vitest';
import {CommonConfig, DEFAULT_COMMON_CONFIG, NotificationService} from '@geoengine/common';
import {LayoutService} from '../layout.service';
import {LazyComponent} from '../util/lazy-component';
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

@Component({
    selector: 'geoengine-other-sheet-content',
    template: 'other',
    changeDetection: ChangeDetectionStrategy.OnPush,
})
class OtherContentComponent {}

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
        TestBed.configureTestingModule({
            providers: [LayoutService, NotificationService, {provide: CommonConfig, useValue: {DELAYS: DEFAULT_COMMON_CONFIG.DELAYS}}],
        });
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

    it('shows a lazy content once it is loaded', async () => {
        const fixture = TestBed.createComponent(SheetComponent);
        const component = new LazyComponent(() => Promise.resolve(TestContentComponent));
        fixture.componentRef.setInput('content', {component, bindings: [], name: signal('Test'), subtitle: signal(undefined)});
        fixture.detectChanges();
        await component.load();
        await fixture.whenStable();
        fixture.detectChanges();

        expect((fixture.nativeElement as HTMLElement).querySelector('section')?.textContent).toContain('content');
        expect(createdContents).toBe(1);
    });

    it('drops a lazy content that another content replaced while it loaded', async () => {
        const fixture = TestBed.createComponent(SheetComponent);
        let finishLoading = (_component: typeof TestContentComponent): void => undefined;
        const slow = new LazyComponent(() => new Promise((resolve) => (finishLoading = resolve)));
        fixture.componentRef.setInput('content', {component: slow, bindings: [], name: signal('Slow'), subtitle: signal(undefined)});
        fixture.detectChanges();

        fixture.componentRef.setInput('content', {
            component: OtherContentComponent,
            bindings: [],
            name: signal('Other'),
            subtitle: signal(undefined),
        });
        fixture.detectChanges();
        finishLoading(TestContentComponent);
        await fixture.whenStable();

        const text = (fixture.nativeElement as HTMLElement).querySelector('section')?.textContent;
        expect(text).toContain('other');
        expect(createdContents).toBe(0);
    });
});
