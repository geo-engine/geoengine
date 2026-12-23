import {ChangeDetectionStrategy, Component} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {CommonConfig, DEFAULT_COMMON_CONFIG, NotificationService} from '@geoengine/common';
import {LayoutService} from '../../layout.service';
import {LazyComponent} from '../../util/lazy-component';
import {PanelRef} from '../panel-ref.service';
import {PanelContainerComponent} from './panel-container.component';

@Component({
    selector: 'geoengine-test-panel-content',
    template: 'panel content',
    changeDetection: ChangeDetectionStrategy.OnPush,
})
class TestPanelComponent {}

describe('PanelContainerComponent', () => {
    let layoutService: LayoutService;
    let notificationService: NotificationService;

    beforeEach(() => {
        TestBed.configureTestingModule({
            providers: [
                LayoutService,
                PanelRef,
                NotificationService,
                {provide: CommonConfig, useValue: {DELAYS: DEFAULT_COMMON_CONFIG.DELAYS}},
            ],
        });
        layoutService = TestBed.inject(LayoutService);
        notificationService = TestBed.inject(NotificationService);
    });

    it('shows a loading bar until a lazy panel is loaded', async () => {
        let finishLoading = (_component: typeof TestPanelComponent): void => undefined;
        const lazy = new LazyComponent(() => new Promise((resolve) => (finishLoading = resolve)));
        const fixture = TestBed.createComponent(PanelContainerComponent);
        const host = fixture.nativeElement as HTMLElement;

        layoutService.setPanel({component: lazy});
        fixture.detectChanges();
        await Promise.resolve();
        fixture.detectChanges();
        expect(host.querySelector('mat-progress-bar')).not.toBeNull();

        finishLoading(TestPanelComponent);
        await fixture.whenStable();
        expect(host.querySelector('mat-progress-bar')).toBeNull();
        expect(host.textContent).toContain('panel content');
    });

    it('reports a panel that could not be loaded', async () => {
        const error = vi.spyOn(notificationService, 'error').mockReturnValue(undefined);
        const fixture = TestBed.createComponent(PanelContainerComponent);

        layoutService.setPanel({component: new LazyComponent(() => Promise.reject(new Error('offline')))});
        fixture.detectChanges();
        await fixture.whenStable();

        expect(error).toHaveBeenCalledOnce();
        expect((fixture.nativeElement as HTMLElement).textContent).not.toContain('panel content');
    });
});
