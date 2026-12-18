import {Component, ChangeDetectionStrategy, DestroyRef, ElementRef, afterEveryRender, inject} from '@angular/core';
import {PanelRef} from '../panel-ref.service';

/**
 * Shows its text as the title of the panel container while the content of the panel contains this component.
 */
@Component({
    selector: 'geoengine-panel-header',
    templateUrl: './panel-header.component.html',
    styleUrls: ['./panel-header.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [],
})
export class PanelHeaderComponent {
    private readonly elementRef = inject<ElementRef<HTMLElement>>(ElementRef);
    private readonly panelRef = inject(PanelRef);

    constructor() {
        inject(DestroyRef).onDestroy(() => this.panelRef.setTitle(undefined));

        // the text may come from bindings of the content, so it is read again after each render
        afterEveryRender(() => this.panelRef.setTitle(this.elementRef.nativeElement.textContent ?? undefined));
    }
}
