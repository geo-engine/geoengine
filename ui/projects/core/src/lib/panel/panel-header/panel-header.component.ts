import {Component, ChangeDetectionStrategy, DestroyRef, ElementRef, AfterViewChecked, inject} from '@angular/core';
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
export class PanelHeaderComponent implements AfterViewChecked {
    private readonly elementRef = inject<ElementRef<HTMLElement>>(ElementRef);
    private readonly panelRef = inject(PanelRef);

    constructor() {
        inject(DestroyRef).onDestroy(() => this.panelRef.setTitle(undefined));
    }

    ngAfterViewChecked(): void {
        this.panelRef.setTitle(this.elementRef.nativeElement.textContent ?? undefined);
    }
}
