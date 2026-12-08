import {Component, ChangeDetectionStrategy, ElementRef, AfterViewInit, AfterViewChecked, inject} from '@angular/core';
import {PanelRef} from '../panel-ref.service';

@Component({
    selector: 'geoengine-panel-header',
    templateUrl: './panel-header.component.html',
    styleUrls: ['./panel-header.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [],
})
export class PanelHeaderComponent implements AfterViewInit, AfterViewChecked {
    private elementRef = inject<ElementRef<HTMLElement>>(ElementRef);
    private panelRef = inject(PanelRef);

    ngAfterViewInit(): void {
        this.panelRef.setTitle(this.elementRef.nativeElement.textContent ?? undefined);
    }

    ngAfterViewChecked(): void {
        this.panelRef.setTitle(this.elementRef.nativeElement.textContent ?? undefined);
    }
}
