import {Component, ChangeDetectionStrategy, ElementRef, Directive, inject, output, contentChildren, effect} from '@angular/core';
import {PanelRef} from '../panel-ref.service';

@Directive({selector: '[geoenginePanelSearchRight]'})
export class PanelSearchRightDirective {}

@Component({
    selector: 'geoengine-panel-search',
    templateUrl: './panel-search.component.html',
    styleUrls: ['./panel-search.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class PanelSearchComponent {
    private panelRef = inject(PanelRef);

    readonly children = contentChildren(PanelSearchRightDirective, {read: ElementRef});

    readonly searchString = output<string>();

    constructor() {
        effect(() => {
            this.panelRef.setSearch(this.children(), this.searchString);
        });
    }
}
