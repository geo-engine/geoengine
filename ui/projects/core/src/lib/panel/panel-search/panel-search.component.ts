import {Component, ChangeDetectionStrategy, DestroyRef, inject, output} from '@angular/core';
import {PanelRef} from '../panel-ref.service';

/**
 * Shows a search field in the panel container while the content of the panel contains this component, and emits its term.
 */
@Component({
    selector: 'geoengine-panel-search',
    templateUrl: './panel-search.component.html',
    styleUrls: ['./panel-search.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
})
export class PanelSearchComponent {
    readonly searchString = output<string>();

    constructor() {
        const panelRef = inject(PanelRef);
        panelRef.setSearch(this.searchString);
        inject(DestroyRef).onDestroy(() => panelRef.setSearch(undefined));
    }
}
