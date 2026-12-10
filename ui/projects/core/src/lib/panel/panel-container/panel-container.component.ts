import {CdkPortalOutlet, ComponentPortal} from '@angular/cdk/portal';
import {Component, ChangeDetectionStrategy, computed, inject, linkedSignal} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatPrefix, MatLabel, MatInput} from '@angular/material/input';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService} from '../../layout.service';
import {PanelRef} from '../panel-ref.service';

/**
 * This is a container component that shows the content of the panel of the `LayoutService`
 * and provides common functionality, e.g. a search field and back buttons.
 *
 * The content triggers this functionality with specific components,
 * e.g., `PanelHeaderComponent` or `PanelSearchComponent`.
 */
@Component({
    selector: 'geoengine-panel-container',
    templateUrl: './panel-container.component.html',
    styleUrls: ['./panel-container.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatToolbar, MatIconButton, MatTooltip, MatIcon, MatFormField, MatPrefix, MatLabel, MatInput, FormsModule, CdkPortalOutlet],
})
export class PanelContainerComponent {
    readonly panelRef = inject(PanelRef);
    private readonly layoutService = inject(LayoutService);

    /** The content of the panel, created anew for each panel config */
    readonly portal = computed(() => {
        const panelConfig = this.layoutService.panel();
        return panelConfig ? new ComponentPortal(panelConfig.component, null, null, null, panelConfig.bindings) : null;
    });

    readonly backPanel = this.layoutService.backPanel;

    /** The term in the search field, empty again for each search */
    readonly searchTerm = linkedSignal({source: this.panelRef.search, computation: () => ''});

    close(): void {
        this.layoutService.setPanel(undefined);
    }

    back(): void {
        this.layoutService.setPanel(this.backPanel());
    }
}
