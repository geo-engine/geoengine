import {CdkPortalOutlet, ComponentPortal} from '@angular/cdk/portal';
import {Component, ChangeDetectionStrategy, inject, linkedSignal, resource} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatPrefix, MatLabel, MatInput} from '@angular/material/input';
import {MatProgressBar} from '@angular/material/progress-bar';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {GeoEngineError, NotificationService} from '@geoengine/common';
import {LayoutService} from '../../layout.service';
import {resolveComponent} from '../../util/lazy-component';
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
    imports: [
        MatToolbar,
        MatIconButton,
        MatTooltip,
        MatIcon,
        MatFormField,
        MatPrefix,
        MatLabel,
        MatInput,
        MatProgressBar,
        FormsModule,
        CdkPortalOutlet,
    ],
})
export class PanelContainerComponent {
    readonly panelRef = inject(PanelRef);
    private readonly layoutService = inject(LayoutService);
    private readonly notificationService = inject(NotificationService);

    /** The content of the panel, created anew for each panel config, after its component is loaded */
    readonly portal = resource({
        params: () => this.layoutService.panel(),
        loader: async ({params: panelConfig}): Promise<ComponentPortal<unknown> | null> => {
            try {
                const component = await resolveComponent(panelConfig.component);
                return new ComponentPortal(component, null, null, null, panelConfig.bindings);
            } catch (error) {
                this.notificationService.error(await GeoEngineError.toText(error, 'The panel could not be loaded.'));
                // back to the panel before, so that the navigation does not show the failed panel as open
                if (this.layoutService.panel() === panelConfig) {
                    this.layoutService.setPanel(this.layoutService.backPanel());
                }
                return null;
            }
        },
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
