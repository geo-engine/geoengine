import {AsyncPipe} from '@angular/common';
import {ChangeDetectionStrategy, Component, inject} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService} from '../layout.service';
import {TabContent, TabsService} from './tabs.service';

/**
 * A small bar with the name of the content of the `TabsService`, e.g., the data table of a layer.
 * It stands in for the collapsed `TabsComponent` and expands it.
 */
@Component({
    selector: 'geoengine-tab-bar',
    templateUrl: './tab-bar.component.html',
    styleUrls: ['./tab-bar.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatTooltip, MatIcon, AsyncPipe],
})
export class TabBarComponent {
    private readonly tabsService = inject(TabsService);
    private readonly layoutService = inject(LayoutService);

    readonly activeTab = toSignal(this.tabsService.getActiveTabChanges());

    expand(): void {
        this.layoutService.setLayerDetailViewVisibility(true);
    }

    close(tabContent: TabContent): void {
        this.tabsService.removeComponent(tabContent);
    }
}
