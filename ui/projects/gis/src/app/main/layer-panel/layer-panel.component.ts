import {ChangeDetectionStrategy, Component, computed, inject, input} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatChip, MatChipLeadingIcon} from '@angular/material/chips';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService, PanelConfig, ProjectService, LayerListComponent, LayerListMenuComponent} from '@geoengine/core';

/**
 * The layer list in a panel over the map, or a chip with the number of layers while it is collapsed.
 * The map mode hides the chip as well.
 */
@Component({
    selector: 'geoengine-layer-panel',
    templateUrl: './layer-panel.component.html',
    styleUrls: ['./layer-panel.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatChip, MatChipLeadingIcon, MatIcon, MatTooltip, LayerListComponent, LayerListMenuComponent],
})
export class LayerPanelComponent {
    /** The panel to add data, once it is loaded */
    readonly addDataConfig = input<PanelConfig>();

    protected readonly layoutService = inject(LayoutService);
    private readonly projectService = inject(ProjectService);

    protected readonly layerCount = computed(() => this.projectService.layers().length);
}
