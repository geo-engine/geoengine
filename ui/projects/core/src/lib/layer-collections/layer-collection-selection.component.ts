import {Component, ChangeDetectionStrategy, inject, input} from '@angular/core';
import {LayerListing, ProviderLayerCollectionId} from '@geoengine/api-client';
import {LayerCollectionNavigationComponent} from '@geoengine/common';
import {PanelHeaderComponent} from '../panel/panel-header/panel-header.component';
import {ProjectService} from '../project/project.service';

@Component({
    selector: 'geoengine-collection-layer-selection',
    templateUrl: './layer-collection-selection.component.html',
    styleUrls: ['./layer-collection-selection.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, LayerCollectionNavigationComponent],
})
export class LayerCollectionSelectionComponent {
    private readonly projectService = inject(ProjectService);

    readonly collectionId = input.required<ProviderLayerCollectionId>();
    readonly collectionName = input('Layer Collection');

    selectLayer(layer: LayerListing): void {
        void this.projectService.addLayerbyId(layer.id);
    }
}
