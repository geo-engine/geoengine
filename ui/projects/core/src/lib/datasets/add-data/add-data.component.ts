import {Component, ChangeDetectionStrategy, inject, input, inputBinding} from '@angular/core';
import {MatIcon} from '@angular/material/icon';
import {MatNavList, MatListItem, MatListItemIcon, MatListItemTitle, MatListItemLine} from '@angular/material/list';
import {LayersService} from '@geoengine/common';
import {LayerCollectionSelectionComponent} from '../../layer-collections/layer-collection-selection.component';
import {LayoutService, PanelConfig} from '../../layout.service';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {AddProcessingGraphComponent} from '../add-processing-graph/add-processing-graph.component';
import {DrawFeaturesComponent} from '../draw-features/draw-features.component';
import {UploadComponent} from '../upload/upload.component';

export interface AddDataButton {
    name: string;
    description: string;
    icon?: string;
    iconSrc?: string;
    panelConfig: PanelConfig | undefined;
    // TODO: restrict registered/anonymous? Tie to role/groups?
}

@Component({
    selector: 'geoengine-add-data',
    templateUrl: './add-data.component.html',
    styleUrls: ['./add-data.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, MatNavList, MatListItem, MatListItemIcon, MatIcon, MatListItemTitle, MatListItemLine],
})
export class AddDataComponent {
    protected readonly layoutService = inject(LayoutService);

    /**
     * A list of data source dialogs to display
     */
    readonly buttons = input.required<Array<AddDataButton>>();

    /**
     * Load a selected component into the panel
     */
    setComponent(panelConfig: PanelConfig | undefined): void {
        if (!panelConfig) {
            return;
        }

        this.layoutService.setPanel(panelConfig);
    }

    /** Buttons for the root collections, which it loads page by page until a page is empty */
    static async createLayerRootCollectionButtons(layersService: LayersService): Promise<Array<AddDataButton>> {
        const MAX_NUMBER_OF_QUERIES = 10;
        const BATCH_SIZE = 20;

        const buttons: Array<AddDataButton> = [];
        for (let i = 0; i < MAX_NUMBER_OF_QUERIES; i++) {
            const collection = await layersService.getRootLayerCollectionItems(i * BATCH_SIZE, BATCH_SIZE);
            if (collection.items.length === 0) break;

            for (const item of collection.items) {
                buttons.push({
                    name: item.name,
                    description: item.description,
                    icon: 'layers',
                    panelConfig: {
                        component: LayerCollectionSelectionComponent,
                        keepParent: true,
                        bindings: [inputBinding('collectionId', () => item.id), inputBinding('collectionName', () => item.name)],
                    },
                });
            }
        }
        return buttons;
    }

    static createUploadButton(): AddDataButton {
        return {
            name: 'Upload',
            description: 'Upload data from your local computer',
            icon: 'publish',
            panelConfig: {component: UploadComponent, keepParent: true},
        };
    }

    /**
     * Default for a draw features entry.
     */
    static createDrawFeaturesButton(): AddDataButton {
        return {
            name: 'Draw Features',
            description: 'Draw features on the map',
            icon: 'create',
            panelConfig: {component: DrawFeaturesComponent, keepParent: true},
        };
    }

    /**
     * Add workflow id dialog
     */
    static createAddWorkflowByIdButton(): AddDataButton {
        return {
            name: 'Add Processing Graph by Id',
            description: 'Add a processing graph by its id',
            icon: 'build',
            panelConfig: {component: AddProcessingGraphComponent, keepParent: true},
        };
    }
}
