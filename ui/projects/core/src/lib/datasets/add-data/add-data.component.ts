import {Component, ChangeDetectionStrategy, inject, input, inputBinding} from '@angular/core';
import {MatIcon} from '@angular/material/icon';
import {MatNavList, MatListItem, MatListItemIcon, MatListItemTitle, MatListItemLine} from '@angular/material/list';
import {concatMap, first, from, Observable, range, reduce, takeWhile} from 'rxjs';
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

    static createLayerRootCollectionButtons(layersService: LayersService): Observable<Array<AddDataButton>> {
        const MAX_NUMBER_OF_QUERIES = 10;
        const BATCH_SIZE = 20;
        return range(0, MAX_NUMBER_OF_QUERIES).pipe(
            concatMap((i) => {
                const start = i * BATCH_SIZE;
                return from(layersService.getRootLayerCollectionItems(start, BATCH_SIZE)).pipe(first());
            }),
            takeWhile((collection) => collection.items.length > 0),
            reduce((acc, collection) => {
                const buttons: Array<AddDataButton> = collection.items.map((item) => ({
                    name: item.name,
                    description: item.description,
                    icon: 'layers',
                    panelConfig: {
                        component: LayerCollectionSelectionComponent,
                        keepParent: true,
                        bindings: [inputBinding('collectionId', () => item.id), inputBinding('collectionName', () => item.name)],
                    },
                }));
                return acc.concat(buttons);
            }, [] as Array<AddDataButton>),
        );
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
