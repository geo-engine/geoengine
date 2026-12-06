import {Observable, combineLatest, last, map, startWith} from 'rxjs';
import {Layer, VectorData} from '@geoengine/common';
import {ProjectService} from '../project/project.service';
import {TabContent, TabsService} from '../tabs/tabs.service';
import {DataTableComponent} from './table/table.component';

/**
 * Shows the data table of `layer` in the tab panel, instead of its current content.
 */
export function openLayerDatatable(tabsService: TabsService, projectService: ProjectService, layer: Layer): void {
    const layerChanges = projectService.getLayerChangesStream(layer);

    tabsService.addComponent({
        name: layerChanges.pipe(map((l) => l.name)),
        subtitle: layerDatatableSubtitle(projectService, layer),
        component: DataTableComponent,
        inputs: {layer},
        equals: (a, b): boolean => (a.layer as Layer).id === (b.layer as Layer).id,
        removeTrigger: layerChanges.pipe(
            last(),
            map(() => undefined),
        ),
    });
}

/**
 * Whether `tabContent` is the data table of the layer with the id `layerId`.
 */
export function isLayerDatatable(tabContent: TabContent | undefined, layerId: string): boolean {
    return tabContent?.component === DataTableComponent && (tabContent.inputs.layer as Layer | undefined)?.id === layerId;
}

/**
 * The number of features and of the selected features, e.g., `13 features · 1 selected`.
 */
export function datatableSubtitle(featureCount: number, selectedCount: number): string {
    const features = `${featureCount} ${featureCount === 1 ? 'feature' : 'features'}`;
    return selectedCount > 0 ? `${features} · ${selectedCount} selected` : features;
}

function layerDatatableSubtitle(projectService: ProjectService, layer: Layer): Observable<string> {
    return combineLatest([projectService.getLayerDataStream(layer), projectService.getSelectedFeatureStream()]).pipe(
        map(([data, selection]) => {
            const features = data instanceof VectorData ? data.data : [];
            const isSelectionOfLayer = selection.layerId === undefined || selection.layerId === layer.id;
            const selectedCount =
                isSelectionOfLayer && selection.feature !== undefined && features.some((feature) => feature.getId() === selection.feature)
                    ? 1
                    : 0;
            return datatableSubtitle(features.length, selectedCount);
        }),
        startWith(''),
    );
}
