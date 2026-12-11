import {Signal, computed, inputBinding} from '@angular/core';
import {Layer, VectorData} from '@geoengine/common';
import {ProjectService} from '../project/project.service';
import {SheetContent, SheetService} from '../sheet/sheet.service';
import {DataTableComponent} from './table/table.component';

/**
 * Shows the data table of `layer` in the sheet below the map, instead of its current content.
 */
export function openLayerDatatable(sheetService: SheetService, projectService: ProjectService, layer: Layer): void {
    sheetService.show({
        name: computed(() => projectService.layerState(layer.id)?.layer().name ?? layer.name),
        subtitle: layerDatatableSubtitle(projectService, layer),
        component: DataTableComponent,
        bindings: [inputBinding('layer', () => layer)],
        id: layer.id,
        isRemoved: computed(() => projectService.layerState(layer.id) === undefined),
    });
}

/**
 * Whether `content` is the data table of the layer with the id `layerId`.
 */
export function isLayerDatatable(content: SheetContent | undefined, layerId: string): boolean {
    return content?.component === DataTableComponent && content.id === layerId;
}

/**
 * The number of features and of the selected features, e.g., `13 features · 1 selected`.
 */
export function datatableSubtitle(featureCount: number, selectedCount: number): string {
    const features = `${featureCount} ${featureCount === 1 ? 'feature' : 'features'}`;
    return selectedCount > 0 ? `${features} · ${selectedCount} selected` : features;
}

function layerDatatableSubtitle(projectService: ProjectService, layer: Layer): Signal<string | undefined> {
    return computed(() => {
        const data = projectService.layerState(layer.id)?.data();
        if (data === undefined) {
            return undefined;
        }
        const features = data instanceof VectorData ? data.data : [];
        const selection = projectService.selectedFeature();
        const isSelectionOfLayer = selection.layerId === undefined || selection.layerId === layer.id;
        const selectedCount =
            isSelectionOfLayer && selection.feature !== undefined && features.some((feature) => feature.getId() === selection.feature)
                ? 1
                : 0;
        return datatableSubtitle(features.length, selectedCount);
    });
}
