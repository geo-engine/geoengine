import {Component, viewChild, ChangeDetectionStrategy, signal} from '@angular/core';
import {DatasetListing} from '@geoengine/api-client';
import {DatasetEditorComponent} from './dataset-editor/dataset-editor.component';
import {DatasetListComponent} from './dataset-list/dataset-list.component';

@Component({
    selector: 'geoengine-manager-datasets',
    templateUrl: './datasets.component.html',
    styleUrl: './datasets.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [DatasetListComponent, DatasetEditorComponent],
})
export class DatasetsComponent {
    readonly datasetList = viewChild.required(DatasetListComponent);

    readonly selectedDataset = signal<DatasetListing | undefined>(undefined);

    selectDataset(dataset: DatasetListing | undefined): void {
        this.selectedDataset.set(dataset);
    }

    datasetDeleted(): void {
        this.datasetList().backToAllDatasets();
        this.selectedDataset.set(undefined);
    }
}
