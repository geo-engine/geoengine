import {Component, ChangeDetectionStrategy, computed, inject, input} from '@angular/core';
import {MatListItem, MatListItemIcon, MatListItemTitle, MatListItemLine} from '@angular/material/list';
import {MatTooltip} from '@angular/material/tooltip';
import {createIconDataUrl, Dataset, NotificationService, GeoEngineError} from '@geoengine/common';
import {DatasetService} from '../dataset.service';

@Component({
    selector: 'geoengine-dataset',
    templateUrl: './dataset.component.html',
    styleUrls: ['./dataset.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatListItem, MatListItemIcon, MatListItemTitle, MatTooltip, MatListItemLine],
})
export class DatasetComponent {
    private readonly datasetService = inject(DatasetService);
    private readonly notificationService = inject(NotificationService);

    readonly dataset = input.required<Dataset>();

    readonly datasetType = computed(() => this.dataset().resultDescriptor.getTypeString());
    readonly datasetImg = computed(() => createIconDataUrl(this.datasetType()));

    async add(): Promise<void> {
        try {
            await this.datasetService.addDatasetToMap(this.dataset());
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the dataset to the map'));
        }
    }
}
