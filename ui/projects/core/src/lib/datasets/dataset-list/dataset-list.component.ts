import {CdkVirtualScrollViewport, CdkFixedSizeVirtualScroll, CdkVirtualForOf} from '@angular/cdk/scrolling';
import {Component, ChangeDetectionStrategy, afterNextRender, inject, input, viewChild} from '@angular/core';
import {MatNavList} from '@angular/material/list';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {Dataset, NotificationService, PagedItems, UUID, GeoEngineError} from '@geoengine/common';
import {LayoutService} from '../../layout.service';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {DatasetComponent} from '../dataset/dataset.component';
import {DatasetService} from '../dataset.service';

@Component({
    selector: 'geoengine-dataset-list',
    templateUrl: './dataset-list.component.html',
    styleUrls: ['./dataset-list.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        CdkVirtualScrollViewport,
        CdkFixedSizeVirtualScroll,
        MatNavList,
        CdkVirtualForOf,
        DatasetComponent,
        MatProgressSpinner,
    ],
})
export class DatasetListComponent {
    private readonly datasetService = inject(DatasetService);
    private readonly notificationService = inject(NotificationService);

    readonly viewport = viewChild.required(CdkVirtualScrollViewport);

    readonly repositoryName = input('Data Repository');

    // TODO: dataset search

    // TODO: ordering of datasets

    readonly itemSizePx = 72;

    readonly loadingSpinnerDiameterPx: number = 3 * LayoutService.remInPx;

    readonly datasets = new PagedItems<Dataset>((offset, limit) => this.datasetService.getDatasets(offset, limit));

    constructor() {
        // the viewport has its height only after the first rendering
        afterNextRender(() => this.load(this.datasets.loadUntil(this.calculateInitialNumberOfElements())));
    }

    /**
     * Fetch new data when scrolled to the end of the list.
     */
    onScrolledIndexChange(_scrolledIndex: number): void {
        const end = this.viewport().getRenderedRange().end;
        const total = this.viewport().getDataLength();

        // only fetch when scrolled to the end
        if (end >= total) {
            this.load(this.datasets.loadMore());
        }
    }

    trackById(_index: number, dataset: Dataset): UUID {
        return dataset.id;
    }

    protected calculateInitialNumberOfElements(): number {
        const element = this.viewport().elementRef.nativeElement;
        const numberOfElements = Math.ceil(element.clientHeight / this.itemSizePx);
        // add one such that scrolling happens
        return numberOfElements + 1;
    }

    private load(loading: Promise<void>): void {
        loading.catch(async (error: unknown) =>
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the datasets')),
        );
    }
}
