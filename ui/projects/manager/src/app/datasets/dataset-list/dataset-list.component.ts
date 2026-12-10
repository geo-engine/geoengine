import {CdkVirtualScrollViewport, CdkFixedSizeVirtualScroll, CdkVirtualForOf} from '@angular/cdk/scrolling';
import {Component, computed, effect, inject, output, signal, untracked, viewChild, ChangeDetectionStrategy} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatButton} from '@angular/material/button';
import {MatDialog} from '@angular/material/dialog';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput} from '@angular/material/input';
import {MatNavList, MatListItem, MatListItemTitle, MatListItemLine} from '@angular/material/list';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {firstValueFrom} from 'rxjs';
import {DatasetListing} from '@geoengine/api-client';
import {CommonConfig, DatasetsService, NotificationService, PagedItems, GeoEngineError} from '@geoengine/common';
import {AddDatasetComponent} from '../add-dataset/add-dataset.component';

@Component({
    selector: 'geoengine-manager-dataset-list',
    templateUrl: './dataset-list.component.html',
    styleUrl: './dataset-list.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatButton,
        MatIcon,
        MatNavList,
        MatListItem,
        MatListItemTitle,
        MatListItemLine,
        MatFormField,
        MatLabel,
        MatInput,
        FormsModule,
        CdkVirtualScrollViewport,
        CdkFixedSizeVirtualScroll,
        CdkVirtualForOf,
        MatProgressSpinner,
    ],
})
export class DatasetListComponent {
    private readonly datasetsService = inject(DatasetsService);
    private readonly dialog = inject(MatDialog);
    private readonly config = inject(CommonConfig);
    private readonly notificationService = inject(NotificationService);

    readonly viewport = viewChild.required(CdkVirtualScrollViewport);

    readonly selectDataset = output<DatasetListing | undefined>();

    readonly searchName = signal('');
    /** The search name once the user stops typing */
    private readonly filter = signal<string | undefined>(undefined);
    /** Changes to load the datasets again */
    private readonly refreshes = signal(0);

    addedDataset?: DatasetListing;

    readonly itemSizePx = 72;

    readonly loadingSpinnerDiameterPx: number = 3 * parseFloat(getComputedStyle(document.documentElement).fontSize);

    /** The datasets that match the filter, loaded page by page while scrolling */
    readonly datasets = computed(() => {
        this.refreshes();
        const filter = this.filter();
        // cannot increase the page size, since it is limited by the server
        return new PagedItems((offset, limit) => this.datasetsService.getDatasets(offset, limit, filter), 20);
    });

    readonly selectedDataset = signal<DatasetListing | undefined>(undefined);

    constructor() {
        effect((onCleanup) => {
            const searchName = this.searchName();
            const timeout = setTimeout(() => this.filter.set(searchName || undefined), this.config.DELAYS.DEBOUNCE);
            onCleanup(() => clearTimeout(timeout));
        });

        effect(() => {
            const datasets = this.datasets();
            // the viewport has its height only after the rendering
            untracked(() => setTimeout(() => this.load(datasets.loadUntil(this.calculateInitialNumberOfElements()))));
        });
    }

    /**
     * Fetch new data when scrolled to the end of the list.
     */
    onScrolledIndexChange(_scrolledIndex: number): void {
        const end = this.viewport().getRenderedRange().end;
        const total = this.viewport().getDataLength();

        // only fetch when scrolled to the end
        if (end >= total) {
            this.load(this.datasets().loadMore());
        }
    }

    trackById(_index: number, item: DatasetListing): string {
        return item.id;
    }

    select(item?: DatasetListing): void {
        this.selectedDataset.set(item);
        this.selectDataset.emit(item);
    }

    backToAllDatasets(): void {
        this.addedDataset = undefined;
        this.select(undefined);
        this.refreshes.update((refreshes) => refreshes + 1);
    }

    async addDataset(): Promise<void> {
        const dialogRef = this.dialog.open<AddDatasetComponent, unknown, string>(AddDatasetComponent, {
            width: '60%',
            maxWidth: '80vw',
            height: 'calc(90%)',
            autoFocus: false,
            disableClose: true,
        });

        const datasetName = await firstValueFrom(dialogRef.afterClosed());

        if (!datasetName) {
            return;
        }

        const dataset = await this.datasetsService.getDataset(datasetName);
        const listing = {
            description: dataset.description,
            displayName: dataset.displayName,
            id: dataset.id,
            name: dataset.name,
            provenance: dataset.provenance,
            resultDescriptor: dataset.resultDescriptor,
            sourceOperator: dataset.sourceOperator,
            symbology: dataset.symbology,
            tags: dataset.tags,
        } as DatasetListing;

        this.addedDataset = listing;
        this.select(listing);
    }

    private load(loading: Promise<void>): void {
        loading.catch(async (error: unknown) =>
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the datasets')),
        );
    }

    protected calculateInitialNumberOfElements(): number {
        const element = this.viewport().elementRef.nativeElement;
        const numberOfElements = Math.ceil(element.clientHeight / this.itemSizePx);
        // add one such that scrolling happens
        return numberOfElements + 1;
    }
}
