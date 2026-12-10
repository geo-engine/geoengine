import {CdkFixedSizeVirtualScroll, CdkVirtualForOf, CdkVirtualScrollViewport} from '@angular/cdk/scrolling';
import {Component, computed, inject, viewChild, output, input, effect, signal, untracked, ChangeDetectionStrategy} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {MatDialog} from '@angular/material/dialog';
import {MatIcon} from '@angular/material/icon';
import {MatListItem, MatNavList} from '@angular/material/list';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {firstValueFrom} from 'rxjs';
import {LayerProviderListing} from '@geoengine/api-client';
import {LayersService, NotificationService, PagedItems, GeoEngineError} from '@geoengine/common';
import {AddProviderComponent} from '../add-provider/add-provider.component';

@Component({
    selector: 'geoengine-manager-provider-list',
    templateUrl: './provider-list.component.html',
    styleUrl: './provider-list.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        CdkVirtualScrollViewport,
        MatNavList,
        MatListItem,
        MatProgressSpinner,
        CdkVirtualForOf,
        MatIcon,
        CdkFixedSizeVirtualScroll,
        MatButton,
    ],
})
export class ProviderListComponent {
    readonly viewport = viewChild.required(CdkVirtualScrollViewport);

    readonly selectProvider = output<LayerProviderListing | undefined>();

    addedProvider?: LayerProviderListing;

    readonly itemSizePx = 72;

    readonly loadingSpinnerDiameterPx: number = 3 * parseFloat(getComputedStyle(document.documentElement).fontSize);

    /** Changes to load the providers again */
    private readonly refreshes = signal(0);

    /** The providers, loaded page by page while scrolling */
    readonly providers = computed(() => {
        this.refreshes();
        // cannot increase the page size, since it is limited by the server
        return new PagedItems((offset, limit) => this.layersService.getProviders(offset, limit), 20);
    });

    /** The id of a provider to select once it is loaded */
    private readonly pendingSelection = signal<string | undefined>(undefined);

    readonly selectedProvider$ = input<LayerProviderListing>();
    readonly _selectedProvider$ = signal<LayerProviderListing | undefined>(undefined);

    private readonly layersService = inject(LayersService);
    private readonly dialog = inject(MatDialog);
    private readonly notificationService = inject(NotificationService);

    constructor() {
        effect(() => {
            this._selectedProvider$.set(this.selectedProvider$());
        });

        effect(() => {
            const providers = this.providers();
            // the viewport has its height only after the rendering
            untracked(() => setTimeout(() => this.load(providers.loadUntil(this.calculateInitialNumberOfElements()))));
        });

        effect(() => {
            const id = this.pendingSelection();
            const provider = this.providers()
                .items()
                .find((item) => item.id === id);
            if (provider) {
                untracked(() => {
                    this.pendingSelection.set(undefined);
                    this.select(provider);
                });
            }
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
            this.load(this.providers().loadMore());
        }
    }

    trackById(_index: number, item: LayerProviderListing): string {
        return item.id;
    }

    select(item?: LayerProviderListing): void {
        this._selectedProvider$.set(item);
        this.selectProvider.emit(item);
    }

    reload(): void {
        this.refreshes.update((refreshes) => refreshes + 1);
    }

    private load(loading: Promise<void>): void {
        loading.catch(async (error: unknown) =>
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not load the providers')),
        );
    }

    protected calculateInitialNumberOfElements(): number {
        const element = this.viewport().elementRef.nativeElement;
        const numberOfElements = Math.ceil(element.clientHeight / this.itemSizePx);
        // add one such that scrolling happens
        return numberOfElements + 1;
    }

    async addProvider(): Promise<void> {
        const dialogRef = this.dialog.open<AddProviderComponent, unknown, string>(AddProviderComponent, {
            width: '60%',
            maxWidth: '80vw',
            height: 'calc(90%)',
            autoFocus: false,
        });

        const id = await firstValueFrom(dialogRef.afterClosed());

        this.reload();

        if (id) {
            this.pendingSelection.set(id);
        }
    }
}
