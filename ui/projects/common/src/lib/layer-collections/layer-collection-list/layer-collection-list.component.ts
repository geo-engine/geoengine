import {CdkVirtualScrollViewport, CdkFixedSizeVirtualScroll, CdkVirtualForOf} from '@angular/cdk/scrolling';
import {
    afterRenderEffect,
    Component,
    ChangeDetectionStrategy,
    ChangeDetectorRef,
    computed,
    effect,
    ElementRef,
    inject,
    input,
    linkedSignal,
    output,
    Signal,
    signal,
    untracked,
    viewChild,
} from '@angular/core';
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatNavList, MatListItem, MatListItemIcon, MatListItemTitle, MatListItemLine} from '@angular/material/list';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {
    CollectionItem as LayerCollectionItemDict,
    ProviderLayerCollectionId as ProviderLayerCollectionIdDict,
    LayerListing,
    LayerCollectionListing,
} from '@geoengine/api-client';
import {LayoutService} from '../../layout.service';
import {NotificationService} from '../../notification.service';
import {GeoEngineError} from '../../util/errors';
import {createIconDataUrl} from '../../util/icons';
import {PagedItems} from '../../util/paged-items';
import {LayerCollectionLayerComponent} from '../layer-collection-layer/layer-collection-layer.component';
import {LayerCollectionSearch} from '../layer-collection.model';
import {LayersService} from '../layers.service';

/**
 * Enum representing the different modes of collection navigation.
 */
export enum CollectionNavigation {
    /**
     * Do not navigate into the collection, only select it.
     */
    Disabled,

    /**
     * Navigate into the collection by clicking on it.
     */
    Element,

    /**
     * Navigate into the collection by clicking a button.
     */
    Button,
}

@Component({
    selector: 'geoengine-layer-collection-list',
    templateUrl: './layer-collection-list.component.html',
    styleUrls: ['./layer-collection-list.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        CdkVirtualScrollViewport,
        CdkFixedSizeVirtualScroll,
        MatNavList,
        CdkVirtualForOf,
        MatListItem,
        MatIcon,
        MatListItemIcon,
        MatListItemTitle,
        MatListItemLine,
        MatButton,
        MatIconButton,
        LayerCollectionLayerComponent,
        MatProgressSpinner,
    ],
})
export class LayerCollectionListComponent {
    private readonly layersService = inject(LayersService);
    private readonly changeDetectorRef = inject(ChangeDetectorRef);
    // not provided in every app
    private readonly notificationService = inject(NotificationService, {optional: true});

    readonly CollectionNavigation = CollectionNavigation;

    readonly viewport = viewChild.required(CdkVirtualScrollViewport);

    /**
     * Visualize…
     * - the root collection if `undefined`
     * - a collection if `ProviderLayerCollectionIdDict`
     * - a search result if `LayerCollectionSearch`
     */
    readonly collection = input<ProviderLayerCollectionIdDict | LayerCollectionSearch>();

    readonly collectionNavigation = input(CollectionNavigation.Element);

    readonly showLayerToggle = input(true);
    readonly highlightSelection = input(false);

    /**
     * Show the description of the collection above its items, e.g. how a data connector accesses its data source.
     */
    readonly showDescription = input(false);

    readonly navigateCollection = output<LayerCollectionListing>();

    readonly selectCollection = output<LayerCollectionListing>();

    readonly selectLayer = output<LayerListing>();

    readonly itemSizePx = 72;

    readonly loadingSpinnerDiameterPx = input<number>(3 * LayoutService.remInPx);

    /** Changes to load the items of the collection again */
    private readonly refreshes = signal(0);

    private readonly loadedCollection = computed((): LoadedCollection => {
        this.refreshes();
        const description = signal<string | undefined>(undefined);
        const fetchPage = collectionItemsFetcher(this.layersService, this.collection(), (loaded) => description.set(loaded));
        // cannot increase the page size, since it is limited by the server
        return {items: new PagedItems(fetchPage, 20), description: description.asReadonly()};
    });

    /** The items of the collection, loaded page by page while scrolling */
    readonly items = computed(() => this.loadedCollection().items);

    /** The description of the collection, once its first items are loaded. Not set for the root collection and search results. */
    readonly description = computed(() => this.loadedCollection().description());

    /** Whether the whole description is shown instead of its first lines. Collapsed again for another collection. */
    readonly descriptionExpanded = linkedSignal({source: this.description, computation: (): boolean => false});

    /** Whether the collapsed description is longer than its first lines */
    readonly descriptionOverflows = signal(false);

    private readonly descriptionText = viewChild<ElementRef<HTMLElement>>('descriptionText');

    /** Links the button that expands the description to its text, unique if there are several lists */
    readonly descriptionTextId = `geoengine-collection-description-${nextDescriptionId++}`;

    selectedCollection?: LayerCollectionListing;
    selectedLayer?: LayerListing;

    constructor() {
        effect(() => {
            const items = this.items();
            // the viewport has its height only after the rendering
            untracked(() => setTimeout(() => this.load(items.loadUntil(this.calculateInitialNumberOfElements()))));
        });

        afterRenderEffect((onCleanup) => {
            const text = this.descriptionText()?.nativeElement;
            // the text of another collection may need more or fewer lines in the same element
            this.description();
            if (!text) {
                this.descriptionOverflows.set(false);
                return;
            }

            const measure = (): void => this.descriptionOverflows.set(text.scrollHeight > text.clientHeight);
            measure();

            // the panel can change its width, e.g. on a smaller screen; not available in every test environment
            if (typeof ResizeObserver !== 'undefined') {
                const observer = new ResizeObserver(measure);
                observer.observe(text);
                onCleanup(() => observer.disconnect());
            }
        });
    }

    toggleDescription(): void {
        this.descriptionExpanded.update((expanded) => !expanded);
    }

    refreshCollection(): void {
        this.refreshes.update((refreshes) => refreshes + 1);
    }

    /** Renders the items again, e.g., after one of them changed */
    refresh(): void {
        this.changeDetectorRef.markForCheck();
    }

    /**
     * Fetch new data when scrolled to the end of the list.
     */
    onScrolledIndexChange(_scrolledIndex: number): void {
        const end = this.viewport().getRenderedRange().end;
        const total = this.viewport().getDataLength();

        // only fetch when scrolled to the end
        if (end >= total) {
            this.load(this.items().loadMore());
        }
    }

    trackById(_index: number, item: LayerCollectionItemDict): string {
        if (item.type === 'collection') {
            const collection = item;
            return collection.id.providerId + collection.id.collectionId;
        } else if (item.type === 'layer') {
            const layer = item;
            return layer.id.providerId + layer.id.layerId;
        }

        return '';
    }

    icon(item: LayerCollectionItemDict): string {
        return createIconDataUrl(item.type);
    }

    select(item: LayerCollectionItemDict): void {
        this.selectedCollection = undefined;
        this.selectedLayer = undefined;
        if (item.type === 'collection') {
            this.selectCollection.emit(item);
            this.selectedCollection = item;
        } else if (item.type === 'layer') {
            this.selectLayer.emit(item);
            this.selectedLayer = item;
        }
    }

    navigateToCollection(item: LayerCollectionListing): void {
        this.navigateCollection.emit(item);
    }

    private load(loading: Promise<void>): void {
        loading.catch(async (error: unknown) =>
            this.notificationService?.error(await GeoEngineError.toText(error, 'Could not load the layers')),
        );
    }

    protected calculateInitialNumberOfElements(): number {
        const element = this.viewport().elementRef.nativeElement;
        const numberOfElements = Math.ceil(element.clientHeight / this.itemSizePx);
        // add one such that scrolling happens
        return numberOfElements + 1;
    }
}

let nextDescriptionId = 0;

/** The items of a collection and its description, which arrives with the items */
interface LoadedCollection {
    readonly items: PagedItems<LayerCollectionItemDict>;
    readonly description: Signal<string | undefined>;
}

/**
 * Loads a page of the items of
 * - the root collection if `undefined`
 * - a collection if `ProviderLayerCollectionIdDict`
 * - a search result if `LayerCollectionSearch`
 */
function collectionItemsFetcher(
    layersService: LayersService,
    collection: ProviderLayerCollectionIdDict | LayerCollectionSearch | undefined,
    onDescription: (description: string) => void,
): (offset: number, limit: number) => Promise<Array<LayerCollectionItemDict>> {
    if (collection && 'providerId' in collection && 'collectionId' in collection) {
        return async (offset, limit) => {
            const page = await layersService.getLayerCollectionItems(collection.providerId, collection.collectionId, offset, limit);
            onDescription(page.description);
            return page.items;
        };
    }
    if (collection && 'type' in collection && collection.type === 'search') {
        return async (offset, limit) =>
            (
                await layersService.search({
                    provider: collection.id.providerId,
                    collection: collection.id.collectionId,
                    searchType: collection.searchType,
                    searchString: collection.searchString,
                    limit,
                    offset,
                })
            ).items;
    }
    return async (offset, limit) => (await layersService.getRootLayerCollectionItems(offset, limit)).items;
}
