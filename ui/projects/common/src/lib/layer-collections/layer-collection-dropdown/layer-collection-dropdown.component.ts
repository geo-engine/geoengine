import {Component, ChangeDetectionStrategy, computed, effect, inject, input, output, signal, untracked} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatFormField, MatLabel} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {MatSelectSearchComponent} from 'ngx-mat-select-search';
import {
    LayerCollection as LayerCollectionDict,
    CollectionItem as LayerCollectionItemDict,
    ProviderLayerCollectionId as ProviderLayerCollectionIdDict,
    LayerListing as LayerCollectionLayerDict,
} from '@geoengine/api-client';
import {AutocompleteSelectDirective} from '../../util/directives/autocomplete-select.directive';
import {LayersService} from '../layers.service';

interface CollectionAndSelected {
    collection: LayerCollectionDict;
    selected?: LayerCollectionItemDict;
}

// TODO: use pagination
const FETCH_SIZE = 9999;

export interface PathChange {
    path: Array<LayerCollectionDict>;
    source: PathChangeSource;
}

export enum PathChangeSource {
    Manual,
    Preselection,
}

@Component({
    selector: 'geoengine-layer-collection-dropdown',
    templateUrl: './layer-collection-dropdown.component.html',
    styleUrls: ['./layer-collection-dropdown.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatFormField, MatLabel, MatSelect, MatOption, MatSelectSearchComponent, AutocompleteSelectDirective, FormsModule],
})
export class LayerCollectionDropdownComponent {
    protected readonly layersService = inject(LayersService);

    readonly root = input<ProviderLayerCollectionIdDict>();
    readonly preselectedPath = input<Array<string | number>>([]); // preselect entries in hierarchy either by name or index

    readonly layerSelected = output<LayerCollectionLayerDict | undefined>();
    readonly pathChange = output<PathChange>();

    readonly isPreselecting = signal(false);

    private readonly collections = signal<Array<LayerCollectionDict>>([]);
    private readonly selections = signal<Array<LayerCollectionItemDict>>([]);

    readonly collectionsAndSelected = computed((): Array<CollectionAndSelected> => {
        const selections = this.selections();
        return this.collections().map((collection, i) => ({collection, selected: selections.at(i)}));
    });

    readonly layersAvailable = computed(() => (this.collections().at(0)?.items.length ?? 0) > 0);

    constructor() {
        effect(() => {
            const root = this.root();
            untracked(() => void this.loadRoot(root));
        });

        effect(() => {
            const path = this.preselectedPath();
            // the root collection loads the preselected path itself
            if (untracked(this.collections).length) {
                untracked(() => void this.preselect(path));
            }
        });
    }

    /** Select a path, starting from the root */
    async preselect(path: Array<string | number>): Promise<void> {
        this.isPreselecting.set(true);
        const collections = this.collections();
        const selections = this.selections();
        const newCollections = [collections[0]]; // root collection
        const newSelections = [];
        for (let i = 0; i < path.length; ++i) {
            const selection = path[i];
            const previousCollection = newCollections[i];
            const currentCollection: LayerCollectionDict | undefined = collections[i + 1];

            if (typeof selection === 'string' && currentCollection?.name === selection) {
                newCollections.push(currentCollection);
                newSelections.push(selections[i]);
                continue; // already selected
            }

            let found: LayerCollectionItemDict | undefined;
            if (typeof selection === 'string') {
                found = previousCollection.items.find((entry) => entry.name === selection);
            } else if (typeof selection === 'number') {
                found = previousCollection.items[selection];
            }

            if (!found) {
                break; // we cannot continue selecting the next item
            }

            newSelections.push(found);

            if (found.type === 'layer') {
                this.layerSelected.emit(found);

                break;
            }

            const collection = found;

            const collectionItems = await this.layersService.getLayerCollectionItems(
                collection.id.providerId,
                collection.id.collectionId,
                0,
                FETCH_SIZE,
            );
            newCollections.push(collectionItems);
        }

        this.selections.set(newSelections);
        this.collections.set(newCollections);

        this.pathChange.emit({path: newCollections, source: PathChangeSource.Preselection});

        this.isPreselecting.set(false);
    }

    async selectItem(item: LayerCollectionItemDict, index: number): Promise<void> {
        if (item.type === 'layer') {
            this.layerSelected.emit(item);
            return;
        }

        const collection = item;

        this.layerSelected.emit(undefined);

        const c = await this.layersService.getLayerCollectionItems(collection.id.providerId, collection.id.collectionId, 0, FETCH_SIZE);

        this.selections.update((selections) => [...selections.slice(0, index), item]);
        const collections = [...this.collections().slice(0, index + 1), c];
        this.collections.set(collections);

        this.pathChange.emit({path: collections, source: PathChangeSource.Manual});
    }

    searchPredicate(filter: string, element: LayerCollectionItemDict): boolean {
        return element.name.toLowerCase().includes(filter);
    }

    private async loadRoot(root: ProviderLayerCollectionIdDict | undefined): Promise<void> {
        await this.setupRoot(root);
        await this.preselect(this.preselectedPath());
    }

    protected async setupRoot(root: ProviderLayerCollectionIdDict | undefined): Promise<void> {
        const collection = root
            ? await this.layersService.getLayerCollectionItems(root.providerId, root.collectionId, 0, FETCH_SIZE)
            : await this.layersService.getRootLayerCollectionItems(0, FETCH_SIZE);

        this.collections.set([collection]);
    }
}
