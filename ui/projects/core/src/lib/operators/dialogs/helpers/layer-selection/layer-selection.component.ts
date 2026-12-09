import {
    ChangeDetectionStrategy,
    Component,
    computed,
    effect,
    inject,
    input,
    model,
    output,
    resource,
    signal,
    untracked,
} from '@angular/core';
import {FormValueControl} from '@angular/forms/signals';
import {MatButtonModule} from '@angular/material/button';
import {MatFormFieldModule} from '@angular/material/form-field';
import {MatIconModule} from '@angular/material/icon';
import {MatInputModule} from '@angular/material/input';
import {MatSelectModule} from '@angular/material/select';
import {Layer, LayerCollectionLayerDetailsComponent, ResultType, ResultTypes} from '@geoengine/common';
import {ProjectService} from '../../../../project/project.service';
import {layerMetadataResource} from '../layer-metadata';

/**
 * This component allows selecting one layer.
 */
@Component({
    selector: 'geoengine-layer-selection',
    templateUrl: './layer-selection.component.html',
    styleUrls: ['./layer-selection.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatFormFieldModule, MatButtonModule, MatIconModule, LayerCollectionLayerDetailsComponent, MatSelectModule, MatInputModule],
})
export class LayerSelectionComponent implements FormValueControl<Layer | null> {
    private readonly projectService = inject(ProjectService);

    /**
     * An array of possible layers.
     */
    readonly _layers = input<Array<Layer>>(undefined, {
        // eslint-disable-next-line @angular-eslint/no-input-rename
        alias: 'layers',
    });
    readonly defaultLayers = this.projectService.layers;
    layers = resource({
        params: () => ({inputLayers: this._layers(), defaultLayers: this.defaultLayers(), types: this.types()}),
        defaultValue: [],
        loader: async ({params}): Promise<Array<Layer>> => {
            const layers: Array<Layer> = params.inputLayers ?? params.defaultLayers;

            const filteredLayers = [];

            for (const layer of layers) {
                try {
                    const metadata = await this.projectService.layerMetadata(layer);
                    if (params.types.includes(metadata.resultType)) {
                        filteredLayers.push(layer);
                    }
                } catch {
                    // a layer without metadata cannot be an input; the layer reports the error already
                }
            }

            return filteredLayers;
        },
    });

    /**
     * The type is used as a filter for the layers to choose from.
     */
    readonly types = input<Array<ResultType>>(ResultTypes.ALL_TYPES);

    /**
     * The title of the component (optional).
     */
    readonly _title = input<string>(undefined, {
        // eslint-disable-next-line @angular-eslint/no-input-rename
        alias: 'title',
    });
    readonly title = computed(
        () =>
            this._title() ??
            this.types()
                .map((type) => type.toString())
                .map((name) => (name.endsWith('s') ? name.substr(0, name.length - 1) : name))
                .join(', '),
    );

    /** The selected layer, `null` if there is none to select */
    readonly value = model<Layer | null>(null);
    readonly touch = output<void>();

    readonly hasLayers = computed<boolean>(() => this.layers.value().length > 0);
    readonly expanded = signal<boolean>(false);
    readonly metadata = layerMetadataResource(this.projectService, this.value);

    readonly sameLayer = sameLayer;

    constructor() {
        // select the first layer if the selected one is not available (anymore)
        effect(() => {
            if (this.layers.isLoading()) {
                return;
            }
            const layers = this.layers.value();
            untracked(() => {
                const selectedLayer = this.value();
                if (!selectedLayer || !layers.some((layer) => sameLayer(layer, selectedLayer))) {
                    this.value.set(layers.at(0) ?? null);
                }
            });
        });
    }

    setSelectedLayer(layer: Layer): void {
        this.value.set(layer);
        this.expanded.set(false);
    }

    toggleExpand(): void {
        this.expanded.set(!this.expanded());
    }
}

/** A layer of the project changes when its symbology or name changes, but it stays the same layer */
function sameLayer(a: Layer | null, b: Layer | null): boolean {
    return a?.id === b?.id;
}
