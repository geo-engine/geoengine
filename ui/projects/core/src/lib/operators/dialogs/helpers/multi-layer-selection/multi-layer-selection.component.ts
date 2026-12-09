import {
    Component,
    ChangeDetectionStrategy,
    inject,
    input,
    computed,
    model,
    output,
    resource,
    signal,
    effect,
    untracked,
} from '@angular/core';
import {FormValueControl} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {
    Layer,
    LayerMetadata,
    ResultType,
    ResultTypes,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutAlignDirective,
    LayerCollectionLayerDetailsComponent,
} from '@geoengine/common';
import {ProjectService} from '../../../../project/project.service';

/**
 * Singleton for a letter to number converter for ids.
 */
// eslint-disable-next-line @typescript-eslint/naming-convention
export const LetterNumberConverter = {
    /**
     * Convert a numeric id to a alphanumeric one.
     * Starting with `1`.
     */
    toLetters: (num: number): string => {
        const mod = num % 26;
        let pow = (num / 26) | 0; // eslint-disable-line no-bitwise
        // noinspection CommaExpressionJS
        const out = mod ? String.fromCharCode(64 + mod) : (--pow, 'Z');
        return pow ? LetterNumberConverter.toLetters(pow) + out : out;
    },

    /**
     * Convert an alphanumeric id to a numeric one.
     * Starting with `A`.
     */
    fromLetters: (str: string): number => {
        let out = 0;
        const len = str.length;
        let pos = len;
        while (--pos > -1) {
            out += (str.charCodeAt(pos) - 64) * Math.pow(26, len - 1 - pos);
        }
        return out;
    },
};

export interface LayerDetails {
    expanded: boolean;
    description?: string;
    metadata?: LayerMetadata;
}

@Component({
    selector: 'geoengine-multi-layer-selection',
    templateUrl: './multi-layer-selection.component.html',
    styleUrls: ['./multi-layer-selection.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FxLayoutDirective,
        FxFlexDirective,
        FxLayoutAlignDirective,
        MatIconButton,
        MatIcon,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        LayerCollectionLayerDetailsComponent,
    ],
})
export class MultiLayerSelectionComponent implements FormValueControl<Array<Layer>> {
    private readonly projectService = inject(ProjectService);

    /**
     * An array of possible layers.
     */
    readonly layers = input<Array<Layer>>();

    /**
     * The minimum number of elements to select.
     */
    readonly minLength = input<number | undefined>();

    /**
     * The maximum number of elements to select.
     */
    readonly maxLength = input<number | undefined>();

    /**
     * The type is used as a filter for the layers to choose from.
     */
    readonly types = input<Array<ResultType>>(ResultTypes.ALL_TYPES);

    /**
     * A function for naming the individual raster selections
     */
    readonly inputNaming = input<(index: number) => string>((idx) => 'Input ' + this.toLetters(idx));

    /** Emits when the user leaves a selection, which marks the field as touched */
    readonly touch = output<void>();

    /**
     * The title of the component (optional).
     */
    readonly _title = input<string>(undefined, {
        // eslint-disable-next-line @angular-eslint/no-input-rename
        alias: 'title',
    });

    readonly title = computed<string>(() => {
        return (
            this._title() ??
            this.types()
                .map((type) => type.toString())
                .join(', ')
        );
    });

    readonly value = model<Array<Layer>>([]);

    readonly allLayers = this.projectService.layers;

    readonly filteredLayers = resource({
        defaultValue: [] as Array<Layer>,
        params: () => ({
            layers: this.layers() ?? this.allLayers(),
            types: this.types(),
        }),
        loader: async ({params}): Promise<Array<Layer>> => {
            const metadata = await Promise.allSettled(params.layers.map((layer) => this.projectService.layerMetadata(layer)));
            // the layers report the errors of their metadata already
            return params.layers.filter((_layer, i) => {
                const result = metadata[i];
                return result.status === 'fulfilled' && params.types.includes(result.value.resultType);
            });
        },
    });

    readonly hasLayers = computed(() => this.filteredLayers.value().length > 0);
    readonly layersAtMin = computed(() => !this.hasLayers() || this.value().length <= (this.minLength() ?? 1));
    readonly layersAtMax = computed(() => !this.hasLayers() || this.value().length >= (this.maxLength() ?? 1));
    readonly minNotEqualMax = computed(() => {
        const min = this.minLength();
        const max = this.maxLength();
        return min !== undefined && max !== undefined && min !== max;
    });

    readonly layerDetails = signal<LayerDetails[]>([]);

    constructor() {
        // keep the number of selected layers between min and max
        effect(() => {
            const selectedLayers = this.value();
            const min = this.minLength();
            const max = this.maxLength();
            const filteredLayers = this.filteredLayers.value();

            untracked(() => {
                if (max !== undefined && selectedLayers.length > max) {
                    this.value.set(selectedLayers.slice(0, max));
                    this.layerDetails.update((layerDetails) => layerDetails.slice(0, max));
                } else if (min !== undefined && selectedLayers.length < min) {
                    const difference = min - selectedLayers.length;
                    const newLayers = this.layersForInitialSelection(filteredLayers, selectedLayers, difference);
                    if (newLayers.length === 0) return; // cannot add layers if there are no layers available

                    this.value.set(selectedLayers.concat(newLayers));
                }
            });
        });
    }

    /** The details of the i-th selection */
    details(i: number): LayerDetails {
        return this.layerDetails()[i] ?? {expanded: false};
    }

    updateLayer(index: number, layer: Layer): void {
        const newSelectedLayers = [...this.value()];
        newSelectedLayers[index] = layer;
        this.value.set(newSelectedLayers);
        this.layerDetails.update((layerDetails) => {
            const newLayerDetails = [...layerDetails];
            newLayerDetails[index] = {expanded: false};
            return newLayerDetails;
        });
    }

    add(): void {
        const selectedLayers = this.value();
        const max = this.maxLength();
        if (max !== undefined && selectedLayers.length >= max) {
            return;
        }

        const newLayers = this.layersForInitialSelection(this.filteredLayers.value(), selectedLayers, 1);
        this.value.set(selectedLayers.concat(newLayers));
    }

    remove(): void {
        const selectedLayers = this.value();
        const min = this.minLength();
        if (min !== undefined && selectedLayers.length <= min) {
            return;
        }

        this.layerDetails.set(this.layerDetails().slice(0, selectedLayers.length - 1));
        this.value.set(selectedLayers.slice(0, selectedLayers.length - 1));
    }

    // noinspection JSMethodCanBeStatic
    toLetters(i: number): string {
        return LetterNumberConverter.toLetters(i + 1);
    }

    async toggleExpand(i: number): Promise<void> {
        const layer = this.value()[i];
        if (!layer) return;

        const details = this.details(i);
        const metadata = details.metadata ?? (await this.projectService.layerMetadata(layer));

        this.layerDetails.update((layerDetails) => {
            const newLayerDetails = [...layerDetails];
            newLayerDetails[i] = {...details, metadata, expanded: !details.expanded};
            return newLayerDetails;
        });
    }

    private layersForInitialSelection(layers: Array<Layer>, blacklist: Array<Layer>, amount: number): Array<Layer> {
        if (layers.length === 0) {
            return [];
        }

        const layersForSelection = [...layers].filter((layer) => !blacklist.includes(layer));

        while (layersForSelection.length < amount) {
            layersForSelection.push(layers[0]);
        }

        return layersForSelection.slice(0, amount);
    }
}
