import {ChangeDetectionStrategy, Component, computed, effect, inject, signal, untracked} from '@angular/core';
import {form, FormField, FormRoot, hidden, max, min, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {Histogram, HistogramBounds, HistogramBuckets} from '@geoengine/api-client';
import {
    geoengineValidators,
    Layer,
    NotificationService,
    Plot,
    RasterLayerMetadata,
    ResultTypes,
    VectorColumnDataTypes,
    FxLayoutDirective,
    FxFlexDirective,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type RangeType = 'data' | 'custom';

interface HistogramModel {
    layer: Layer | null;
    attribute: string | null;
    rangeType: RangeType;
    range: {min: number | null; max: number | null};
    autoBuckets: boolean;
    numberOfBuckets: number | null;
    name: string;
}

/**
 * This dialog allows creating a histogram plot of a layer's values.
 */
@Component({
    selector: 'geoengine-histogram-operator',
    templateUrl: './histogram-operator.component.html',
    styleUrls: ['./histogram-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        FxLayoutDirective,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatFormField,
        MatSelect,
        MatOption,
        FxFlexDirective,
        MatInput,
        MatHint,
        MatCheckbox,
        OperatorOutputNameComponent,
        MatButton,
    ],
})
export class HistogramOperatorComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly minNumberOfBuckets = 1;
    readonly maxNumberOfBuckets = 100;

    readonly inputTypes = ResultTypes.INPUT_TYPES;

    readonly model = signal<HistogramModel>({
        layer: null,
        attribute: null,
        rangeType: 'data',
        range: {min: null, max: null},
        autoBuckets: true,
        numberOfBuckets: 20,
        name: 'Filtered Values',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.attribute);

            hidden(path.range, (ctx) => ctx.valueOf(path.rangeType) !== 'custom');
            required(path.range.min, {message: 'Please specify the value.'});
            required(path.range.max, {message: 'Please specify the value.'});
            validate(path.range.max, (ctx) => {
                const minimum = ctx.valueOf(path.range.min);
                const maximum = ctx.value();
                if (minimum !== null && maximum !== null && minimum > maximum) {
                    return {kind: 'minOverMax', message: 'The maximum must be greater or equal to the minimum.'};
                }
                return null;
            });

            hidden(path.numberOfBuckets, (ctx) => ctx.valueOf(path.autoBuckets));
            required(path.numberOfBuckets, {message: 'The number of buckets is required.'});
            const bucketsMessage = `The number of buckets must be between ${this.minNumberOfBuckets} and ${this.maxNumberOfBuckets}.`;
            min(path.numberOfBuckets, this.minNumberOfBuckets, {message: bucketsMessage});
            max(path.numberOfBuckets, this.maxNumberOfBuckets, {message: bucketsMessage});

            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);
    readonly attributes = computed(() => {
        const metadata = this.layerMetadata.value();
        if (metadata instanceof RasterLayerMetadata) {
            return metadata.bands.map((band) => band.name);
        }
        return vectorColumns(metadata, [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int]);
    });

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Histogram of ${layer.name}` : '';
    });

    constructor() {
        // the attribute belongs to the layer
        effect(() => {
            this.layer();
            untracked(() => this.form.attribute().value.set(null));
        });
    }

    /**
     * Uses the user input to create a histogram plot.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, attribute, rangeType, range, autoBuckets, numberOfBuckets, name} = this.model();
        if (!layer || attribute === null) {
            return;
        }

        const bounds: HistogramBounds = rangeType === 'custom' ? {min: range.min ?? 0, max: range.max ?? 0} : 'data';

        const MAX_NUMBER_OF_AUTO_BUCKETS = 100;
        const buckets: HistogramBuckets = autoBuckets
            ? {type: 'squareRootChoiceRule', maxNumberOfBuckets: MAX_NUMBER_OF_AUTO_BUCKETS}
            : {type: 'number', value: numberOfBuckets ?? this.minNumberOfBuckets};

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Raster' && inputWorkflow.type !== 'Vector') {
                throw new Error(`Invalid processing graph type ${inputWorkflow.type}.`);
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'Histogram',
                    params: {columnName: attribute, buckets, bounds},
                    sources: {source: inputWorkflow.operator},
                } as Histogram,
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
