import {ChangeDetectionStrategy, Component, computed, effect, inject, signal, untracked} from '@angular/core';
import {form, FormField, FormRoot, required, validate} from '@angular/forms/signals';
import {MatButtonModule} from '@angular/material/button';
import {MatFormFieldModule} from '@angular/material/form-field';
import {MatIconModule} from '@angular/material/icon';
import {MatInputModule} from '@angular/material/input';
import {MatSelectModule} from '@angular/material/select';
import {
    ClassificationMeasurement,
    geoengineValidators,
    Layer,
    LayerMetadata,
    NotificationService,
    Plot,
    RasterLayerMetadata,
    ResultTypes,
    VectorColumnDataTypes,
    VectorLayerMetadata,
    FxLayoutDirective,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface ClassHistogramModel {
    layer: Layer | null;
    /** the vector attribute or raster band */
    attribute: string | null;
    name: string;
}

/** The error kind of an input that is not categorical */
const NON_CATEGORICAL = 'nonCategorical';

/**
 * This dialog allows creating a histogram plot of a layer's classes.
 */
@Component({
    selector: 'geoengine-class-histogram-operator',
    templateUrl: './class-histogram-operator.component.html',
    styleUrls: ['./class-histogram-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FormRoot,
        FormField,
        FxLayoutDirective,
        LayerSelectionComponent,
        MatButtonModule,
        MatFormFieldModule,
        MatIconModule,
        MatInputModule,
        MatSelectModule,
        OperatorDialogContainerComponent,
        OperatorOutputNameComponent,
        PanelHeaderComponent,
    ],
})
export class ClassHistogramOperatorComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = ResultTypes.INPUT_TYPES;

    readonly model = signal<ClassHistogramModel>({layer: null, attribute: null, name: 'Filtered Values'});

    private readonly layer = computed(() => this.model().layer);
    readonly isVectorLayer = computed(() => this.layer()?.isVectorLayer ?? false);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);

    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            validate(path.layer, ({value}) => {
                if (!value()) {
                    return null;
                }
                const metadata = this.layerMetadata.value();
                if (!metadata) {
                    // the layer reports the error of its metadata already
                    return {kind: 'noMetadata'};
                }
                return hasCategoricalInput(metadata) ? null : {kind: NON_CATEGORICAL};
            });
            required(path.attribute);
            validate(path.attribute, ({value}) => {
                const metadata = this.layerMetadata.value();
                const attribute = value();
                if (!(metadata instanceof VectorLayerMetadata) || !attribute) {
                    return null;
                }
                return metadata.measurements.get(attribute) instanceof ClassificationMeasurement ? null : {kind: NON_CATEGORICAL};
            });
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly attributes = computed(() => {
        const metadata = this.layerMetadata.value();
        if (metadata instanceof RasterLayerMetadata) {
            return metadata.bands.filter((band) => band.measurement.type === 'classification').map((band) => band.name);
        }
        return vectorColumns(metadata, [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int, VectorColumnDataTypes.Category]);
    });

    readonly isNonCategorical = computed(() =>
        [...this.form.layer().errors(), ...this.form.attribute().errors()].some((error) => error.kind === NON_CATEGORICAL),
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Histogram of ${layer.name}` : '';
    });

    constructor() {
        // the attribute belongs to the layer; preselect the first band, so that single-band rasters need no selection
        effect(() => {
            const isVectorLayer = this.isVectorLayer();
            const attributes = this.attributes();
            this.layer();
            untracked(() => this.form.attribute().value.set(isVectorLayer ? null : (attributes.at(0) ?? null)));
        });
    }

    /**
     * Uses the user input to create a histogram plot.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, attribute, name} = this.model();
        if (!layer) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type === 'Plot') {
                throw new Error('Expected a raster or vector processing graph for class histogram.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'ClassHistogram',
                    params: {columnName: attribute},
                    sources: {source: inputWorkflow.operator},
                },
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}

/**
 * Whether the layer has any categorical band or column.
 */
function hasCategoricalInput(metadata: LayerMetadata): boolean {
    if (metadata instanceof RasterLayerMetadata) {
        return metadata.bands.some((band) => band.measurement.type === 'classification');
    }
    if (!(metadata instanceof VectorLayerMetadata)) {
        return false;
    }
    return metadata.measurements.some((measurement) => measurement instanceof ClassificationMeasurement);
}
