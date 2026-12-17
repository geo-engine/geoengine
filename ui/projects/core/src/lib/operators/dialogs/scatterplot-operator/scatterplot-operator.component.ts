import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {
    geoengineValidators,
    Layer,
    NotificationService,
    Plot,
    ResultTypes,
    VectorColumnDataTypes,
    VectorLayer,
    GeoEngineError,
} from '@geoengine/common';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {OPERATOR_DIALOG_IMPORTS} from '../helpers/operator-dialog-imports';

interface ScatterplotModel {
    layer: Layer | null;
    columnX: string | null;
    columnY: string | null;
    name: string;
}

/**
 * This component allows creating the scatter plot operator.
 */
@Component({
    selector: 'geoengine-scatterplot-operator',
    templateUrl: './scatterplot-operator.component.html',
    styleUrls: ['./scatterplot-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        ...OPERATOR_DIALOG_IMPORTS,
        FormRoot,
        FormField,
        MatIconButton,
        MatIcon,
        MatFormField,
        MatSelect,
        MatOption,
        MatHint,
        MatButton,
    ],
})
export class ScatterplotOperatorComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = ResultTypes.VECTOR_TYPES;

    readonly model = signal<ScatterplotModel>({layer: null, columnX: null, columnY: null, name: 'Filtered Values'});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.columnX);
            required(path.columnY);
            required(path.name);
            geoengineValidators.notOnlyWhitespace(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layerMetadata = layerMetadataResource(this.projectService, () => this.model().layer);
    readonly attributes = computed(() =>
        vectorColumns(this.layerMetadata.value(), [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int]),
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `Scatter Plot of ${layer.name}` : '';
    });

    /**
     * Uses the user input to create a scatter plot.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, columnX, columnY, name} = this.model();
        if (!(layer instanceof VectorLayer) || !columnX || !columnY) return;

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId, layer.bindings);
            if (inputWorkflow.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for scatter plot.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'ScatterPlot',
                    params: {columnX, columnY},
                    sources: {vector: inputWorkflow.operator},
                },
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
