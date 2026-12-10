import {ChangeDetectionStrategy, Component, computed, effect, inject, signal, untracked} from '@angular/core';
import {applyEach, form, FormField, FormRoot, minLength, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {AttributeSelection, BoxPlot} from '@geoengine/api-client';
import {
    geoengineValidators,
    Layer,
    NotificationService,
    Plot,
    ResultTypes,
    VectorColumnDataTypes,
    FxLayoutDirective,
    FxFlexDirective,
    FxLayoutAlignDirective,
    GeoEngineError,
} from '@geoengine/common';
import {DialogSectionHeadingComponent} from '../../../dialogs/dialog-section-heading/dialog-section-heading.component';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface BoxPlotModel {
    layer: Layer | null;
    columnNames: Array<string | null>;
    name: string;
}

/**
 * This dialog allows creating a box plot of a layer's values.
 */
@Component({
    selector: 'geoengine-boxplot-operator',
    templateUrl: './boxplot-operator.component.html',
    styleUrls: ['./boxplot-operator.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        FxLayoutDirective,
        DialogSectionHeadingComponent,
        FxFlexDirective,
        FxLayoutAlignDirective,
        MatButton,
        MatFormField,
        MatSelect,
        MatOption,
        OperatorOutputNameComponent,
        MatHint,
    ],
})
export class BoxPlotOperatorComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = ResultTypes.INPUT_TYPES;

    readonly model = signal<BoxPlotModel>({layer: null, columnNames: [], name: 'Filtered Values'});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            minLength(path.columnNames, 1, {when: (ctx) => ctx.valueOf(path.layer)?.isVectorLayer ?? false});
            applyEach(path.columnNames, (column) => required(column));
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer);
    readonly isVectorLayer = computed(() => this.layer()?.isVectorLayer ?? false);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);
    readonly attributes = computed(() =>
        vectorColumns(this.layerMetadata.value(), [VectorColumnDataTypes.Float, VectorColumnDataTypes.Int]),
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `BoxPlot of ${layer.name}` : '';
    });

    constructor() {
        // the attributes belong to the layer
        effect(() => {
            const isVectorLayer = this.isVectorLayer();
            this.layer();
            untracked(() => this.form.columnNames().value.set(isVectorLayer ? [null] : []));
        });
    }

    addColumn(): void {
        this.form.columnNames().value.update((columnNames) => [...columnNames, null]);
    }

    removeColumn(i: number): void {
        this.form.columnNames().value.update((columnNames) => columnNames.filter((_, index) => index !== i));
    }

    /**
     * Uses the user input to create a box plot.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, columnNames, name} = this.model();
        if (!layer) {
            return;
        }

        // for rasters, select all bands
        const attributes: AttributeSelection = layer.isVectorLayer
            ? {type: 'names', values: [...new Set(columnNames.map((columnName) => columnName ?? ''))]}
            : {type: 'all'};

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Raster' && inputWorkflow.type !== 'Vector') {
                throw new Error(`Invalid workflow type ${inputWorkflow.type}.`);
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'BoxPlot',
                    params: {attributes},
                    sources: {source: inputWorkflow.operator},
                } as BoxPlot,
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
