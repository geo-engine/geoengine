import {ChangeDetectionStrategy, Component, computed, effect, inject, signal, untracked} from '@angular/core';
import {disabled, form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {PieChartParametersTypeEnum, VectorOperator} from '@geoengine/api-client';
import {geoengineValidators, Layer, NotificationService, Plot, ResultTypes, VectorLayer, GeoEngineError} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface PieChartModel {
    layer: Layer | null;
    type: PieChartParametersTypeEnum;
    attribute: string | null;
    donut: boolean;
    name: string;
}

/**
 * This dialog allows creating a pie chart of a layer's values.
 */
@Component({
    selector: 'geoengine-pie-chart',
    templateUrl: './pie-chart.component.html',
    styleUrls: ['./pie-chart.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        FormRoot,
        FormField,
        OperatorDialogContainerComponent,
        MatIconButton,
        MatIcon,
        LayerSelectionComponent,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatCheckbox,
        OperatorOutputNameComponent,
        MatHint,
        MatButton,
    ],
})
export class PieChartComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = ResultTypes.INPUT_TYPES;

    readonly model = signal<PieChartModel>({layer: null, type: 'count', attribute: null, donut: false, name: 'Filtered Values'});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            // TODO: enable when other types are available
            disabled(path.type);
            required(path.attribute);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);
    readonly attributes = computed(() => vectorColumns(this.layerMetadata.value()));

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Pie Chart of ${layer.name}` : '';
    });

    constructor() {
        // the attributes belong to the layer
        effect(() => {
            this.layer();
            untracked(() => this.form.attribute().value.set(null));
        });
    }

    /**
     * Uses the user input to create a pie chart.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, type, attribute: columnName, donut, name} = this.model();
        if (!(layer instanceof VectorLayer) || !columnName) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'PieChart',
                    params: {type, columnName, donut},
                    sources: {
                        vector: inputWorkflow.operator as VectorOperator,
                    },
                },
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
