import {Component, ChangeDetectionStrategy, computed, effect, inject, signal, untracked} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatOption} from '@angular/material/core';
import {MatFormField, MatHint} from '@angular/material/form-field';
import {MatIcon} from '@angular/material/icon';
import {MatSelect} from '@angular/material/select';
import {
    geoengineValidators,
    NotificationService,
    Plot,
    ResultTypes,
    VectorColumnDataTypes,
    VectorLayer,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {layerMetadataResource, vectorColumns} from '../helpers/layer-metadata';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface FeatureAttributeOverTimeModel {
    layer: VectorLayer | null;
    idAttribute: string | null;
    valueAttribute: string | null;
    name: string;
}

@Component({
    selector: 'geoengine-feature-attribute-over-time',
    templateUrl: './feature-attribute-over-time.component.html',
    styleUrls: ['./feature-attribute-over-time.component.scss'],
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
        MatSelect,
        MatOption,
        OperatorOutputNameComponent,
        MatHint,
        MatButton,
    ],
})
export class FeatureAttributeOvertimeComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = ResultTypes.VECTOR_TYPES;

    readonly model = signal<FeatureAttributeOverTimeModel>({layer: null, idAttribute: null, valueAttribute: null, name: ''});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.idAttribute);
            required(path.valueAttribute);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    private readonly layer = computed(() => this.model().layer);
    private readonly layerMetadata = layerMetadataResource(this.projectService, this.layer);
    readonly idAttributes = computed(() =>
        vectorColumns(this.layerMetadata.value(), [VectorColumnDataTypes.Int, VectorColumnDataTypes.Text]),
    );
    readonly valueAttributes = computed(() =>
        vectorColumns(this.layerMetadata.value(), [VectorColumnDataTypes.Int, VectorColumnDataTypes.Float]),
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.layer();
        return layer ? `Feature Attribute Plot of ${layer.name}` : '';
    });

    constructor() {
        // the attributes belong to the layer
        effect(() => {
            this.layer();
            untracked(() => {
                this.form.idAttribute().value.set(null);
                this.form.valueAttribute().value.set(null);
            });
        });
    }

    async add(): Promise<void> {
        const {layer, idAttribute, valueAttribute, name} = this.model();
        if (!layer || !idAttribute || !valueAttribute) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            if (inputWorkflow.type !== 'Vector') {
                throw new Error('Expected a vector processing graph for feature attribute over time.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'FeatureAttributeValuesOverTime',
                    params: {idColumn: idAttribute, valueColumn: valueAttribute},
                    sources: {vector: inputWorkflow.operator},
                },
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
