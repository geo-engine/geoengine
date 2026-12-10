import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {LineSimplificationAlgorithm, VectorOperator} from '@geoengine/api-client';
import {geoengineValidators, Layer, NotificationService, ResultTypes, VectorLayer, GeoEngineError} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

interface LineSimplificationModel {
    layer: Layer | null;
    algorithm: LineSimplificationAlgorithm;
    epsilon: number | null;
    name: string;
}

/**
 * This component allows creating the line simplification operator.
 */
@Component({
    selector: 'geoengine-line-simplification',
    templateUrl: './line-simplification.component.html',
    styleUrls: ['./line-simplification.component.scss'],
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
        MatInput,
        MatHint,
        OperatorOutputNameComponent,
        MatButton,
    ],
})
export class LineSimplificationComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.LINES, ResultTypes.POLYGONS];

    readonly model = signal<LineSimplificationModel>({layer: null, algorithm: 'douglasPeucker', epsilon: 1.0, name: ''});
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.algorithm);
            required(path.epsilon);
            geoengineValidators.largerThan2(path.epsilon, 0);
            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `Simplified ${layer.name}` : '';
    });

    async add(): Promise<void> {
        const {layer, algorithm, epsilon, name} = this.model();
        if (!(layer instanceof VectorLayer) || epsilon === null) {
            return;
        }

        try {
            const sourceWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Vector',
                operator: {
                    type: 'LineSimplification',
                    params: {algorithm, epsilon},
                    sources: {
                        vector: sourceWorkflow.operator as VectorOperator,
                    },
                },
            });
            await this.projectService.addLayer(
                new VectorLayer({
                    processingGraphId: workflowId,
                    name,
                    symbology: layer.symbology,
                    isLegendVisible: false,
                    isVisible: true,
                }),
            );
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }
}
