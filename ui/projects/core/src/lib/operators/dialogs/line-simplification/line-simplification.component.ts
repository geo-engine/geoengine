import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {LineSimplificationAlgorithm, VectorOperator} from '@geoengine/api-client';
import {geoengineValidators, Layer, NotificationService, ResultTypes, VectorLayer, GeoEngineError} from '@geoengine/common';
import {ProjectService} from '../../../project/project.service';
import {OPERATOR_DIALOG_IMPORTS} from '../helpers/operator-dialog-imports';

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
        ...OPERATOR_DIALOG_IMPORTS,
        FormRoot,
        FormField,
        MatIconButton,
        MatIcon,
        MatFormField,
        MatLabel,
        MatSelect,
        MatOption,
        MatInput,
        MatHint,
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
            geoengineValidators.largerThan(path.epsilon, 0);
            required(path.name);
            geoengineValidators.notOnlyWhitespace(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `Simplified ${layer.name}` : '';
    });

    async add(): Promise<void> {
        const {layer, algorithm, epsilon, name} = this.model();
        if (!(layer instanceof VectorLayer) || epsilon === null) return;

        try {
            const sourceWorkflow = await this.projectService.getProcessingGraph(layer.workflowId, layer.bindings);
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
