import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, required} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatCheckbox} from '@angular/material/checkbox';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {MeanRasterPixelValuesOverTimeParameters} from '@geoengine/api-client';
import {NotificationService, Plot, RasterLayer, ResultTypes, geoengineValidators, GeoEngineError} from '@geoengine/common';
import {ProjectService} from '../../../project/project.service';
import {OPERATOR_DIALOG_IMPORTS} from '../helpers/operator-dialog-imports';

type TimePosition = MeanRasterPixelValuesOverTimeParameters['timePosition'];

interface TimePositionOption {
    value: TimePosition;
    label: string;
}

interface MeanRasterPixelValuesOverTimeModel {
    layer: RasterLayer | null;
    timePosition: TimePosition;
    area: boolean;
    name: string;
}

/**
 * This dialog allows creating a plot of the mean pixel values of a raster over time.
 */
@Component({
    selector: 'geoengine-mean-raster-pixel-values-over-time-dialog',
    templateUrl: './mean-raster-pixel-values-over-time-dialog.component.html',
    styleUrls: ['./mean-raster-pixel-values-over-time-dialog.component.scss'],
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
        MatCheckbox,
        MatHint,
        MatButton,
    ],
})
export class MeanRasterPixelValuesOverTimeDialogComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER];

    readonly timePositionOptions: Array<TimePositionOption> = [
        {value: 'start', label: 'Time start'},
        {value: 'center', label: 'In the center between start and end'},
        {value: 'end', label: 'Time end'},
    ];

    readonly model = signal<MeanRasterPixelValuesOverTimeModel>({
        layer: null,
        timePosition: this.timePositionOptions[0].value,
        area: true,
        name: '',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.layer);
            required(path.name);
            geoengineValidators.notOnlyWhitespace(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const layer = this.model().layer;
        return layer ? `Temporal Raster Mean Plot of ${layer.name}` : '';
    });

    /**
     * Uses the user input to create the plot.
     * The plot is added to the plot view.
     */
    async add(): Promise<void> {
        const {layer, timePosition, area, name} = this.model();
        if (!layer) return;

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId, layer.bindings);
            if (inputWorkflow.type !== 'Raster') {
                throw new Error('Expected a raster processing graph for mean raster pixel values over time.');
            }

            const workflowId = await this.projectService.registerProcessingGraph({
                type: 'Plot',
                operator: {
                    type: 'MeanRasterPixelValuesOverTime',
                    params: {timePosition, area},
                    sources: {raster: inputWorkflow.operator},
                },
            });
            await this.projectService.addPlot(new Plot({workflowId, name}));
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the plot'));
        }
    }
}
