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
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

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
        MatCheckbox,
        OperatorOutputNameComponent,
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
            geoengineValidators.notOnlyWhitespace2(path.name);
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
        if (!layer) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(layer.workflowId);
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
