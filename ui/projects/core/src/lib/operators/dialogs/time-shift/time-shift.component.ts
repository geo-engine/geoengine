import {ChangeDetectionStrategy, Component, computed, inject, signal} from '@angular/core';
import {form, FormField, FormRoot, hidden, required, validate} from '@angular/forms/signals';
import {MatOption} from '@angular/material/autocomplete';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatFormField, MatLabel, MatInput, MatHint} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import {MatSlideToggle} from '@angular/material/slide-toggle';
import moment, {Moment} from 'moment';
import {TimeGranularity, TimeShiftParameters} from '@geoengine/api-client';
import {
    geoengineValidators,
    Layer,
    NotificationService,
    RasterLayer,
    ResultTypes,
    Time,
    TimeInputComponent,
    timeStepGranularityOptions,
    VectorLayer,
    GeoEngineError,
} from '@geoengine/common';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';
import {LayerSelectionComponent} from '../helpers/layer-selection/layer-selection.component';
import {OperatorDialogContainerComponent} from '../helpers/operator-dialog-container/operator-dialog-container.component';
import {OperatorOutputNameComponent} from '../helpers/operator-output-name/operator-output-name.component';

type TimeShiftType = TimeShiftParameters['type'];

interface TimeShiftModel {
    source: Layer | null;
    type: TimeShiftType;
    /** for `absolute` */
    timeInterval: {start: Moment; end: Moment; timeAsPoint: boolean};
    /** for `relative` */
    granularity: TimeGranularity;
    /** for `relative` */
    value: number | null;
    name: string;
}

@Component({
    selector: 'geoengine-time-shift',
    templateUrl: './time-shift.component.html',
    styleUrls: ['./time-shift.component.scss'],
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
        TimeInputComponent,
        MatSlideToggle,
        OperatorOutputNameComponent,
        MatButton,
    ],
})
export class TimeShiftComponent {
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);

    readonly inputTypes = [ResultTypes.RASTER, ...ResultTypes.VECTOR_TYPES];

    readonly timeGranularityOptions: Array<TimeGranularity> = timeStepGranularityOptions;

    readonly model = signal<TimeShiftModel>({
        source: null,
        type: 'relative',
        timeInterval: {start: moment.utc('2014-01-01'), end: moment.utc('2014-01-01'), timeAsPoint: true},
        granularity: 'months',
        value: -1,
        name: 'Time Shift',
    });
    readonly form = form(
        this.model,
        (path) => {
            required(path.source);
            required(path.type);

            hidden(path.granularity, (ctx) => ctx.valueOf(path.type) !== 'relative');
            required(path.granularity);
            hidden(path.value, (ctx) => ctx.valueOf(path.type) !== 'relative');
            required(path.value);
            validate(path.value, ({value}) => {
                const step = value();
                if (step === null) {
                    return null;
                }
                if (step === 0) {
                    return {kind: 'valueIsZero', message: 'The step size must not be zero.'};
                }
                return Number.isInteger(step) ? null : {kind: 'notAnInteger', message: 'The step size must be an integer.'};
            });

            hidden(path.timeInterval, (ctx) => ctx.valueOf(path.type) !== 'absolute');
            validate(path.timeInterval, ({value}) => {
                const {start, end, timeAsPoint} = value();
                return timeAsPoint || start.isBefore(end) ? null : {kind: 'startNotBeforeEnd'};
            });

            required(path.name);
            geoengineValidators.notOnlyWhitespace2(path.name);
        },
        {submission: {action: async (): Promise<void> => this.add()}},
    );

    readonly nameSuggestion = computed(() => {
        const source = this.model().source;
        return source ? `Time Shift of ${source.name}` : '';
    });

    async add(): Promise<void> {
        const {source, name} = this.model();
        const params = this.timeShiftParams();
        if (!source || !params) {
            return;
        }

        try {
            const inputWorkflow = await this.projectService.getProcessingGraph(source.workflowId);

            if (inputWorkflow.type === 'Raster' && source instanceof RasterLayer) {
                const workflowId = await this.projectService.registerProcessingGraph({
                    type: 'Raster',
                    operator: {type: 'TimeShift', params, sources: {source: inputWorkflow.operator}},
                });
                await this.projectService.addLayer(
                    new RasterLayer({
                        processingGraphId: workflowId,
                        name,
                        symbology: source.symbology,
                        isLegendVisible: false,
                        isVisible: true,
                    }),
                );
            } else if (inputWorkflow.type === 'Vector' && source instanceof VectorLayer) {
                const workflowId = await this.projectService.registerProcessingGraph({
                    type: 'Vector',
                    operator: {type: 'TimeShift', params, sources: {source: inputWorkflow.operator}},
                });
                await this.projectService.addLayer(
                    new VectorLayer({
                        processingGraphId: workflowId,
                        name,
                        symbology: source.symbology,
                        isLegendVisible: false,
                        isVisible: true,
                    }),
                );
            } else {
                throw new Error(`Invalid processing graph type ${inputWorkflow.type}.`);
            }
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'Could not add the layer'));
        }
    }

    private timeShiftParams(): TimeShiftParameters | undefined {
        const {type, timeInterval, granularity, value} = this.model();
        switch (type) {
            case 'absolute': {
                const time = timeInterval.timeAsPoint ? new Time(timeInterval.start) : new Time(timeInterval.start, timeInterval.end);
                return {type, timeInterval: time.toDict()};
            }
            case 'relative':
                return value === null ? undefined : {type, granularity, value};
        }
    }
}
