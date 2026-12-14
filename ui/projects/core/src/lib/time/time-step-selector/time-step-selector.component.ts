import {ChangeDetectionStrategy, Component, computed, inject, input, linkedSignal} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {MatSlider, MatSliderThumb} from '@angular/material/slider';
import {Time, FxLayoutDirective, FxLayoutAlignDirective} from '@geoengine/common';
import {ProjectService} from '../../project/project.service';

@Component({
    selector: 'geoengine-time-step-selector',
    templateUrl: './time-step-selector.component.html',
    styleUrls: ['./time-step-selector.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [FxLayoutDirective, FxLayoutAlignDirective, MatSlider, MatSliderThumb, FormsModule],
})
export class TimeStepSelectorComponent {
    private readonly projectService = inject(ProjectService);

    readonly timeSteps = input<Array<Time>>();
    readonly timeFormat = input('YYYY');

    readonly min = 0;
    readonly step = 1;
    readonly tickInterval = 1;

    readonly currentTimeFormatted = computed(() => this.projectService.time()?.start.format(this.timeFormat()) ?? '');

    /** The step of the time of the project, which the slider changes until the time changes */
    readonly currentTimeIndex = linkedSignal(() => {
        const time = this.projectService.time();
        const timeSteps = this.timeSteps();
        return time && timeSteps ? timeSteps.findIndex((t) => time.isSame(t)) : 0;
    });

    /** The last step, so that `min` always stays `0` and `step` always stays `1` */
    readonly max = computed(() => Math.max((this.timeSteps()?.length ?? 1) - 1, 0));

    /**
     * On a slider event, calculate the timestamp and set the new time for the app layers
     */
    async setTime(tick: number): Promise<void> {
        const timeSteps = this.timeSteps();
        if (!timeSteps) {
            return;
        }
        const timeStep = timeSteps[tick];
        await this.projectService.setTime(timeStep);
    }

    /**
     * Provides a thumb label display string that shows the timestamp to select (upon hovering)
     */
    thumbLabelDisplay(): (value: number) => string {
        return (value: number): string => {
            const timeSteps = this.timeSteps();
            if (!timeSteps) {
                return '';
            }

            const timeStep = timeSteps[value];

            if (!timeStep) {
                return '';
            }

            return timeStep.start.format(this.timeFormat());
        };
    }

    displayTimeSlider(): boolean {
        const timeSteps = this.timeSteps();
        return timeSteps !== undefined && timeSteps.length > 1 ? true : false;
    }
}
