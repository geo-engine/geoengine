import {Component, ChangeDetectionStrategy, Signal, computed, inject, input} from '@angular/core';
import {MatIconButton, MatButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {Time, TimeStepDuration} from '@geoengine/common';
import {compactTimeString} from './compact-time';
import {LayoutService} from '../../layout.service';
import {ProjectService} from '../../project/project.service';
import {TimeConfigComponent} from '../time-config/time-config.component';

@Component({
    selector: 'geoengine-small-time-interaction',
    templateUrl: './small-time-interaction.component.html',
    styleUrls: ['./small-time-interaction.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatTooltip, MatIcon, MatButton],
})
export class SmallTimeInteractionComponent {
    private readonly projectService = inject(ProjectService);
    private readonly layoutService = inject(LayoutService);

    /** Whether it shows the buttons that step the time, which the time configuration also offers, e.g., not on phones */
    readonly showSteps = input(true);

    private readonly time: Signal<Time | undefined> = this.projectService.time;

    /** The time as short as possible, in the format of the browser's locale */
    readonly timeRepresentation: Signal<string> = computed(() => {
        const time = this.time();
        return time ? compactTimeString(time) : '';
    });
    /** The exact time */
    readonly timeTooltip: Signal<string> = computed(() => this.time()?.toString() ?? '');

    readonly timeStepDuration: Signal<TimeStepDuration | undefined> = this.projectService.timeStepDuration;
    /** The step of the buttons, e.g., `1 month` */
    readonly timeStepLabel: Signal<string> = computed(() => {
        const timeStepDuration = this.timeStepDuration();
        return timeStepDuration ? `${timeStepDuration.durationAmount} ${timeStepDuration.durationUnit}` : '';
    });

    /** Whether the panel shows the time configuration */
    readonly isTimeConfigOpen: Signal<boolean> = computed(() => this.layoutService.visiblePanel()?.component === TimeConfigComponent);

    async timeForward(): Promise<void> {
        const time = this.time();
        const timeStepDuration = this.timeStepDuration();
        if (!time || !timeStepDuration) {
            return;
        }

        await this.projectService.setTime(time.add(timeStepDuration.durationAmount, timeStepDuration.durationUnit));
    }

    async timeBackwards(): Promise<void> {
        const time = this.time();
        const timeStepDuration = this.timeStepDuration();
        if (!time || !timeStepDuration) {
            return;
        }

        await this.projectService.setTime(time.subtract(timeStepDuration.durationAmount, timeStepDuration.durationUnit));
    }

    /** Opens the time configuration, or closes it if it is open, like the buttons of the navigation */
    toggleTimeConfig(): void {
        this.layoutService.setPanel(this.isTimeConfigOpen() ? undefined : {component: TimeConfigComponent});
    }
}
