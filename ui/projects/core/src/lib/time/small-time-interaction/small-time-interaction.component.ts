import {Component, ChangeDetectionStrategy, Signal, computed, inject, input} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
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

    private readonly time: Signal<Time | undefined> = toSignal(this.projectService.getTimeStream());

    /** The time as short as possible, in the format of the browser's locale */
    readonly timeRepresentation: Signal<string> = computed(() => {
        const time = this.time();
        return time ? compactTimeString(time) : '';
    });
    /** The exact time */
    readonly timeTooltip: Signal<string> = computed(() => this.time()?.toString() ?? '');

    readonly timeStepDuration: Signal<TimeStepDuration> = toSignal(this.projectService.getTimeStepDurationStream(), {
        initialValue: {durationAmount: 1, durationUnit: 'months'}, // TODO: get from DEFAULTS?
    });

    /** Whether the panel shows the time configuration */
    readonly isTimeConfigOpen: Signal<boolean> = computed(() => this.layoutService.visiblePanel()?.component === TimeConfigComponent);

    async timeForward(): Promise<void> {
        const time = await this.projectService.getTimeOnce();

        const updatedTime = time.add(this.timeStepDuration().durationAmount, this.timeStepDuration().durationUnit);
        void this.projectService.setTime(updatedTime);
    }

    async timeBackwards(): Promise<void> {
        const time = await this.projectService.getTimeOnce();

        const updatedTime = time.subtract(this.timeStepDuration().durationAmount, this.timeStepDuration().durationUnit);
        void this.projectService.setTime(updatedTime);
    }

    /** Opens the time configuration, or closes it if it is open, like the buttons of the navigation */
    toggleTimeConfig(): void {
        this.layoutService.setPanel(this.isTimeConfigOpen() ? undefined : {component: TimeConfigComponent});
    }
}
