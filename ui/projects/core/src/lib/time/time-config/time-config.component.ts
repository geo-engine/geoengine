import {AfterViewInit, ChangeDetectionStrategy, ChangeDetectorRef, Component, effect, inject, untracked} from '@angular/core';
import {FormControl, FormGroup, NonNullableFormBuilder, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatOption} from '@angular/material/autocomplete';
import {MatButton} from '@angular/material/button';
import {MatCard, MatCardHeader, MatCardTitle, MatCardSubtitle, MatCardContent, MatCardActions} from '@angular/material/card';
import {MatFormField} from '@angular/material/input';
import {MatSelect} from '@angular/material/select';
import moment from 'moment';
import {Time, TimeInterval, TimeStepDuration, CommonModule} from '@geoengine/common';
import {CoreConfig} from '../../config.service';
import {PanelHeaderComponent} from '../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../project/project.service';

export interface TimeConfigForm {
    timeInterval: FormControl<TimeInterval>;
}

@Component({
    selector: 'geoengine-time-config',
    templateUrl: './time-config.component.html',
    styleUrls: ['./time-config.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        PanelHeaderComponent,
        MatCard,
        MatCardHeader,
        MatCardTitle,
        MatCardSubtitle,
        MatCardContent,
        FormsModule,
        ReactiveFormsModule,
        CommonModule,
        MatCardActions,
        MatButton,
        MatFormField,
        MatSelect,
        MatOption,
    ],
})
export class TimeConfigComponent implements AfterViewInit {
    private projectService = inject(ProjectService);
    private changeDetectorRef = inject(ChangeDetectorRef);
    private formBuilder = inject(NonNullableFormBuilder);
    config = inject(CoreConfig);

    form: FormGroup<TimeConfigForm>;

    readonly timeStepDuration = this.projectService.timeStepDuration;
    timeStepDurations: Array<TimeStepDuration> = [
        {durationAmount: 1, durationUnit: 'minute'},
        {durationAmount: 15, durationUnit: 'minutes'},
        {durationAmount: 1, durationUnit: 'hour'},
        {durationAmount: 1, durationUnit: 'day'},
        {durationAmount: 1, durationUnit: 'month'},
        {durationAmount: 6, durationUnit: 'months'},
        {durationAmount: 1, durationUnit: 'year'},
    ];

    protected time: Time;

    constructor() {
        // initialize with the current time to have a defined value
        this.time = new Time(moment.utc(), moment.utc());

        this.form = this.formBuilder.group({
            timeInterval: [{start: this.time.start, timeAsPoint: true, end: this.time.end}, [Validators.required]],
        });

        effect(() => {
            const time = this.projectService.time();
            if (!time) return;
            untracked(() => {
                this.time = time.clone();
                this.reset();
            });
        });
    }

    timeStepComparator(option: TimeStepDuration, selectedElement: TimeStepDuration): boolean {
        const equalAmount = option.durationAmount === selectedElement.durationAmount;
        const equalUnit = option.durationUnit === selectedElement.durationUnit;
        return equalAmount && equalUnit;
    }

    ngAfterViewInit(): void {
        setTimeout(() => this.changeDetectorRef.markForCheck());
    }

    async applyTime(): Promise<void> {
        if (!this.form.valid) {
            return;
        }

        const time = this.formToTime();

        await this.updateTime(time);
    }

    reset(): void {
        const reset = this.time.clone();

        this.form.controls['timeInterval'].setValue({
            start: reset.start,
            end: reset.end,
            timeAsPoint: reset.start.isSame(reset.end),
        });
    }

    isNotResettable(): boolean {
        return this.formToTime().isSame(this.time);
    }

    async updateTimeStepDuration(timeStep: TimeStepDuration): Promise<void> {
        await this.projectService.setTimeStepDuration(timeStep);
    }

    protected formToTime(): Time {
        const timeInterval = this.form.get('timeInterval')!.value;

        const start = timeInterval.start;
        const timeAsPoint = timeInterval.timeAsPoint;
        let end = timeInterval.end;

        if (timeAsPoint) {
            end = start;
        }

        return new Time(start, end);
    }

    protected async updateTime(time: Time): Promise<void> {
        if (!time.isValid) {
            return;
        }
        await this.projectService.setTime(time);
    }
}
