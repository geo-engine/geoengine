import {Component, ChangeDetectionStrategy, computed, input, model, output} from '@angular/core';
import {FormsModule} from '@angular/forms';
import {FormValueControl} from '@angular/forms/signals';
import {MatFormField, MatLabel, MatInput} from '@angular/material/input';
import {Moment, unitOfTime} from 'moment';
import {
    FxLayoutDirective,
    FxLayoutGapDirective,
    FxLayoutAlignDirective,
    FxFlexDirective,
} from '../../util/directives/flexbox-legacy.directive';

/**
 * An input for a point in time, for a field of a signal form.
 *
 * It never changes the time of its value in place, but sets a changed copy.
 */
@Component({
    selector: 'geoengine-time-input',
    templateUrl: './time-input.component.html',
    styleUrls: ['./time-input.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        FxLayoutDirective,
        FxLayoutGapDirective,
        FxLayoutAlignDirective,
        MatFormField,
        FxFlexDirective,
        MatLabel,
        MatInput,
        FormsModule,
    ],
})
export class TimeInputComponent implements FormValueControl<Moment> {
    readonly value = model.required<Moment>();

    /** Whether the field of the form is disabled */
    readonly disabled = input(false);

    /** Disables the input independently of its field, e.g., the end of a time interval that is a point in time */
    readonly isDisabled = input(false);

    readonly touch = output<void>();

    protected readonly isInputDisabled = computed(() => this.disabled() || this.isDisabled());

    update(timeUnit: unitOfTime.Base, value?: number): void {
        if (typeof value !== 'number') return;
        if (this.value().get(timeUnit) === value) return;

        this.value.set(this.value().clone().set(timeUnit, value));
    }

    updateDate(value?: number): void {
        if (typeof value !== 'number') return;
        if (this.value().date() === value) return;

        this.value.set(this.value().clone().date(value));
    }
}
