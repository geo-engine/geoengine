import {ChangeDetectionStrategy, Component, effect, forwardRef, input, signal, untracked} from '@angular/core';
import {
    AbstractControl,
    ControlValueAccessor,
    FormControl,
    NG_VALIDATORS,
    NG_VALUE_ACCESSOR,
    ValidationErrors,
    Validator,
} from '@angular/forms';
import {form, FormField, validate} from '@angular/forms/signals';
import {MatSlideToggle} from '@angular/material/slide-toggle';
import moment, {Moment} from 'moment';
import {FxLayoutDirective, FxLayoutAlignDirective} from '../../util/directives/flexbox-legacy.directive';
import {TimeInputComponent} from '../time-input/time-input.component';
import {TimeStepDuration} from '../time.model';

export interface TimeIntervalForm {
    start: FormControl<Moment>;
    timeAsPoint: FormControl<boolean>;
    end: FormControl<Moment>;
}

export interface TimeInterval {
    start: Moment;
    timeAsPoint: boolean;
    end: Moment;
}

@Component({
    selector: 'geoengine-time-interval-input',
    templateUrl: './time-interval-input.component.html',
    styleUrls: ['./time-interval-input.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    providers: [
        {provide: NG_VALUE_ACCESSOR, useExisting: forwardRef(() => TimeIntervalInputComponent), multi: true},
        {
            provide: NG_VALIDATORS,
            multi: true,
            useExisting: TimeIntervalInputComponent,
        },
    ],
    imports: [FormField, TimeInputComponent, FxLayoutDirective, FxLayoutAlignDirective, MatSlideToggle],
})
export class TimeIntervalInputComponent implements ControlValueAccessor, Validator {
    readonly allowRanges = input(true);

    // initialize with the current time to have a defined value
    readonly model = signal<TimeInterval>({start: moment.utc(), timeAsPoint: true, end: moment.utc()});
    readonly form = form(this.model, (path) => {
        validate(path.end, (ctx) => {
            const {start, end, timeAsPoint} = ctx.valueOf(path);
            return start && end && (timeAsPoint || start.isSameOrBefore(end))
                ? null
                : {kind: 'startAfterEnd', message: 'Start must be before End.'};
        });
    });

    onTouched?: () => void;
    // a signal, so that the effect emits changes once the callback is registered
    private readonly onChange = signal<((_: TimeInterval) => void) | undefined>(undefined);
    /** The value that was written or emitted last, which must not be emitted again; the initial one is no change of the user */
    private lastValue: TimeInterval = this.model();

    constructor() {
        effect(() => {
            const value = this.model();
            const onChange = this.onChange();
            if (!onChange || value === this.lastValue) {
                return;
            }
            this.lastValue = value;
            untracked(() => onChange(value));
        });
    }

    timeStepComparator(option: TimeStepDuration, selectedElement: TimeStepDuration): boolean {
        const equalAmount = option.durationAmount === selectedElement.durationAmount;
        const equalUnit = option.durationUnit === selectedElement.durationUnit;
        return equalAmount && equalUnit;
    }

    // Set touched on blur
    onBlur(): void {
        if (this.onTouched) {
            this.onTouched();
        }
    }

    writeValue(value: TimeInterval | null): void {
        if (value) {
            this.lastValue = value;
            this.model.set(value);
        }
    }

    registerOnChange(onChange: (_: TimeInterval) => void): void {
        this.onChange.set(onChange);
    }

    registerOnTouched(fn: () => void): void {
        this.onTouched = fn;
    }

    validate(_control: AbstractControl): ValidationErrors | null {
        return this.form().invalid() ? {valid: false} : null;
    }
}
