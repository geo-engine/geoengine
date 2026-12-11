import {Component, ChangeDetectionStrategy, DestroyRef, forwardRef, inject, input} from '@angular/core';
import {ControlValueAccessor, NG_VALUE_ACCESSOR, FormsModule} from '@angular/forms';
import {MatFormField, MatInput} from '@angular/material/input';
import {ColorPickerDirective} from 'ngx-color-picker';
import {CommonConfig} from '../../config.service';
import {
    FxLayoutDirective,
    FxLayoutAlignDirective,
    FxLayoutGapDirective,
    FxFlexDirective,
} from '../../util/directives/flexbox-legacy.directive';
import {Color, stringToRgbaStruct, TRANSPARENT} from '../color';
import {ColorBreakpoint} from '../color-breakpoint.model';

@Component({
    selector: 'geoengine-color-breakpoint',
    templateUrl: './color-breakpoint-input.component.html',
    styleUrls: ['./color-breakpoint-input.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    providers: [{provide: NG_VALUE_ACCESSOR, useExisting: forwardRef(() => ColorBreakpointInputComponent), multi: true}],
    imports: [
        FxLayoutDirective,
        FxLayoutAlignDirective,
        FxLayoutGapDirective,
        MatFormField,
        FxFlexDirective,
        MatInput,
        FormsModule,
        ColorPickerDirective,
    ],
})
export class ColorBreakpointInputComponent implements ControlValueAccessor {
    private readonly config = inject(CommonConfig);

    readonly readonlyAttribute = input(false);
    readonly readonlyColor = input(false);
    readonly attributePlaceholder = input('attribute');
    readonly colorPlaceholder = input('color');

    private input: ColorBreakpoint = new ColorBreakpoint(0, TRANSPARENT);
    /** Defers emitting values while the user is typing */
    private changeTimeout?: ReturnType<typeof setTimeout>;

    constructor() {
        inject(DestroyRef).onDestroy(() => clearTimeout(this.changeTimeout));
    }

    onTouched = (): void => {
        // do nothing
    };
    onChange = (_: ColorBreakpoint): void => {
        // do nothing
    };

    get colorBreakpoint(): ColorBreakpoint {
        return this.input;
    }

    // set accessor including call the onchange callback
    set colorBreakpoint(breakpoint: ColorBreakpoint) {
        if (this.input && breakpoint.equals(this.input)) {
            return;
        }

        this.input = breakpoint;
    }

    updateValue(value?: number): void {
        if (value === undefined || value === null || value === this.colorBreakpoint.value) {
            return;
        }

        this.colorBreakpoint.setValue(value);
    }

    updateColor(value: string): void {
        if (!value) {
            return;
        }

        let color: Color;
        try {
            color = Color.fromRgbaLike(stringToRgbaStruct(value));
        } catch (_error) {
            return;
        }

        this.input.setColor(color);

        this.propagateChange();
    }

    // Set touched on blur
    onBlur(): void {
        this.onTouched();
    }

    writeValue(colorBreakpoint: ColorBreakpoint | null): void {
        if (!colorBreakpoint || colorBreakpoint.equals(this.colorBreakpoint)) {
            return;
        }

        this.colorBreakpoint = colorBreakpoint.clone();
    }

    registerOnChange(fn: (_: ColorBreakpoint) => void): void {
        this.onChange = fn;
    }

    registerOnTouched(fn: () => void): void {
        this.onTouched = fn;
    }

    propagateChange(): void {
        if (this.colorBreakpoint) {
            const colorBreakpoint = this.colorBreakpoint;
            clearTimeout(this.changeTimeout);
            this.changeTimeout = setTimeout(() => this.onChange(colorBreakpoint.clone()), this.config.DELAYS.DEBOUNCE);
        }
    }
}
