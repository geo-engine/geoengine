import {ChangeDetectionStrategy, Component, DestroyRef, computed, inject, input, linkedSignal, output} from '@angular/core';
import {MatButtonModule} from '@angular/material/button';
import {MatFormFieldModule} from '@angular/material/form-field';
import {MatIconModule} from '@angular/material/icon';
import {MatInputModule} from '@angular/material/input';
import {MatSelectModule} from '@angular/material/select';
import {MatSlideToggleModule} from '@angular/material/slide-toggle';
import {MatSliderModule} from '@angular/material/slider';
import {MatTooltipModule} from '@angular/material/tooltip';
import {ProcessingGraphParameter, ProcessingGraphParameterValue} from '@geoengine/api-client';
import {Bindings, NO_BINDINGS, bindingError, bindingValueToString, bindingsEqual, bindingsWithoutDefaults} from '../bindings';

/** How a parameter is edited: by its type and constraints */
export type ParameterControlKind = 'slider' | 'number' | 'select' | 'toggle' | 'text';

/** What the template shows for one parameter */
export interface ParameterControl {
    readonly parameter: ProcessingGraphParameter;
    readonly kind: ParameterControlKind;
    readonly label: string;
    readonly description?: string;
    /** The value the control shows: the bound one, the default, or the last valid input */
    readonly value: ProcessingGraphParameterValue | undefined;
    /** The value of a slider */
    readonly numberValue: number;
    /** The text of a number or text field, which can be invalid while it is typed */
    readonly text: string;
    readonly defaultValue: ProcessingGraphParameterValue | undefined;
    readonly isDefault: boolean;
    readonly error?: string;
    readonly min?: number;
    readonly max?: number;
    readonly step?: number;
    readonly options: ReadonlyArray<{value: ProcessingGraphParameterValue; label: string}>;
}

/** The control for a parameter: a slider needs a full range, an `enum` is a choice, everything else follows the type */
export function parameterControlKind(parameter: ProcessingGraphParameter): ParameterControlKind {
    if (parameter._enum && parameter._enum.length > 0) return 'select';
    switch (parameter.type) {
        case 'boolean':
            return 'toggle';
        case 'number':
        case 'integer':
            return isFiniteNumber(parameter.minimum) && isFiniteNumber(parameter.maximum) && parameter.minimum < parameter.maximum
                ? 'slider'
                : 'number';
        case 'string':
            return 'text';
    }
}

/**
 * The step of a number control: 1 for integers, and for numbers a power of ten that divides the range into about a
 * hundred steps, e.g. 0.01 for a range from 0 to 1.
 */
export function parameterStep(parameter: ProcessingGraphParameter): number | undefined {
    if (parameter.type === 'integer') return 1;
    if (parameter.type !== 'number') return undefined;
    if (!isFiniteNumber(parameter.minimum) || !isFiniteNumber(parameter.maximum) || parameter.maximum <= parameter.minimum) {
        return undefined;
    }
    return Math.pow(10, Math.floor(Math.log10((parameter.maximum - parameter.minimum) / 100)));
}

/** A number rounded to the decimals of a step, e.g. 1.05 instead of 1.0500000000000003 of a slider in steps of 0.01 */
export function roundToStep(value: number, step: number | undefined): number {
    if (!step || !Number.isFinite(step) || step <= 0) return value;
    const decimals = Math.max(0, -Math.floor(Math.log10(step)));
    return Number(value.toFixed(Math.min(decimals, 100)));
}

function isFiniteNumber(value: number | null | undefined): value is number {
    return typeof value === 'number' && Number.isFinite(value);
}

/**
 * Renders one control per parameter of a processing graph, by its type and constraints: a slider for a number with a
 * minimum and a maximum, a number field otherwise, a select for an `enum`, a slide toggle for a boolean and a text field
 * for a string. Each one can be reset to its default.
 *
 * It emits the bindings after the input has rested for `debounceMs`, without the values that equal the defaults, and
 * only valid values: an invalid input shows its error and keeps the last valid value of its parameter.
 */
@Component({
    selector: 'geoengine-processing-graph-parameters',
    templateUrl: './processing-graph-parameters.component.html',
    styleUrl: './processing-graph-parameters.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatButtonModule,
        MatFormFieldModule,
        MatIconModule,
        MatInputModule,
        MatSelectModule,
        MatSlideToggleModule,
        MatSliderModule,
        MatTooltipModule,
    ],
})
export class ProcessingGraphParametersComponent {
    /** The declarations of the parameters, in the order of the graph */
    readonly parameters = input.required<ReadonlyArray<ProcessingGraphParameter>>();
    /** The defaults of the parameters, see `parameterDefaults` */
    readonly defaults = input<Bindings>(NO_BINDINGS);
    /** The current bindings, e.g. those of the layer */
    readonly bindings = input<Bindings>(NO_BINDINGS);
    /** How long the input rests before the bindings are emitted, in milliseconds */
    readonly debounceMs = input(300);

    /** The new bindings, without the values that equal the defaults */
    readonly bindingsChange = output<Bindings>();

    /** The values the controls show; a new set of bindings or parameters replaces them */
    private readonly values = linkedSignal<Record<string, ProcessingGraphParameterValue>>(() => ({...this.defaults(), ...this.bindings()}));
    /**
     * The texts of the fields as typed, by parameter name, until the field loses the focus. A field shows them instead of
     * the text of its value, so the text is not set anew while it is typed, e.g. `1e2` would become `100`.
     */
    private readonly typedTexts = linkedSignal<Record<string, string>>(() => {
        this.parameters();
        return {};
    });
    /** The text of fields that is not valid, by parameter name */
    private readonly invalidTexts = linkedSignal<Record<string, {text: string; error: string}>>(() => {
        this.parameters();
        this.bindings();
        return {};
    });

    protected readonly controls = computed<Array<ParameterControl>>(() => {
        const values = this.values();
        const defaults = this.defaults();
        const invalid = this.invalidTexts();
        const typed = this.typedTexts();
        return this.parameters().map((parameter) => {
            const value = values[parameter.name];
            const defaultValue = defaults[parameter.name];
            const kind = parameterControlKind(parameter);
            return {
                parameter,
                kind,
                label: parameter.title?.trim() ? parameter.title : parameter.name,
                description: parameter.description ?? undefined,
                value,
                numberValue: typeof value === 'number' ? value : (parameter.minimum ?? 0),
                text: typed[parameter.name] ?? invalid[parameter.name]?.text ?? (value === undefined ? '' : bindingValueToString(value)),
                defaultValue,
                isDefault: value === defaultValue && !invalid[parameter.name],
                error: invalid[parameter.name]?.error,
                min: parameter.minimum ?? undefined,
                max: parameter.maximum ?? undefined,
                step: parameterStep(parameter),
                options: (parameter._enum ?? []).map((option) => ({value: option, label: bindingValueToString(option)})),
            };
        });
    });

    /** Whether any parameter differs from its default, so there is something to reset */
    protected readonly hasChanges = computed(() => this.controls().some((control) => !control.isDefault));

    private pendingEmit?: ReturnType<typeof setTimeout>;

    constructor() {
        inject(DestroyRef).onDestroy(() => clearTimeout(this.pendingEmit));
    }

    /** Sets a value of a slider, rounded to its step */
    protected setSliderValue(parameter: ProcessingGraphParameter, value: number): void {
        this.setValue(parameter, roundToStep(value, parameterStep(parameter)));
    }

    /** Sets a value of a slider, select or toggle */
    protected setValue(parameter: ProcessingGraphParameter, value: ProcessingGraphParameterValue): void {
        const error = bindingError(parameter, value);
        if (error) {
            this.setInvalid(parameter.name, bindingValueToString(value), error);
            return;
        }
        this.setValid(parameter.name, value);
    }

    /** Sets the text of the input field of an event */
    protected setTextOf(parameter: ProcessingGraphParameter, event: Event): void {
        const input = event.target as HTMLInputElement;
        // the value of a number field is empty while its text is no number yet, e.g. `-` or `1e`, which stays as typed
        if (input.validity.badInput) {
            const text = this.controls().find((control) => control.parameter.name === parameter.name)?.text ?? '';
            this.setInvalid(parameter.name, text, 'Enter a number');
            return;
        }
        this.typedTexts.update((typed) => ({...typed, [parameter.name]: input.value}));
        this.setText(parameter, input.value);
    }

    /** Shows the text of the value in a field again, once it is no longer typed in */
    protected endTyping(parameter: ProcessingGraphParameter): void {
        this.forgetTyped(parameter.name);
    }

    /** Sets the text of a number or text field, which is parsed by the type of the parameter */
    protected setText(parameter: ProcessingGraphParameter, text: string): void {
        if (parameter.type === 'number' || parameter.type === 'integer') {
            if (text.trim() === '') {
                this.setInvalid(parameter.name, text, 'Enter a number');
                return;
            }
            const error = bindingError(parameter, Number(text));
            if (error) {
                this.setInvalid(parameter.name, text, error);
                return;
            }
            this.setValid(parameter.name, Number(text));
            return;
        }
        this.setValue(parameter, text);
    }

    /** Resets a parameter to its default, at once */
    protected reset(parameter: ProcessingGraphParameter): void {
        const defaultValue = this.defaults()[parameter.name];
        this.clearInvalid(parameter.name);
        this.forgetTyped(parameter.name);
        this.values.update((values) => {
            const next = {...values};
            if (defaultValue === undefined) delete next[parameter.name];
            else next[parameter.name] = defaultValue;
            return next;
        });
        this.emitNow();
    }

    /** Resets all parameters to their defaults, at once */
    resetAll(): void {
        this.invalidTexts.set({});
        this.typedTexts.set({});
        this.values.set({...this.defaults()});
        this.emitNow();
    }

    private setValid(name: string, value: ProcessingGraphParameterValue): void {
        this.clearInvalid(name);
        this.values.update((values) => ({...values, [name]: value}));
        this.scheduleEmit();
    }

    /** An invalid input keeps the last valid value of its parameter, and a pending change of the others still goes out */
    private setInvalid(name: string, text: string, error: string): void {
        this.invalidTexts.update((invalid) => ({...invalid, [name]: {text, error}}));
    }

    private forgetTyped(name: string): void {
        if (!(name in this.typedTexts())) return;
        this.typedTexts.update((typed) => {
            const next = {...typed};
            delete next[name];
            return next;
        });
    }

    private clearInvalid(name: string): void {
        if (!(name in this.invalidTexts())) return;
        this.invalidTexts.update((invalid) => {
            const next = {...invalid};
            delete next[name];
            return next;
        });
    }

    private scheduleEmit(): void {
        clearTimeout(this.pendingEmit);
        this.pendingEmit = setTimeout(() => this.emitNow(), this.debounceMs());
    }

    private emitNow(): void {
        clearTimeout(this.pendingEmit);
        this.pendingEmit = undefined;

        const parameters = this.parameters();
        const values = this.values();
        const declared: Record<string, ProcessingGraphParameterValue> = {};
        for (const parameter of parameters) {
            const value = values[parameter.name];
            if (value !== undefined) declared[parameter.name] = value;
        }
        const bindings = bindingsWithoutDefaults(declared, this.defaults(), parameters);
        if (bindingsEqual(bindings, this.bindings())) return;
        this.bindingsChange.emit(bindings);
    }
}
