import {ChangeDetectionStrategy, Component, DestroyRef, computed, inject, input, linkedSignal, output, untracked} from '@angular/core';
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

/** How many more powers of ten `parameterStep` tries to put both ends of a range on the positions of a slider */
const MAX_STEP_REFINEMENTS = 4;

/**
 * The step of a number control: 1 for integers, and for numbers a power of ten that divides the range into about a
 * hundred steps, e.g. 0.01 for a range from 0 to 1. The step gets finer until the minimum and the maximum are multiples
 * of it, so both are positions of a slider, e.g. 0.01 instead of 0.1 for a range from 0.35 to 10.
 */
export function parameterStep(parameter: ProcessingGraphParameter): number | undefined {
    if (parameter.type === 'integer') return 1;
    if (parameter.type !== 'number') return undefined;
    const {minimum, maximum} = parameter;
    if (!isFiniteNumber(minimum) || !isFiniteNumber(maximum) || maximum <= minimum) {
        return undefined;
    }
    const exponent = Math.floor(Math.log10((maximum - minimum) / 100));
    for (let refinement = 0; refinement <= MAX_STEP_REFINEMENTS; refinement++) {
        const step = Math.pow(10, exponent - refinement);
        if (isMultipleOf(minimum, step) && isMultipleOf(maximum, step)) return step;
    }
    return Math.pow(10, exponent);
}

/**
 * The position of a slider that is closest to a value: the positions are the minimum plus a multiple of the step, and
 * the maximum, rounded to the decimals of the minimum and the step, e.g. 0.35 and not 0.3 for a slider from 0.35 in steps
 * of 0.1, and 1.05 instead of 1.0500000000000003. An integer slider has the integers of its range as positions.
 */
export function sliderPosition(value: number, parameter: ProcessingGraphParameter): number {
    const step = parameterStep(parameter);
    let minimum = parameter.minimum;
    let maximum = parameter.maximum;
    if (!step || !isFiniteNumber(minimum) || !isFiniteNumber(maximum) || !Number.isFinite(value)) return value;
    if (parameter.type === 'integer') {
        minimum = Math.ceil(minimum);
        maximum = Math.floor(maximum);
    }
    if (value >= maximum) return maximum;
    if (value <= minimum) return minimum;

    const decimals = Math.min(Math.max(decimalsOf(minimum), decimalsOf(step)), 100);
    const position = Number((minimum + Math.round((value - minimum) / step) * step).toFixed(decimals));
    // the maximum is a position even if it is no multiple of the step from the minimum
    if (position > maximum || maximum - value < Math.abs(value - position)) return maximum;
    return Math.max(position, minimum);
}

/** Whether a number is a multiple of a step, apart from the error of floating point numbers */
function isMultipleOf(value: number, step: number): boolean {
    const quotient = value / step;
    return Math.abs(quotient - Math.round(quotient)) < 1e-9;
}

/** The decimals a number needs, e.g. 2 for 0.35 and 0 for 1250 */
function decimalsOf(value: number): number {
    let decimals = 0;
    while (decimals < 20 && !isMultipleOf(value, Math.pow(10, -decimals))) decimals++;
    return decimals;
}

function isFiniteNumber(value: number | null | undefined): value is number {
    return typeof value === 'number' && Number.isFinite(value);
}

/** Numbers the instances of the component, for ids that are unique in the document */
let nextInstance = 0;

/**
 * Renders one control per parameter of a processing graph, by its type and constraints: a slider for a number with a
 * minimum and a maximum, a number field otherwise, a select for an `enum`, a slide toggle for a boolean and a text field
 * for a string. Each one can be reset to its default.
 *
 * It emits the bindings after the input has rested for `debounceMs`, without the values that equal the defaults, and
 * only valid values: an invalid input shows its error and keeps the last valid value of its parameter. A text field
 * commits its text only when it loses the focus or on Enter, since every text that is typed on the way would be a new
 * graph, e.g. an expression that is not complete yet.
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

    /**
     * The names of the parameters whose values changed since the last emit. New bindings do not replace their values, since
     * they can be the late echo of an earlier emit, e.g. while a project is saved.
     */
    private readonly unsent = new Set<string>();

    /** The prefix of the ids of this instance, since a page can show the parameters of several graphs */
    protected readonly idPrefix = `geoengine-parameters-${nextInstance++}`;

    /**
     * The values the controls show. New bindings or defaults replace them, apart from those of parameters with a change
     * that is not emitted yet or that are edited, i.e. whose field holds a text as typed or an invalid one.
     */
    private readonly values = linkedSignal<{defaults: Bindings; bindings: Bindings}, Record<string, ProcessingGraphParameterValue>>({
        source: () => ({defaults: this.defaults(), bindings: this.bindings()}),
        computation: ({defaults, bindings}, previous) => {
            const values: Record<string, ProcessingGraphParameterValue> = {...defaults, ...bindings};
            if (!previous) return values;
            const edited = new Set([
                ...this.unsent,
                ...Object.keys(untracked(this.typedTexts)),
                ...Object.keys(untracked(this.invalidTexts)),
            ]);
            for (const name of edited) {
                if (name in previous.value) values[name] = previous.value[name];
                else delete values[name];
            }
            return values;
        },
    });
    /**
     * The texts of the fields as typed, by parameter name, until the field loses the focus. A field shows them instead of
     * the text of its value, so the text is not set anew while it is typed, e.g. `1e2` would become `100`.
     */
    private readonly typedTexts = linkedSignal<Record<string, string>>(() => {
        this.parameters();
        return {};
    });
    /** The text of fields that is not valid, by parameter name; it stays while its field is edited */
    private readonly invalidTexts = linkedSignal<Record<string, {text: string; error: string}>>(() => {
        this.parameters();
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
                isDefault:
                    value === defaultValue &&
                    !invalid[parameter.name] &&
                    (kind !== 'text' || typed[parameter.name] === undefined || typed[parameter.name] === value),
                error: invalid[parameter.name]?.error,
                // the integers of the range, also of one whose ends are no integers
                min:
                    isFiniteNumber(parameter.minimum) && parameter.type === 'integer'
                        ? Math.ceil(parameter.minimum)
                        : (parameter.minimum ?? undefined),
                max:
                    isFiniteNumber(parameter.maximum) && parameter.type === 'integer'
                        ? Math.floor(parameter.maximum)
                        : (parameter.maximum ?? undefined),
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

    /** Sets a value of a slider, at its closest position */
    protected setSliderValue(parameter: ProcessingGraphParameter, value: number): void {
        this.setValue(parameter, sliderPosition(value, parameter));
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
        const field = event.target as HTMLInputElement;
        // the value of a number field is empty while its text is no number yet, e.g. `-` or `1e`, which stays as typed
        if (field.validity.badInput) {
            const text = this.controls().find((control) => control.parameter.name === parameter.name)?.text ?? '';
            this.setInvalid(parameter.name, text, 'Enter a number');
            return;
        }
        this.typedTexts.update((typed) => ({...typed, [parameter.name]: field.value}));
        if (parameterControlKind(parameter) === 'text') {
            // a text is committed on blur or Enter, but its error shows while it is typed
            const error = bindingError(parameter, field.value);
            if (error) this.setInvalid(parameter.name, field.value, error);
            else this.clearInvalid(parameter.name);
            return;
        }
        this.setText(parameter, field.value);
    }

    /**
     * Shows the text of the value in a field again, once it is no longer typed in. A text field commits its text, and
     * the bindings are emitted at once.
     */
    protected endTyping(parameter: ProcessingGraphParameter): void {
        const typed = this.typedTexts()[parameter.name];
        this.forgetTyped(parameter.name);
        if (typed === undefined || parameterControlKind(parameter) !== 'text') return;
        if (bindingError(parameter, typed)) return;
        this.setValid(parameter.name, typed);
        this.emitNow();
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
        this.unsent.add(name);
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
        this.unsent.clear();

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
