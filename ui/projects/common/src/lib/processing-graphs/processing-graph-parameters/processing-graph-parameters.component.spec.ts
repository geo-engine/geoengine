import {ComponentFixture, TestBed} from '@angular/core/testing';
import {MatSelect, MatSelectChange} from '@angular/material/select';
import {MatSlideToggle, MatSlideToggleChange} from '@angular/material/slide-toggle';
import {MatSliderThumb} from '@angular/material/slider';
import {By} from '@angular/platform-browser';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {ProcessingGraphParameter} from '@geoengine/api-client';
import {Bindings} from '../bindings';
import {
    ProcessingGraphParametersComponent,
    parameterControlKind,
    parameterStep,
    sliderPosition,
} from './processing-graph-parameters.component';

const SLIDER: ProcessingGraphParameter = {
    name: 'cloud',
    type: 'integer',
    targets: ['/operator/params/a'],
    minimum: 0,
    maximum: 100,
    title: 'Maximum cloud cover',
    description: 'In percent',
};
const NUMBER: ProcessingGraphParameter = {name: 'factor', type: 'number', targets: ['/operator/params/b'], minimum: 0};
const SELECT: ProcessingGraphParameter = {name: 'band', type: 'string', targets: ['/operator/params/c'], _enum: ['red', 'green']};
const TOGGLE: ProcessingGraphParameter = {name: 'mask', type: 'boolean', targets: ['/operator/params/d']};
const TEXT: ProcessingGraphParameter = {name: 'expression', type: 'string', targets: ['/operator/params/e']};

const PARAMETERS = [SLIDER, NUMBER, SELECT, TOGGLE, TEXT];
const DEFAULTS: Bindings = {cloud: 50, factor: 1, band: 'red', mask: false, expression: 'A'};

describe('parameter controls', () => {
    it('chooses the control by type and constraints', () => {
        expect(parameterControlKind(SLIDER)).toBe('slider');
        expect(parameterControlKind({...SLIDER, type: 'number'})).toBe('slider');
        expect(parameterControlKind(NUMBER)).toBe('number');
        expect(parameterControlKind({...SLIDER, maximum: null})).toBe('number');
        expect(parameterControlKind(SELECT)).toBe('select');
        expect(parameterControlKind({...SLIDER, _enum: [1, 2]})).toBe('select');
        expect(parameterControlKind(TOGGLE)).toBe('toggle');
        expect(parameterControlKind(TEXT)).toBe('text');
    });

    it('steps integers by one and numbers by a hundredth of their range', () => {
        expect(parameterStep(SLIDER)).toBe(1);
        expect(parameterStep({...SLIDER, type: 'number', maximum: 1})).toBe(0.01);
        expect(parameterStep({...SLIDER, type: 'number', maximum: 100})).toBe(1);
        expect(parameterStep(NUMBER)).toBeUndefined();
        expect(parameterStep(TEXT)).toBeUndefined();
    });

    it('makes the minimum and the maximum of a number slider positions of its steps', () => {
        expect(parameterStep({...SLIDER, type: 'number', minimum: 0.35, maximum: 10})).toBe(0.01);
        expect(parameterStep({...SLIDER, type: 'number', minimum: 0.25, maximum: 100})).toBe(0.01);
        // no power of ten fits, so it stays at about a hundredth of the range
        expect(parameterStep({...SLIDER, type: 'number', minimum: 1 / 3, maximum: 100})).toBe(0.1);
    });

    it('snaps a value to the closest position of a slider, from its minimum', () => {
        const fromPoint35 = {...SLIDER, type: 'number', minimum: 0.35, maximum: 100} as const;
        expect(sliderPosition(0.35, fromPoint35)).toBe(0.35);
        expect(sliderPosition(0.3, fromPoint35)).toBe(0.35);
        expect(sliderPosition(1.0500000000000003, fromPoint35)).toBe(1.05);
        expect(sliderPosition(100, fromPoint35)).toBe(100);
        expect(sliderPosition(120, fromPoint35)).toBe(100);

        // a minimum that is no multiple of the step: the positions are 1/3 + k/10, and the maximum
        const fromThird = {...SLIDER, type: 'number', minimum: 1 / 3, maximum: 100} as const;
        expect(sliderPosition(1 / 3, fromThird)).toBeCloseTo(1 / 3, 12);
        expect(sliderPosition(2.4, fromThird)).toBeCloseTo(2.4 + 1 / 30, 12);
        expect(sliderPosition(99.99, fromThird)).toBe(100);
        expect(sliderPosition(100, fromThird)).toBe(100);

        expect(sliderPosition(0.30000000000000004, {...SLIDER, type: 'number', maximum: 1})).toBe(0.3);
        expect(sliderPosition(12.6, SLIDER)).toBe(13);
        expect(sliderPosition(0.2, {...SLIDER, minimum: 0.5, maximum: 9.5})).toBe(1);
        expect(sliderPosition(9.4, {...SLIDER, minimum: 0.5, maximum: 9.5})).toBe(9);
        expect(sliderPosition(5, NUMBER)).toBe(5);
    });
});

describe('ProcessingGraphParametersComponent', () => {
    let fixture: ComponentFixture<ProcessingGraphParametersComponent>;
    let emitted: Array<Bindings>;

    beforeEach(async () => {
        vi.useFakeTimers();
        await TestBed.configureTestingModule({imports: [ProcessingGraphParametersComponent]}).compileComponents();
        fixture = TestBed.createComponent(ProcessingGraphParametersComponent);
        fixture.componentRef.setInput('parameters', PARAMETERS);
        fixture.componentRef.setInput('defaults', DEFAULTS);
        fixture.componentRef.setInput('debounceMs', 300);
        emitted = [];
        fixture.componentInstance.bindingsChange.subscribe((bindings) => emitted.push(bindings));
        fixture.detectChanges();
    });

    afterEach(() => {
        fixture.destroy();
        vi.useRealTimers();
    });

    function parameterElement(name: string): HTMLElement {
        return (fixture.nativeElement as HTMLElement).querySelector(`[data-parameter="${name}"]`)!;
    }

    function typeInto(name: string, text: string): void {
        const input = parameterElement(name).querySelector('input')!;
        input.value = text;
        input.dispatchEvent(new Event('input'));
        fixture.detectChanges();
    }

    function commit(name: string, how: 'blur' | 'enter'): void {
        const input = parameterElement(name).querySelector('input')!;
        input.dispatchEvent(how === 'blur' ? new Event('blur') : new KeyboardEvent('keydown', {key: 'Enter'}));
        fixture.detectChanges();
    }

    function resetButton(name: string): HTMLButtonElement {
        return parameterElement(name).querySelector('button.reset')!;
    }

    it('renders one control per parameter by its type, labelled by title or name', () => {
        const kinds = PARAMETERS.map((parameter) => parameterElement(parameter.name).getAttribute('data-kind'));
        expect(kinds).toEqual(['slider', 'number', 'select', 'toggle', 'text']);

        expect(parameterElement('cloud').textContent).toContain('Maximum cloud cover');
        expect(parameterElement('cloud').textContent).toContain('In percent');
        expect(parameterElement('cloud').textContent).toContain('50');
        expect(parameterElement('factor').textContent).toContain('factor');
        expect(resetButton('cloud').getAttribute('aria-label')).toBe('Reset Maximum cloud cover to its default');
    });

    it('shows the bindings instead of the defaults', () => {
        fixture.componentRef.setInput('bindings', {cloud: 20, expression: 'B'});
        fixture.detectChanges();

        expect(parameterElement('cloud').querySelector('.slider-value')?.textContent).toBe('20');
        expect(parameterElement('expression').querySelector('input')!.value).toBe('B');
        expect(resetButton('cloud').disabled).toBe(false);
        expect(resetButton('factor').disabled).toBe(true);
    });

    it('emits a slider value once the input has rested', () => {
        const thumb = fixture.debugElement.query(By.directive(MatSliderThumb)).injector.get(MatSliderThumb);
        thumb.valueChange.emit(10);
        vi.advanceTimersByTime(100);
        thumb.valueChange.emit(20);
        vi.advanceTimersByTime(299);
        expect(emitted).toEqual([]);

        vi.advanceTimersByTime(1);
        expect(emitted).toEqual([{cloud: 20}]);
    });

    it('emits the value of a slider in steps of a number, without the error of floating point sums', () => {
        fixture.componentRef.setInput('parameters', [{...SLIDER, type: 'number', maximum: 1}]);
        fixture.detectChanges();
        const thumb = fixture.debugElement.query(By.directive(MatSliderThumb)).injector.get(MatSliderThumb);
        thumb.valueChange.emit(0.1 + 0.2);
        vi.advanceTimersByTime(300);

        expect(emitted).toEqual([{cloud: 0.3}]);
        expect(parameterElement('cloud').querySelector('.slider-value')?.textContent).toBe('0.3');
    });

    it('emits the minimum of a slider whose minimum is no multiple of a power of ten above its step', () => {
        fixture.componentRef.setInput('parameters', [{...SLIDER, type: 'number', minimum: 0.35}]);
        fixture.componentRef.setInput('defaults', {cloud: 50});
        fixture.detectChanges();
        const thumb = fixture.debugElement.query(By.directive(MatSliderThumb)).injector.get(MatSliderThumb);
        thumb.valueChange.emit(0.35);
        vi.advanceTimersByTime(300);

        expect(emitted).toEqual([{cloud: 0.35}]);
        expect(parameterElement('cloud').querySelector('.error')).toBeNull();
    });

    it('emits typed numbers, selections, toggles and texts', () => {
        typeInto('factor', '2.5');
        (fixture.debugElement.query(By.directive(MatSelect)).componentInstance as MatSelect).selectionChange.emit({
            value: 'green',
        } as MatSelectChange);
        (fixture.debugElement.query(By.directive(MatSlideToggle)).componentInstance as MatSlideToggle).change.emit({
            checked: true,
        } as MatSlideToggleChange);
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{factor: 2.5, band: 'green', mask: true}]);

        typeInto('expression', 'A + 1');
        commit('expression', 'enter');
        expect(emitted).toEqual([
            {factor: 2.5, band: 'green', mask: true},
            {factor: 2.5, band: 'green', mask: true, expression: 'A + 1'},
        ]);
    });

    it('commits a text on blur or Enter, not while it is typed', () => {
        typeInto('expression', 'A +');
        vi.advanceTimersByTime(1000);
        expect(emitted).toEqual([]);
        expect(resetButton('expression').disabled).toBe(false);

        typeInto('expression', 'A + 2');
        commit('expression', 'blur');
        expect(emitted).toEqual([{expression: 'A + 2'}]);
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{expression: 'A + 2'}]);
    });

    it('commits a pending text together with the other changes, and shows the error of a text while it is typed', () => {
        typeInto('factor', '2');
        typeInto('expression', 'x'.repeat(4097));
        expect(parameterElement('expression').textContent).toContain('Must be at most 4096 bytes long');
        commit('expression', 'enter');
        expect(emitted).toEqual([]);

        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{factor: 2}]);
    });

    it('leaves out values that equal the defaults', () => {
        fixture.componentRef.setInput('bindings', {factor: 3});
        fixture.detectChanges();

        typeInto('factor', '1');
        vi.advanceTimersByTime(300);

        expect(emitted).toEqual([{}]);
    });

    it('validates the range and keeps the binding before an invalid input', () => {
        typeInto('factor', '-1');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([]);
        expect(parameterElement('factor').textContent).toContain('Must be at least 0');

        typeInto('factor', '');
        expect(parameterElement('factor').textContent).toContain('Enter a number');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([]);

        typeInto('factor', '4');
        expect(parameterElement('factor').textContent).not.toContain('Must be');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{factor: 4}]);
    });

    it('still emits the change of another field after an invalid input', () => {
        (fixture.debugElement.query(By.directive(MatSelect)).componentInstance as MatSelect).selectionChange.emit({
            value: 'green',
        } as MatSelectChange);
        vi.advanceTimersByTime(100);
        typeInto('factor', '-1');
        vi.advanceTimersByTime(300);

        expect(emitted).toEqual([{band: 'green'}]);
        expect(parameterElement('factor').textContent).toContain('Must be at least 0');
    });

    it('keeps the text of a number field as typed until it loses the focus', () => {
        typeInto('factor', '1e2');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{factor: 100}]);
        fixture.componentRef.setInput('bindings', {factor: 100});
        fixture.detectChanges();
        const input = parameterElement('factor').querySelector('input')!;
        expect(input.value).toBe('1e2');

        input.dispatchEvent(new Event('blur'));
        fixture.detectChanges();
        expect(input.value).toBe('100');
    });

    it('keeps a text that is no number yet, e.g. `5e`, whose value is empty', () => {
        typeInto('factor', '5');
        const input = parameterElement('factor').querySelector('input')!;
        // what a browser does for `5e`: the value is empty, but the field shows the text, which must not be set anew
        const setValue = vi.fn();
        Object.defineProperty(input, 'validity', {value: {badInput: true}});
        Object.defineProperty(input, 'value', {get: () => '', set: setValue});
        input.dispatchEvent(new Event('input'));
        fixture.detectChanges();

        expect(setValue).not.toHaveBeenCalled();
        expect(parameterElement('factor').textContent).toContain('Enter a number');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{factor: 5}]);
    });

    it('validates integers', () => {
        fixture.componentRef.setInput('parameters', [{...NUMBER, type: 'integer', minimum: null, maximum: 10}]);
        fixture.detectChanges();

        typeInto('factor', '1.5');
        expect(parameterElement('factor').textContent).toContain('Must be a whole number');
        typeInto('factor', '11');
        expect(parameterElement('factor').textContent).toContain('Must be at most 10');
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([]);
    });

    it('resets a parameter to its default at once', () => {
        fixture.componentRef.setInput('bindings', {cloud: 20, factor: 3});
        fixture.detectChanges();

        resetButton('cloud').click();
        fixture.detectChanges();

        expect(emitted).toEqual([{factor: 3}]);
        expect(parameterElement('cloud').querySelector('.slider-value')?.textContent).toBe('50');
    });

    it('resets all parameters, also an invalid input', () => {
        fixture.componentRef.setInput('bindings', {cloud: 20});
        fixture.detectChanges();
        typeInto('factor', '-5');

        (fixture.nativeElement as HTMLElement).querySelector<HTMLButtonElement>('button.reset-all')?.click();
        fixture.detectChanges();

        expect(emitted).toEqual([{}]);
        expect(parameterElement('factor').querySelector('input')!.value).toBe('1');
        expect(parameterElement('factor').textContent).not.toContain('Must be');
    });

    it('keeps the edits that are not emitted yet when the echo of an earlier emit arrives', () => {
        const thumb = fixture.debugElement.query(By.directive(MatSliderThumb)).injector.get(MatSliderThumb);
        thumb.valueChange.emit(20);
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{cloud: 20}]);

        // edits while the bindings are saved
        typeInto('factor', '3');
        typeInto('expression', 'A + 1');
        (fixture.debugElement.query(By.directive(MatSlideToggle)).componentInstance as MatSlideToggle).change.emit({
            checked: true,
        } as MatSlideToggleChange);
        fixture.detectChanges();

        // the late echo of the first emit
        fixture.componentRef.setInput('bindings', {cloud: 20});
        fixture.detectChanges();
        expect(parameterElement('factor').querySelector('input')!.value).toBe('3');
        expect(parameterElement('expression').querySelector('input')!.value).toBe('A + 1');
        expect(resetButton('mask').disabled).toBe(false);

        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([{cloud: 20}, {cloud: 20, factor: 3, mask: true}]);
        commit('expression', 'blur');
        expect(emitted.at(-1)).toEqual({cloud: 20, factor: 3, mask: true, expression: 'A + 1'});
    });

    it('keeps an invalid input when new bindings arrive, and takes the bindings of the others', () => {
        typeInto('factor', '-1');
        fixture.componentRef.setInput('bindings', {cloud: 70, factor: 5});
        fixture.detectChanges();

        expect(parameterElement('factor').textContent).toContain('Must be at least 0');
        expect(parameterElement('cloud').querySelector('.slider-value')?.textContent).toBe('70');
    });

    it('labels a slider with an id that is unique across instances', () => {
        const other = TestBed.createComponent(ProcessingGraphParametersComponent);
        other.componentRef.setInput('parameters', PARAMETERS);
        other.detectChanges();

        const labelId = (root: HTMLElement): string =>
            root.querySelector('[data-parameter="cloud"] input')!.getAttribute('aria-labelledby')!;
        const first = labelId(fixture.nativeElement as HTMLElement);
        const second = labelId(other.nativeElement as HTMLElement);
        expect(first).not.toBe(second);
        expect((fixture.nativeElement as HTMLElement).querySelector(`[id="${first}"]`)?.textContent).toContain('Maximum cloud cover');
        other.destroy();
    });

    it('does not emit after it is destroyed', () => {
        typeInto('factor', '2');
        fixture.destroy();
        vi.advanceTimersByTime(300);
        expect(emitted).toEqual([]);
    });

    it('keeps a required parameter bound at its default', () => {
        fixture.componentRef.setInput('parameters', [{...TEXT, required: true}, NUMBER]);
        fixture.detectChanges();

        typeInto('factor', '2');
        vi.advanceTimersByTime(300);

        expect(emitted).toEqual([{expression: 'A', factor: 2}]);
    });
});
