import {ChangeDetectionStrategy, Component, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {FormsModule} from '@angular/forms';
import {form, FormField} from '@angular/forms/signals';
import moment, {Moment} from 'moment';
import {describe, expect, it, vi} from 'vitest';
import {TimeInputComponent} from './time-input.component';

@Component({
    selector: 'geoengine-test-host',
    template: '<geoengine-time-input [formField]="form.time" />',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [TimeInputComponent, FormField],
})
class TestHostComponent {
    readonly model = signal<{time: Moment}>({time: moment.utc('2014-04-01T12:30:00Z')});
    readonly form = form(this.model);
}

/** A form of the template-driven forms around the input, e.g. the `<form>` of the download dialog with the forms module imported */
@Component({
    selector: 'geoengine-test-form-host',
    template: '<form><geoengine-time-input [formField]="form.time" /></form>',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [TimeInputComponent, FormField, FormsModule],
})
class TestFormHostComponent {
    readonly model = signal<{time: Moment}>({time: moment.utc('2014-04-01T12:30:00Z')});
    readonly form = form(this.model);
}

describe('TimeInputComponent', () => {
    function render(): {host: TestHostComponent; input: TimeInputComponent; element: HTMLElement} {
        const fixture = TestBed.createComponent(TestHostComponent);
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        const input = fixture.debugElement.children[0].componentInstance as TimeInputComponent;
        return {host: fixture.componentInstance, input, element};
    }

    it('shows the time of a signal form without writing it back', () => {
        const {host, input} = render();
        const time = host.model().time;

        expect(input.value().isSame(time)).toBe(true);
        expect(host.model().time).toBe(time);
    });

    it('reports a changed part of the time as a new value', () => {
        const {host, input} = render();
        const before = host.model().time;

        input.update('year', 2020);

        const after = host.model().time;
        expect(after).not.toBe(before);
        expect(after.toISOString()).toBe('2020-04-01T12:30:00.000Z');
        expect(before.toISOString()).toBe('2014-04-01T12:30:00.000Z');
    });

    it('keeps its fields out of a form around it, so that they do not try to register with it', () => {
        const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);

        const fixture = TestBed.createComponent(TestFormHostComponent);
        fixture.detectChanges();

        expect(warn.mock.calls.flat().join(' ')).not.toContain('NG01354');
        warn.mockRestore();
    });
});
