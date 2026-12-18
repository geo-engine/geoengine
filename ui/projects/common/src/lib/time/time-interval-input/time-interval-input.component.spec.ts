import {ChangeDetectionStrategy, Component} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {FormControl, ReactiveFormsModule} from '@angular/forms';
import moment from 'moment';
import {describe, expect, it} from 'vitest';
import {TimeInterval, TimeIntervalInputComponent} from './time-interval-input.component';

@Component({
    selector: 'geoengine-test-host',
    template: '<geoengine-time-interval-input [formControl]="control" />',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [TimeIntervalInputComponent, ReactiveFormsModule],
})
class TestHostComponent {
    readonly control = new FormControl<TimeInterval | null>(null);
}

describe('TimeIntervalInputComponent', () => {
    async function render(): Promise<{host: TestHostComponent; input: TimeIntervalInputComponent}> {
        const fixture = TestBed.createComponent(TestHostComponent);
        fixture.detectChanges();
        await fixture.whenStable();
        const input = fixture.debugElement.children[0].componentInstance as TimeIntervalInputComponent;
        return {host: fixture.componentInstance, input};
    }

    it('does not report its initial interval to a form without a value', async () => {
        const {host} = await render();

        expect(host.control.value).toBeNull();
    });

    it('reports a changed interval', async () => {
        const {host, input} = await render();
        const interval: TimeInterval = {
            start: moment.utc('2014-04-01T00:00:00Z'),
            end: moment.utc('2014-05-01T00:00:00Z'),
            timeAsPoint: false,
        };

        input.model.set(interval);
        TestBed.tick();

        expect(host.control.value).toBe(interval);
    });

    it('does not report a written interval back', async () => {
        const {host, input} = await render();
        let changes = 0;
        host.control.valueChanges.subscribe(() => changes++);
        const interval: TimeInterval = {
            start: moment.utc('2014-04-01T00:00:00Z'),
            end: moment.utc('2014-04-01T00:00:00Z'),
            timeAsPoint: true,
        };

        host.control.setValue(interval);
        TestBed.tick();

        expect(changes).toBe(1);
        expect(input.model()).toBe(interval);
    });
});
