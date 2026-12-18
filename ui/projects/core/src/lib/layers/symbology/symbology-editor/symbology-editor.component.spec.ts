import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {PointSymbology, VectorLayer} from '@geoengine/common';
import {CoreConfig} from '../../../config.service';
import {MapService} from '../../../map/map.service';
import {ProjectService} from '../../../project/project.service';
import {SymbologyEditorComponent} from './symbology-editor.component';

const DEBOUNCE_MS = 400;

function pointSymbology(radius: number): PointSymbology {
    return PointSymbology.fromPointSymbologyDict({
        type: 'point',
        radius: {type: 'static', value: radius},
        stroke: {width: {type: 'static', value: 1}, color: {type: 'static', color: [0, 0, 0, 255]}},
        fillColor: {type: 'static', color: [255, 0, 0, 255]},
    });
}

function vectorLayer(id: string): VectorLayer {
    return new VectorLayer({
        id,
        name: id,
        processingGraphId: `${id}-graph`,
        isLegendVisible: false,
        isVisible: true,
        symbology: pointSymbology(5),
    });
}

describe('SymbologyEditorComponent', () => {
    const changeLayer = vi.fn(() => Promise.resolve());

    beforeEach(() => {
        vi.useFakeTimers();
        changeLayer.mockClear();
        TestBed.configureTestingModule({
            providers: [
                {provide: ProjectService, useValue: {changeLayer, time: signal(undefined), spatialReference: signal(undefined)}},
                {provide: MapService, useValue: {viewportSize: signal(undefined)}},
                {provide: CoreConfig, useValue: {DELAYS: {DEBOUNCE: DEBOUNCE_MS}}},
            ],
        });
        // the editors of the template are not part of this test
        TestBed.overrideTemplate(SymbologyEditorComponent, '');
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('applies a debounced vector change to the layer that was edited, even if another one is shown meanwhile', () => {
        const fixture = TestBed.createComponent(SymbologyEditorComponent);
        const edited = vectorLayer('edited');
        fixture.componentRef.setInput('layer', edited);
        fixture.detectChanges();

        fixture.componentInstance.changeVectorSymbology(pointSymbology(7));
        fixture.componentRef.setInput('layer', vectorLayer('other'));
        expect(changeLayer).not.toHaveBeenCalled();

        vi.advanceTimersByTime(DEBOUNCE_MS);

        expect(changeLayer).toHaveBeenCalledTimes(1);
        expect(changeLayer).toHaveBeenCalledWith(edited, {symbology: pointSymbology(7)});
    });

    it('applies the pending vector change when the editor is closed', () => {
        const fixture = TestBed.createComponent(SymbologyEditorComponent);
        const edited = vectorLayer('edited');
        fixture.componentRef.setInput('layer', edited);
        fixture.detectChanges();

        fixture.componentInstance.changeVectorSymbology(pointSymbology(7));
        fixture.componentInstance.changeVectorSymbology(pointSymbology(9));
        fixture.destroy();

        expect(changeLayer).toHaveBeenCalledTimes(1);
        expect(changeLayer).toHaveBeenCalledWith(edited, {symbology: pointSymbology(9)});

        vi.advanceTimersByTime(DEBOUNCE_MS);
        expect(changeLayer).toHaveBeenCalledTimes(1);
    });
});
