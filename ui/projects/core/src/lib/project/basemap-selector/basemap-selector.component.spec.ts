import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {SpatialReference} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../../config.service';
import {BasemapService} from '../../layers/basemap.service';
import {MapState} from '../../map/map-state';
import {PanelRef} from '../../panel/panel-ref.service';
import {BasemapSelectorComponent} from './basemap-selector.component';

describe('BasemapSelectorComponent', () => {
    const NATURAL_EARTH = 'Natural Earth Countries 10m';
    const BLUE_MARBLE = 'Blue Marble (DLR EOC Basemap)';
    const spatialReference = signal(new SpatialReference('EPSG:3857'));

    beforeEach(() => {
        localStorage.clear();
        spatialReference.set(new SpatialReference('EPSG:3857'));
        vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        TestBed.configureTestingModule({
            providers: [{provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG}, {provide: MapState, useValue: {spatialReference}}, PanelRef],
        });
    });

    afterEach(() => vi.restoreAllMocks());

    it('tells which basemap replaces an unreachable one, and tries it again', () => {
        const fixture = TestBed.createComponent(BasemapSelectorComponent);
        const service = TestBed.inject(BasemapService);
        const status = (fixture.nativeElement as HTMLElement).querySelector('[role=status]')!;
        fixture.detectChanges();
        expect(status.textContent?.trim()).toBe('');

        service.reportUnreachable(NATURAL_EARTH);
        fixture.detectChanges();
        expect(status.textContent).toContain(`${NATURAL_EARTH} could not be reached, so the map shows ${BLUE_MARBLE} instead.`);

        status.querySelector('button')!.click();
        fixture.detectChanges();
        expect(status.textContent?.trim()).toBe('');
        expect(service.shownBasemap('EPSG:3857').name).toBe(NATURAL_EARTH);
    });
});
