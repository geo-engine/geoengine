import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {SpatialReference} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../../../config.service';
import {LayoutService} from '../../../layout.service';
import {MapState} from '../../../map/map-state';
import {BasemapService} from '../../basemap.service';
import {BasemapListElementComponent} from './basemap-list-element.component';

describe('BasemapListElementComponent', () => {
    const NATURAL_EARTH = 'Natural Earth Countries 10m';
    const BLUE_MARBLE = 'Blue Marble (DLR EOC Basemap)';
    const spatialReference = signal(new SpatialReference('EPSG:3857'));

    beforeEach(() => {
        localStorage.clear();
        spatialReference.set(new SpatialReference('EPSG:3857'));
        vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        TestBed.configureTestingModule({
            providers: [
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: MapState, useValue: {spatialReference}},
                {provide: LayoutService, useValue: {}},
            ],
        });
    });

    afterEach(() => vi.restoreAllMocks());

    it('shows the basemap that replaces an unreachable one, and why', () => {
        const component = TestBed.createComponent(BasemapListElementComponent).componentInstance;
        expect(component.tooltip()).toBe(component.attribution());

        TestBed.inject(BasemapService).reportUnreachable(NATURAL_EARTH);

        expect(component.basemap().name).toBe(BLUE_MARBLE);
        expect(component.tooltip()).toBe(`${NATURAL_EARTH} could not be reached. ${component.attribution()}`);
    });

    it('tells that the basemap is not available in the projection', () => {
        const component = TestBed.createComponent(BasemapListElementComponent).componentInstance;
        spatialReference.set(new SpatialReference('EPSG:32632'));
        expect(component.tooltip()).toContain(`${NATURAL_EARTH} is not available in EPSG:32632.`);
    });
});
