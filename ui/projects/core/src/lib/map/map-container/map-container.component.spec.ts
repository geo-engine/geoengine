import {Component, output, signal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {By} from '@angular/platform-browser';
import {defaults as defaultInteractions, DoubleClickZoom} from 'ol/interaction';
import OlMap from 'ol/Map';
import OlSource from 'ol/source/Source';
import OlTileWmsSource from 'ol/source/TileWMS';
import OlSourceVectorTile from 'ol/source/VectorTile';
import OlView from 'ol/View';
import {afterEach, describe, expect, it, beforeAll, vi} from 'vitest';
import {SpatialReference} from '@geoengine/common';
import {CoreConfig, DEFAULT_CORE_CONFIG} from '../../config.service';
import {BasemapService} from '../../layers/basemap.service';
import {SpatialReferenceService} from '../../spatial-references/spatial-reference.service';
import {MapLayerComponent} from '../map-layer.component';
import {MapState} from '../map-state';
import {MapService} from '../map.service';
import {MapContainerComponent} from './map-container.component';
import {fullMapExtent, setMapDoubleClickZoom} from './map-utils';

beforeAll(() => {
    globalThis.ResizeObserver = class ResizeObserver {
        observe(): void {
            /* empty */
        }
        unobserve(): void {
            /* empty */
        }
        disconnect(): void {
            /* empty */
        }
    };
});

describe('setMapDoubleClickZoom', () => {
    it('toggles the OpenLayers double-click zoom interaction', () => {
        const map = new OlMap({
            interactions: defaultInteractions({doubleClickZoom: true}),
        });

        const interaction = map
            .getInteractions()
            .getArray()
            .find((candidate) => candidate instanceof DoubleClickZoom);

        expect(interaction).toBeDefined();
        expect(interaction?.getActive()).toBe(true);

        setMapDoubleClickZoom(map, false);
        expect(interaction?.getActive()).toBe(false);

        setMapDoubleClickZoom(map, true);
        expect(interaction?.getActive()).toBe(true);
    });
});

@Component({
    selector: 'geoengine-test-layer',
    template: '',
    providers: [{provide: MapLayerComponent, useExisting: TestLayerComponent}],
})
class TestLayerComponent {
    readonly isVisible = signal(false);
    readonly dataLoaded = output<void>();
}

@Component({
    template: '<geoengine-map-container [grid]="false"><geoengine-test-layer /></geoengine-map-container>',
    imports: [MapContainerComponent, TestLayerComponent],
})
class HostComponent {}

/** The private members of the map container that a test sets itself */
interface MapContainerInternals {
    view: OlView;
    maps: Array<OlMap>;
}

describe('MapContainerComponent', () => {
    it('adds a layer to the map that is shown after the map drew its layers', async () => {
        // only the layer list is under test, not drawing with OpenLayers
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const followProjection = vi.spyOn(MapContainerComponent.prototype as any, 'followProjection').mockImplementation(() => undefined);
        TestBed.configureTestingModule({
            providers: [
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: MapService, useValue: {}},
                {
                    provide: MapState,
                    useValue: {spatialReference: signal(new SpatialReference('EPSG:3857')), selectedFeature: signal({feature: undefined})},
                },
                {provide: SpatialReferenceService, useValue: {}},
                {provide: BasemapService, useValue: {basemap: signal(undefined), unreachableBasemaps: signal(new Set())}},
            ],
        });
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const redraw = vi.spyOn(MapContainerComponent.prototype as any, 'redrawLayers').mockImplementation(function (
            this: MapContainerComponent,
        ) {
            // read tracked, like the real redraw: the effects must not follow what it reads
            this.mapLayers = this.mapLayersRaw().filter((mapLayer) => mapLayer.isVisible());
        });
        const fixture = TestBed.createComponent(HostComponent);
        fixture.detectChanges();
        await fixture.whenStable();
        const container = fixture.debugElement.query(By.directive(MapContainerComponent)).componentInstance as MapContainerComponent;
        // the container projects no content, so the layer is only reachable through its query
        const layer = container.mapLayersRaw()[0] as unknown as TestLayerComponent;
        expect(container.mapLayers).toEqual([]);

        layer.isVisible.set(true);
        fixture.detectChanges();
        await fixture.whenStable();

        expect(redraw).toHaveBeenCalled();
        expect(container.mapLayers).toEqual([layer]);

        // a layer on the map hides and shows itself, which redraws no map
        redraw.mockClear();
        layer.isVisible.set(false);
        fixture.detectChanges();
        await fixture.whenStable();
        layer.isVisible.set(true);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(redraw).not.toHaveBeenCalled();
        redraw.mockRestore();
        followProjection.mockRestore();
    });

    it('zooms to an extent that it got before it initialized the map, once the map has a size', async () => {
        const spatialReference = signal<SpatialReference | undefined>(undefined);
        TestBed.configureTestingModule({
            providers: [
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: MapService, useValue: {}},
                {provide: MapState, useValue: {spatialReference, selectedFeature: signal({feature: undefined})}},
                {provide: SpatialReferenceService, useValue: {}},
                {provide: BasemapService, useValue: {basemap: signal(undefined), unreachableBasemaps: signal(new Set())}},
            ],
        });
        // only the order of the zoom and the initialization is under test, not drawing with OpenLayers
        const prototype = MapContainerComponent.prototype as unknown as Record<string, () => void>;
        const spies = [
            vi.spyOn(prototype, 'redrawLayers').mockImplementation(() => undefined),
            vi.spyOn(prototype, 'initUserSelect').mockImplementation(() => undefined),
            vi.spyOn(prototype, 'redrawOnGridResize').mockImplementation(() => undefined),
            vi.spyOn(prototype, 'initOpenlayersMap').mockImplementation(function (this: MapContainerInternals) {
                this.view = new OlView({center: [0, 0], zoom: 2});
                this.maps = [new OlMap({view: this.view})];
            }),
        ];
        const fit = vi.spyOn(OlView.prototype, 'fit').mockImplementation(() => undefined);
        const fixture = TestBed.createComponent(HostComponent);
        fixture.detectChanges();
        await fixture.whenStable();
        const container = fixture.debugElement.query(By.directive(MapContainerComponent)).componentInstance as MapContainerComponent;

        // e.g., from an effect of the parent component, which runs before the effect that initializes the map
        container.zoomTo([0, 0, 10, 10]);
        expect(fit).not.toHaveBeenCalled();

        spatialReference.set(new SpatialReference('EPSG:3857'));
        fixture.detectChanges();
        await fixture.whenStable();
        expect(fit).not.toHaveBeenCalled();

        (container as unknown as MapContainerInternals).maps[0].setSize([100, 100]);
        expect(fit).toHaveBeenCalledExactlyOnceWith([0, 0, 10, 10], expect.anything());

        fit.mockRestore();
        spies.forEach((spy) => spy.mockRestore());
    });
});

/** Answers a request of the style of a basemap */
interface StyleRequest {
    readonly resolve: (response: Response) => void;
    readonly reject: (error: Error) => void;
}

describe('basemap of the MapContainerComponent', () => {
    const NATURAL_EARTH = 'Natural Earth Countries 10m';
    const BLUE_MARBLE = 'Blue Marble (DLR EOC Basemap)';

    /** The answers to the requests of the style, in the order of the requests */
    let styleRequests: Array<StyleRequest>;

    const setup = async (): Promise<{fixture: ComponentFixture<HostComponent>; service: BasemapService; source: () => OlSource}> => {
        localStorage.clear();
        styleRequests = [];
        vi.spyOn(console, 'warn').mockImplementation(() => undefined);
        vi.spyOn(console, 'error').mockImplementation(() => undefined);
        vi.spyOn(globalThis, 'fetch').mockImplementation(() => {
            return new Promise<Response>((resolve, reject) => styleRequests.push({resolve, reject}));
        });
        TestBed.configureTestingModule({
            providers: [
                {provide: CoreConfig, useValue: DEFAULT_CORE_CONFIG},
                {provide: MapService, useValue: {}},
                {
                    provide: MapState,
                    useValue: {spatialReference: signal(new SpatialReference('EPSG:3857')), selectedFeature: signal({feature: undefined})},
                },
                {provide: SpatialReferenceService, useValue: {}},
            ],
        });
        const prototype = MapContainerComponent.prototype as unknown as Record<string, () => void>;
        vi.spyOn(prototype, 'initMap').mockImplementation(() => undefined);
        vi.spyOn(prototype, 'createAndSetView').mockImplementation(() => undefined);
        vi.spyOn(prototype, 'attachUserSelectToMap').mockImplementation(() => undefined);

        const fixture = TestBed.createComponent(HostComponent);
        fixture.detectChanges();
        await fixture.whenStable();
        const container = fixture.debugElement.query(By.directive(MapContainerComponent)).componentInstance as MapContainerComponent;
        return {
            fixture,
            service: TestBed.inject(BasemapService),
            source: () => (container as unknown as {backgroundLayerSource: OlSource}).backgroundLayerSource,
        };
    };

    afterEach(() => vi.restoreAllMocks());

    it.each([
        ['cannot be requested', (request: StyleRequest): void => request.reject(new TypeError('Failed to fetch'))],
        ['has an HTTP error', (request: StyleRequest): void => request.resolve(new Response('', {status: 502}))],
    ])('is the next one if the style %s', async (_case, fail) => {
        const {fixture, service, source} = await setup();
        expect(source()).toBeInstanceOf(OlSourceVectorTile);

        fail(styleRequests[styleRequests.length - 1]);
        await vi.waitFor(() => expect(service.unreachableBasemaps()).toEqual(new Set([NATURAL_EARTH])));
        fixture.detectChanges();
        await fixture.whenStable();

        expect(source()).toBeInstanceOf(OlTileWmsSource);
    });

    it('stays if the style of a basemap fails that the map no longer shows', async () => {
        const {fixture, service} = await setup();
        const outdatedRequest = styleRequests[styleRequests.length - 1];
        service.selectBasemap(BLUE_MARBLE);
        fixture.detectChanges();
        await fixture.whenStable();

        outdatedRequest.reject(new TypeError('Failed to fetch'));
        await vi.waitFor(() => expect(console.error).toHaveBeenCalled());

        expect(service.unreachableBasemaps().size).toBe(0);
    });
});

describe('fullMapExtent', () => {
    it('covers the whole map, including the padding of the view', () => {
        const view = new OlView({center: [0, 0], resolution: 1});
        expect(fullMapExtent(view, [100, 50])).toEqual([-50, -25, 50, 25]);

        // the setter of the padding keeps the rendered map in place
        view.padding = [0, 40, 10, 0];
        expect(fullMapExtent(view, [100, 50])).toEqual([-50, -25, 50, 25]);
        expect(view.getCenter()).toEqual([-20, 5]);
    });
});
