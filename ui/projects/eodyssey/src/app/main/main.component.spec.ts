import {ESCAPE} from '@angular/cdk/keycodes';
import {NO_ERRORS_SCHEMA, signal, WritableSignal} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {MatIconRegistry} from '@angular/material/icon';
import {By, DomSanitizer} from '@angular/platform-browser';
import {Navigation, provideRouter, Router} from '@angular/router';
import OlLayerVector from 'ol/layer/Vector';
import OlMap from 'ol/Map';
import {fromLonLat} from 'ol/proj';
import View from 'ol/View';
import {afterEach, beforeEach, describe, expect, it, Mock, vi} from 'vitest';
import {LayersService, NotificationService, SpatialReference, Time, UserService} from '@geoengine/common';
import {
    OidcComponent,
    OlOgcApiMapTileLayerComponent,
    DEFAULT_CORE_CONFIG,
    FootprintsService,
    MapContainerComponent,
    MapService,
    MapState,
    ReadStatusService,
    SpatialReferenceService,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {parseCoverage} from '../layers/coverage';
import type {DataSourceLayer, DataSourceVariant} from '../layers/data-sources';
import {EOdysseyLayerService} from '../layers/layers.service';
import {MapStateService} from '../map-state.service';
import {MainComponent} from './main.component';

// Keep the real toolbar and bindings; the map and its HTTP requests are tested in core.
describe('EOdyssey debug reprojection', () => {
    let fixture: ComponentFixture<MainComponent>;
    let rateLimited: WritableSignal<boolean>;
    let map: OlMap;
    let view: View;
    const selectMapCenterVariant = vi.fn();

    beforeEach(async () => {
        rateLimited = signal(false);
        selectMapCenterVariant.mockClear();
        vi.stubGlobal(
            'ResizeObserver',
            class {
                observe(): void {
                    /* No layout observer is needed for this toolbar test. */
                }
                unobserve(): void {
                    /* No observer to remove. */
                }
                disconnect(): void {
                    /* No observer to disconnect. */
                }
            },
        );
        view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 2000});
        map = new OlMap({view});
        map.setSize([1000, 700]);
        const activeView = signal(view);
        await TestBed.configureTestingModule({
            imports: [MainComponent],
            providers: [
                provideRouter([]),
                {
                    provide: AppConfig,
                    useValue: {...DEFAULT_CORE_CONFIG, DELAYS: {...DEFAULT_CORE_CONFIG.DELAYS, MAP_REQUEST_DEBOUNCE: 400}},
                },
                {provide: NotificationService, useValue: {error: vi.fn()}},
                {
                    provide: MapService,
                    useValue: {
                        registerMapComponent: vi.fn(),
                        zoomTo: vi.fn(),
                        view: activeView,
                        setView: (next: View): void => activeView.set(next),
                        requestDebounceMs: signal(0),
                    },
                },
                {provide: MapState, useExisting: MapStateService},
                {
                    provide: MapStateService,
                    useValue: {
                        spatialReference: signal(new SpatialReference('EPSG:3857')),
                        time: signal(new Time(new Date('2026-04-01T00:00:00Z'))),
                        setTime: vi.fn(),
                    },
                },
                {
                    provide: UserService,
                    useValue: {
                        sessionToken: signal('session'),
                        isGuestUser: signal(true),
                    },
                },
                {provide: SpatialReferenceService, useValue: {reprojectExtent: vi.fn()}},
                {provide: LayersService, useValue: {registerAndGetLayerProcessingGraphId: vi.fn().mockResolvedValue('graph')}},
                {
                    provide: FootprintsService,
                    useValue: {
                        layer: signal(undefined),
                        overlayLayer: new OlLayerVector(),
                        overlayBlocked: signal(false),
                        timeStepOverride: signal(undefined),
                        overlayVisible: signal(false),
                        overlayTooLarge: signal(false),
                        selectedDateEmpty: signal(false),
                        overlayLoading: signal(false),
                        selectedOutsideData: signal(undefined),
                        datesStale: signal(false),
                        timeStep: signal({durationAmount: 1, durationUnit: 'day'}),
                        time: signal(new Time(Date.UTC(2026, 3, 10))),
                        requestTime: signal(new Time(Date.UTC(2026, 3, 9))),
                        requestTimePending: signal(false),
                        dateWithData: vi.fn(),
                    },
                },
                {provide: ReadStatusService, useValue: {throttled: vi.fn(() => rateLimited)}},
                {
                    provide: EOdysseyLayerService,
                    useValue: {
                        mapTileLayer: vi.fn().mockReturnValue({dataConnectorId: 'data', layerId: 'layer', parameters: {}}),
                        selectedLayer: signal(undefined),
                        maxCloudCover: signal(100),
                        setMaxCloudCover: vi.fn(),
                        catalogueLoading: vi.fn().mockReturnValue(false),
                        appliedMaxMapExtent: signal({width: 1000000, height: 1400000}),
                        selectedMaxMapExtent: signal({width: 500000, height: 700000}),
                        selectedPreset: vi.fn().mockReturnValue(undefined),
                        selectedDataSource: vi.fn().mockReturnValue(undefined),
                        selectedVariantKey: signal('EPSG:32632'),
                        appliedDataSource: vi.fn().mockReturnValue(undefined),
                        appliedVariant: signal(undefined),
                        selectedVariant: signal(undefined),
                        dataSourceOfTime: vi.fn().mockReturnValue(undefined),
                        mapCenterVariantKey: signal(undefined),
                        currentVariants: signal([
                            {key: 'EPSG:32632', name: 'UTM 32N', crs: 'EPSG:32632', collectionId: 'region-32'},
                            {key: 'EPSG:32633', name: 'UTM 33N', crs: 'EPSG:32633', collectionId: 'region-33'},
                        ]),
                        selectMapCenterVariant,
                        zoomRequired: signal(false),
                        dateMoved: signal(undefined),
                        shown: signal('preset'),
                        appliedPresetKey: signal(undefined),
                        requestStartSelection: vi.fn(),
                    },
                },
            ],
        })
            .overrideComponent(MainComponent, {
                remove: {imports: [MapContainerComponent, OlOgcApiMapTileLayerComponent, OidcComponent]},
                add: {schemas: [NO_ERRORS_SCHEMA]},
            })
            .compileComponents();
        TestBed.inject(MatIconRegistry).addSvgIconLiteral(
            'cogs',
            TestBed.inject(DomSanitizer).bypassSecurityTrustHtml('<svg xmlns="http://www.w3.org/2000/svg"></svg>'),
        );
        fixture = TestBed.createComponent(MainComponent);
        // The empty map element stands in for the queried map component during layout setup.
        vi.spyOn(fixture.componentInstance, 'mapComponent').mockReturnValue({
            dataOverlayLayer: signal(undefined),
            getMap: (): OlMap => map,
        } as unknown as MapContainerComponent);
    });

    afterEach(() => {
        map.dispose();
        vi.restoreAllMocks();
        vi.unstubAllGlobals();
    });

    function tms(): unknown {
        return fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer')).properties['tmsId'];
    }

    it('sets the request delay of the map from its configuration and clears it when leaving the map', () => {
        fixture.detectChanges();
        expect(TestBed.inject(MapService).requestDebounceMs()).toBe(400);
        fixture.destroy();
        expect(TestBed.inject(MapService).requestDebounceMs()).toBe(0);
    });

    it('loads the imagery of the request time, which waits while dates are picked', () => {
        fixture.detectChanges();
        const time = fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer')).properties['time'] as Time;
        expect(time.start.valueOf()).toBe(Date.UTC(2026, 3, 9));
    });

    it('holds the imagery and shows that it loads while a picked date waits', () => {
        fixture.detectChanges();
        const pending = TestBed.inject(FootprintsService).requestTimePending as WritableSignal<boolean>;
        const layer = fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer'));
        expect(layer.properties['holdRequests']).toBe(pending);
        expect(fixture.componentInstance.isLoading()).toBe(false);
        pending.set(true);
        expect(fixture.componentInstance.isLoading()).toBe(true);
    });

    function selectFrontend(): void {
        const button = (fixture.nativeElement as HTMLElement).querySelector<HTMLButtonElement>('mat-button-toggle:last-child button');
        expect(button).not.toBeNull();
        button!.click();
        fixture.detectChanges();
    }

    it('tells the user while the data source rate limits the tiles', () => {
        const hint = (): Element | null => (fixture.nativeElement as HTMLElement).querySelector('.rate-limit-prompt');
        fixture.detectChanges();
        expect(hint()).toBeNull();

        rateLimited.set(true);
        fixture.detectChanges();
        expect(hint()?.getAttribute('role')).toBe('status');
        expect(hint()?.textContent).toContain('limiting requests');

        rateLimited.set(false);
        fixture.detectChanges();
        expect(hint()).toBeNull();
    });

    it('keeps backend reprojection and hides the controls without debug', () => {
        fixture.detectChanges();
        expect((fixture.nativeElement as HTMLElement).querySelector('mat-button-toggle-group')).toBeNull();
        expect(tms()).toBe('CustomWebMercator');
    });

    it('switches between backend and frontend without changing the map projection, layer or time', () => {
        fixture.componentRef.setInput('debug', 'true');
        fixture.detectChanges();
        expect(tms()).toBe('CustomWebMercator');
        const layer = fixture.componentInstance.mapTileLayer();
        const time = fixture.componentInstance.currentTime();

        selectFrontend();
        expect(tms()).toBe('Custom');
        const layerProperties = fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer')).properties;
        expect(layerProperties['maxResolution']).toBe(1000);
        expect(fixture.componentInstance.spatialReference()?.srsString).toBe('EPSG:3857');
        expect(fixture.componentInstance.mapTileLayer()).toBe(layer);
        expect(fixture.componentInstance.currentTime()).toBe(time);

        (fixture.nativeElement as HTMLElement).querySelector<HTMLButtonElement>('mat-button-toggle:first-child button')!.click();
        fixture.detectChanges();
        expect(tms()).toBe('CustomWebMercator');
    });

    it('updates the resolution cutoff when the map is resized or rotated', () => {
        fixture.detectChanges();
        fixture.detectChanges();
        expect(fixture.componentInstance.maxResolution()).toBe(1000);
        map.setSize([2000, 700]);
        fixture.detectChanges();
        expect(fixture.componentInstance.maxResolution()).toBe(500);
        map.setSize([1000, 700]);
        view.setRotation(Math.PI / 2);
        fixture.detectChanges();
        expect(fixture.componentInstance.maxResolution()).toBeCloseTo(1400);
    });

    it('uses the map notice for a disjoint view and offers a region covering the map center', () => {
        const layers = TestBed.inject(EOdysseyLayerService);
        const appliedVariant = layers.appliedVariant as WritableSignal<DataSourceVariant | undefined>;
        const centerVariant = layers.mapCenterVariantKey as WritableSignal<string | undefined>;
        appliedVariant.set({
            key: 'EPSG:32632',
            name: 'UTM 32N',
            crs: 'EPSG:32632',
            collectionId: 'region-32',
            coverage: parseCoverage('{"type":"Polygon","coordinates":[[[6,0],[12,0],[12,84],[6,84],[6,0]]]}'),
        });
        const element = fixture.nativeElement as HTMLElement;
        view.setCenter(fromLonLat([13, 51]));
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')).toBeNull();

        view.setResolution(100);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice .notice-title')?.textContent).toBe('No imagery of UTM 32N here');
        expect(element.querySelector('.map-notice .notice-detail')?.textContent).toBe('The selected region does not reach this view.');
        expect(element.querySelector('.notice-action')).toBeNull();

        centerVariant.set('EPSG:32633');
        fixture.detectChanges();
        const action = element.querySelector<HTMLButtonElement>('.map-notice .notice-action');
        expect(action?.textContent?.trim()).toBe('Switch to UTM 33N');
        action?.click();
        expect(selectMapCenterVariant).toHaveBeenCalledOnce();

        map.setSize([3000, 700]);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')).toBeNull();
    });

    it('uses the selected region for the notice while only the data availability is shown', () => {
        const layers = TestBed.inject(EOdysseyLayerService) as unknown as {mapTileLayer: Mock};
        layers.mapTileLayer.mockReturnValue(undefined);
        const selectedVariant = TestBed.inject(EOdysseyLayerService).selectedVariant as WritableSignal<DataSourceVariant | undefined>;
        selectedVariant.set({
            key: 'EPSG:32629',
            name: 'UTM 29N',
            crs: 'EPSG:32629',
            collectionId: 'region-29',
            coverage: parseCoverage('{"type":"Polygon","coordinates":[[[-12,0],[-6,0],[-6,84],[-12,84],[-12,0]]]}'),
        });
        (TestBed.inject(EOdysseyLayerService).mapCenterVariantKey as WritableSignal<string | undefined>).set('EPSG:32633');
        const footprints = TestBed.inject(FootprintsService);
        // even where the dates say that there are no scenes
        (footprints.selectedDateEmpty as WritableSignal<boolean>).set(true);
        const element = fixture.nativeElement as HTMLElement;
        view.setCenter(fromLonLat([9, 50]));
        view.setResolution(100);
        fixture.detectChanges();
        // nothing of the data source on the map
        expect(element.querySelector('.map-notice')).toBeNull();

        footprints.overlayVisible.set(true);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice .notice-title')?.textContent).toBe('No imagery of UTM 29N here');
        expect(element.querySelector('.map-notice .notice-action')?.textContent?.trim()).toBe('Switch to UTM 33N');
    });

    it('tells nothing about zooming while the presets of a newly selected region load', () => {
        const layers = TestBed.inject(EOdysseyLayerService) as unknown as {
            mapTileLayer: Mock;
            selectedLayer: WritableSignal<DataSourceLayer | undefined>;
        };
        layers.mapTileLayer.mockReturnValue(undefined);
        // no preset yet, so no layer to load the availability of
        layers.selectedLayer.set(undefined);
        const footprints = TestBed.inject(FootprintsService);
        footprints.overlayVisible.set(true);
        fixture.detectChanges();
        TestBed.tick();
        expect(footprints.overlayBlocked()).toBe(true);
        expect((fixture.nativeElement as HTMLElement).querySelector('.map-notice')).toBeNull();
    });

    it('starts observing the real map after asynchronous project initialization replaces the placeholder', async () => {
        map.setSize(undefined);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(fixture.componentInstance.maxResolution()).toBe(0);

        const placeholder = map;
        view = new View({projection: 'EPSG:3857', center: [0, 0], resolution: 2000});
        map = new OlMap({view});
        // The real map can already be laid out before the parent subscribes to it.
        map.setSize([1000, 700]);
        TestBed.inject(MapService).setView(view);
        fixture.detectChanges();
        await fixture.whenStable();
        expect(fixture.componentInstance.maxResolution()).toBe(1000);

        placeholder.setSize([5000, 5000]);
        expect(fixture.componentInstance.maxResolution()).toBe(1000);
        placeholder.dispose();
        map.setSize([2000, 700]);
        fixture.detectChanges();
        expect(fixture.componentInstance.maxResolution()).toBe(500);
    });

    it('returns to backend reprojection when debug is removed or false', () => {
        fixture.componentRef.setInput('debug', '');
        fixture.detectChanges();
        selectFrontend();
        expect(tms()).toBe('Custom');
        fixture.componentRef.setInput('debug', undefined);
        fixture.detectChanges();
        expect(tms()).toBe('CustomWebMercator');
        expect((fixture.nativeElement as HTMLElement).querySelector('mat-button-toggle-group')).toBeNull();
        fixture.componentRef.setInput('debug', 'false');
        fixture.detectChanges();
        expect(tms()).toBe('CustomWebMercator');
    });

    it('keeps the selected layer hidden while it is not shown and asks for no coverage where its tiles would not load', () => {
        const layers = TestBed.inject(EOdysseyLayerService) as unknown as {
            mapTileLayer: Mock;
            selectedLayer: WritableSignal<DataSourceLayer | undefined>;
        };
        layers.mapTileLayer.mockReturnValue(undefined);
        layers.selectedLayer.set({dataConnectorId: 'selected', layerId: 'preset', parameters: {}});
        fixture.detectChanges();
        const tileLayer = fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer'));
        expect(tileLayer.properties['layerId']).toBe('preset');
        expect(tileLayer.properties['isVisible']).toBe(false);
        expect(fixture.componentInstance.maxResolution()).toBe(500);
        expect(tileLayer.properties['tilesLoadableLevelsOut']).toBeUndefined();

        const overlayBlocked = TestBed.inject(FootprintsService).overlayBlocked;
        // until the layer knows its zoom limit
        expect(overlayBlocked()).toBe(true);
        tileLayer.triggerEventHandler('tilesLoadable', true);
        TestBed.tick();
        expect(overlayBlocked()).toBe(false);
        tileLayer.triggerEventHandler('tilesLoadable', false);
        TestBed.tick();
        expect(overlayBlocked()).toBe(true);
    });

    it('gives imagery and footprint polygons the same exclusive cutoff, including before move end and after resizing', () => {
        fixture.detectChanges();
        fixture.detectChanges();
        const overlay = TestBed.inject(FootprintsService).overlayLayer;
        const rasterCutoff = (): number =>
            fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer')).properties['maxResolution'] as number;
        expect(overlay.getMaxResolution()).toBe(rasterCutoff());
        expect(rasterCutoff()).toBe(1000);
        // No viewport publication is needed: OpenLayers applies the cutoff on each frame.
        view.setResolution(999);
        expect(overlay.isVisible(view)).toBe(true);
        view.setResolution(1000);
        expect(overlay.isVisible(view)).toBe(false);
        view.setResolution(1001);
        expect(overlay.isVisible(view)).toBe(false);

        map.setSize([2000, 700]);
        fixture.detectChanges();
        expect(rasterCutoff()).toBe(500);
        expect(overlay.getMaxResolution()).toBe(rasterCutoff());
        view.setResolution(499);
        expect(overlay.isVisible(view)).toBe(true);
        view.setResolution(500);
        expect(overlay.isVisible(view)).toBe(false);

        fixture.componentRef.setInput('debug', true);
        fixture.detectChanges();
        selectFrontend();
        expect(overlay.getMaxResolution()).toBe(rasterCutoff());
        expect(rasterCutoff()).toBe(500);
    });

    it('gives the dates no layer of the previous data source while the presets of a new one load', () => {
        const layers = TestBed.inject(EOdysseyLayerService) as unknown as {appliedDataSource: Mock; selectedDataSource: Mock};
        // the map still shows the previous source, the new one has no preset yet
        layers.appliedDataSource.mockReturnValue({key: 'previous'});
        layers.selectedDataSource.mockReturnValue({key: 'new'});
        fixture.detectChanges();
        expect(TestBed.inject(FootprintsService).layer()).toBeUndefined();
    });

    it('gives the dates the layer with its maximum cloud cover, under a key of its own', async () => {
        const selectedLayer = (
            TestBed.inject(EOdysseyLayerService) as unknown as {selectedLayer: WritableSignal<DataSourceLayer | undefined>}
        ).selectedLayer;
        const register = (TestBed.inject(LayersService) as unknown as {registerAndGetLayerProcessingGraphId: Mock})
            .registerAndGetLayerProcessingGraphId;
        const footprints = TestBed.inject(FootprintsService);
        selectedLayer.set({dataConnectorId: 'data', layerId: 'layer', parameters: {}});
        fixture.detectChanges();
        const unfiltered = footprints.layer()!;
        await unfiltered.processingGraphId();
        expect(register).toHaveBeenLastCalledWith('data', 'layer', {});

        // the footprints keep the graph of a key, so the filtered layer must have another one
        selectedLayer.set({dataConnectorId: 'data', layerId: 'layer', parameters: {maxCloudCover: 20}});
        fixture.detectChanges();
        const filtered = footprints.layer()!;
        expect(filtered.key).not.toBe(unfiltered.key);
        await filtered.processingGraphId();
        expect(register).toHaveBeenLastCalledWith('data', 'layer', {maxCloudCover: 20});
    });

    it('requests the tiles of the layer on the map with its parameters', () => {
        const layers = TestBed.inject(EOdysseyLayerService) as unknown as {mapTileLayer: Mock};
        layers.mapTileLayer.mockReturnValue({dataConnectorId: 'data', layerId: 'layer', parameters: {maxCloudCover: 20}});
        fixture.detectChanges();
        const tileLayer = fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer'));
        expect(tileLayer.properties['queryParameters']).toEqual({maxCloudCover: 20});
    });

    it('asks to zoom in on the map when the boxes of the coverage need too many catalog searches', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        expect(element.querySelector('.map-notice')).toBeNull();

        // only while the coverage is on the map; the panel says it otherwise
        (TestBed.inject(FootprintsService).overlayTooLarge as WritableSignal<boolean>).set(true);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')).toBeNull();
        TestBed.inject(FootprintsService).overlayVisible.set(true);
        fixture.detectChanges();

        expect(element.querySelector('.map-notice')?.textContent).toContain('The data availability shows from a closer zoom');
    });

    it('says so while the date of the layer on the map has certainly no scenes in the view, and still loads its tiles', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        const isVisible = (): unknown => fixture.debugElement.query(By.css('geoengine-ol-ogc-api-map-tile-layer')).properties['isVisible'];
        expect(isVisible()).toBe(true);
        expect(element.querySelector('.map-notice')).toBeNull();

        (TestBed.inject(FootprintsService).selectedDateEmpty as WritableSignal<boolean>).set(true);
        fixture.detectChanges();

        expect(isVisible()).toBe(true);
        expect(element.querySelector('.map-notice')?.textContent).toContain('No scenes here on 10.04.2026');
    });

    it('offers the nearest date with scenes where the date has none in the view, or the nearest date of the data', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        const footprints = TestBed.inject(FootprintsService) as unknown as {
            selectedDateEmpty: WritableSignal<boolean>;
            selectedOutsideData: WritableSignal<unknown>;
            dateWithData: Mock;
        };
        footprints.dateWithData.mockImplementation((direction: number) =>
            direction === 1 ? new Time(Date.UTC(2026, 3, 13)) : new Time(Date.UTC(2026, 3, 8)),
        );
        footprints.selectedDateEmpty.set(true);
        fixture.detectChanges();
        const action = (): HTMLButtonElement | null => element.querySelector('.map-notice .notice-action');
        expect(action()?.textContent).toContain('Nearest date: 08.04.2026');
        action()?.click();
        expect((TestBed.inject(MapStateService) as unknown as {setTime: Mock}).setTime).toHaveBeenCalledWith(
            new Time(Date.UTC(2026, 3, 8)),
        );

        footprints.selectedOutsideData.set({direction: 1, step: {time: {start: Date.UTC(2025, 11, 31), end: Date.UTC(2026, 0, 1)}}});
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')?.textContent).toContain('has no data after 31.12.2025');
        expect(action()?.textContent).toContain('Show 31.12.2025');
    });

    it('tells on the map that a new data source moved the date, offers the date before, and closes', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        const layers = TestBed.inject(EOdysseyLayerService);
        const setTime = (TestBed.inject(MapStateService) as unknown as {setTime: Mock}).setTime;
        const notice = (): string => element.querySelector('.map-notice')?.textContent ?? '';
        // the date was moved to 10.04.2026, the selected one
        const moved = {from: new Time(Date.UTC(2026, 10, 23)), to: Date.UTC(2026, 3, 10), direction: 1 as const};
        layers.dateMoved.set(moved);
        fixture.detectChanges();
        expect(notice()).toContain('Date moved to 10.04.2026');
        expect(notice()).toContain('Back to 23.11.2026');
        element.querySelector<HTMLButtonElement>('.map-notice .notice-action')?.click();
        expect(setTime).toHaveBeenCalledWith(moved.from);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')).toBeNull();

        // a date with a time of day, e.g. of hourly data, keeps it
        layers.dateMoved.set({...moved, from: new Time(Date.UTC(2026, 2, 12, 14))});
        fixture.detectChanges();
        expect(notice()).toContain('Back to 12.03.2026 14:00');

        layers.dateMoved.set(moved);
        fixture.detectChanges();
        element.querySelector<HTMLButtonElement>('.map-notice .notice-close')?.click();
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')).toBeNull();
        expect(layers.dateMoved()).toBeUndefined();
    });

    it('offers to zoom in where the imagery does not load at this zoom', () => {
        TestBed.inject(EOdysseyLayerService).zoomRequired.set(true);
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        expect(element.querySelector('.map-notice')?.textContent).toContain('The imagery shows from a closer zoom');
        expect(element.querySelector('.map-notice .notice-action')?.textContent).toContain('Zoom in');
    });

    it('shows that it loads while the boxes of the date load, also before the tiles of the layer load', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        expect(element.querySelector('.loading-indicator')).toBeNull();

        (TestBed.inject(FootprintsService).overlayLoading as WritableSignal<boolean>).set(true);
        fixture.detectChanges();

        expect(element.querySelector('.loading-indicator')).not.toBeNull();
    });

    it('asks to zoom in on the map when the availability is shown where the tiles of the layer do not load', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        const footprints = TestBed.inject(FootprintsService);
        // blocked until a layer says that its tiles load
        expect(footprints.overlayBlocked()).toBe(true);
        expect(element.querySelector('.map-notice')).toBeNull();

        footprints.overlayVisible.set(true);
        fixture.detectChanges();

        expect(element.querySelector('.map-notice')?.textContent).toContain('The data availability shows from a closer zoom');

        // the dates of the view say that the date has no scenes, so zooming in is no use
        (footprints.selectedDateEmpty as WritableSignal<boolean>).set(true);
        fixture.detectChanges();
        expect(element.querySelector('.map-notice')?.textContent).toContain('No scenes here on 10.04.2026');
    });

    describe('the URL', () => {
        interface LayerServiceMock {
            appliedDataSource: Mock;
            selectedDataSource: Mock;
            appliedPresetKey: WritableSignal<string | undefined>;
            shown: WritableSignal<'none' | 'preset'>;
            requestStartSelection: Mock;
        }
        const layers = (): LayerServiceMock => TestBed.inject(EOdysseyLayerService) as unknown as LayerServiceMock;
        const navigate = (): Mock => vi.spyOn(TestBed.inject(Router), 'navigate').mockResolvedValue(true);

        it('selects its date, data source and preset at the start, and only then', () => {
            fixture.componentRef.setInput('date', '2026-04-08');
            fixture.componentRef.setInput('source', 'clms');
            fixture.componentRef.setInput('preset', 'ndvi');
            fixture.detectChanges();

            expect(layers().requestStartSelection).toHaveBeenCalledExactlyOnceWith({source: 'clms', preset: 'ndvi'});
            expect((TestBed.inject(MapStateService) as unknown as {setTime: Mock}).setTime).toHaveBeenCalledWith(
                new Time(Date.UTC(2026, 3, 8)),
            );

            // e.g. the echo of the app's own navigation, while the user already picked another date
            fixture.componentRef.setInput('date', '2026-04-09');
            fixture.componentRef.setInput('source', 'other');
            fixture.detectChanges();
            expect(layers().requestStartSelection).toHaveBeenCalledOnce();
            expect((TestBed.inject(MapStateService) as unknown as {setTime: Mock}).setTime).toHaveBeenCalledOnce();
        });

        it('ignores a date that is no day', () => {
            fixture.componentRef.setInput('date', 'yesterday');
            fixture.detectChanges();

            expect((TestBed.inject(MapStateService) as unknown as {setTime: Mock}).setTime).not.toHaveBeenCalled();
        });

        it('follows the date and the visualization on the map, without new history entries', () => {
            const spy = navigate();
            layers().appliedDataSource.mockReturnValue({key: 'clms'});
            layers().appliedPresetKey.set('ndvi');
            fixture.detectChanges();

            expect(spy).toHaveBeenCalledWith([], {
                queryParams: {date: '2026-04-01', source: 'clms', preset: 'ndvi', cloudCover: null},
                queryParamsHandling: 'merge',
                replaceUrl: true,
            });
        });

        it('drops the preset of a hidden visualization, but keeps the data source', () => {
            const spy = navigate();
            layers().selectedDataSource.mockReturnValue({key: 'clms'});
            layers().shown.set('none');
            fixture.detectChanges();

            expect(spy).toHaveBeenCalledWith(
                [],
                expect.objectContaining({queryParams: {date: '2026-04-01', source: 'clms', preset: null, cloudCover: null}}),
            );
        });

        it('keeps the data source and preset of the URL while the visualization loads', async () => {
            await TestBed.inject(Router).navigateByUrl('/?date=2026-04-01&source=clms&preset=ndvi');
            const spy = navigate();
            fixture.detectChanges();

            expect(spy).not.toHaveBeenCalled();
        });

        it('sets the maximum cloud cover of the URL at the start, and ignores one outside of 0 to 100 %', () => {
            fixture.componentRef.setInput('cloudCover', '20.5');
            fixture.detectChanges();
            expect((layers() as unknown as {setMaxCloudCover: Mock}).setMaxCloudCover).toHaveBeenCalledExactlyOnceWith(20.5, {
                immediate: true,
            });

            fixture.destroy();
            (layers() as unknown as {setMaxCloudCover: Mock}).setMaxCloudCover.mockClear();
            fixture = TestBed.createComponent(MainComponent);
            vi.spyOn(fixture.componentInstance, 'mapComponent').mockReturnValue({
                dataOverlayLayer: signal(undefined),
                getMap: (): OlMap => map,
            } as unknown as MapContainerComponent);
            fixture.componentRef.setInput('cloudCover', '120');
            fixture.detectChanges();
            expect((layers() as unknown as {setMaxCloudCover: Mock}).setMaxCloudCover).not.toHaveBeenCalled();
        });

        it('keeps the maximum cloud cover in the URL, and none at 100 %', async () => {
            const spy = navigate();
            const maxCloudCover = (layers() as unknown as {maxCloudCover: WritableSignal<number>}).maxCloudCover;
            const urlCloudCover = (): unknown =>
                (spy.mock.lastCall?.[1] as {queryParams: Record<string, unknown>} | undefined)?.queryParams['cloudCover'];
            maxCloudCover.set(20.5);
            fixture.detectChanges();
            expect(urlCloudCover()).toBe('20.5');

            await TestBed.inject(Router).navigateByUrl('/?date=2026-04-01&cloudCover=20.5');
            maxCloudCover.set(100);
            fixture.detectChanges();
            expect(urlCloudCover()).toBeNull();
        });

        it('waits for a running navigation of the app, e.g. to sign in, instead of cancelling it', () => {
            const spy = navigate();
            const currentNavigation = signal<Navigation | null>({} as Navigation);
            Object.defineProperty(TestBed.inject(Router), 'currentNavigation', {value: currentNavigation});
            layers().appliedDataSource.mockReturnValue({key: 'clms'});
            layers().appliedPresetKey.set('ndvi');
            fixture.detectChanges();
            expect(spy).not.toHaveBeenCalled();

            currentNavigation.set(null);
            fixture.detectChanges();
            expect(spy).toHaveBeenCalledOnce();
        });
    });

    it('keeps the side panel next to the map when Escape is pressed inside it', () => {
        fixture.detectChanges();
        const element = fixture.nativeElement as HTMLElement;
        // An open select keeps focus on its trigger in the side panel, so its Escape bubbles up from there.
        element
            .querySelector('.side-content')!
            .dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape', keyCode: ESCAPE, bubbles: true}));
        fixture.detectChanges();
        expect(element.querySelector('.workspace > aside.side-panel')).not.toBeNull();
        expect(element.querySelector('.workspace > main.map-area')).not.toBeNull();
    });
});
