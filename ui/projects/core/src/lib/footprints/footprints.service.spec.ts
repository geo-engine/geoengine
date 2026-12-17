import {WritableSignal, signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import View from 'ol/View';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {RasterFootprints, TimeStepFootprintStatus} from '@geoengine/api-client';
import {LayersService, ProcessingGraphsService, RasterLayerMetadata, Time, UserService} from '@geoengine/common';
import type {MapContainerComponent} from '../map/map-container/map-container.component';
import {MapState} from '../map/map-state';
import {MapService} from '../map/map.service';
import {SpatialReferenceService} from '../spatial-references/spatial-reference.service';
import {FootprintsService} from './footprints.service';

const FOOTPRINTS: RasterFootprints = {spatialReference: 'EPSG:4326', steps: [], next: null};

describe('FootprintsService overlay', () => {
    const registerLayer = vi.fn<(connector: string, layer: string) => Promise<string>>();
    const getFootprints =
        vi.fn<
            (
                id: string,
                query: {includeAreas?: boolean; limit?: number; spatialBounds?: string; timeInterval?: string; bindings?: unknown},
                signal?: AbortSignal,
            ) => Promise<RasterFootprints>
        >();

    const getMetadata = vi.fn<(id: string, bindings?: unknown) => Promise<unknown>>();
    let viewport: WritableSignal<unknown>;
    /** The selected time of the project. */
    let projectTime: WritableSignal<Time>;
    /** The time of the layer's data in its metadata. */
    let dataTime: Time | undefined;
    /** The token of the session, whose change is a login or logout */
    const sessionToken = signal<string | undefined>('session');

    beforeEach(() => {
        sessionToken.set('session');
        // a fixed now, after the dates of the tests, which never load dates after now
        vi.useFakeTimers({toFake: ['Date'], shouldAdvanceTime: true});
        vi.setSystemTime(Date.UTC(2027, 0, 1));
        dataTime = undefined;
        viewport = signal<unknown>({extent: [0, 0, 1, 1], resolution: 1});
        projectTime = signal(new Time(Date.UTC(2026, 3, 1)));
        getFootprints.mockReset().mockResolvedValue(FOOTPRINTS);
        getMetadata.mockReset();
        registerLayer.mockReset().mockResolvedValue('graph');
        const metadata = (): RasterLayerMetadata =>
            Object.assign(Object.create(RasterLayerMetadata.prototype) as object, {
                spatialReference: {srsString: 'EPSG:4326'},
                time: dataTime,
            }) as RasterLayerMetadata;

        TestBed.configureTestingModule({
            providers: [
                {provide: UserService, useValue: {sessionToken}},
                {
                    provide: LayersService,
                    useValue: {
                        registerAndGetLayerProcessingGraphId: registerLayer,
                        getProcessingGraphIdMetadata: getMetadata.mockImplementation(() => Promise.resolve(metadata())),
                    },
                },
                {provide: ProcessingGraphsService, useValue: {getFootprints}},
                {
                    provide: MapState,
                    useValue: {
                        spatialReference: signal({srsString: 'EPSG:3857'}),
                        time: projectTime,
                        timeStepDuration: signal({durationAmount: 1, durationUnit: 'days'}),
                    },
                },
                {
                    provide: MapService,
                    useValue: {
                        settledViewport: viewport,
                        requestDebounceMs: signal(0),
                    },
                },
                {
                    provide: SpatialReferenceService,
                    useValue: {
                        getSpatialReferenceSpecification: (): Promise<unknown> => Promise.resolve({}),
                        clipBoundsIfAvailable: (extent: number[]): number[] => extent,
                        reprojectExtent: (extent: number[]): number[] => extent,
                    },
                },
            ],
        });
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        vi.useRealTimers();
    });

    /** The service as an app sets it up: with the layer to show. */
    function createService(connector = 'provider', layer = 'layer'): FootprintsService {
        const service = TestBed.inject(FootprintsService);
        service.layer.set({key: `${connector}/${layer}`, processingGraphId: () => registerLayer(connector, layer)});
        return service;
    }

    /** The calendar header opens the calendar and asks for the window of its month. */
    function openCalendar(service: FootprintsService): void {
        service.calendarOpen.set(true);
        service.showDate(new Date(2026, 3, 1), 'month');
    }

    /** Lets the resources and their asynchronous requests settle. */
    async function settle(): Promise<void> {
        for (let i = 0; i < 4; i++) {
            TestBed.tick();
            await new Promise((resolve) => setTimeout(resolve, 0));
        }
    }

    const boxesRequests = (): number => getFootprints.mock.calls.filter(([, query]) => query.includeAreas === true).length;

    /** The real map with its request delay, with controlled resource scheduling. */
    function createZoomService(): {service: FootprintsService; map: MapService; view: View} {
        vi.useFakeTimers();
        TestBed.overrideProvider(MapService, {useFactory: (): MapService => new MapService()});
        const map = TestBed.inject(MapService);
        const view = new View({center: [0, 0], zoom: 5});
        map.setView(view);
        map.setViewportSize({extent: [0, 0, 1, 1], resolution: 1});
        // like the map, publishes the viewport of the view when requests resume
        map.registerMapComponent({
            emitViewportSize: (): void => map.setViewportSize({extent: [0, 0, 1, 1], resolution: view.getResolution()!}),
        } as MapContainerComponent);
        map.requestDebounceMs.set(400);
        const service = createService();
        openCalendar(service);
        service.overlayVisible.set(true);
        return {service, map, view};
    }

    async function flushRequests(): Promise<void> {
        for (let i = 0; i < 6; i++) {
            TestBed.tick();
            await vi.advanceTimersByTimeAsync(0);
        }
    }

    it('starts dates and coverage on the shared zoom deadline using the final viewport', async () => {
        const {map, view} = createZoomService();
        await flushRequests();
        getFootprints.mockClear();
        // moveend can be later than the zoom gesture's end; resume must refresh the viewport first.
        map.registerMapComponent({
            emitViewportSize: (): void => map.setViewportSize({extent: [10, 10, 12, 12], resolution: 0.25}),
        } as MapContainerComponent);
        view.setZoom(6);
        map.setViewportSize({extent: [0, 0, 2, 2], resolution: 0.5});
        await flushRequests();
        await vi.advanceTimersByTimeAsync(300);
        view.setZoom(7);
        await flushRequests();
        await vi.advanceTimersByTimeAsync(399);
        expect(getFootprints).not.toHaveBeenCalled();

        await vi.advanceTimersByTimeAsync(1);
        await flushRequests();
        expect(getFootprints).toHaveBeenCalledWith(
            'graph',
            expect.objectContaining({includeAreas: false, spatialBounds: '9.9,9.9,12.1,12.1'}),
            expect.anything(),
        );
        expect(getFootprints).toHaveBeenCalledWith(
            'graph',
            expect.objectContaining({includeAreas: true, spatialBounds: '9.5,9.5,12.5,12.5'}),
            expect.anything(),
        );
    });

    it('does not request footprints between a paused fractional pinch and its snap animation', async () => {
        const {view} = createZoomService();
        view.setConstrainResolution(true);
        await flushRequests();
        getFootprints.mockClear();
        view.beginInteraction();
        view.setZoom(5.4);
        await flushRequests();
        await vi.advanceTimersByTimeAsync(1000);
        view.endInteraction(400, -1);
        expect(view.getAnimating()).toBe(true);
        await flushRequests();
        expect(getFootprints).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(799);
        await flushRequests();
        expect(getFootprints).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(50);
        await flushRequests();
        expect(getFootprints).toHaveBeenCalled();
    });

    it('holds both queries through a paused pinch and resumes them when the gesture ends', async () => {
        const {view} = createZoomService();
        await flushRequests();
        getFootprints.mockClear();
        view.beginInteraction();
        view.setZoom(6);
        await flushRequests();
        await vi.advanceTimersByTimeAsync(1000);
        expect(getFootprints).not.toHaveBeenCalled();
        view.endInteraction(0);
        await flushRequests();
        expect(boxesRequests()).toBe(1);
        expect(getFootprints.mock.calls.some(([, query]) => query.includeAreas === false)).toBe(true);
    });

    const boxesStarts = (): number[] =>
        getFootprints.mock.calls
            .filter(([, query]) => query.includeAreas === true)
            .map(([, query]) => Date.parse((query.timeInterval ?? '').split('/')[0]));

    it('asks for the dates and boxes of a panned view only after the view rests', async () => {
        const {map, view} = createZoomService();
        await flushRequests();
        getFootprints.mockClear();
        map.registerMapComponent({
            emitViewportSize: (): void => map.setViewportSize({extent: [20, 20, 21, 21], resolution: 1}),
        } as MapContainerComponent);
        view.beginInteraction();
        view.setCenter([100, 100]);
        map.setViewportSize({extent: [10, 10, 11, 11], resolution: 1});
        await flushRequests();
        await vi.advanceTimersByTimeAsync(1000);
        await flushRequests();
        expect(getFootprints).not.toHaveBeenCalled();

        view.endInteraction(0);
        await flushRequests();
        expect(getFootprints).toHaveBeenCalledWith(
            'graph',
            expect.objectContaining({includeAreas: true, spatialBounds: '19.75,19.75,21.25,21.25'}),
            expect.anything(),
        );
        expect(getFootprints.mock.calls.some(([, query]) => query.includeAreas === false)).toBe(true);
    });

    it('does not abort the queries of the view when panning starts', async () => {
        const signals: AbortSignal[] = [];
        getFootprints.mockImplementation((_id, _query, abortSignal) => {
            signals.push(abortSignal!);
            return new Promise(() => undefined);
        });
        const {view} = createZoomService();
        await flushRequests();
        expect(signals).toHaveLength(2);
        view.setCenter([100, 100]);
        await flushRequests();
        expect(signals.some((abortSignal) => abortSignal.aborted)).toBe(false);
    });

    it('asks for the boxes of the last of quickly picked dates only, after the selection rests', async () => {
        const {service} = createZoomService();
        await flushRequests();
        getFootprints.mockClear();
        for (let day = 2; day <= 5; day++) {
            projectTime.set(new Time(Date.UTC(2026, 3, day)));
            await flushRequests();
            await vi.advanceTimersByTimeAsync(100);
        }
        expect(service.time()?.start.valueOf()).toBe(Date.UTC(2026, 3, 5));
        expect(boxesStarts()).toEqual([]);
        expect(service.overlayLayer.getSource()!.getFeatures()).toHaveLength(0);

        await vi.advanceTimersByTimeAsync(300);
        await flushRequests();
        expect(service.requestTime()?.start.valueOf()).toBe(Date.UTC(2026, 3, 5));
        expect(boxesStarts()).toEqual([Date.UTC(2026, 3, 5)]);
    });

    it('asks for the boxes of a date picked while zooming when the zoom settles, once', async () => {
        const {view} = createZoomService();
        await flushRequests();
        getFootprints.mockClear();
        view.setZoom(6);
        projectTime.set(new Time(Date.UTC(2026, 3, 2)));
        await flushRequests();
        await vi.advanceTimersByTimeAsync(399);
        await flushRequests();
        expect(boxesStarts()).toEqual([]);
        await vi.advanceTimersByTimeAsync(1);
        await flushRequests();
        expect(boxesStarts()).toEqual([Date.UTC(2026, 3, 2)]);
    });

    it('keeps dates and cached polygons while zooming waits', async () => {
        const step = {
            time: {start: Date.UTC(2026, 3, 1), end: Date.UTC(2026, 3, 2)},
            status: TimeStepFootprintStatus.Data,
            bounds: [{upperLeftCoordinate: {x: 0, y: 1}, lowerRightCoordinate: {x: 1, y: 0}}],
        };
        getFootprints.mockResolvedValue({...FOOTPRINTS, steps: [step]});
        const {service, view} = createZoomService();
        await flushRequests();
        const dates = service.steps();
        const coverage = service.viewCoverage();
        expect(dates.length).toBeGreaterThan(0);
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(1);
        view.setZoom(6);
        await flushRequests();
        expect(service.steps()).toBe(dates);
        expect(service.isLoading()).toBe(false);
        expect(service.overlayLoading()).toBe(false);
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(1);
        expect(service.viewCoverage()).toBe(coverage);
    });

    it('shows loading only while the queries after the zoom delay are active', async () => {
        const {service, view} = createZoomService();
        await flushRequests();
        const complete: Array<() => void> = [];
        getFootprints.mockClear().mockImplementation(() => new Promise((resolve) => complete.push(() => resolve(FOOTPRINTS))));
        view.setZoom(6);
        await flushRequests();
        expect(service.isLoading()).toBe(false);
        expect(service.overlayLoading()).toBe(false);
        await vi.advanceTimersByTimeAsync(399);
        await flushRequests();
        expect(getFootprints).not.toHaveBeenCalled();
        expect(service.isLoading()).toBe(false);
        expect(service.overlayLoading()).toBe(false);

        await vi.advanceTimersByTimeAsync(1);
        await flushRequests();
        expect(service.isLoading()).toBe(true);
        expect(service.overlayLoading()).toBe(true);
        for (let i = 0; i < 4; i++) {
            for (const finish of complete.splice(0)) finish();
            await flushRequests();
        }
        expect(service.isLoading()).toBe(false);
        expect(service.overlayLoading()).toBe(false);
    });

    it('asks for the boxes of its step alone', async () => {
        const service = createService();

        service.overlayVisible.set(true);
        await settle();
        expect(boxesRequests()).toBe(1);
        expect(getFootprints).toHaveBeenCalledWith('graph', expect.objectContaining({limit: 1}), expect.anything());
    });

    it('asks for the metadata, dates and boxes with the bindings of the layer, and again for other values', async () => {
        const service = createService();
        service.layer.set({key: 'provider/layer', processingGraphId: () => registerLayer('provider', 'layer'), bindings: {shift: 1}});
        service.datesNeeded.set(true);
        openCalendar(service);
        service.overlayVisible.set(true);
        await settle();
        expect(getMetadata).toHaveBeenLastCalledWith('graph', {shift: 1});
        expect(getFootprints).toHaveBeenCalledWith(
            'graph',
            expect.objectContaining({includeAreas: false, bindings: {shift: 1}}),
            expect.anything(),
        );
        expect(getFootprints).toHaveBeenCalledWith(
            'graph',
            expect.objectContaining({includeAreas: true, bindings: {shift: 1}}),
            expect.anything(),
        );

        // the same values in a new object ask for nothing again
        const requests = getFootprints.mock.calls.length;
        service.layer.set({key: 'provider/layer', processingGraphId: () => registerLayer('provider', 'layer'), bindings: {shift: 1}});
        await settle();
        expect(getFootprints.mock.calls.length).toBe(requests);

        service.layer.set({key: 'provider/layer', processingGraphId: () => registerLayer('provider', 'layer'), bindings: {shift: 2}});
        await settle();
        expect(getMetadata).toHaveBeenLastCalledWith('graph', {shift: 2});
        expect(getFootprints).toHaveBeenLastCalledWith('graph', expect.objectContaining({bindings: {shift: 2}}), expect.anything());
    });

    it('asks for no boxes where the map does not load the tiles of the layer', async () => {
        const service = createService();
        service.overlayBlocked.set(true);
        service.overlayVisible.set(true);
        await settle();
        expect(boxesRequests()).toBe(0);

        service.overlayBlocked.set(false);
        await settle();
        expect(boxesRequests()).toBe(1);
    });

    it('keeps temporal availability while zoom-blocked, clears cached polygons and resumes coverage when allowed', async () => {
        const box = {upperLeftCoordinate: {x: 0, y: 1}, lowerRightCoordinate: {x: 1, y: 0}};
        const step = {time: {start: Date.UTC(2026, 3, 1), end: Date.UTC(2026, 3, 2)}, status: TimeStepFootprintStatus.Data, bounds: [box]};
        getFootprints.mockImplementation((_id, query) => {
            if (query.includeAreas === true) return Promise.resolve({...FOOTPRINTS, steps: [step]});
            const [start, end] = query.timeInterval!.split('/').map(Date.parse);
            return Promise.resolve({...FOOTPRINTS, steps: start <= step.time.start && step.time.start < end ? [step] : []});
        });
        const service = createService();
        service.datesNeeded.set(true);
        openCalendar(service);
        service.overlayVisible.set(true);
        await settle();
        expect(boxesRequests()).toBe(1);
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(1);
        expect(service.steps()).toHaveLength(1);

        service.overlayBlocked.set(true);
        TestBed.tick();
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(0);
        expect(service.steps()).toHaveLength(1);
        const availabilityBefore = getFootprints.mock.calls.filter(([, query]) => query.includeAreas === false).length;
        viewport.set({extent: [-10, -10, 10, 10], resolution: 2});
        await settle();
        expect(boxesRequests()).toBe(1);
        expect(getFootprints.mock.calls.filter(([, query]) => query.includeAreas === false).length).toBeGreaterThan(availabilityBefore);
        expect(service.steps()).toHaveLength(1);
        expect(service.viewCoverage()).toBeUndefined();

        service.overlayBlocked.set(false);
        await settle();
        expect(boxesRequests()).toBe(2);
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(1);
        service.overlayVisible.set(false);
        TestBed.tick();
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(0);
    });

    it('aborts polygon searches when zoom becomes blocked without aborting temporal availability', async () => {
        const coverageSignals: AbortSignal[] = [];
        getFootprints.mockImplementation((_id, query, abortSignal) => {
            if (query.includeAreas === true) {
                coverageSignals.push(abortSignal!);
                return new Promise(() => undefined);
            }
            return Promise.resolve(FOOTPRINTS);
        });
        const service = createService();
        service.datesNeeded.set(true);
        service.overlayVisible.set(true);
        await settle();
        expect(coverageSignals).toHaveLength(1);
        expect(coverageSignals[0].aborted).toBe(false);
        service.overlayBlocked.set(true);
        await settle();
        expect(coverageSignals[0].aborted).toBe(true);
        expect(service.overlayLoading()).toBe(false);
        expect(service.overlayLayer.getSource()?.getFeatures()).toHaveLength(0);
        expect(getFootprints.mock.calls.some(([, query, abortSignal]) => query.includeAreas === false && !abortSignal?.aborted)).toBe(true);
    });

    it('asks the calendar for time steps only', async () => {
        const service = createService();

        openCalendar(service);
        await settle();

        const windowRequests = getFootprints.mock.calls.filter(([, query]) => query.limit === 100);
        expect(windowRequests.length).toBeGreaterThan(0);
        expect(windowRequests.every(([, query]) => query.includeAreas === false)).toBe(true);
    });

    it('asks for the graph of the layer the app set', async () => {
        const service = createService('selected-provider', 'selected-layer');

        service.overlayVisible.set(true);
        await settle();

        expect(registerLayer).toHaveBeenCalledWith('selected-provider', 'selected-layer');
        expect(registerLayer).not.toHaveBeenCalledWith('provider', 'layer');
    });

    it('asks for the boxes of an area around the view, so scenes do not end at the edge of the view', async () => {
        const service = createService();

        service.overlayVisible.set(true);
        openCalendar(service);
        await settle();

        const bounds = (includeAreas: boolean): string | undefined =>
            getFootprints.mock.calls.find(([, query]) => query.includeAreas === includeAreas)?.[1].spatialBounds;
        expect(bounds(true)).toBe('-0.25,-0.25,1.25,1.25');
        expect(bounds(false)).toBe('-0.05,-0.05,1.05,1.05');
    });

    it('asks no dates for a view moved inside the buffer of the asked one, but for a view leaving it', async () => {
        const datesRequests = (): number => getFootprints.mock.calls.filter(([, query]) => query.includeAreas === false).length;
        const service = createService();
        service.datesNeeded.set(true);
        await settle();
        const asked = datesRequests();
        expect(asked).toBeGreaterThan(0);

        viewport.set({extent: [0.04, -0.04, 1.04, 0.96], resolution: 1});
        await settle();
        expect(datesRequests()).toBe(asked);

        viewport.set({extent: [0.1, 0, 1.1, 1], resolution: 1});
        await settle();
        expect(datesRequests()).toBeGreaterThan(asked);
    });

    it('asks no boxes for a view moved inside the margin of the asked one, but for a view leaving it', async () => {
        const service = createService();
        service.overlayVisible.set(true);
        await settle();
        const asked = boxesRequests();
        expect(asked).toBe(1);

        viewport.set({extent: [0.1, 0, 1.1, 1], resolution: 1});
        await settle();
        expect(boxesRequests()).toBe(asked);

        viewport.set({extent: [0.5, 0, 1.5, 1], resolution: 1});
        await settle();
        expect(boxesRequests()).toBe(asked + 1);
    });

    it('keeps the boxes of the date while those of a moved view load', async () => {
        const box = {upperLeftCoordinate: {x: 0, y: 1}, lowerRightCoordinate: {x: 1, y: 0}};
        getFootprints.mockResolvedValueOnce({
            ...FOOTPRINTS,
            steps: [{time: {start: Date.UTC(2026, 3, 1), end: Date.UTC(2026, 3, 2)}, status: TimeStepFootprintStatus.Data, bounds: [box]}],
        });
        const service = createService();
        const boxesOnMap = (): number => service.overlayLayer.getSource()?.getFeatures().length ?? 0;
        service.overlayVisible.set(true);
        await settle();
        expect(boxesOnMap()).toBe(1);
        expect(service.overlayLayer.getOpacity()).toBe(1);

        // the boxes of the moved view do not arrive
        getFootprints.mockReturnValue(new Promise(() => undefined));
        viewport.set({extent: [0, 0, 2, 2], resolution: 1});
        await settle();

        expect(boxesRequests()).toBe(2);
        expect(boxesOnMap()).toBe(1);
        // faded, so they are not taken for the boxes of the moved view
        expect(service.overlayLayer.getOpacity()).toBeLessThan(1);
    });

    it('clears the boxes of a layer at once when another layer is set on the same date', async () => {
        const box = {upperLeftCoordinate: {x: 0, y: 1}, lowerRightCoordinate: {x: 1, y: 0}};
        getFootprints.mockResolvedValueOnce({
            ...FOOTPRINTS,
            steps: [{time: {start: Date.UTC(2026, 3, 1), end: Date.UTC(2026, 3, 2)}, status: TimeStepFootprintStatus.Data, bounds: [box]}],
        });
        const service = createService();
        const boxesOnMap = (): number => service.overlayLayer.getSource()?.getFeatures().length ?? 0;
        service.overlayVisible.set(true);
        await settle();
        expect(boxesOnMap()).toBe(1);

        // the boxes of the other layer do not arrive
        getFootprints.mockReturnValue(new Promise(() => undefined));
        service.layer.set({key: 'provider/other', processingGraphId: () => registerLayer('provider', 'other')});
        await settle();

        expect(boxesOnMap()).toBe(0);
    });

    it('asks for the graph of a layer once, however often the view changes', async () => {
        const service = createService();

        service.overlayVisible.set(true);
        openCalendar(service);
        await settle();
        await settle();

        expect(getFootprints.mock.calls.length).toBeGreaterThan(1);
        expect(registerLayer).toHaveBeenCalledTimes(1);
    });

    it('registers the graph of a layer again for another session', async () => {
        const service = createService();
        service.overlayVisible.set(true);
        openCalendar(service);
        await settle();
        expect(registerLayer).toHaveBeenCalledTimes(1);

        sessionToken.set('another session');
        await settle();
        service.layer.set({key: 'provider/layer', processingGraphId: () => registerLayer('provider', 'layer')});
        service.timeStepOverride.set({durationAmount: 2, durationUnit: 'days'});
        await settle();
        expect(registerLayer).toHaveBeenCalledTimes(2);
    });

    it('asks once when the app sets the same layer and time step again', async () => {
        const service = createService();
        service.overlayVisible.set(true);
        openCalendar(service);
        await settle();
        const requests = getFootprints.mock.calls.length;

        service.layer.set({key: 'provider/layer', processingGraphId: () => registerLayer('provider', 'layer')});
        service.timeStepOverride.set({durationAmount: 1, durationUnit: 'days'});
        await settle();
        expect(getFootprints.mock.calls.length).toBe(requests);
    });

    it('does not load the days of the calendar while only the overlay is on', async () => {
        const service = createService();

        service.overlayVisible.set(true);
        await settle();

        expect(boxesRequests()).toBe(1);
        expect(getFootprints.mock.calls.filter(([, query]) => query.limit === 100)).toHaveLength(0);
    });

    it('reports a failed request of the overlay instead of throwing', async () => {
        getFootprints.mockRejectedValue(new Error('server error'));
        const service = createService();

        service.overlayVisible.set(true);
        await settle();

        expect(service.hasError()).toBe(true);
        expect(() => service.tooLarge()).not.toThrow();
        expect(service.viewCoverage()).toBeUndefined();
    });

    it('loads the dates after the metadata of the layer failed once, and tells when the dates fail', async () => {
        getMetadata.mockRejectedValueOnce(new Error('server error'));
        const service = createService();
        service.datesNeeded.set(true);
        await settle();
        // the dates asked for the graph again
        expect(getMetadata).toHaveBeenCalledTimes(2);
        expect(getFootprints).toHaveBeenCalled();
        expect(service.datesFailed()).toBe(false);

        getFootprints.mockRejectedValue(new Error('server error'));
        viewport.set({extent: [5, 5, 6, 6], resolution: 1});
        await settle();
        expect(service.datesFailed()).toBe(true);

        getFootprints.mockResolvedValue(FOOTPRINTS);
        service.retryDates();
        await settle();
        expect(service.datesFailed()).toBe(false);
    });

    it("uses the time step the app sets instead of the project's", () => {
        const service = createService();
        expect(service.timeStep()?.durationUnit).toBe('days');

        service.timeStepOverride.set({durationAmount: 1, durationUnit: 'months'});
        expect(service.timeStep()?.durationUnit).toBe('months');
    });

    describe('views coarser than the time step', () => {
        const DAY = 24 * 60 * 60 * 1000;
        /** A server with data on every day, which answers `stepsPerAnswer` days and the cursor to the next one. */
        const answerDays =
            (stepsPerAnswer: number) =>
            (_: string, query: {timeInterval?: string}): Promise<RasterFootprints> => {
                const [start, end] = (query.timeInterval ?? '').split('/').map((time) => Date.parse(time));
                const answerEnd = Math.min(start + stepsPerAnswer * DAY, end);
                const steps = [];
                for (let time = start; time < answerEnd; time += DAY) {
                    steps.push({time: {start: time, end: time + DAY}, status: TimeStepFootprintStatus.Data, bounds: []});
                }
                return Promise.resolve({...FOOTPRINTS, steps, next: answerEnd < end ? {start: answerEnd, end: answerEnd + DAY} : null});
            };

        it('loads the whole year of daily data in the year view by following the cursor', async () => {
            getFootprints.mockImplementation(answerDays(100));
            const service = createService();
            service.calendarOpen.set(true);
            service.showDate(new Date(2026, 3, 1), 'year');
            await settle();

            // January, then four answers of 100 days
            expect(getFootprints).toHaveBeenCalledTimes(5);
            expect(service.dateClass(new Date(2026, 11, 1), 'year')).not.toEqual([]);
            expect(service.steps().length).toBe(365);
        });

        it('asks for the rest after the last step, so a step over the end of the first month is not loaded twice', async () => {
            // steps of ten days from the fifth of April, so 25 April to 5 May crosses the end of the
            // first request (the month); answered whole and without a cursor
            const TEN_DAYS = 10 * DAY;
            const origin = Date.UTC(2026, 3, 5);
            getFootprints.mockImplementation((_, query) => {
                const [start, end] = (query.timeInterval ?? '').split('/').map((time) => Date.parse(time));
                const steps = [];
                for (let time = origin + Math.floor((start - origin) / TEN_DAYS) * TEN_DAYS; time < end; time += TEN_DAYS) {
                    steps.push({time: {start: time, end: time + TEN_DAYS}, status: TimeStepFootprintStatus.Data, bounds: []});
                }
                return Promise.resolve({...FOOTPRINTS, steps});
            });
            const service = createService();
            service.timeStepOverride.set({durationAmount: 10, durationUnit: 'days'});
            service.datesNeeded.set(true);
            await settle();

            const starts = service.steps().map((step) => step.time.start);
            expect(starts.length).toBeGreaterThan(3);
            expect(new Set(starts).size).toBe(starts.length);
        });

        it('moves the window of dates with the layer, so a layer with longer steps has its steps before the time too', async () => {
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(getFootprints.mock.calls[0][1].timeInterval?.split('/')[0]).toBe('2026-03-01T00:00:00.000Z');

            // another layer with yearly steps, on the same selected 1 April 2026
            getFootprints.mockClear();
            service.layer.set({key: 'provider/yearly', processingGraphId: () => registerLayer('provider', 'yearly')});
            service.timeStepOverride.set({durationAmount: 1, durationUnit: 'years'});
            await settle();
            // a first request with the old window may go out before the window moves; it is aborted
            const starts = getFootprints.mock.calls.map(([, query]) => query.timeInterval?.split('/')[0]);
            expect(starts).toContain('2019-04-01T00:00:00.000Z');
            expect(service.steps()).toEqual([]);
        });

        it('asks the month first for daily steps, but the whole window at once for steps of a month or more', async () => {
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            const end = (call: number): number => Date.parse((getFootprints.mock.calls[call][1].timeInterval ?? '').split('/')[1]);
            // the month of the start of the window, which begins a week before the selected 1 April
            expect(getFootprints.mock.calls[0][1].timeInterval?.split('/')[0]).toBe('2026-03-01T00:00:00.000Z');
            expect(end(0)).toBe(Date.UTC(2026, 3, 1));

            // a quarter fills the first month alone, which would show one long step in a strip of dates
            getFootprints.mockClear();
            service.timeStepOverride.set({durationAmount: 3, durationUnit: 'months'});
            await settle();
            expect(end(0)).toBeGreaterThan(Date.UTC(2026, 4, 1));
        });

        it('asks for no dates before the data starts or after now', async () => {
            // daily data from 20 March 2026, and now is 10 April 2026
            dataTime = new Time(Date.UTC(2026, 2, 20), Date.UTC(2030, 0, 1));
            vi.setSystemTime(Date.UTC(2026, 3, 10));
            getFootprints.mockImplementation(answerDays(100));
            const service = createService();
            service.datesNeeded.set(true);
            await settle();

            const intervals = getFootprints.mock.calls.map(([, query]) => (query.timeInterval ?? '').split('/').map(Date.parse));
            expect(Math.min(...intervals.map(([start]) => start))).toBe(Date.UTC(2026, 2, 20));
            // now runs on from 10 April during the test
            const end = Math.max(...intervals.map(([, intervalEnd]) => intervalEnd));
            expect(end).toBeGreaterThanOrEqual(Date.UTC(2026, 3, 10));
            expect(end).toBeLessThan(Date.UTC(2026, 3, 10, 0, 1));
            // the loaded dates reach both ends, so there are no dates to look for beyond them
            expect(service.datesReachTimeRange(1)).toBe(true);
            expect(service.datesReachTimeRange(-1)).toBe(true);
            expect(service.dateBeyondLoaded(1)).toBeUndefined();
            expect(service.dateFilter(new Date(2026, 2, 19))).toBe(false);
            expect(service.dateFilter(new Date(2026, 2, 20))).toBe(true);
            expect(service.dateFilter(new Date(2026, 3, 11))).toBe(false);
        });

        it('loads the dates of a day picked in another month, although the calendar closes before the time changes', async () => {
            // a server with data on every day, whose window of the date before the pick answers late
            let answerLate: () => void = () => undefined;
            getFootprints.mockImplementation((_id, query) => {
                const [start, end] = (query.timeInterval ?? '').split('/').map((t) => Date.parse(t));
                const answer = answerDays(100)(_id, query);
                return start <= Date.UTC(2026, 3, 1) && Date.UTC(2026, 3, 1) < end
                    ? new Promise((resolve) => (answerLate = (): void => resolve(answer)))
                    : answer;
            });
            const service = createService();
            service.datesNeeded.set(true);
            // the calendar shows November 2025 and loads it
            service.calendarOpen.set(true);
            service.showDate(new Date(2025, 10, 1), 'month');
            await settle();
            // a day of it is picked: the calendar closes first, then the time changes
            service.calendarOpen.set(false);
            await settle();
            projectTime.set(new Time(Date.UTC(2025, 10, 20)));
            await settle();
            answerLate();
            await settle();
            expect(service.isLoading()).toBe(false);
            expect(service.selectedOutsideData()).toBeUndefined();
            expect(service.stepsAround(1).map((step) => step.time.start)).toEqual([Date.UTC(2025, 10, 20)]);
        });

        it('shows no dates of a window whose later page failed, and tells that it failed', async () => {
            // the first page, the month the window starts in, answers; the next one fails
            getFootprints.mockImplementation((id, query) => {
                const [start] = (query.timeInterval ?? '').split('/').map((t) => Date.parse(t));
                return start < Date.UTC(2026, 3, 1) ? answerDays(100)(id, query) : Promise.reject(new Error('rate limited'));
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.datesFailed()).toBe(true);
            expect(service.isLoading()).toBe(false);
            expect(service.steps()).toEqual([]);
            expect(service.selectedOutsideData()).toBeUndefined();
        });

        it('loads the last dates of data that ends before the selected date, so it can tell the nearest', async () => {
            // the selected date is 1 April 2026, the data ends with 2025
            dataTime = new Time(Date.UTC(2020, 0, 1), Date.UTC(2026, 0, 1));
            getFootprints.mockImplementation(answerDays(100));
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.steps().at(-1)?.time).toEqual({start: Date.UTC(2025, 11, 31), end: Date.UTC(2026, 0, 1)});
            expect(service.selectedOutsideData()).toMatchObject({direction: 1, step: {time: {start: Date.UTC(2025, 11, 31)}}});
        });

        it('loads the first dates of data that starts after the selected date, so it can tell the nearest', async () => {
            dataTime = new Time(Date.UTC(2026, 5, 1), Date.UTC(2030, 0, 1));
            vi.setSystemTime(Date.UTC(2026, 8, 1));
            getFootprints.mockImplementation(answerDays(100));
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.steps()[0]?.time.start).toBe(Date.UTC(2026, 5, 1));
            expect(service.selectedOutsideData()).toMatchObject({direction: -1, step: {time: {start: Date.UTC(2026, 5, 1)}}});
        });

        it('asks for a window of 36 months of monthly data, not 100 steps', async () => {
            // now far after the window, so it does not end the window
            vi.setSystemTime(Date.UTC(2035, 0, 1));
            const service = createService();
            service.timeStepOverride.set({durationAmount: 1, durationUnit: 'months'});
            service.datesNeeded.set(true);
            await settle();

            const [start, end] = (getFootprints.mock.calls[0][1].timeInterval ?? '').split('/');
            // seven months before the selected 1 April 2026, and 36 months from there
            expect(start).toBe('2025-09-01T00:00:00.000Z');
            expect(end).toBe('2028-09-01T00:00:00.000Z');
        });

        it('stops following the cursor after eight requests', async () => {
            getFootprints.mockImplementation(answerDays(1));
            const service = createService();
            service.calendarOpen.set(true);
            service.showDate(new Date(2026, 3, 1), 'year');
            await settle();

            expect(getFootprints).toHaveBeenCalledTimes(8);
        });

        it('asks nothing and marks nothing in the view of years for daily data', async () => {
            getFootprints.mockImplementation(answerDays(100));
            const service = createService();
            service.calendarOpen.set(true);
            service.showDate(new Date(2026, 3, 1), 'multi-year');
            await settle();

            expect(getFootprints).not.toHaveBeenCalled();
            expect(service.calendarHint('multi-year')).toBeDefined();

            // the steps of an earlier view do not mark their year alone
            service.showDate(new Date(2026, 3, 1), 'month');
            await settle();
            expect(service.dateClass(new Date(2026, 3, 1), 'month')).not.toEqual([]);
            expect(service.dateClass(new Date(2026, 0, 1), 'multi-year')).toEqual([]);
        });
    });

    describe('dates of the layer next to the calendar', () => {
        const day = (d: number, status: TimeStepFootprintStatus): RasterFootprints['steps'][number] => ({
            time: {start: Date.UTC(2026, 3, d), end: Date.UTC(2026, 3, d + 1)},
            status,
            bounds: [],
        });
        const steps = [
            day(-3, TimeStepFootprintStatus.Data),
            day(-1, TimeStepFootprintStatus.Empty),
            day(1, TimeStepFootprintStatus.Data),
            day(3, TimeStepFootprintStatus.Data),
            day(9, TimeStepFootprintStatus.Data),
        ];

        /** The first request of the dates answers `steps`. The coverage of the selected date is asked for next to it. */
        function answerDates(dates: RasterFootprints['steps'], coverage: RasterFootprints = FOOTPRINTS): void {
            let isFirst = true;
            getFootprints.mockImplementation((_id, query) => {
                if (query.includeAreas === true) return Promise.resolve(coverage);
                const answer = isFirst ? {...FOOTPRINTS, steps: dates} : FOOTPRINTS;
                isFirst = false;
                return Promise.resolve(answer);
            });
        }

        it('loads the window of the selected time without the calendar when the app needs the dates', async () => {
            const service = createService();
            await settle();
            expect(getFootprints).not.toHaveBeenCalled();

            service.datesNeeded.set(true);
            await settle();

            const windowRequests = getFootprints.mock.calls.filter(([, query]) => query.limit === 100);
            expect(windowRequests.length).toBeGreaterThan(0);
            expect(windowRequests.every(([, query]) => query.includeAreas === false)).toBe(true);
        });

        it('does not load the dates again when the calendar opens on dates the app shows already', async () => {
            answerDates(Array.from({length: 100}, (_, i) => day(1 + i, TimeStepFootprintStatus.Data)));
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            const requests = getFootprints.mock.calls.length;

            openCalendar(service);
            await settle();

            expect(getFootprints.mock.calls.length).toBe(requests);
        });

        it('does not load the dates again when the calendar opens on the month of today', async () => {
            // today is 10 April 2026, the selected date the first of it
            vi.setSystemTime(Date.UTC(2026, 3, 10));
            // March 1, where the window starts, up to today
            answerDates(Array.from({length: 41}, (_, i) => day(i - 30, TimeStepFootprintStatus.Data)));
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            const requests = getFootprints.mock.calls.length;

            openCalendar(service);
            await settle();

            expect(getFootprints.mock.calls.length).toBe(requests);
        });

        it('offers only the dates with data in the calendar and finds the nearest ones around the selected time', async () => {
            answerDates(steps);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();

            expect(service.dateFilter(new Date(2026, 3, 1))).toBe(true);
            expect(service.dateFilter(new Date(2026, 2, 30))).toBe(false);
            // not loaded, so it may have data
            expect(service.dateFilter(new Date(2026, 5, 1))).toBe(true);
            expect(service.dateWithData(1)?.start.valueOf()).toBe(Date.UTC(2026, 3, 3));
            expect(service.dateWithData(-1)?.start.valueOf()).toBe(Date.UTC(2026, 3, -3));
            // where to look on once no date with data is left in the loaded ones
            expect(service.dateBeyondLoaded(1)?.start.valueOf()).toBe(Date.UTC(2026, 3, 10));
            expect(service.dateBeyondLoaded(-1)?.start.valueOf()).toBe(Date.UTC(2026, 3, -4));
            expect(service.stepsAround(3).map((step) => step.time.start)).toEqual(steps.slice(1, 4).map((step) => step.time.start));
        });

        it('tells nothing about the selected date from a month the open calendar shows without it', async () => {
            // a step with data on every day that is asked for
            getFootprints.mockImplementation((_id, query) => {
                if (query.includeAreas === true) return Promise.resolve(FOOTPRINTS);
                const [start, end] = (query.timeInterval ?? '').split('/').map((time) => Date.parse(time));
                const days = Array.from({length: Math.round((end - start) / 86_400_000)}, (_, i) => ({
                    time: {start: start + i * 86_400_000, end: start + (i + 1) * 86_400_000},
                    status: TimeStepFootprintStatus.Data,
                    bounds: [],
                }));
                return Promise.resolve({...FOOTPRINTS, steps: days});
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.stepsAround(3)).toHaveLength(3);

            // the calendar pages back to a month before the selected date
            service.calendarOpen.set(true);
            service.showDate(new Date(2025, 0, 1), 'month');
            await settle();
            expect(service.steps().length).toBeGreaterThan(0);
            expect(service.selectedOutsideData()).toBeUndefined();
            expect(service.stepsAround(3)).toEqual([]);
            expect(service.dateWithData(-1)).toBeUndefined();
        });

        it('starts the window of steps below a day shortly before the selected time, not at the month start', async () => {
            const service = createService();
            service.timeStepOverride.set({durationAmount: 1, durationUnit: 'hours'});
            service.datesNeeded.set(true);
            await settle();
            const starts = getFootprints.mock.calls
                .filter(([, query]) => query.includeAreas === false)
                .map(([, query]) => Date.parse((query.timeInterval ?? '').split('/')[0]));
            // the selected time is the first of the month: seven hours before it, in the month before
            expect(starts[0]).toBe(Date.UTC(2026, 2, 31, 17));
        });

        it('shows the last dates of the data, without one selected, where the selected date lies after them', async () => {
            answerDates([
                day(-4, TimeStepFootprintStatus.Data),
                day(-3, TimeStepFootprintStatus.Empty),
                day(-2, TimeStepFootprintStatus.Data),
            ]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.stepsAround(2).map((step) => step.time.start)).toEqual([Date.UTC(2026, 3, -3), Date.UTC(2026, 3, -2)]);
            expect(service.selectedOutsideData()).toEqual({direction: 1, step: day(-2, TimeStepFootprintStatus.Data)});
        });

        it('points after the data to its last date with scenes in the view, else to its last date', async () => {
            answerDates([
                day(-4, TimeStepFootprintStatus.Data),
                day(-3, TimeStepFootprintStatus.Unknown),
                day(-2, TimeStepFootprintStatus.Empty),
            ]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            // a date the data source cannot tell may have scenes
            expect(service.selectedOutsideData()).toEqual({direction: 1, step: day(-3, TimeStepFootprintStatus.Unknown)});
        });

        it('tells by the time of the data that the selected date lies before it where no dates are loaded', async () => {
            // the data starts on 1 June 2026, after the selected date, and the view has no dates, e.g. too many searches
            dataTime = new Time(Date.UTC(2026, 5, 1), Date.UTC(2030, 0, 1));
            vi.setSystemTime(Date.UTC(2026, 8, 1));
            getFootprints.mockResolvedValue({...FOOTPRINTS, steps: []});
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.steps()).toEqual([]);
            expect(service.selectedOutsideData()).toMatchObject({direction: -1, step: {time: {start: Date.UTC(2026, 5, 1)}}});
        });

        it('tells by the time of the data that the selected date lies after it, at the start of the day of its end', async () => {
            // the data ends at noon on 15 February 2026, before the selected date, and the view has no dates
            dataTime = new Time(Date.UTC(2020, 0, 1), Date.UTC(2026, 1, 15, 12));
            getFootprints.mockResolvedValue({...FOOTPRINTS, steps: []});
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedOutsideData()).toMatchObject({direction: 1, step: {time: {start: Date.UTC(2026, 1, 15)}}});
        });

        it('tells nothing by the time of the data while the open calendar shows a month with dates but without the time', async () => {
            // daily data until 15 February 2026, the selected date 1 April lies after it
            dataTime = new Time(Date.UTC(2020, 0, 1), Date.UTC(2026, 1, 15));
            // a step with data on every day that is asked for
            getFootprints.mockImplementation((_id, query) => {
                const [start, end] = (query.timeInterval ?? '').split('/').map((time) => Date.parse(time));
                const days = Array.from({length: Math.round((end - start) / 86_400_000)}, (_, i) => ({
                    time: {start: start + i * 86_400_000, end: start + (i + 1) * 86_400_000},
                    status: TimeStepFootprintStatus.Data,
                    bounds: [],
                }));
                return Promise.resolve({...FOOTPRINTS, steps: days});
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedOutsideData()?.direction).toBe(1);

            // the calendar shows January, whose dates are loaded but do not hold the selected date
            service.calendarOpen.set(true);
            service.showDate(new Date(2026, 0, 1), 'month');
            await settle();
            expect(service.steps().length).toBeGreaterThan(0);
            expect(service.selectedOutsideData()).toBeUndefined();
        });

        it('points after the data to its last date where no date of the view has scenes', async () => {
            answerDates([day(-3, TimeStepFootprintStatus.Empty), day(-2, TimeStepFootprintStatus.Empty)]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedOutsideData()).toEqual({direction: 1, step: day(-2, TimeStepFootprintStatus.Empty)});
        });

        it('shows no dates before the selected one while the part of the dates with it still loads', async () => {
            let answerRest: (footprints: RasterFootprints) => void = () => undefined;
            getFootprints.mockImplementation((_id, query) => {
                if (query.includeAreas === true) return Promise.resolve(FOOTPRINTS);
                // the first part, the month the window starts in, ends before the selected date
                if (getFootprints.mock.calls.length === 1)
                    return Promise.resolve({...FOOTPRINTS, steps: [day(-2, TimeStepFootprintStatus.Data)]});
                return new Promise((resolve) => (answerRest = resolve));
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.isLoading()).toBe(true);
            expect(service.stepsAround(15)).toEqual([]);
            expect(service.selectedOutsideData()).toBeUndefined();
            answerRest({...FOOTPRINTS, steps: [day(1, TimeStepFootprintStatus.Data)]});
            await settle();
            expect(service.stepsAround(15)).toHaveLength(2);
        });

        it('finds no date with data beyond the loaded window', async () => {
            answerDates([day(1, TimeStepFootprintStatus.Data)]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();

            expect(service.dateWithData(1)).toBeUndefined();
            expect(service.dateWithData(-1)).toBeUndefined();
            expect(service.dateBeyondLoaded(1)).toBeUndefined();
        });

        it('keeps the dates of the layer while those of a moved view load, but not those of another layer', async () => {
            answerDates(steps);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.steps()).toHaveLength(steps.length);
            expect(service.datesStale()).toBe(false);

            // the dates of the moved view do not arrive
            getFootprints.mockReturnValue(new Promise(() => undefined));
            viewport.set({extent: [0, 0, 2, 2], resolution: 1});
            await settle();
            expect(service.isLoading()).toBe(true);
            expect(service.steps()).toHaveLength(steps.length);
            expect(service.datesStale()).toBe(true);
            expect(service.freshSteps()).toEqual([]);

            service.layer.set({key: 'provider/other', processingGraphId: () => registerLayer('provider', 'other')});
            await settle();
            expect(service.steps()).toEqual([]);
            expect(service.datesStale()).toBe(false);
        });

        it('never shows the dates of the previous layer, also not right after the layer changes', async () => {
            // the dates come in two answers, so a partial answer exists during the load
            answerDates(steps);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.steps()).toHaveLength(steps.length);

            // read at once, as the template of an app does, before the load of the other layer starts
            getFootprints.mockReturnValue(new Promise(() => undefined));
            service.layer.set({key: 'provider/other', processingGraphId: () => registerLayer('provider', 'other')});
            service.timeStepOverride.set({durationAmount: 1, durationUnit: 'years'});
            expect(service.steps()).toEqual([]);
            await settle();
            expect(service.steps()).toEqual([]);
            expect(service.datesStale()).toBe(false);
        });

        it('keeps the dates of the layer around the selected date while a first part of a moved view ends before it', async () => {
            const DAY = 24 * 60 * 60 * 1000;
            // a server with data on every day; once `stall` is set, only requests that start before April answer
            let stall = false;
            getFootprints.mockImplementation((_, query) => {
                const [start, end] = (query.timeInterval ?? '').split('/').map((time) => Date.parse(time));
                if (stall && start >= Date.UTC(2026, 3, 1)) return new Promise<RasterFootprints>(() => undefined);
                const answered = [];
                for (let time = start; time < end; time += DAY) {
                    answered.push({time: {start: time, end: time + DAY}, status: TimeStepFootprintStatus.Data, bounds: []});
                }
                return Promise.resolve({...FOOTPRINTS, steps: answered, next: null});
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.stepsAround(15)).toHaveLength(15);

            // the window starts a week before 1 April, so the first part of the moved view is March alone
            stall = true;
            viewport.set({extent: [0, 0, 2, 2], resolution: 1});
            await settle();
            expect(service.isLoading()).toBe(true);
            expect(service.stepsAround(15)).toHaveLength(15);
            expect(service.datesStale()).toBe(true);
        });

        it('never takes the partial dates of the previous layer for those of the next one', async () => {
            // daily steps: the month first, then the rest, which does not arrive, so the month is a partial answer
            let isFirst = true;
            getFootprints.mockImplementation(() => {
                const answer = isFirst ? Promise.resolve({...FOOTPRINTS, steps}) : new Promise<RasterFootprints>(() => undefined);
                isFirst = false;
                return answer;
            });
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.isLoading()).toBe(true);
            expect(service.steps()).toHaveLength(steps.length);

            service.layer.set({key: 'provider/other', processingGraphId: () => registerLayer('provider', 'other')});
            expect(service.steps()).toEqual([]);
            await settle();
            expect(service.steps()).toEqual([]);
        });

        it('says that the selected date has no data only from the dates of this view', async () => {
            answerDates([day(1, TimeStepFootprintStatus.Empty), day(2, TimeStepFootprintStatus.Data)]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedDateEmpty()).toBe(true);
            // shown, like in an app's strip of dates, so they are kept below
            expect(service.steps()).toHaveLength(2);

            // the dates of the moved view load: the kept ones of the earlier view decide nothing
            getFootprints.mockReturnValue(new Promise(() => undefined));
            viewport.set({extent: [0, 0, 2, 2], resolution: 1});
            await settle();
            expect(service.steps()).toHaveLength(2);
            expect(service.selectedDateEmpty()).toBe(false);
        });

        it('still says that the selected date has no data while the dates of a view inside the one that said so load', async () => {
            answerDates([day(1, TimeStepFootprintStatus.Empty), day(2, TimeStepFootprintStatus.Data)]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedDateEmpty()).toBe(true);

            // zoomed in: what had no scenes has none in a part of it
            getFootprints.mockReturnValue(new Promise(() => undefined));
            viewport.set({extent: [0.25, 0.25, 0.75, 0.75], resolution: 0.5});
            await settle();
            expect(service.selectedDateEmpty()).toBe(true);

            // panned partly out of it: the new part may have scenes
            viewport.set({extent: [0.5, 0.5, 1.5, 1.5], resolution: 0.5});
            await settle();
            expect(service.selectedDateEmpty()).toBe(false);
        });

        it('does not call a date empty that the layer cannot tell', async () => {
            answerDates([day(1, TimeStepFootprintStatus.Unknown)]);
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(service.selectedDateEmpty()).toBe(false);
        });

        it('tells how much of the view the selected date covers while the overlay is on, and asks nothing while it is off', async () => {
            // one degree is far more than the view of one metre
            const box = {upperLeftCoordinate: {x: -1, y: 1}, lowerRightCoordinate: {x: 1, y: -1}};
            answerDates(steps, {...FOOTPRINTS, steps: [{...day(1, TimeStepFootprintStatus.Data), bounds: [box]}]});
            const service = createService();
            service.datesNeeded.set(true);
            await settle();
            expect(boxesRequests()).toBe(0);
            expect(service.viewCoverage()).toBeUndefined();

            service.overlayVisible.set(true);
            await settle();
            expect(service.viewCoverage()).toBe('full');

            // the answer stays while the one of a moved view loads
            getFootprints.mockReturnValue(new Promise(() => undefined));
            viewport.set({extent: [0, 0, 2, 2], resolution: 1});
            await settle();
            expect(service.overlayLoading()).toBe(true);
            expect(service.viewCoverage()).toBe('full');
        });
    });
});
