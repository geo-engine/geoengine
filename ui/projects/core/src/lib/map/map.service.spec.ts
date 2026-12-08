import {TestBed} from '@angular/core/testing';
import View from 'ol/View';
import {Subscription} from 'rxjs';
import {afterEach, expect, it, vi} from 'vitest';
import type {MapContainerComponent} from './map-container/map-container.component';
import {MapService, ViewportSize} from './map.service';

let subscriptions: Subscription;

function createMap(delay?: number): {map: MapService; view: View} {
    vi.useFakeTimers();
    subscriptions = new Subscription();
    TestBed.configureTestingModule({providers: [MapService]});
    const map = TestBed.inject(MapService);
    if (delay !== undefined) map.requestDebounceMs.set(delay);
    const view = new View({center: [0, 0], zoom: 5});
    map.setView(view);
    map.setViewportSize({extent: [0, 0, 1, 1], resolution: view.getResolution()!});
    TestBed.tick();
    return {map, view};
}

afterEach(() => {
    subscriptions.unsubscribe();
    TestBed.resetTestingModule();
    vi.useRealTimers();
});

it('leaves the map without a request delay unless an app sets one', async () => {
    const {map, view} = createMap();
    const viewports = vi.fn();
    subscriptions.add(map.getSettledViewportStream().subscribe(viewports));
    view.setZoom(6);
    view.setCenter([100, 100]);
    map.setViewportSize({extent: [0, 0, 2, 2], resolution: view.getResolution()!});
    expect(map.viewPaused()).toBe(false);
    expect(map.zoomPaused()).toBe(false);
    expect(viewports).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(1000);
    expect(viewports).toHaveBeenCalledTimes(2);
});

it('publishes the initial viewport at once', () => {
    const {map} = createMap(400);
    const viewports = vi.fn();
    subscriptions.add(map.getSettledViewportStream().subscribe(viewports));
    expect(viewports).toHaveBeenCalledExactlyOnceWith(map.getViewportSize());
});

it('holds panned viewports until the view rests, without cancelling running requests', async () => {
    const {map, view} = createMap(200);
    const viewports = vi.fn();
    subscriptions.add(map.getSettledViewportStream().subscribe(viewports));
    const signal = map.getZoomAbortSignal();
    const final: ViewportSize = {extent: [10, 10, 12, 12], resolution: view.getResolution()!};
    map.registerMapComponent({emitViewportSize: (): void => map.setViewportSize(final)} as MapContainerComponent);

    view.setCenter([100, 100]);
    expect(map.viewPaused()).toBe(true);
    expect(map.zoomPaused()).toBe(false);
    expect(signal.aborted).toBe(false);
    map.setViewportSize({extent: [1, 1, 2, 2], resolution: view.getResolution()!});
    await vi.advanceTimersByTimeAsync(199);
    expect(viewports).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(map.viewPaused()).toBe(false);
    expect(viewports).toHaveBeenCalledTimes(2);
    expect(viewports).toHaveBeenLastCalledWith(final);
});

it('cancels synchronously on zoom and publishes the final viewport on the deadline', async () => {
    const {map, view} = createMap(200);
    const viewports = vi.fn();
    const rawViewport = vi.fn();
    subscriptions.add(map.getSettledViewportStream().subscribe(viewports));
    subscriptions.add(map.getViewportSizeStream().subscribe(rawViewport));
    const signal = map.getZoomAbortSignal();
    const final: ViewportSize = {extent: [10, 10, 12, 12], resolution: 100};
    map.registerMapComponent({emitViewportSize: (): void => map.setViewportSize(final)} as MapContainerComponent);

    view.setZoom(6);
    expect(signal.aborted).toBe(true);
    expect(map.zoomPaused()).toBe(true);
    const intermediate: ViewportSize = {extent: [0, 0, 2, 2], resolution: 200};
    map.setViewportSize(intermediate);
    expect(rawViewport).toHaveBeenLastCalledWith(intermediate);
    await vi.advanceTimersByTimeAsync(199);
    expect(viewports).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect(viewports).toHaveBeenCalledTimes(2);
    expect(viewports).toHaveBeenLastCalledWith(final);
    expect(map.zoomPaused()).toBe(false);
    expect(map.getZoomAbortSignal().aborted).toBe(false);
});

it('resumes at once when the app removes the delay during a pause', () => {
    const {map, view} = createMap(400);
    view.setZoom(6);
    expect(map.viewPaused()).toBe(true);
    map.requestDebounceMs.set(0);
    TestBed.tick();
    expect(map.viewPaused()).toBe(false);
    expect(map.zoomPaused()).toBe(false);
    expect(map.getZoomAbortSignal().aborted).toBe(false);
});
