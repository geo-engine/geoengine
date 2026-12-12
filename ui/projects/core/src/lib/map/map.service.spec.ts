import {TestBed} from '@angular/core/testing';
import View from 'ol/View';
import {afterEach, expect, it, vi, type Mock} from 'vitest';
import type {MapContainerComponent} from './map-container/map-container.component';
import {MapService, ViewportSize} from './map.service';

let removeZoomListeners: Array<() => void> = [];

function createMap(delay?: number): {map: MapService; view: View} {
    vi.useFakeTimers();
    TestBed.configureTestingModule({providers: [MapService]});
    const map = TestBed.inject(MapService);
    if (delay !== undefined) map.requestDebounceMs.set(delay);
    const view = new View({center: [0, 0], zoom: 5});
    map.setView(view);
    map.setViewportSize({extent: [0, 0, 1, 1], resolution: view.getResolution()!});
    TestBed.tick();
    return {map, view};
}

function onZoom(map: MapService): Mock<() => void> {
    const zooms = vi.fn<() => void>();
    removeZoomListeners.push(map.onZoom(zooms));
    return zooms;
}

afterEach(() => {
    removeZoomListeners.forEach((remove) => remove());
    removeZoomListeners = [];
    TestBed.resetTestingModule();
    vi.useRealTimers();
});

it('leaves the map without a request delay unless an app sets one', async () => {
    const {map, view} = createMap();
    view.setZoom(6);
    view.setCenter([100, 100]);
    const viewport: ViewportSize = {extent: [0, 0, 2, 2], resolution: view.getResolution()!};
    map.setViewportSize(viewport);
    expect(map.isViewPaused()).toBe(false);
    expect(map.settledViewport()).toBe(viewport);
    await vi.advanceTimersByTimeAsync(1000);
    expect(map.settledViewport()).toBe(viewport);
});

it('publishes the initial viewport at once', () => {
    const {map} = createMap(400);
    expect(map.settledViewport()).toBe(map.viewportSize());
});

it('holds panned viewports until the view rests, without reporting a zoom', async () => {
    const {map, view} = createMap(200);
    const initial = map.settledViewport();
    const zooms = onZoom(map);
    const final: ViewportSize = {extent: [10, 10, 12, 12], resolution: view.getResolution()!};
    map.registerMapComponent({emitViewportSize: (): void => map.setViewportSize(final)} as MapContainerComponent);

    view.setCenter([100, 100]);
    expect(map.isViewPaused()).toBe(true);
    expect(zooms).not.toHaveBeenCalled();
    map.setViewportSize({extent: [1, 1, 2, 2], resolution: view.getResolution()!});
    await vi.advanceTimersByTimeAsync(199);
    expect(map.settledViewport()).toBe(initial);
    await vi.advanceTimersByTimeAsync(1);
    expect(map.isViewPaused()).toBe(false);
    expect(map.settledViewport()).toBe(final);
});

it('reports every zoom step synchronously and publishes the final viewport on the deadline', async () => {
    const {map, view} = createMap(200);
    const initial = map.settledViewport();
    const zooms = onZoom(map);
    const final: ViewportSize = {extent: [10, 10, 12, 12], resolution: 100};
    map.registerMapComponent({emitViewportSize: (): void => map.setViewportSize(final)} as MapContainerComponent);

    view.setZoom(6);
    expect(zooms).toHaveBeenCalledOnce();
    const intermediate: ViewportSize = {extent: [0, 0, 2, 2], resolution: 200};
    map.setViewportSize(intermediate);
    expect(map.viewportSize()).toBe(intermediate);
    view.setZoom(7);
    expect(zooms).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(199);
    expect(map.settledViewport()).toBe(initial);
    await vi.advanceTimersByTimeAsync(1);
    expect(map.settledViewport()).toBe(final);
});

it('stops reporting zooms to a removed listener', () => {
    const {map, view} = createMap(200);
    const zooms = vi.fn();
    const removeListener = map.onZoom(zooms);

    removeListener();
    view.setZoom(6);

    expect(zooms).not.toHaveBeenCalled();
});

it('resumes at once when the app removes the delay during a pause', () => {
    const {map, view} = createMap(400);
    view.setZoom(6);
    expect(map.isViewPaused()).toBe(true);
    map.requestDebounceMs.set(0);
    TestBed.tick();
    expect(map.isViewPaused()).toBe(false);
});
