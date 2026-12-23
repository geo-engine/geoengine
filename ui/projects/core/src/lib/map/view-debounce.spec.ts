// @vitest-environment jsdom

import View from 'ol/View';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {ViewDebounce, ViewPause} from './view-debounce';

describe('ViewDebounce', () => {
    let view: View;
    let debounce: ViewDebounce;
    let onPause: ReturnType<typeof vi.fn<(pause: ViewPause | undefined) => void>>;

    beforeEach(() => {
        vi.useFakeTimers();
        view = new View({center: [0, 0], zoom: 5});
        onPause = vi.fn();
        debounce = new ViewDebounce(view, 400, onPause);
    });

    afterEach(() => {
        debounce.dispose();
        vi.useRealTimers();
    });

    it('does not pause before the view changes', async () => {
        await vi.advanceTimersByTimeAsync(1000);
        expect(onPause).not.toHaveBeenCalled();
    });

    it('pauses once on panning and resumes after the mouse is released and the delay has passed', async () => {
        view.beginInteraction();
        view.setCenter([100, 100]);
        view.setCenter([200, 200]);
        await vi.advanceTimersByTimeAsync(1000);
        expect(onPause.mock.calls).toEqual([['pan']]);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        expect(onPause.mock.calls).toEqual([['pan'], [undefined]]);
    });

    it('restarts the delay on every pan step', async () => {
        view.setCenter([100, 100]);
        await vi.advanceTimersByTimeAsync(300);
        view.setCenter([200, 200]);
        await vi.advanceTimersByTimeAsync(399);
        expect(onPause.mock.calls).toEqual([['pan']]);
        await vi.advanceTimersByTimeAsync(1);
        expect(onPause.mock.calls).toEqual([['pan'], [undefined]]);
    });

    it('turns a pan pause into a zoom pause when the resolution changes', async () => {
        view.setCenter([100, 100]);
        view.setZoom(6);
        view.setCenter([200, 200]);
        expect(onPause.mock.calls).toEqual([['pan'], ['zoom']]);
        await vi.advanceTimersByTimeAsync(400);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it.each([7, 4])('restarts the delay on every zoom change and resumes at zoom %s', async (finalZoom: number) => {
        view.setZoom(6);
        await vi.advanceTimersByTimeAsync(300);
        view.setZoom(finalZoom);
        await vi.advanceTimersByTimeAsync(399);
        expect(onPause.mock.calls).toEqual([['zoom'], ['zoom']]);
        await vi.advanceTimersByTimeAsync(1);
        expect(onPause.mock.calls).toEqual([['zoom'], ['zoom'], [undefined]]);
    });

    it('holds requests through a paused pinch gesture without polling', async () => {
        view.beginInteraction();
        view.setZoom(6);
        await vi.advanceTimersByTimeAsync(1000);
        expect(onPause.mock.calls).toEqual([['zoom']]);
        expect(vi.getTimerCount()).toBe(0);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it.each([0, 400])('keeps a paused fractional pinch gated through a %s ms snap', async (duration: number) => {
        view.setConstrainResolution(true);
        view.beginInteraction();
        view.setZoom(5.4);
        await vi.advanceTimersByTimeAsync(1000);
        expect(onPause.mock.calls).toEqual([['zoom']]);

        view.endInteraction(duration, -1);
        expect(onPause).not.toHaveBeenCalledWith(undefined);
        await vi.advanceTimersByTimeAsync(duration + 399);
        expect(onPause).not.toHaveBeenCalledWith(undefined);
        await vi.advanceTimersByTimeAsync(50);
        expect(view.getZoom()).toBe(6);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it('does not resume from an interaction-end microtask after disposal', async () => {
        view.beginInteraction();
        view.setZoom(6);
        await vi.advanceTimersByTimeAsync(1000);
        view.endInteraction(0);
        debounce.dispose();
        await vi.advanceTimersByTimeAsync(0);
        expect(onPause.mock.calls).toEqual([['zoom']]);
    });

    it('waits for the delay when the zoom gesture finishes early', async () => {
        view.beginInteraction();
        view.setZoom(6);
        await vi.advanceTimersByTimeAsync(200);
        view.endInteraction(0);
        expect(onPause.mock.calls).toEqual([['zoom']]);
        await vi.advanceTimersByTimeAsync(200);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it('keeps the pause through a pan started during the delay after a discrete zoom', async () => {
        view.setZoom(6);
        await vi.advanceTimersByTimeAsync(200);
        view.beginInteraction();
        view.setCenter([100, 100]);
        await vi.advanceTimersByTimeAsync(1000);
        expect(onPause.mock.calls).toEqual([['zoom']]);
        view.endInteraction(0);
        await vi.advanceTimersByTimeAsync(0);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it('keeps the pause through an animation that starts just before the delay ends', async () => {
        view.setCenter([100, 100]);
        await vi.advanceTimersByTimeAsync(399);
        view.animate({zoom: 7, duration: 800});
        await vi.advanceTimersByTimeAsync(1);
        expect(onPause).not.toHaveBeenCalledWith(undefined);
        await vi.advanceTimersByTimeAsync(1300);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it('waits through a zoom animation and the delay after its final frame', async () => {
        view.animate({zoom: 7, duration: 800});
        await vi.advanceTimersByTimeAsync(800);
        expect(onPause).not.toHaveBeenCalledWith(undefined);
        await vi.advanceTimersByTimeAsync(450);
        expect(onPause).toHaveBeenLastCalledWith(undefined);
    });

    it('clears its timer and view listeners when disposed', async () => {
        view.setZoom(6);
        debounce.dispose();
        await vi.advanceTimersByTimeAsync(1000);
        expect(vi.getTimerCount()).toBe(0);
        view.setZoom(7);
        view.beginInteraction();
        view.endInteraction(0);
        expect(onPause.mock.calls).toEqual([['zoom']]);
    });
});
