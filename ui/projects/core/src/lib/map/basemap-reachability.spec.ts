import OlTileSource, {TileSourceEvent} from 'ol/source/Tile';
import OlTile from 'ol/Tile';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {watchTileReachability} from './basemap-reachability';

const TIMEOUT = 1000;

describe('watchTileReachability', () => {
    let source: OlTileSource;
    let onUnreachable: ReturnType<typeof vi.fn<() => void>>;
    let stop: () => void;

    const dispatch = (...types: Array<'tileloadstart' | 'tileloadend' | 'tileloaderror'>): void =>
        types.forEach((type) => source.dispatchEvent(new TileSourceEvent(type, {} as OlTile)));

    beforeEach(() => {
        vi.useFakeTimers();
        source = new OlTileSource({});
        onUnreachable = vi.fn<() => void>();
        stop = watchTileReachability(source, TIMEOUT, onUnreachable);
    });

    afterEach(() => {
        vi.useRealTimers();
    });

    it('reports once after all tiles failed', () => {
        dispatch('tileloadstart', 'tileloadstart', 'tileloaderror');
        expect(onUnreachable).not.toHaveBeenCalled();

        dispatch('tileloaderror', 'tileloadstart', 'tileloaderror');
        vi.advanceTimersByTime(TIMEOUT);
        expect(onUnreachable).toHaveBeenCalledTimes(1);
    });

    it('does not report if a tile arrived, even if all others fail', () => {
        dispatch('tileloadstart', 'tileloadstart', 'tileloaderror', 'tileloadend', 'tileloadstart', 'tileloaderror');
        vi.advanceTimersByTime(TIMEOUT);
        expect(onUnreachable).not.toHaveBeenCalled();
    });

    it('reports if no tile arrives in time, counted from the first request', () => {
        vi.advanceTimersByTime(TIMEOUT);
        dispatch('tileloadstart');
        vi.advanceTimersByTime(TIMEOUT - 1);
        expect(onUnreachable).not.toHaveBeenCalled();
        vi.advanceTimersByTime(1);
        expect(onUnreachable).toHaveBeenCalledTimes(1);
    });

    it('reports nothing after it stopped', () => {
        dispatch('tileloadstart');
        stop();
        dispatch('tileloaderror');
        vi.advanceTimersByTime(TIMEOUT);
        expect(onUnreachable).not.toHaveBeenCalled();
    });
});
