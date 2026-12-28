import {unByKey} from 'ol/Observable';
import OlTileSource from 'ol/source/Tile';

/**
 * Calls `onUnreachable` once if `source` cannot load its first tiles:
 * if all requested tiles failed, or if none arrived within `timeout` milliseconds after the first request.
 *
 * Once a tile arrived, the server counts as reachable. Later errors can be single missing tiles, so they are ignored.
 *
 * @returns a function that stops watching
 */
export function watchTileReachability(source: OlTileSource, timeout: number, onUnreachable: () => void): () => void {
    let loadingTiles = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const stop = (): void => {
        clearTimeout(timer);
        unByKey(listeners);
    };
    const giveUp = (): void => {
        stop();
        onUnreachable();
    };

    const listeners = [
        source.on('tileloadstart', (): void => {
            loadingTiles += 1;
            timer ??= setTimeout(giveUp, timeout);
        }),
        source.on('tileloadend', stop),
        source.on('tileloaderror', (): void => {
            loadingTiles -= 1;
            if (loadingTiles === 0) {
                giveUp();
            }
        }),
    ];

    return stop;
}
