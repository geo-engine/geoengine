import {DoubleClickZoom} from 'ol/interaction';
import OlMap from 'ol/Map';

export function setMapDoubleClickZoom(map: OlMap, enabled: boolean): void {
    map.getInteractions()
        .getArray()
        .filter((interaction) => interaction instanceof DoubleClickZoom)
        .forEach((interaction) => interaction.setActive(enabled));
}

export function setMapsDoubleClickZoom(maps: OlMap[], enabled: boolean): void {
    maps.forEach((map) => setMapDoubleClickZoom(map, enabled));
}

/**
 * The resolutions of the zoom levels `0` to `maxZoom`: those of the tile grid, continued by halving them after its last zoom level.
 * The tiles stop at the last zoom level of the tile grid, but a style needs the zoom levels beyond it for its zoom-dependent layers.
 */
export function resolutionsUpToZoom(tileGridResolutions: ReadonlyArray<number>, maxZoom: number): Array<number> {
    const resolutions = tileGridResolutions.slice(0, maxZoom + 1);
    while (resolutions.length > 0 && resolutions.length <= maxZoom) {
        resolutions.push(resolutions[resolutions.length - 1] / 2);
    }
    return resolutions;
}
