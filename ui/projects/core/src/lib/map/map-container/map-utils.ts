import {Extent as OlExtent, getForViewAndSize} from 'ol/extent';
import {DoubleClickZoom} from 'ol/interaction';
import OlMap from 'ol/Map';
import {Size as OlSize} from 'ol/size';
import OlView from 'ol/View';

export function setMapDoubleClickZoom(map: OlMap, enabled: boolean): void {
    map.getInteractions()
        .getArray()
        .filter((interaction) => interaction instanceof DoubleClickZoom)
        .forEach((interaction) => interaction.setActive(enabled));
}

export function setMapsDoubleClickZoom(maps: OlMap[], enabled: boolean): void {
    maps.forEach((map) => setMapDoubleClickZoom(map, enabled));
}

/** The padding of a map view in pixels: top, right, bottom and left. */
export type ViewPadding = [number, number, number, number];

export const NO_VIEW_PADDING: ViewPadding = [0, 0, 0, 0];

/** Whether two paddings of a view are the same, e.g., as the `equal` of a signal of paddings. */
export function viewPaddingEquals(a: ViewPadding, b: ViewPadding): boolean {
    return a.every((value, index) => value === b[index]);
}

/**
 * The extent of the whole map of size `size`, including the area under the padding of the view.
 * `OlView.calculateExtent` only covers the area inside the padding.
 */
export function fullMapExtent(view: OlView, size: OlSize): OlExtent {
    const state = view.getState();
    return getForViewAndSize(state.center, state.resolution, state.rotation, size);
}

/**
 * The number of columns of a grid of maps that fills a container of the given size, so that the maps are about square.
 */
export function gridColumns(numberOfMaps: number, containerWidth: number, containerHeight: number): number {
    const ratio = containerWidth / containerHeight;

    let rows = 1;
    let columns = 1;

    while (rows * columns < numberOfMaps) {
        if (columns <= rows * ratio) {
            columns += 1;
        } else {
            rows += 1;
        }
    }

    // reduce unnecessary columns
    while ((columns - 1) * rows >= numberOfMaps) {
        columns -= 1;
    }

    return columns;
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
