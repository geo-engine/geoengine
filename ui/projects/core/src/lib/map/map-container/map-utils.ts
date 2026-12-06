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

/**
 * The extent of the whole map of size `size`, including the area under the padding of the view.
 * `OlView.calculateExtent` only covers the area inside the padding.
 */
export function fullMapExtent(view: OlView, size: OlSize): OlExtent {
    const state = view.getState();
    return getForViewAndSize(state.center, state.resolution, state.rotation, size);
}
