import {
    ChangeDetectionStrategy,
    Component,
    DestroyRef,
    ElementRef,
    afterNextRender,
    computed,
    inject,
    input,
    signal,
    viewChild,
} from '@angular/core';
import {ViewPadding, viewPaddingEquals} from '../map-container/map-utils';

/** The default distance in pixels between the panels and the edges of the map. */
export const MAP_OVERLAY_GAP_PX = 12;

/** The size of the map below the overlay in pixels. */
export interface MapOverlaySize {
    readonly width: number;
    readonly height: number;
}

/** The largest share of the map that the padding of the view covers on each side. */
export const MAP_OVERLAY_MAX_PADDING_SHARE = 1 / 2;

/**
 * The padding of the map view for the panels of the overlay: the panel at the top end covers the right side
 * and the panel at the bottom covers the bottom. The other panels are small and don't count.
 * Each padding covers at most half of the map, so that fitting an extent still has room on a small screen,
 * where the panels cover most of the map.
 */
export function mapOverlayViewPadding(topEndWidth: number, bottomHeight: number, gap: number, mapSize: MapOverlaySize): ViewPadding {
    const maxPadding = (length: number): number => Math.floor(length * MAP_OVERLAY_MAX_PADDING_SHARE);
    return [
        0,
        Math.min(mapOverlayEndWidth(topEndWidth, gap), maxPadding(mapSize.width)),
        Math.min(mapOverlayBottomHeight(bottomHeight, gap), maxPadding(mapSize.height)),
        0,
    ];
}

/** The width that the panel at the top end covers, including its distance to the edge. */
export function mapOverlayEndWidth(topEndWidth: number, gap: number): number {
    return topEndWidth > 0 ? topEndWidth + gap : 0;
}

/**
 * Whether the panels at the bottom end don't fit between the left edge and the panel at the top end, e.g., on a phone,
 * where the panel at the top end covers almost the whole map.
 */
export function isMapOverlayBottomEndCovered(topEndWidth: number, bottomEndWidth: number, gap: number, mapWidth: number): boolean {
    return topEndWidth > 0 && mapOverlayEndWidth(topEndWidth, gap) + bottomEndWidth + 2 * gap > mapWidth;
}

/** The height that the panel at the bottom covers, including its distance to the edge. */
export function mapOverlayBottomHeight(bottomHeight: number, gap: number): number {
    return bottomHeight > 0 ? bottomHeight + gap : 0;
}

/**
 * A container for the panels that float over a map. Place it over the map and project the panels into its areas:
 *
 * - `[geoengineOverlayTopStart]`: top left, as high as its content, at most down to the panels at the bottom left
 * - `[geoengineOverlayBottomStart]`: bottom left, above the bottom panel
 * - `[geoengineOverlayTopEnd]`: top right, as high as its content or with `height: 100%` down to the bottom panel
 * - `[geoengineOverlayBottomEnd]`: bottom right, left of the top end panel and above the bottom panel
 * - `[geoengineOverlayBottom]`: the full width at the bottom
 *
 * The panels give way to each other, and the panels at the bottom end hide if there is no room next to the panel at the
 * top end. `viewPadding` is the area that the panels at the top end and at the bottom cover,
 * for the padding of the map view.
 */
@Component({
    selector: 'geoengine-map-overlay',
    templateUrl: './map-overlay.component.html',
    styleUrls: ['./map-overlay.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[style.--overlay-gap.px]': 'gap()',
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[style.--overlay-end-width.px]': 'endWidth()',
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[style.--overlay-bottom-height.px]': 'bottomCoverHeight()',
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[class.bottom-end-covered]': 'isBottomEndCovered()',
    },
})
export class MapOverlayComponent {
    /** The distance in pixels between the panels and the edges of the map. */
    readonly gap = input(MAP_OVERLAY_GAP_PX);

    private readonly topEnd = viewChild.required<ElementRef<HTMLElement>>('topEnd');
    private readonly bottom = viewChild.required<ElementRef<HTMLElement>>('bottom');
    private readonly bottomEnd = viewChild.required<ElementRef<HTMLElement>>('bottomEnd');

    private readonly topEndWidth = signal(0);
    readonly bottomHeight = signal(0);
    private readonly bottomEndWidth = signal(0);
    private readonly mapSize = signal<MapOverlaySize>({width: 0, height: 0});

    readonly endWidth = computed(() => mapOverlayEndWidth(this.topEndWidth(), this.gap()));
    readonly isBottomEndCovered = computed(() =>
        isMapOverlayBottomEndCovered(this.topEndWidth(), this.bottomEndWidth(), this.gap(), this.mapSize().width),
    );
    readonly bottomCoverHeight = computed(() => mapOverlayBottomHeight(this.bottomHeight(), this.gap()));

    readonly viewPadding = computed<ViewPadding>(
        () => mapOverlayViewPadding(this.topEndWidth(), this.bottomHeight(), this.gap(), this.mapSize()),
        {
            equal: viewPaddingEquals,
        },
    );

    constructor() {
        const destroyRef = inject(DestroyRef);
        const host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;

        afterNextRender(() => {
            if (typeof ResizeObserver === 'undefined') {
                return;
            }

            const topEnd = this.topEnd().nativeElement;
            const bottom = this.bottom().nativeElement;
            const bottomEnd = this.bottomEnd().nativeElement;

            // layout sizes, which ignore transformations, e.g., of animations
            const measure = (): void => {
                this.topEndWidth.set(topEnd.offsetWidth);
                this.bottomHeight.set(bottom.offsetHeight);
                this.bottomEndWidth.set(bottomEnd.offsetWidth);
                this.mapSize.set({width: host.offsetWidth, height: host.offsetHeight});
            };

            const resizeObserver = new ResizeObserver(measure);
            resizeObserver.observe(topEnd);
            resizeObserver.observe(bottom);
            resizeObserver.observe(bottomEnd);
            resizeObserver.observe(host);
            measure();

            destroyRef.onDestroy(() => resizeObserver.disconnect());
        });
    }
}
