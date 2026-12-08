import {Injectable, Type, computed, signal} from '@angular/core';
import {combineLatest, BehaviorSubject, Observable} from 'rxjs';
import {distinctUntilChanged, map} from 'rxjs/operators';
import {LayoutService as CommonLayoutService} from '@geoengine/common';

/**
 * Layout settings serialization format.
 */
export interface LayoutDict {
    layerListVisible: boolean;
    layerDetailViewVisible: boolean;
    layerDetailViewHeightPercentage: number;
}

export interface SidenavConfig {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    component: Type<any>;
    keepParent?: boolean;
    parent?: SidenavConfig;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    config?: Record<string, any>;
}

/**
 * The panels that the map mode hides and restores afterwards.
 * The sidenav keeps its content and is only hidden, so that its component keeps its state, see `mapMode`.
 */
interface PanelState {
    layerListVisible: boolean;
    layerDetailViewVisible: boolean;
}

/** The smallest height of the expanded layer detail view in pixels. */
export const LAYER_DETAIL_VIEW_MIN_HEIGHT_PX = 200;

/** The largest share of the map height that the expanded layer detail view covers. */
export const LAYER_DETAIL_VIEW_MAX_HEIGHT_PERCENTAGE = 2 / 3;

/**
 * A service that keeps track of app layouting options.
 */
@Injectable()
export class LayoutService extends CommonLayoutService {
    /**
     * Is the layer list visible?
     */
    private layerListVisible$: BehaviorSubject<boolean> = new BehaviorSubject<boolean>(true);

    /**
     * Is the layer detail view expanded?
     */
    private layerDetailViewVisible$: BehaviorSubject<boolean> = new BehaviorSubject<boolean>(true);

    /**
     * What is the height of the expanded layer detail view as a percentage of the map height.
     */
    private layerDetailViewHeightPercentage$ = new BehaviorSubject<number>(1 / 3);

    /**
     *  Sidenav content
     */
    private sidenavContentComponent$ = new BehaviorSubject<SidenavConfig | undefined>(undefined);
    private readonly sidenavContent = signal<SidenavConfig | undefined>(undefined);

    /** The state of the panels before the map mode hid them, if the map mode is active. */
    private readonly panelStateBeforeMapMode = signal<PanelState | undefined>(undefined);

    /** Whether the map mode hides all panels. The sidenav keeps its content, so its view hides it while this is true. */
    readonly mapMode = computed(() => this.panelStateBeforeMapMode() !== undefined);

    /** The content of the sidenav that is visible: none while the map mode hides the sidenav. */
    readonly visibleSidenavContent = computed(() => (this.mapMode() ? undefined : this.sidenavContent()));

    static getToolbarHeightPx(): number {
        const mobileLandscape = window.matchMedia('(max-width: 960px) and (orientation: landscape)').matches;
        if (mobileLandscape) {
            return 48;
        }

        const mobilePortrait = window.matchMedia('(max-width: 600px) and (orientation: portrait)').matches;
        if (mobilePortrait) {
            return 56;
        }

        return 64;
    }

    /**
     * Calculate the height of the expanded layer detail view.
     * It is a share of the map height, but at least `LAYER_DETAIL_VIEW_MIN_HEIGHT_PX`
     * and at most `LAYER_DETAIL_VIEW_MAX_HEIGHT_PERCENTAGE` of the map height.
     */
    static calculateLayerDetailViewHeight(heightPercentage: number, mapHeight: number): number {
        const maxHeight = Math.floor(LAYER_DETAIL_VIEW_MAX_HEIGHT_PERCENTAGE * mapHeight);
        const height = Math.max(Math.round(heightPercentage * mapHeight), LAYER_DETAIL_VIEW_MIN_HEIGHT_PX);
        return Math.max(Math.min(height, maxHeight), 0);
    }

    /**
     * Which component to show in the sidenav?
     */
    getSidenavContentComponentStream(): Observable<SidenavConfig | undefined> {
        return this.sidenavContentComponent$.pipe(distinctUntilChanged());
    }

    /**
     * Which component does the sidenav show?
     */
    getSidenavContentComponent(): SidenavConfig | undefined {
        return this.sidenavContentComponent$.value;
    }

    /**
     * Set the new Component to show in the sidenav
     */
    setSidenavContentComponent(sidenavConfig: SidenavConfig | undefined): void {
        if (sidenavConfig) {
            this.leaveMapMode();
        }
        this.sidenavContentComponent$.next(sidenavConfig);
        this.sidenavContent.set(sidenavConfig);
    }

    /**
     * Is the layer list visible in the component?
     */
    getLayerListVisibility(): boolean {
        return this.layerListVisible$.value;
    }

    /**
     * Is the layer list visible in the component?
     */
    getLayerListVisibilityStream(): Observable<boolean> {
        return this.layerListVisible$;
    }

    /**
     * Sets the visibility of the layer list.
     */
    setLayerListVisibility(visible: boolean): void {
        if (visible) {
            this.leaveMapMode();
        }
        this.layerListVisible$.next(visible);
    }

    /**
     * Toggles the visibility of the layer list.
     */
    toggleLayerListVisibility(): void {
        this.setLayerListVisibility(!this.layerListVisible$.value);
    }

    /**
     * Is the layer detail view expanded?
     */
    getLayerDetailViewVisibilityStream(): Observable<boolean> {
        return this.layerDetailViewVisible$;
    }

    /**
     * Is the layer detail view expanded?
     */
    getLayerDetailViewVisibility(): boolean {
        return this.layerDetailViewVisible$.value;
    }

    /**
     * Expands or collapses the layer detail view.
     */
    setLayerDetailViewVisibility(visible: boolean): void {
        if (visible) {
            this.leaveMapMode();
        }
        this.layerDetailViewVisible$.next(visible);
    }

    /**
     * Toggles the expansion of the layer detail view.
     */
    toggleLayerDetailViewVisibility(): void {
        this.setLayerDetailViewVisibility(!this.layerDetailViewVisible$.value);
    }

    /**
     * Sets the percentage of the map height that the expanded layer detail view covers.
     */
    setLayerDetailViewHeightPercentage(percentage: number): void {
        if (percentage < 0 || percentage > 1) {
            throw Error('The data table percentage value must be between 0 and 1.');
        }

        this.layerDetailViewHeightPercentage$.next(percentage);
    }

    /**
     * Calculate the height of the expanded layer detail view for a map of the given height.
     */
    getLayerDetailViewHeightStream(mapHeight$: Observable<number>): Observable<number> {
        return combineLatest([this.layerDetailViewHeightPercentage$, mapHeight$]).pipe(
            map(([heightPercentage, mapHeight]) => LayoutService.calculateLayerDetailViewHeight(heightPercentage, mapHeight)),
            distinctUntilChanged(),
        );
    }

    /**
     * Hides all panels until `exitMapMode` restores them.
     */
    enterMapMode(): void {
        if (this.mapMode()) {
            return;
        }

        this.panelStateBeforeMapMode.set({
            layerListVisible: this.layerListVisible$.value,
            layerDetailViewVisible: this.layerDetailViewVisible$.value,
        });

        this.layerListVisible$.next(false);
        this.layerDetailViewVisible$.next(false);
    }

    /**
     * Restores the panels that `enterMapMode` hid.
     */
    exitMapMode(): void {
        const panelState = this.panelStateBeforeMapMode();
        if (!panelState) {
            return;
        }

        this.panelStateBeforeMapMode.set(undefined);

        this.layerListVisible$.next(panelState.layerListVisible);
        this.layerDetailViewVisible$.next(panelState.layerDetailViewVisible);
    }

    getLayoutDict(): LayoutDict {
        const panelState = this.panelStateBeforeMapMode();
        return {
            layerListVisible: panelState?.layerListVisible ?? this.getLayerListVisibility(),
            layerDetailViewVisible: panelState?.layerDetailViewVisible ?? this.getLayerDetailViewVisibility(),
            layerDetailViewHeightPercentage: this.layerDetailViewHeightPercentage$.getValue(),
        };
    }

    getLayoutDictStream(): Observable<LayoutDict> {
        return combineLatest([this.layerListVisible$, this.layerDetailViewVisible$, this.layerDetailViewHeightPercentage$]).pipe(
            map(() => this.getLayoutDict()),
        );
    }

    setLayoutDict(dict: LayoutDict): void {
        if (typeof dict.layerListVisible === 'boolean') {
            this.setLayerListVisibility(dict.layerListVisible);
        }
        if (typeof dict.layerDetailViewVisible === 'boolean') {
            this.setLayerDetailViewVisibility(dict.layerDetailViewVisible);
        }
        if (typeof dict.layerDetailViewHeightPercentage === 'number') {
            this.setLayerDetailViewHeightPercentage(dict.layerDetailViewHeightPercentage);
        }
    }

    /**
     * Opening a panel ends the map mode without restoring the panels that it hid.
     */
    private leaveMapMode(): void {
        this.panelStateBeforeMapMode.set(undefined);
    }
}
