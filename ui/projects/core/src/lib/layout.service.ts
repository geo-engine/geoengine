import {Binding, Injectable, computed, signal} from '@angular/core';
import {LayoutService as CommonLayoutService} from '@geoengine/common';
import {ComponentReference} from './util/lazy-component';

/**
 * The content of the panel: a component and the bindings of its inputs, e.g. `inputBinding('layer', () => layer)`.
 * A `LazyComponent` loads the component when the panel opens.
 */
export interface PanelConfig {
    readonly component: ComponentReference;
    readonly bindings?: Array<Binding>;
    /** Whether the back button of the panel returns to the panel before */
    readonly keepParent?: boolean;
    /** The panel that the back button returns to */
    readonly parent?: PanelConfig;
}

/**
 * The panels that the map mode hides and restores afterwards.
 * The panel keeps its content and is only hidden, so that its component keeps its state, see `mapMode`.
 */
interface PanelState {
    isLayerListVisible: boolean;
    isLayerDetailViewVisible: boolean;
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
    private readonly _isLayerListVisible = signal(true);
    private readonly _isLayerDetailViewVisible = signal(true);
    private readonly _layerDetailViewHeightPercentage = signal(1 / 3);
    private readonly _panel = signal<PanelConfig | undefined>(undefined);
    private readonly _backPanel = signal<PanelConfig | undefined>(undefined);

    /** The state of the panels before the map mode hid them, if the map mode is active. */
    private readonly panelStateBeforeMapMode = signal<PanelState | undefined>(undefined);

    /** Is the layer list visible? */
    readonly isLayerListVisible = this._isLayerListVisible.asReadonly();

    /** Is the layer detail view expanded? */
    readonly isLayerDetailViewVisible = this._isLayerDetailViewVisible.asReadonly();

    /** The height of the expanded layer detail view as a share of the map height */
    readonly layerDetailViewHeightPercentage = this._layerDetailViewHeightPercentage.asReadonly();

    /** The content of the panel, also while the map mode hides it */
    readonly panel = this._panel.asReadonly();

    /** Whether the map mode hides all panels. The panel keeps its content, so its view hides it while this is true. */
    readonly mapMode = computed(() => this.panelStateBeforeMapMode() !== undefined);

    /** The content of the panel that is visible: none while the map mode hides the panel. */
    readonly visiblePanel = computed(() => (this.mapMode() ? undefined : this._panel()));

    /** The panel that the back button of the panel returns to: its parent, or the panel before if it keeps it */
    readonly backPanel = this._backPanel.asReadonly();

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
     * Set the new Component to show in the panel
     */
    setPanel(panelConfig: PanelConfig | undefined): void {
        if (panelConfig) {
            this.leaveMapMode();
        }
        this._backPanel.set(panelConfig?.parent ?? (panelConfig?.keepParent ? this._panel() : undefined));
        this._panel.set(panelConfig);
    }

    /**
     * Sets the visibility of the layer list.
     */
    setLayerListVisibility(visible: boolean): void {
        if (visible) {
            this.leaveMapMode();
        }
        this._isLayerListVisible.set(visible);
    }

    /**
     * Toggles the visibility of the layer list.
     */
    toggleLayerListVisibility(): void {
        this.setLayerListVisibility(!this._isLayerListVisible());
    }

    /**
     * Expands or collapses the layer detail view.
     */
    setLayerDetailViewVisibility(visible: boolean): void {
        if (visible) {
            this.leaveMapMode();
        }
        this._isLayerDetailViewVisible.set(visible);
    }

    /**
     * Toggles the expansion of the layer detail view.
     */
    toggleLayerDetailViewVisibility(): void {
        this.setLayerDetailViewVisibility(!this._isLayerDetailViewVisible());
    }

    /**
     * Sets the percentage of the map height that the expanded layer detail view covers.
     */
    setLayerDetailViewHeightPercentage(percentage: number): void {
        if (percentage < 0 || percentage > 1) {
            throw Error('The data table percentage value must be between 0 and 1.');
        }

        this._layerDetailViewHeightPercentage.set(percentage);
    }

    /**
     * Hides all panels until `exitMapMode` restores them.
     */
    enterMapMode(): void {
        if (this.mapMode()) {
            return;
        }

        this.panelStateBeforeMapMode.set({
            isLayerListVisible: this._isLayerListVisible(),
            isLayerDetailViewVisible: this._isLayerDetailViewVisible(),
        });

        this._isLayerListVisible.set(false);
        this._isLayerDetailViewVisible.set(false);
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

        this._isLayerListVisible.set(panelState.isLayerListVisible);
        this._isLayerDetailViewVisible.set(panelState.isLayerDetailViewVisible);
    }

    /**
     * Opening a panel ends the map mode without restoring the panels that it hid.
     */
    private leaveMapMode(): void {
        this.panelStateBeforeMapMode.set(undefined);
    }
}
