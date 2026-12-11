/** The durations of the motion of the panels over the map, e.g., `DELAYS` of the config, in milliseconds */
export interface PanelMotionDurations {
    readonly PANEL_ENTER: number;
    readonly PANEL_EXIT: number;
}

/**
 * The CSS variables that `styles/_motion.scss` takes the durations from, for a `[style]` binding of an element that
 * contains the panels.
 */
export function panelMotionStyles(durations: PanelMotionDurations): Readonly<Record<string, string>> {
    return {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '--geoengine-panel-enter-duration': `${durations.PANEL_ENTER}ms`,
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '--geoengine-panel-exit-duration': `${durations.PANEL_EXIT}ms`,
    };
}
