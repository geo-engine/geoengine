import {unByKey} from 'ol/Observable';
import View from 'ol/View';

/** Why map requests are paused: `zoom` makes running requests obsolete, `pan` only holds new ones. */
export type ViewPause = 'zoom' | 'pan';

/**
 * Pauses map requests while the view moves, until the delay after its last change and its gesture or animation have
 * both finished. Reports `zoom` on every resolution change, so loaders also cancel within one zoom level, `pan` once when
 * a pause starts with a center change, and `undefined` when requests resume.
 */
export class ViewDebounce {
    private timer?: ReturnType<typeof setTimeout>;
    private pause?: ViewPause;
    private interaction = false;
    private animation = false;
    private resolvingConstraints = false;
    private disposed = false;
    private readonly listeners;

    constructor(
        view: View,
        delay: number,
        private readonly onChange: (pause: ViewPause | undefined) => void,
    ) {
        const moved = (): void => {
            this.interaction = view.getInteracting();
            this.animation = view.getAnimating();
            clearTimeout(this.timer);
            this.timer = setTimeout(() => {
                this.timer = undefined;
                this.resume();
            }, delay);
        };
        this.listeners = [
            view.on('change:resolution', () => {
                this.pause = 'zoom';
                moved();
                onChange('zoom');
            }),
            view.on('change:center', () => {
                const started = this.pause === undefined;
                this.pause ??= 'pan';
                moved();
                if (started) onChange('pan');
            }),
            // View hints emit change when a gesture or animation starts or ends, even without a new center or resolution.
            view.on('change', () => {
                const interactionEnded = this.interaction && !view.getInteracting();
                // also a gesture or an animation that starts while paused, before it changes the view
                this.interaction = view.getInteracting();
                this.animation = view.getAnimating();
                if (interactionEnded) {
                    // endInteraction clears its hint before starting the constrained zoom or kinetic pan animation.
                    // Keep the gate closed until that synchronous transition has finished.
                    this.resolvingConstraints = true;
                    queueMicrotask(() => {
                        if (this.disposed) return;
                        this.resolvingConstraints = false;
                        this.animation ||= view.getAnimating();
                        this.resume();
                    });
                }
                this.resume();
            }),
        ];
    }

    dispose(): void {
        this.disposed = true;
        unByKey(this.listeners);
        clearTimeout(this.timer);
    }

    private resume(): void {
        if (this.pause && this.timer === undefined && !this.resolvingConstraints && !this.interaction && !this.animation) {
            this.pause = undefined;
            this.onChange(undefined);
        }
    }
}
