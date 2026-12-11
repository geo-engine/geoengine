/**
 * How much the top bar shows, from the most to the least.
 * Each level needs less space than the one before.
 */
export enum TopbarLevel {
    /** Navigation buttons with labels and a search field */
    Labelled = 0,
    /** Navigation buttons with labels and a search button */
    SearchIcon = 1,
    /** Navigation buttons with icons only and a search button */
    Icons = 2,
    /** The navigation buttons besides the account in a menu, and a search button */
    Menu = 3,
    /** As `Menu`, but also without the logo and the step buttons of the time, e.g., on phones */
    Minimal = 4,
}

const MOST_COMPACT_LEVEL = TopbarLevel.Minimal;

/**
 * Chooses the level of the top bar that fits its width.
 *
 * It goes to the next level as long as the content overflows the top bar,
 * and it remembers the width that a level needed to go back once the top bar is wide enough again.
 * So it adapts to the content of the top bar, e.g., the homepage button and additional buttons of a flavor.
 */
export class TopbarLevelAdjuster {
    private level = TopbarLevel.Labelled;

    /** The width that the content of each level needed when it overflowed */
    private readonly requiredWidths = new Map<TopbarLevel, number>();

    private animationFrame?: number;

    constructor(
        private readonly topbar: HTMLElement,
        private readonly setLevel: (level: TopbarLevel) => void,
    ) {}

    /** Checks the level after the size of the top bar changed */
    adjust(): void {
        const availableWidth = this.topbar.clientWidth;
        const contentWidth = this.topbar.scrollWidth;

        const level = nextTopbarLevel(this.level, availableWidth, contentWidth, this.requiredWidths);
        if (level === this.level) {
            return;
        }

        if (level > this.level) {
            this.requiredWidths.set(this.level, contentWidth);
        }

        this.level = level;
        this.setLevel(level);

        // check again once the top bar shows the new level
        this.cancelAnimationFrame();
        this.animationFrame = requestAnimationFrame(() => requestAnimationFrame(() => this.adjust()));
    }

    destroy(): void {
        this.cancelAnimationFrame();
    }

    private cancelAnimationFrame(): void {
        if (this.animationFrame !== undefined) {
            cancelAnimationFrame(this.animationFrame);
            this.animationFrame = undefined;
        }
    }
}

/**
 * The level that fits the available width, one step at a time.
 */
export function nextTopbarLevel(
    level: TopbarLevel,
    availableWidth: number,
    contentWidth: number,
    requiredWidths: ReadonlyMap<TopbarLevel, number>,
): TopbarLevel {
    if (contentWidth > availableWidth && level < MOST_COMPACT_LEVEL) {
        return level + 1;
    }

    const lessCompactLevel = level - 1;
    const requiredWidth = requiredWidths.get(lessCompactLevel);
    if (level > TopbarLevel.Labelled && requiredWidth !== undefined && availableWidth >= requiredWidth) {
        return lessCompactLevel;
    }

    return level;
}
