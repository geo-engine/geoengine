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
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {NavigationComponent, SmallTimeInteractionComponent} from '@geoengine/core';
import {AppConfig} from '../../app-config.service';
import {GisNavigation} from '../gis-navigation';
import {TopbarLevel, TopbarLevelAdjuster} from './topbar-level';
import {TopbarSearchComponent} from './topbar-search/topbar-search.component';

/**
 * The top bar of the GIS with the logo, the time, the search and the navigation.
 * It becomes more compact, level by level, as long as its content does not fit, see `TopbarLevel`.
 */
@Component({
    selector: 'geoengine-gis-topbar',
    templateUrl: './gis-topbar.component.html',
    styleUrls: ['./gis-topbar.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatToolbar,
        MatButton,
        MatIconButton,
        MatIcon,
        MatTooltip,
        TopbarSearchComponent,
        NavigationComponent,
        SmallTimeInteractionComponent,
    ],
})
export class GisTopbarComponent {
    readonly navigation = input.required<GisNavigation>();

    protected readonly config = inject(AppConfig);

    private readonly toolbar = viewChild.required<MatToolbar, ElementRef<HTMLElement>>(MatToolbar, {read: ElementRef});

    private readonly level = signal(TopbarLevel.Labelled);

    /** The logo, the step buttons of the time and the image of the homepage button, which phones leave out */
    protected readonly isMinimal = computed(() => this.level() === TopbarLevel.Minimal);
    protected readonly isSearchInputVisible = computed(() => this.level() === TopbarLevel.Labelled);
    protected readonly areToolsLabelled = computed(() => this.level() < TopbarLevel.Icons);
    /** Whether the tools and the utilities are in a menu */
    protected readonly areToolsCollapsed = computed(() => this.level() >= TopbarLevel.Menu);

    constructor() {
        const destroyRef = inject(DestroyRef);
        afterNextRender(() => this.adjustLevelToSize(destroyRef));
    }

    /** Follows the size of the top bar and of its content, e.g., when the navigation buttons load */
    private adjustLevelToSize(destroyRef: DestroyRef): void {
        if (typeof ResizeObserver === 'undefined') {
            return;
        }

        const toolbar = this.toolbar().nativeElement;
        const levelAdjuster = new TopbarLevelAdjuster(toolbar, (level) => this.level.set(level));

        const resizeObserver = new ResizeObserver(() => levelAdjuster.adjust());
        resizeObserver.observe(toolbar);

        const observeContent = (): void => {
            for (const child of Array.from(toolbar.children)) {
                resizeObserver.observe(child);
            }
        };
        const mutationObserver = new MutationObserver(observeContent);
        mutationObserver.observe(toolbar, {childList: true});
        observeContent();

        destroyRef.onDestroy(() => {
            resizeObserver.disconnect();
            mutationObserver.disconnect();
            levelAdjuster.destroy();
        });
    }
}
