import {CdkConnectedOverlay, CdkOverlayOrigin, ConnectedPosition} from '@angular/cdk/overlay';
import {NgTemplateOutlet} from '@angular/common';
import {
    ChangeDetectionStrategy,
    Component,
    ElementRef,
    afterNextRender,
    computed,
    inject,
    input,
    signal,
    viewChild,
    Injector,
} from '@angular/core';
import {
    MatAutocomplete,
    MatAutocompleteOrigin,
    MatAutocompleteSelectedEvent,
    MatAutocompleteTrigger,
    MatOption,
} from '@angular/material/autocomplete';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {LayoutService, OperatorListButtonGroups} from '@geoengine/core';
import {OperatorSearchResult, searchOperators} from './operator-search';

/**
 * The search of the top bar. For now, it finds operators and opens the one you choose.
 * In compact top bars, it is an icon that opens the search field below the top bar.
 */
@Component({
    selector: 'geoengine-topbar-search',
    templateUrl: './topbar-search.component.html',
    styleUrls: ['./topbar-search.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatAutocomplete,
        MatAutocompleteOrigin,
        MatAutocompleteTrigger,
        MatOption,
        MatIcon,
        MatIconButton,
        MatTooltip,
        NgTemplateOutlet,
        CdkOverlayOrigin,
        CdkConnectedOverlay,
    ],
})
export class TopbarSearchComponent {
    private readonly layoutService = inject(LayoutService);
    private readonly injector = inject(Injector);

    readonly operators = input.required<OperatorListButtonGroups>();
    /** Whether there is space for the search field, otherwise it shows an icon */
    readonly field = input(true);

    readonly query = signal('');
    readonly results = computed(() => searchOperators(this.operators(), this.query()));

    /** Whether the search field below the icon of a compact top bar is open */
    readonly popupOpen = signal(false);
    readonly popupPositions: Array<ConnectedPosition> = [
        {originX: 'end', originY: 'bottom', overlayX: 'end', overlayY: 'top', offsetY: 8},
        {originX: 'start', originY: 'bottom', overlayX: 'start', overlayY: 'top', offsetY: 8},
    ];

    private readonly input = viewChild<ElementRef<HTMLInputElement>>('input');

    readonly displayNothing = (): string => '';

    open(event: MatAutocompleteSelectedEvent): void {
        const result = event.option.value as OperatorSearchResult;
        this.query.set('');
        this.popupOpen.set(false);
        this.layoutService.setSidenavContentComponent({component: result.operator.component, config: result.operator.config});
    }

    clearOrClose(): void {
        if (this.query()) {
            this.query.set('');
        } else {
            this.popupOpen.set(false);
        }
    }

    focusInput(): void {
        afterNextRender(() => this.input()?.nativeElement.focus(), {injector: this.injector});
    }
}
