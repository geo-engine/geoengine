import {CdkConnectedOverlay, CdkOverlayOrigin, ConnectedPosition} from '@angular/cdk/overlay';
import {NgTemplateOutlet} from '@angular/common';
import {
    ChangeDetectionStrategy,
    Component,
    ElementRef,
    afterNextRender,
    computed,
    debounced,
    inject,
    input,
    resource,
    signal,
    viewChild,
    Injector,
} from '@angular/core';
import {
    MatAutocomplete,
    MatAutocompleteOrigin,
    MatAutocompleteSelectedEvent,
    MatAutocompleteTrigger,
    MatOptgroup,
    MatOption,
} from '@angular/material/autocomplete';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {getHeight, getWidth} from 'ol/extent';
import {toLonLat} from 'ol/proj';
import {assertNever, olExtentToTuple} from '@geoengine/common';
import {LayoutService, MapService, OperatorListButtonGroups} from '@geoengine/core';
import {OperatorSearchResult, searchOperators} from './operator-search';
import {PlaceSearchResult, geocoderAvailable, placeExtent, searchPlaces} from './place-search';
import {AppConfig} from '../../app-config.service';

/** An option of the autocomplete */
type SearchResult = ({kind: 'operator'} & OperatorSearchResult) | ({kind: 'place'} & PlaceSearchResult);

/**
 * The search of the top bar. It finds operators and opens the one you choose.
 * With an API key for the geocoder (`GEOCODER` in the config), it also finds places and shows the one you choose on the map.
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
        MatOptgroup,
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
    private readonly mapService = inject(MapService);
    private readonly config = inject(AppConfig);
    private readonly geocoder = this.config.GEOCODER;
    private readonly injector = inject(Injector);

    readonly operators = input.required<OperatorListButtonGroups>();
    /** Whether there is space for the search field, otherwise it shows an icon */
    readonly field = input(true);

    /** Whether the search also finds places */
    readonly findsPlaces = geocoderAvailable(this.geocoder);
    readonly label = this.findsPlaces ? 'Search places and operators' : 'Search operators';

    readonly query = signal('');
    private readonly operatorResults = computed<Array<SearchResult>>(() =>
        searchOperators(this.operators(), this.query()).map((result) => ({kind: 'operator', ...result})),
    );

    private readonly placeQuery = debounced(this.query, this.config.DELAYS.DEBOUNCE);
    private readonly places = resource({
        params: () => (this.findsPlaces ? this.placeQuery.value().trim() || undefined : undefined),
        loader: ({params, abortSignal}): Promise<Array<PlaceSearchResult>> =>
            searchPlaces(this.geocoder, params, this.mapCenter(), abortSignal),
        defaultValue: [],
    });
    /** Whether the search of places for the current query has not finished yet */
    readonly searchingPlaces = computed(
        () => this.findsPlaces && !!this.query().trim() && (this.places.isLoading() || this.placeQuery.isLoading()),
    );
    /** The places for the current query, none while the user types or the search runs, so that no outdated place can be chosen */
    private readonly placeResults = computed<Array<SearchResult>>(() =>
        this.searchingPlaces() ? [] : this.places.value().map((place) => ({kind: 'place', ...place})),
    );

    /**
     * The results by kind, without empty groups.
     * Operators come first, since they are found immediately and the places that follow later do not change the active option.
     */
    readonly groups = computed<Array<{label: string; results: Array<SearchResult>}>>(() =>
        [
            {label: 'Operators', results: this.operatorResults()},
            {label: 'Places', results: this.placeResults()},
        ].filter((group) => group.results.length > 0),
    );

    /** Whether the search field below the icon of a compact top bar is open */
    readonly popupOpen = signal(false);
    readonly popupPositions: Array<ConnectedPosition> = [
        {originX: 'end', originY: 'bottom', overlayX: 'end', overlayY: 'top', offsetY: 8},
        {originX: 'start', originY: 'bottom', overlayX: 'start', overlayY: 'top', offsetY: 8},
    ];

    private readonly input = viewChild<ElementRef<HTMLInputElement>>('input');

    readonly displayNothing = (): string => '';

    /** Types the context of the option template */
    readonly asResult = (option: unknown): SearchResult => option as SearchResult;

    open(event: MatAutocompleteSelectedEvent): void {
        const result = event.option.value as SearchResult;
        this.query.set('');
        this.popupOpen.set(false);
        switch (result.kind) {
            case 'operator':
                this.layoutService.setSidenavContentComponent({component: result.operator.component, config: result.operator.config});
                break;
            case 'place':
                this.showPlace(result);
                break;
            default:
                assertNever(result);
        }
    }

    /** Zooms the map to the place, as large as the zoom level of the geocoder suggests, without animation if the user prefers reduced motion. */
    private showPlace(place: PlaceSearchResult): void {
        const view = this.mapService.getView();
        const visibleExtent = view.calculateExtent();
        const resolution = view.getResolution();
        if (!resolution) return;

        const visibleSize: [number, number] = [getWidth(visibleExtent) / resolution, getHeight(visibleExtent) / resolution];
        const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
        this.mapService.zoomTo(
            olExtentToTuple(placeExtent(place, visibleSize, view.getProjection())),
            reducedMotion ? undefined : this.config.DELAYS.ZOOM_ANIMATION,
        );
    }

    /** The center of the visible part of the map in longitude and latitude, so that the geocoder prefers places nearby */
    private mapCenter(): [number, number] | undefined {
        const view = this.mapService.getView();
        const center = view.getCenter();
        return center ? (toLonLat(center, view.getProjection()) as [number, number]) : undefined;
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
