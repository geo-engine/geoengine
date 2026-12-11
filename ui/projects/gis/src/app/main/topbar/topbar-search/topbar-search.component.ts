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
    linkedSignal,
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
import {NotificationService, assertNever, errorMessage, olExtentToTuple} from '@geoengine/common';
import {LayoutService, MapService, OperatorListButtonGroups, ProjectService} from '@geoengine/core';
import {AppConfig} from '../../../app-config.service';
import {OperatorSearchResult} from '../../../search/operator-search';
import {PlaceSearchResult, placeExtent} from '../../../search/place-search';
import {LayerSearchResult, SearchService} from '../../../search/search.service';
import {SearchResultComponent} from './search-result.component';

/** An option of the autocomplete */
type SearchResult =
    ({kind: 'operator'} & OperatorSearchResult) | ({kind: 'layer'} & LayerSearchResult) | ({kind: 'place'} & PlaceSearchResult);

/**
 * The search of the top bar. It finds operators and opens the one you choose, and layers of the Data Catalog and adds the one you choose to the map.
 * With an API key for the geocoder (`SEARCH.PLACES` in the config), it also finds places and shows the one you choose on the map.
 * In compact top bars, it is an icon that opens the search field below the top bar.
 */
@Component({
    selector: 'geoengine-topbar-search',
    templateUrl: './topbar-search.component.html',
    styleUrls: ['./topbar-search.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[class.with-input]': 'isInputVisible()',
    },
    imports: [
        MatAutocomplete,
        MatAutocompleteOrigin,
        MatAutocompleteTrigger,
        MatOptgroup,
        MatOption,
        MatIcon,
        MatIconButton,
        SearchResultComponent,
        MatTooltip,
        NgTemplateOutlet,
        CdkOverlayOrigin,
        CdkConnectedOverlay,
    ],
})
export class TopbarSearchComponent {
    private readonly layoutService = inject(LayoutService);
    private readonly mapService = inject(MapService);
    private readonly searchService = inject(SearchService);
    private readonly projectService = inject(ProjectService);
    private readonly notificationService = inject(NotificationService);
    private readonly config = inject(AppConfig);
    private readonly injector = inject(Injector);

    readonly operators = input.required<OperatorListButtonGroups>();
    /** Whether there is space for the search field, otherwise it shows an icon */
    readonly isInputVisible = input(true);

    /** Whether the search also finds places */
    readonly isPlacesSearchEnabled = this.searchService.isPlacesSearchEnabled;
    /** The accessible name of the search field, which says what it finds */
    readonly label = this.isPlacesSearchEnabled ? 'Search operators, layers and places' : 'Search operators and layers';

    readonly query = signal('');
    private readonly operatorResults = computed<Array<SearchResult>>(() =>
        this.searchService.operators(this.operators(), this.query()).map((result) => ({kind: 'operator', ...result})),
    );

    /** The query once the user stops typing, for the searches that ask the backend or the geocoder */
    private readonly debouncedQuery = debounced(this.query, this.config.DELAYS.DEBOUNCE);
    private readonly debouncedSearchString = computed(() =>
        this.debouncedQuery.isLoading() ? undefined : this.debouncedQuery.value().trim() || undefined,
    );

    private readonly layers = resource({
        params: () => this.debouncedSearchString(),
        loader: ({params, abortSignal}): Promise<Array<LayerSearchResult>> => this.searchService.layers(params, abortSignal),
        defaultValue: [],
    });
    private readonly places = resource({
        params: () => (this.isPlacesSearchEnabled ? this.debouncedSearchString() : undefined),
        loader: ({params, abortSignal}): Promise<Array<PlaceSearchResult>> =>
            this.searchService.places(params, this.mapCenter(), abortSignal),
        defaultValue: [],
    });

    /** Whether the user still types, so that the layers and places do not belong to the current query yet */
    private readonly isTyping = computed(() => !!this.query().trim() && this.debouncedQuery.isLoading());
    /** Whether the searches of layers or places for the current query have not finished yet */
    readonly isSearching = computed(() => this.isTyping() || this.layers.isLoading() || this.places.isLoading());

    /** The layers for the current query, none while the user types or the search runs, so that no outdated layer can be chosen */
    private readonly layerResults = computed<Array<SearchResult>>(() =>
        this.isTyping() || this.layers.isLoading() ? [] : this.layers.value().map((layer) => ({kind: 'layer', ...layer})),
    );
    /** The places for the current query, none while the user types or the search runs, so that no outdated place can be chosen */
    private readonly placeResults = computed<Array<SearchResult>>(() =>
        this.isTyping() || this.places.isLoading() ? [] : this.places.value().map((place) => ({kind: 'place', ...place})),
    );

    /**
     * The results by kind, without empty groups.
     * Operators come first, since they are found immediately and the layers and places that follow later do not change the active option.
     */
    readonly groups = computed<Array<{label: string; results: Array<SearchResult>}>>(() =>
        [
            {label: 'Operators', results: this.operatorResults()},
            {label: 'Layers', results: this.layerResults()},
            {label: 'Places', results: this.placeResults()},
        ].filter((group) => group.results.length > 0),
    );

    /**
     * Whether the search field below the icon of a compact top bar is open.
     * It closes when the field moves into the top bar: the overlay does not report its detach when it is destroyed.
     */
    readonly isPopupOpen = linkedSignal({source: this.isInputVisible, computation: (): boolean => false});
    readonly popupPositions: Array<ConnectedPosition> = [
        {originX: 'end', originY: 'bottom', overlayX: 'end', overlayY: 'top', offsetY: 8},
        {originX: 'start', originY: 'bottom', overlayX: 'start', overlayY: 'top', offsetY: 8},
    ];

    private readonly input = viewChild<ElementRef<HTMLInputElement>>('input');

    readonly displayNothing = (): string => '';

    /** Identifies a result across queries, since each query builds new result objects */
    readonly resultKey = (result: SearchResult): string => {
        switch (result.kind) {
            case 'operator':
                return `operator:${result.group}:${result.operator.type.NAME}`;
            case 'layer':
                return `layer:${result.id.providerId}:${result.id.layerId}`;
            case 'place':
                return `place:${result.label}:${result.lon}:${result.lat}`;
        }
    };

    /** Types the context of the option template */
    readonly asResult = (option: unknown): SearchResult => option as SearchResult;

    open(event: MatAutocompleteSelectedEvent): void {
        const result = event.option.value as SearchResult;
        this.query.set('');
        this.isPopupOpen.set(false);
        switch (result.kind) {
            case 'operator':
                this.layoutService.setPanel({component: result.operator.component, bindings: result.operator.bindings});
                break;
            case 'layer':
                void this.addLayer(result);
                break;
            case 'place':
                this.showPlace(result);
                break;
            default:
                assertNever(result);
        }
    }

    /** Adds the layer to the map, as the Data Catalog does. */
    private async addLayer(layer: LayerSearchResult): Promise<void> {
        try {
            await this.projectService.addLayerbyId(layer.id);
        } catch (error) {
            this.notificationService.error(`Could not add layer “${layer.name}”: ${errorMessage(error)}`);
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

    /** Clears the search and keeps the focus in its field, like the trailing icon of a search bar in Material 3 */
    clear(): void {
        this.query.set('');
        this.input()?.nativeElement.focus();
    }

    clearOrClose(): void {
        if (this.query()) {
            this.query.set('');
        } else {
            this.isPopupOpen.set(false);
        }
    }

    focusInput(): void {
        afterNextRender(() => this.input()?.nativeElement.focus(), {injector: this.injector});
    }
}
