import {
    ChangeDetectionStrategy,
    Component,
    DestroyRef,
    ElementRef,
    OnInit,
    afterNextRender,
    computed,
    inject,
    signal,
    viewChild,
} from '@angular/core';
import {RasterLayer, UserService, VectorData, VectorLayer} from '@geoengine/common';
import {
    LayoutService,
    MapContainerComponent,
    MapOverlayComponent,
    MapService,
    ProjectService,
    SheetBarComponent,
    SheetService,
    panelMotionStyles,
    MapInfoComponent,
    OlOgcApiMapTileLayerComponent,
    OlVectorLayerComponent,
    PanelContainerComponent,
    SheetComponent,
    tileMatrixSetOfMap,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {APP_FLAVOR} from '../flavor';
import {gisNavigation} from './gis-navigation';
import {LayerPanelComponent} from './layer-panel/layer-panel.component';
import {openPlotListOnNewPlot, showDatatableOfSelectedFeature, showProjectNameInPageTitle} from './main-reactions';
import {MapControlsComponent} from './map-controls/map-controls.component';
import {GisTopbarComponent} from './topbar/gis-topbar.component';

/** The GIS: the top bar, and the map with the layers, the panels and the sheet over it */
@Component({
    selector: 'geoengine-main',
    templateUrl: './main.component.html',
    styleUrls: ['./main.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        GisTopbarComponent,
        LayerPanelComponent,
        MapContainerComponent,
        MapControlsComponent,
        MapOverlayComponent,
        SheetBarComponent,
        MapInfoComponent,
        OlOgcApiMapTileLayerComponent,
        OlVectorLayerComponent,
        PanelContainerComponent,
        SheetComponent,
    ],
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[style]': 'panelMotionStyles',
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '(document:keydown.escape)': 'exitMapModeOnEscape($event)',
    },
})
export class MainComponent implements OnInit {
    readonly config = inject(AppConfig);
    readonly layoutService = inject(LayoutService);
    readonly projectService = inject(ProjectService);
    protected readonly sheetService = inject(SheetService);
    private readonly mapService = inject(MapService);

    protected readonly panelMotionStyles = panelMotionStyles(this.config.DELAYS);

    protected readonly navigation = gisNavigation();

    readonly mapComponent = viewChild.required(MapContainerComponent);
    private readonly mapArea = viewChild.required<ElementRef<HTMLElement>>('mapArea');

    protected readonly sessionToken = inject(UserService).sessionToken;
    protected readonly isGrid = this.mapService.isGrid;

    /** The layers from the bottom to the top of the map, typed by their kind, so that the template narrows them by `layerType` */
    protected readonly layersReverse = computed(() =>
        this.projectService
            .layers()
            .filter((layer): layer is VectorLayer | RasterLayer => layer instanceof VectorLayer || layer instanceof RasterLayer)
            .reverse(),
    );
    protected readonly panelOpen = computed(() => this.layoutService.panel() !== undefined);

    /** The tile matrix set of the project's projection, so that the backend reprojects the raster tiles, not the browser */
    protected readonly tileMatrixSet = computed(() => {
        const spatialReference = this.projectService.spatialReference();
        return spatialReference ? tileMatrixSetOfMap(spatialReference) : undefined;
    });

    /** The height of the map, for the height of the layer detail view */
    protected readonly mapHeight = signal(window.innerHeight);
    protected readonly layerDetailViewHeight = computed(() =>
        LayoutService.calculateLayerDetailViewHeight(this.layoutService.layerDetailViewHeightPercentage(), this.mapHeight()),
    );

    constructor() {
        const destroyRef = inject(DestroyRef);

        this.layoutService.setLayerDetailViewVisibility(false);

        afterNextRender(() => this.followMapHeight(destroyRef));

        showProjectNameInPageTitle();
        openPlotListOnNewPlot();
        showDatatableOfSelectedFeature();

        APP_FLAVOR.initialize?.(this.config.FLAVOR);
    }

    /** The children over the map, e.g., the map info with its scale line, use the map already in their first change detection */
    ngOnInit(): void {
        this.mapService.registerMapComponent(this.mapComponent());
    }

    /** The features of a vector layer of the project, `undefined` while they load */
    protected vectorData(layerId: string): VectorData | undefined {
        const data = this.projectService.layerState(layerId)?.data();
        return data instanceof VectorData ? data : undefined;
    }

    /** `Esc` ends the map mode, unless another element, e.g., a dialog, handled it */
    protected exitMapModeOnEscape(event: Event): void {
        if (!event.defaultPrevented && this.layoutService.mapMode()) {
            this.layoutService.exitMapMode();
        }
    }

    /** The map itself never changes its size when panels open or close, only with the window */
    private followMapHeight(destroyRef: DestroyRef): void {
        if (typeof ResizeObserver === 'undefined') return;

        const mapArea = this.mapArea().nativeElement;
        const resizeObserver = new ResizeObserver(() => this.mapHeight.set(mapArea.offsetHeight));
        resizeObserver.observe(mapArea);

        destroyRef.onDestroy(() => resizeObserver.disconnect());
    }
}
