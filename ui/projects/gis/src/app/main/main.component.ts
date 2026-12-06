import {AsyncPipe} from '@angular/common';
import {
    AfterViewInit,
    ChangeDetectionStrategy,
    ChangeDetectorRef,
    Component,
    DestroyRef,
    ElementRef,
    Injector,
    OnInit,
    afterNextRender,
    effect,
    inject,
    runInInjectionContext,
    signal,
    viewChild,
} from '@angular/core';
import {takeUntilDestroyed, toObservable, toSignal} from '@angular/core/rxjs-interop';
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {Title} from '@angular/platform-browser';
import {Observable, BehaviorSubject, of, concat} from 'rxjs';
import {ReplaySubject} from 'rxjs';
import {map, mergeMap} from 'rxjs/operators';
import {Layer, LayersService, UserService, AsyncNumberSanitizer, AsyncValueDefault} from '@geoengine/common';
import {
    AddDataComponent,
    AddDataButton,
    SidenavContainerComponent,
    LayoutService,
    ProjectService,
    NavigationButton,
    NavigationComponent,
    MapService,
    MapContainerComponent,
    MapOverlayComponent,
    WorkspaceSettingsComponent,
    OperatorListComponent,
    OperatorListButtonGroups,
    TimeConfigComponent,
    PlotListComponent,
    SidenavConfig,
    TaskListComponent,
    CoreModule,
    FeatureSelection,
    TabsService,
    TabBarComponent,
    isLayerDatatable,
    openLayerDatatable,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {APP_FLAVOR} from '../flavor';
import {mapImageFilename} from './map-image-filename';
import {pageTitle} from './page-title';
import {TopbarLevel, TopbarLevelAdjuster} from './topbar-level';
import {TopbarSearchComponent} from './topbar-search/topbar-search.component';

@Component({
    selector: 'geoengine-main',
    templateUrl: './main.component.html',
    styleUrls: ['./main.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatToolbar,
        CoreModule,
        MatButton,
        MatIconButton,
        MatIcon,
        MatTooltip,
        MatProgressSpinner,
        MapContainerComponent,
        MapOverlayComponent,
        TabBarComponent,
        TopbarSearchComponent,
        AsyncPipe,
        AsyncNumberSanitizer,
        AsyncValueDefault,
    ],
})
export class MainComponent implements OnInit, AfterViewInit {
    readonly config = inject(AppConfig);
    readonly layoutService = inject(LayoutService);
    readonly projectService = inject(ProjectService);
    readonly userService = inject(UserService);
    private readonly layerService = inject(LayersService);
    private readonly changeDetectorRef = inject(ChangeDetectorRef);
    private readonly mapService = inject(MapService);
    private readonly injector = inject(Injector);
    private readonly destroyRef = inject(DestroyRef);
    private readonly tabsService = inject(TabsService);

    readonly mapComponent = viewChild.required(MapContainerComponent);
    readonly rightSidenavContainer = viewChild.required(SidenavContainerComponent);
    private readonly topbar = viewChild.required<MatToolbar, ElementRef<HTMLElement>>(MatToolbar, {read: ElementRef});
    private readonly mapArea = viewChild.required<ElementRef<HTMLElement>>('mapArea');

    readonly TopbarLevel = TopbarLevel;
    readonly topbarLevel = signal(TopbarLevel.Labelled);

    readonly layersReverse$: Observable<Array<Layer>>;
    readonly layerDetailViewVisible = toSignal(this.layoutService.getLayerDetailViewVisibilityStream(), {initialValue: false});
    private readonly layers = toSignal(this.projectService.getLayerStream(), {initialValue: []});
    readonly layerListVisible = toSignal(this.layoutService.getLayerListVisibilityStream(), {initialValue: true});
    readonly sidenavOpen = signal(false);

    readonly projectName = toSignal(this.projectService.getProjectStream().pipe(map((project) => project.name)));
    readonly layerCount = toSignal(this.projectService.getLayerStream().pipe(map((layers) => layers.length)), {initialValue: 0});

    readonly addDataConfig = new BehaviorSubject<SidenavConfig | undefined>(undefined);
    readonly navigationButtons = new ReplaySubject<Array<NavigationButton>>(1);
    readonly accountButtons: Array<NavigationButton>;

    readonly mapIsGrid$: Observable<boolean>;

    readonly mapImageLoading = signal(false);

    readonly operatorListButtons = MainComponent.createOperatorListButtons();

    /** The height of the map, for the height of the layer detail view */
    readonly mapHeight = signal(window.innerHeight);
    readonly layerDetailViewHeight$: Observable<number>;

    constructor() {
        this.layersReverse$ = this.projectService.getLayerStream().pipe(map((layers) => layers.slice(0).reverse()));

        this.layerDetailViewHeight$ = this.layoutService.getLayerDetailViewHeightStream(toObservable(this.mapHeight));

        this.mapIsGrid$ = this.mapService.isGrid$;

        this.accountButtons = [NavigationComponent.createLoginButton(this.userService, this.layoutService, this.config)];

        this.createAddDataConfigStream().subscribe((addDataConfig) => this.addDataConfig.next(addDataConfig));
        this.createNavigationButtonStream().subscribe((navigationButtons) => {
            this.navigationButtons.next(navigationButtons);
            // loading spinners somewhat don't show up without this
            setTimeout(() => this.changeDetectorRef.detectChanges());
        });

        this.projectService
            .getSelectedFeatureStream()
            .pipe(takeUntilDestroyed())
            .subscribe((selection) => this.showDatatableOfSelection(selection));

        afterNextRender(() => this.observeSizes());

        this.exitMapModeOnEscape();

        this.showProjectNameInPageTitle();
    }

    ngOnInit(): void {
        this.mapService.registerMapComponent(this.mapComponent());

        this.layoutService.setLayerDetailViewVisibility(false);
    }

    ngAfterViewInit(): void {
        this.layoutService.getSidenavContentComponentStream().subscribe((sidenavConfig) => {
            this.rightSidenavContainer().load(sidenavConfig);
            this.sidenavOpen.set(!!sidenavConfig);
        });
        this.projectService
            .getNewPlotStream()
            .subscribe(() => this.layoutService.setSidenavContentComponent({component: PlotListComponent}));

        runInInjectionContext(this.injector, () => APP_FLAVOR.initialize?.(this.config.FLAVOR));
    }

    idFromLayer(index: number, layer: Layer): string {
        return layer.id;
    }

    /**
     * The map mode hides all panels, until the button, `Esc` or opening a panel restores them.
     */
    toggleMapMode(): void {
        if (this.layoutService.mapMode()) {
            this.layoutService.exitMapMode();
        } else {
            this.layoutService.enterMapMode();
        }
    }

    /**
     * Downloads the map as it is shown, without the panels, as an image.
     */
    async downloadMapImage(): Promise<void> {
        if (this.mapImageLoading()) {
            return;
        }

        this.mapImageLoading.set(true);

        try {
            const mapImage = await this.mapComponent().mapAsImage();
            const link = document.createElement('a');
            link.href = mapImage;
            link.download = mapImageFilename(this.projectService.projectTime()?.toString(), this.projectName());
            link.click();
            link.remove();
        } finally {
            this.mapImageLoading.set(false);
        }
    }

    private showProjectNameInPageTitle(): void {
        const titleService = inject(Title);
        const appTitle = this.config.BRANDING.PAGE_TITLE;

        effect(() => titleService.setTitle(pageTitle(appTitle, this.projectName(), this.config.DEFAULTS.PROJECT.NAME)));

        this.destroyRef.onDestroy(() => titleService.setTitle(appTitle));
    }

    private exitMapModeOnEscape(): void {
        const onKeydown = (event: KeyboardEvent): void => {
            if (event.key === 'Escape' && this.layoutService.mapMode()) {
                this.layoutService.exitMapMode();
            }
        };

        document.addEventListener('keydown', onKeydown);
        this.destroyRef.onDestroy(() => document.removeEventListener('keydown', onKeydown));
    }

    /**
     * A click on a feature in the map shows the data table of its layer, as a bar or expanded as before.
     */
    private showDatatableOfSelection(selection: FeatureSelection): void {
        const layerId = selection.layerId;
        if (selection.feature === undefined || layerId === undefined || isLayerDatatable(this.tabsService.activeTab, layerId)) {
            return;
        }

        const layer = this.layers().find((l) => l.id === layerId);
        if (layer) {
            openLayerDatatable(this.tabsService, this.projectService, layer);
        }
    }

    /**
     * Follows the height of the map and the space in the top bar.
     * The map itself never changes its size when panels open or close, only with the window.
     */
    private observeSizes(): void {
        if (typeof ResizeObserver === 'undefined') {
            return;
        }

        const mapArea = this.mapArea().nativeElement;
        const topbar = this.topbar().nativeElement;
        const topbarLevelAdjuster = new TopbarLevelAdjuster(topbar, (level) => this.topbarLevel.set(level));

        const resizeObserver = new ResizeObserver(() => {
            this.mapHeight.set(mapArea.offsetHeight);
            topbarLevelAdjuster.adjust();
        });
        resizeObserver.observe(mapArea);
        resizeObserver.observe(topbar);

        // the content of the top bar changes its size as well, e.g., when the navigation buttons load
        const observeTopbarContent = (): void => {
            for (const child of Array.from(topbar.children)) {
                resizeObserver.observe(child);
            }
        };
        const mutationObserver = new MutationObserver(observeTopbarContent);
        mutationObserver.observe(topbar, {childList: true});
        observeTopbarContent();

        this.destroyRef.onDestroy(() => {
            resizeObserver.disconnect();
            mutationObserver.disconnect();
            topbarLevelAdjuster.destroy();
        });
    }

    private createNavigationButtonStream(): Observable<Array<NavigationButton>> {
        return this.addDataConfig.pipe(
            map((addDataConfig) => [
                addDataConfig
                    ? NavigationComponent.createAddDataButton(addDataConfig)
                    : NavigationComponent.createLoadingButton('add data'),
                {
                    sidenavConfig: {component: OperatorListComponent, config: {operators: this.operatorListButtons}},
                    icon: {
                        type: 'svg',
                        name: 'cogs',
                    },
                    tooltip: 'Operators',
                },
                {
                    sidenavConfig: {component: PlotListComponent},
                    icon: {
                        type: 'icon',
                        name: 'equalizer',
                    },
                    tooltip: 'Plots',
                },
                ...(this.config.COMPONENTS.TASKS.AVAILABLE
                    ? [
                          {
                              sidenavConfig: {component: TaskListComponent},
                              icon: {
                                  type: 'icon',
                                  name: 'assignment',
                              },
                              tooltip: 'Tasks',
                          } satisfies NavigationButton,
                      ]
                    : []),
                {
                    sidenavConfig: {component: TimeConfigComponent},
                    icon: {
                        type: 'icon',
                        name: 'access_time',
                    },
                    tooltip: 'Time',
                },
                {
                    sidenavConfig: {component: WorkspaceSettingsComponent},
                    icon: {
                        type: 'icon',
                        name: 'settings',
                    },
                    tooltip: 'Workspace',
                },
                ...APP_FLAVOR.additionalNavigationButtons,
            ]),
        );
    }

    private createAddDataConfigStream(): Observable<SidenavConfig | undefined> {
        return this.userService.getSessionStream().pipe(
            mergeMap(() =>
                concat(
                    of(undefined), // first emit undefined to show loading indicator
                    this.createAddDataListButtons(),
                ),
            ),
            map((buttons) => (buttons ? {component: AddDataComponent, config: {buttons}} : undefined)),
        );
    }

    private createAddDataListButtons(): Observable<Array<AddDataButton>> {
        return AddDataComponent.createLayerRootCollectionButtons(this.layerService).pipe(
            map((buttons) => [
                ...buttons,
                AddDataComponent.createUploadButton(),
                AddDataComponent.createDrawFeaturesButton(),
                AddDataComponent.createAddWorkflowByIdButton(),
            ]),
        );
    }

    private static createOperatorListButtons(): OperatorListButtonGroups {
        return [
            {name: 'Mixed', list: OperatorListComponent.DEFAULT_MIXED_OPERATOR_DIALOGS},
            {name: 'Plots', list: OperatorListComponent.DEFAULT_PLOT_OPERATOR_DIALOGS},
            {name: 'Raster', list: OperatorListComponent.DEFAULT_RASTER_OPERATOR_DIALOGS},
            {name: 'Vector', list: OperatorListComponent.DEFAULT_VECTOR_OPERATOR_DIALOGS},
        ];
    }

    // private async debugCallDialog(): Promise<void> {
    //     const core = await import('@geoengine/core');

    //     this.layoutService.setSidenavContentComponent({
    //         component: core.ClassHistogramOperatorComponent,
    //     });
    // }
}
