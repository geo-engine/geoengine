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
    computed,
    effect,
    inject,
    inputBinding,
    runInInjectionContext,
    signal,
    untracked,
    viewChild,
} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {MatButton, MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatProgressSpinner} from '@angular/material/progress-spinner';
import {MatToolbar} from '@angular/material/toolbar';
import {MatTooltip} from '@angular/material/tooltip';
import {Title} from '@angular/platform-browser';
import {Observable, BehaviorSubject, of, concat} from 'rxjs';
import {ReplaySubject} from 'rxjs';
import {map, mergeMap} from 'rxjs/operators';
import {Layer, LayersService, UserService, AsyncValueDefault, NotificationService, errorMessage} from '@geoengine/common';
import {
    AddDataComponent,
    AddDataButton,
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
    PlotListComponent,
    PanelConfig,
    TaskListComponent,
    CoreModule,
    FeatureSelection,
    SheetService,
    SheetBarComponent,
    isLayerDatatable,
    openLayerDatatable,
    panelMotionStyles,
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
        SheetBarComponent,
        TopbarSearchComponent,
        AsyncPipe,
        AsyncValueDefault,
    ],
    host: {
        // eslint-disable-next-line @typescript-eslint/naming-convention
        '[style]': 'panelMotionStyles',
    },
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
    protected readonly sheetService = inject(SheetService);
    private readonly notificationService = inject(NotificationService);

    protected readonly panelMotionStyles = panelMotionStyles(this.config.DELAYS);

    readonly mapComponent = viewChild.required(MapContainerComponent);
    private readonly topbar = viewChild.required<MatToolbar, ElementRef<HTMLElement>>(MatToolbar, {read: ElementRef});
    private readonly mapArea = viewChild.required<ElementRef<HTMLElement>>('mapArea');

    readonly TopbarLevel = TopbarLevel;
    readonly topbarLevel = signal(TopbarLevel.Labelled);

    /** The layers from the bottom one to the top one, as the layer components of the map stack them */
    readonly layersReverse = computed(() => this.projectService.layers().slice().reverse());
    readonly isLayerDetailViewVisible = this.layoutService.isLayerDetailViewVisible;
    private readonly layers = this.projectService.layers;
    readonly isLayerListVisible = this.layoutService.isLayerListVisible;
    readonly panelOpen = computed(() => this.layoutService.panel() !== undefined);

    readonly projectName = this.projectService.name;
    readonly layerCount = computed(() => this.layers().length);

    readonly addDataConfig = new BehaviorSubject<PanelConfig | undefined>(undefined);
    readonly navigationButtons = new ReplaySubject<Array<NavigationButton>>(1);
    /** The tools of the top bar, e.g., the data and the operators */
    readonly toolButtons = toSignal(this.navigationButtons, {initialValue: []});
    /** The workspace and the account, which the top bar shows together */
    readonly accountButtons: Array<NavigationButton>;
    /** Buttons that the top bar always shows as icons, next to the account */
    readonly utilityButtons: Array<NavigationButton>;

    /** The tools and the utilities in the menu of a narrow top bar */
    readonly menuButtons = computed(() => [...this.toolButtons(), ...this.utilityButtons]);

    readonly mapIsGrid$: Observable<boolean>;

    readonly mapImageLoading = signal(false);

    readonly operatorListButtons = MainComponent.createOperatorListButtons();

    /** The height of the map, for the height of the layer detail view */
    readonly mapHeight = signal(window.innerHeight);
    readonly layerDetailViewHeight = computed(() =>
        LayoutService.calculateLayerDetailViewHeight(this.layoutService.layerDetailViewHeightPercentage(), this.mapHeight()),
    );

    constructor() {
        this.mapIsGrid$ = this.mapService.isGrid$;

        this.accountButtons = [
            {
                panelConfig: {component: WorkspaceSettingsComponent},
                icon: {type: 'icon', name: 'settings'},
                tooltip: computed(() => {
                    const projectName = this.projectName();
                    return projectName ? `Workspace: ${projectName}` : 'Workspace';
                }),
            },
            NavigationComponent.createLoginButton(this.config),
        ];
        this.utilityButtons = [
            ...(this.config.COMPONENTS.TASKS.AVAILABLE
                ? [
                      {
                          panelConfig: {component: TaskListComponent},
                          icon: {type: 'icon', name: 'assignment'},
                          tooltip: 'Tasks',
                      } satisfies NavigationButton,
                  ]
                : []),
            ...APP_FLAVOR.additionalNavigationButtons,
        ];

        this.createAddDataConfigStream().subscribe((addDataConfig) => this.addDataConfig.next(addDataConfig));
        this.createNavigationButtonStream().subscribe((navigationButtons) => {
            this.navigationButtons.next(navigationButtons);
            // loading spinners somewhat don't show up without this
            setTimeout(() => this.changeDetectorRef.detectChanges());
        });

        effect(() => {
            const selection = this.projectService.selectedFeature();
            untracked(() => this.showDatatableOfSelection(selection));
        });

        afterNextRender(() => this.observeSizes());

        this.exitMapModeOnEscape();

        this.showProjectNameInPageTitle();

        this.openPlotListOnNewPlot();
    }

    ngOnInit(): void {
        this.mapService.registerMapComponent(this.mapComponent());

        this.layoutService.setLayerDetailViewVisibility(false);
    }

    ngAfterViewInit(): void {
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
            link.download = mapImageFilename(this.projectService.time()?.toString(), this.projectName());
            link.click();
            link.remove();
        } catch (error) {
            this.notificationService.error(`The map image could not be created: ${errorMessage(error)}`);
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

    private openPlotListOnNewPlot(): void {
        const plotAdditionsBefore = untracked(this.projectService.plotAdditions);

        effect(() => {
            if (this.projectService.plotAdditions() === plotAdditionsBefore) return;
            untracked(() => this.layoutService.setPanel({component: PlotListComponent}));
        });
    }

    private exitMapModeOnEscape(): void {
        const onKeydown = (event: KeyboardEvent): void => {
            if (event.key === 'Escape' && !event.defaultPrevented && this.layoutService.mapMode()) {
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
        if (selection.feature === undefined || layerId === undefined || isLayerDatatable(this.sheetService.content(), layerId)) {
            return;
        }

        const layer = this.layers().find((l) => l.id === layerId);
        if (layer) {
            openLayerDatatable(this.sheetService, this.projectService, layer);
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
                addDataConfig ? NavigationComponent.createAddDataButton(addDataConfig) : NavigationComponent.createLoadingButton('Data'),
                {
                    panelConfig: {component: OperatorListComponent, bindings: [inputBinding('operators', () => this.operatorListButtons)]},
                    icon: {
                        type: 'icon',
                        name: 'account_tree',
                    },
                    tooltip: 'Operators',
                },
                {
                    panelConfig: {component: PlotListComponent},
                    icon: {
                        type: 'icon',
                        name: 'equalizer',
                    },
                    tooltip: 'Plots',
                },
            ]),
        );
    }

    private createAddDataConfigStream(): Observable<PanelConfig | undefined> {
        return this.userService.getSessionStream().pipe(
            mergeMap(() =>
                concat(
                    of(undefined), // first emit undefined to show loading indicator
                    this.createAddDataListButtons(),
                ),
            ),
            map((buttons) => (buttons ? {component: AddDataComponent, bindings: [inputBinding('buttons', () => buttons)]} : undefined)),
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

    //     this.layoutService.setPanel({
    //         component: core.ClassHistogramOperatorComponent,
    //     });
    // }
}
