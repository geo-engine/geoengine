import {Signal, computed, inject, inputBinding} from '@angular/core';
import {toSignal} from '@angular/core/rxjs-interop';
import {concat, map, of, switchMap} from 'rxjs';
import {LayersService, UserService} from '@geoengine/common';
import {
    AddDataComponent,
    NavigationButton,
    NavigationComponent,
    OperatorListButtonGroups,
    OperatorListComponent,
    PanelConfig,
    PlotListComponent,
    ProjectService,
    TaskListComponent,
    WorkspaceSettingsComponent,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {APP_FLAVOR} from '../flavor';

/** The buttons of the top bar of the GIS, which open the panels */
export interface GisNavigation {
    /** The panel to add data, once the layer collections of the session are loaded */
    readonly addDataConfig: Signal<PanelConfig | undefined>;
    /** The tools, e.g., the data and the operators */
    readonly toolButtons: Signal<Array<NavigationButton>>;
    /** Buttons that the top bar always shows as icons, next to the account */
    readonly utilityButtons: Array<NavigationButton>;
    /** The tools and the utilities in the menu of a narrow top bar */
    readonly menuButtons: Signal<Array<NavigationButton>>;
    /** The workspace and the account, which the top bar shows together */
    readonly accountButtons: Array<NavigationButton>;
    /** The operators of the operator panel and of the search */
    readonly operators: OperatorListButtonGroups;
}

/** Creates the navigation of the GIS in an injection context, e.g., in the constructor of a component */
export function gisNavigation(): GisNavigation {
    const config = inject(AppConfig);
    const projectService = inject(ProjectService);

    const operators = gisOperators();
    const addDataConfig = addDataPanelConfig();

    const toolButtons = computed((): Array<NavigationButton> => {
        const addData = addDataConfig();
        return [
            addData ? NavigationComponent.createAddDataButton(addData) : NavigationComponent.createLoadingButton('Data'),
            {
                panelConfig: {component: OperatorListComponent, bindings: [inputBinding('operators', () => operators)]},
                icon: {type: 'icon', name: 'account_tree'},
                tooltip: 'Operators',
            },
            {
                panelConfig: {component: PlotListComponent},
                icon: {type: 'icon', name: 'equalizer'},
                tooltip: 'Plots',
            },
        ];
    });

    const utilityButtons: Array<NavigationButton> = [
        ...(config.COMPONENTS.TASKS.AVAILABLE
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

    const accountButtons: Array<NavigationButton> = [
        {
            panelConfig: {component: WorkspaceSettingsComponent},
            icon: {type: 'icon', name: 'settings'},
            tooltip: computed(() => {
                const projectName = projectService.name();
                return projectName ? `Workspace: ${projectName}` : 'Workspace';
            }),
        },
        NavigationComponent.createLoginButton(config),
    ];

    return {
        addDataConfig,
        toolButtons,
        utilityButtons,
        menuButtons: computed(() => [...toolButtons(), ...utilityButtons]),
        accountButtons,
        operators,
    };
}

/** The panel to add data, with the layer collections of the current session, which it loads again for a new session */
function addDataPanelConfig(): Signal<PanelConfig | undefined> {
    const layersService = inject(LayersService);
    const userService = inject(UserService);

    const config$ = userService.getSessionStream().pipe(
        switchMap(() =>
            concat(
                of(undefined), // a loading indicator until the collections are loaded
                AddDataComponent.createLayerRootCollectionButtons(layersService).pipe(
                    map((buttons): PanelConfig => ({
                        component: AddDataComponent,
                        bindings: [
                            inputBinding('buttons', () => [
                                ...buttons,
                                AddDataComponent.createUploadButton(),
                                AddDataComponent.createDrawFeaturesButton(),
                                AddDataComponent.createAddWorkflowByIdButton(),
                            ]),
                        ],
                    })),
                ),
            ),
        ),
    );

    return toSignal(config$, {initialValue: undefined});
}

function gisOperators(): OperatorListButtonGroups {
    return [
        {name: 'Mixed', list: OperatorListComponent.DEFAULT_MIXED_OPERATOR_DIALOGS},
        {name: 'Plots', list: OperatorListComponent.DEFAULT_PLOT_OPERATOR_DIALOGS},
        {name: 'Raster', list: OperatorListComponent.DEFAULT_RASTER_OPERATOR_DIALOGS},
        {name: 'Vector', list: OperatorListComponent.DEFAULT_VECTOR_OPERATOR_DIALOGS},
    ];
}
