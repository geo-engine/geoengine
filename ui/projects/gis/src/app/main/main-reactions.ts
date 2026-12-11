import {DestroyRef, effect, inject, untracked} from '@angular/core';
import {Title} from '@angular/platform-browser';
import {LayoutService, PlotListComponent, ProjectService, SheetService, isLayerDatatable, openLayerDatatable} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {pageTitle} from './page-title';

// The reactions of the GIS to changes of the project. Call them in an injection context, e.g., in the constructor of a component.

/** Shows the project name in the title of the browser tab, and only the name of the app afterwards */
export function showProjectNameInPageTitle(): void {
    const config = inject(AppConfig);
    const projectService = inject(ProjectService);
    const titleService = inject(Title);
    const appTitle = config.BRANDING.PAGE_TITLE;

    effect(() => titleService.setTitle(pageTitle(appTitle, projectService.name(), config.DEFAULTS.PROJECT.NAME)));

    inject(DestroyRef).onDestroy(() => titleService.setTitle(appTitle));
}

/** Opens the plot list when a plot is added, e.g., by an operator dialog */
export function openPlotListOnNewPlot(): void {
    const projectService = inject(ProjectService);
    const layoutService = inject(LayoutService);
    const plotAdditionsBefore = untracked(projectService.plotAdditions);

    effect(() => {
        if (projectService.plotAdditions() === plotAdditionsBefore) return;
        untracked(() => layoutService.setPanel({component: PlotListComponent}));
    });
}

/** A click on a feature in the map shows the data table of its layer, as a bar or expanded as before */
export function showDatatableOfSelectedFeature(): void {
    const projectService = inject(ProjectService);
    const sheetService = inject(SheetService);

    effect(() => {
        const {feature, layerId} = projectService.selectedFeature();
        untracked(() => {
            if (feature === undefined || layerId === undefined || isLayerDatatable(sheetService.content(), layerId)) {
                return;
            }

            const layer = projectService.layers().find((l) => l.id === layerId);
            if (layer) {
                openLayerDatatable(sheetService, projectService, layer);
            }
        });
    });
}
