import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {Title} from '@angular/platform-browser';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {Layer} from '@geoengine/common';
import {
    DEFAULT_CORE_CONFIG,
    FeatureSelection,
    LayoutService,
    PlotListComponent,
    ProjectService,
    SheetContent,
    SheetService,
} from '@geoengine/core';
import {AppConfig} from '../app-config.service';
import {openPlotListOnNewPlot, showDatatableOfSelectedFeature, showProjectNameInPageTitle} from './main-reactions';

describe('the reactions of the GIS', () => {
    const projectName = signal<string | undefined>(undefined);
    const plotAdditions = signal(0);
    const selectedFeature = signal<FeatureSelection>({feature: undefined});
    const sheetContent = signal<SheetContent | undefined>(undefined);
    const ports = {id: 'ports', name: 'Ports'} as Layer;

    let setPanel: ReturnType<typeof vi.fn>;
    let showSheet: ReturnType<typeof vi.fn>;
    let setTitle: ReturnType<typeof vi.fn>;

    beforeEach(() => {
        projectName.set(undefined);
        plotAdditions.set(0);
        selectedFeature.set({feature: undefined});
        sheetContent.set(undefined);
        setPanel = vi.fn();
        showSheet = vi.fn((content: SheetContent) => sheetContent.set(content));
        setTitle = vi.fn();

        TestBed.configureTestingModule({
            providers: [
                {provide: AppConfig, useValue: DEFAULT_CORE_CONFIG},
                {
                    provide: ProjectService,
                    useValue: {
                        name: projectName,
                        plotAdditions,
                        selectedFeature,
                        layers: signal([ports]),
                        layerState: (): undefined => undefined,
                    },
                },
                {provide: LayoutService, useValue: {setPanel}},
                {provide: SheetService, useValue: {content: sheetContent, show: showSheet}},
                {provide: Title, useValue: {setTitle}},
            ],
        });
    });

    it('names the project in the page title and only the app once it is destroyed', () => {
        TestBed.runInInjectionContext(() => showProjectNameInPageTitle());
        const appTitle = DEFAULT_CORE_CONFIG.BRANDING.PAGE_TITLE;

        projectName.set('Vegetation');
        TestBed.tick();
        expect(setTitle).toHaveBeenLastCalledWith(`Vegetation · ${appTitle}`);

        TestBed.resetTestingModule();
        expect(setTitle).toHaveBeenLastCalledWith(appTitle);
    });

    it('opens the plot list for a new plot, but not for the plots of the project before', () => {
        plotAdditions.set(2);
        TestBed.runInInjectionContext(() => openPlotListOnNewPlot());
        TestBed.tick();
        expect(setPanel).not.toHaveBeenCalled();

        plotAdditions.set(3);
        TestBed.tick();
        expect(setPanel).toHaveBeenCalledExactlyOnceWith({component: PlotListComponent});
    });

    it('shows the data table of the layer of a selected feature once', () => {
        TestBed.runInInjectionContext(() => showDatatableOfSelectedFeature());

        selectedFeature.set({feature: 1, layerId: 'unknown'});
        TestBed.tick();
        expect(showSheet).not.toHaveBeenCalled();

        selectedFeature.set({feature: 1, layerId: 'ports'});
        TestBed.tick();
        expect(showSheet).toHaveBeenCalledOnce();
        expect(sheetContent()?.id).toBe('ports');

        // the data table of the layer is already shown, e.g., expanded
        selectedFeature.set({feature: 2, layerId: 'ports'});
        TestBed.tick();
        expect(showSheet).toHaveBeenCalledOnce();
    });
});
