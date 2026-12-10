import {lazyComponent} from '../util/lazy-component';

/**
 * The panels and sheet contents of core that the apps load on demand, together with their libraries,
 * e.g., Vega for the plots or CodeMirror for the operators.
 *
 * There is one instance each, so that the navigation recognizes an open panel by its component.
 */
export const LAZY_PANELS = {
    addProcessingGraph: lazyComponent(() =>
        import('../datasets/add-processing-graph/add-processing-graph.component').then((m) => m.AddProcessingGraphComponent),
    ),
    basemapSelector: lazyComponent(() =>
        import('../project/basemap-selector/basemap-selector.component').then((m) => m.BasemapSelectorComponent),
    ),
    dataTable: lazyComponent(() => import('../datatable/table/table.component').then((m) => m.DataTableComponent)),
    downloadLayer: lazyComponent(() => import('../download-layer/download-layer.component').then((m) => m.DownloadLayerComponent)),
    drawFeatures: lazyComponent(() => import('../datasets/draw-features/draw-features.component').then((m) => m.DrawFeaturesComponent)),
    layerCollectionSelection: lazyComponent(() =>
        import('../layer-collections/layer-collection-selection.component').then((m) => m.LayerCollectionSelectionComponent),
    ),
    plotList: lazyComponent(() => import('../plots/plot-list/plot-list.component').then((m) => m.PlotListComponent)),
    provenanceTable: lazyComponent(() => import('../provenance/table/provenance-table.component').then((m) => m.ProvenanceTableComponent)),
    symbologyEditor: lazyComponent(() =>
        import('../layers/symbology/symbology-editor/symbology-editor.component').then((m) => m.SymbologyEditorComponent),
    ),
    taskList: lazyComponent(() => import('../tasks/task-list/task-list.component').then((m) => m.TaskListComponent)),
    timeConfig: lazyComponent(() => import('../time/time-config/time-config.component').then((m) => m.TimeConfigComponent)),
    upload: lazyComponent(() => import('../datasets/upload/upload.component').then((m) => m.UploadComponent)),
    workspaceSettings: lazyComponent(() =>
        import('../project/workspace-settings/workspace-settings.component').then((m) => m.WorkspaceSettingsComponent),
    ),
} as const;
