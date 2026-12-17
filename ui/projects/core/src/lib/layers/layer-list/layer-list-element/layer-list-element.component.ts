import {Clipboard} from '@angular/cdk/clipboard';
import {CdkDragHandle} from '@angular/cdk/drag-drop';
import {Component, ChangeDetectionStrategy, ChangeDetectorRef, computed, inject, input, inputBinding, signal} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatDialog} from '@angular/material/dialog';
import {MatDivider} from '@angular/material/divider';
import {MatIcon} from '@angular/material/icon';
import {MatMenu, MatMenuItem, MatMenuTrigger} from '@angular/material/menu';
import {MatProgressBar} from '@angular/material/progress-bar';
import {MatTooltip} from '@angular/material/tooltip';
import {
    ClusteredPointSymbology,
    Layer,
    LineIconStyle,
    LineSymbology,
    NotificationService,
    PointIconStyle,
    PointSymbology,
    PolygonIconStyle,
    PolygonSymbology,
    RasterSymbology,
    SymbologyType,
    ProcessingGraphsService,
    FxLayoutDirective,
    FxLayoutAlignDirective,
    PointIconComponent,
    LineIconComponent,
    PolygonIconComponent,
    RasterIconComponent,
    FxFlexDirective,
    GeoEngineError,
    RasterLayer,
    RasterLayerMetadata,
    VectorLayer,
    Bindings,
    ProcessingGraphParametersComponent,
} from '@geoengine/common';
import {CoreConfig} from '../../../config.service';
import {openLayerDatatable} from '../../../datatable/layer-datatable';
import {LayoutService} from '../../../layout.service';
import {MapService} from '../../../map/map.service';
import {ReadStatusService} from '../../../map/read-status.service';
import {PANELS} from '../../../panel/panels';
import {LoadingState} from '../../../project/loading-state.model';
import {ProjectService} from '../../../project/project.service';
import {SheetService} from '../../../sheet/sheet.service';
import {filenameFromHttpHeaders} from '../../../util/http';
import {RasterLegendComponent} from '../../legend/legend-raster/raster-legend.component';
import {VectorLegendComponent} from '../../legend/legend-vector/vector-legend.component';
import {RenameLayerComponent} from '../../rename-layer/rename-layer.component';
/**
 * The layer list component displays active layers, legends and other controlls.
 */
@Component({
    selector: 'geoengine-layer-list-element',
    templateUrl: './layer-list-element.component.html',
    styleUrls: ['./layer-list-element.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        MatMenu,
        MatMenuItem,
        MatDivider,
        MatIcon,
        FxLayoutDirective,
        FxLayoutAlignDirective,
        MatIconButton,
        MatTooltip,
        PointIconComponent,
        LineIconComponent,
        PolygonIconComponent,
        RasterIconComponent,
        CdkDragHandle,
        FxFlexDirective,
        MatMenuTrigger,
        VectorLegendComponent,
        RasterLegendComponent,
        MatProgressBar,
        ProcessingGraphParametersComponent,
    ],
})
export class LayerListElementComponent {
    readonly dialog = inject(MatDialog);
    readonly layoutService = inject(LayoutService);
    readonly projectService = inject(ProjectService);
    readonly mapService = inject(MapService);
    readonly config = inject(CoreConfig);
    readonly changeDetectorRef = inject(ChangeDetectorRef);
    protected readonly processingGraphsService = inject(ProcessingGraphsService);
    protected readonly sheetService = inject(SheetService);
    protected readonly clipboard = inject(Clipboard);
    protected readonly notificationService = inject(NotificationService);

    readonly layer = input.required<Layer>();

    readonly menu = input(true);

    private readonly readStatusService = inject(ReadStatusService);

    /** The metadata and the data of this layer */
    readonly state = computed(() => this.projectService.layerState(this.layer().id));

    /** The layer for the legend of a vector layer */
    protected readonly vectorLayer = computed(() => {
        const layer = this.layer();
        return layer instanceof VectorLayer ? layer : undefined;
    });
    /** The layer for the legend of a raster layer */
    protected readonly rasterLayer = computed(() => {
        const layer = this.layer();
        return layer instanceof RasterLayer ? layer : undefined;
    });

    /** The metadata for the legend of a raster layer, `undefined` while it loads */
    protected readonly rasterMetadata = computed(() => {
        const metadata = this.state()?.metadata();
        return metadata instanceof RasterLayerMetadata ? metadata : undefined;
    });

    /** The parameters of the layer's processing graph, `undefined` while they load or if it declares none */
    protected readonly parameters = computed(() => {
        const parameters = this.state()?.parameters();
        return parameters?.parameters.length ? parameters : undefined;
    });

    /** Whether the controls of the parameters are shown below the layer */
    readonly parametersVisible = signal(false);

    /** Whether the tiles of this layer are loading; only raster layers read tiles. */
    private readonly tilesLoading = computed(
        () => this.layer().layerType === 'raster' && this.state()?.dataStatus() === LoadingState.LOADING,
    );

    /** What the icon of the layer shows, by the type of its symbology */
    readonly icon = computed((): LayerIcon | undefined => layerIcon(this.layer()));

    /** Whether the tiles of this raster layer wait for reads that their data source rate limits. */
    readonly rateLimited = this.readStatusService.throttled(
        this.tilesLoading,
        computed(() => this.layer().workflowId),
    );

    readonly LayoutService = LayoutService;
    readonly ST = SymbologyType;
    readonly LoadingState = LoadingState;
    readonly RenameLayerComponent = RenameLayerComponent;

    /** Opens the lineage graph of the layer in a dialog, after loading it with its graph library */
    async openLineageGraph(): Promise<void> {
        let lineageGraph;
        try {
            lineageGraph = await import('../../../provenance/lineage-graph/lineage-graph.component');
        } catch (error) {
            this.notificationService.error(await GeoEngineError.toText(error, 'The lineage graph could not be loaded.'));
            return;
        }
        this.dialog.open(lineageGraph.LineageGraphComponent, {data: {layer: this.layer()}, maxWidth: '80vw'});
    }

    /**
     * select a layer
     */
    async toggleLegend(layer: Layer): Promise<void> {
        await this.projectService.toggleLegend(layer);
    }

    /**
     * helper method to cast AbstractSymbology to VectorSymbology
     */
    vectorLayerCast(layer: Layer): Layer {
        return layer;
    }

    showChannelParameterSlider(_layer: Layer): boolean {
        // return layer.operator.operatorType.toString() === 'GDAL Source'
        //     && !!layer.operator.operatorTypeParameterOptions
        //     && layer.operator.operatorTypeParameterOptions.getParameterOption('channelConfig').hasTicks();

        // TODO: re-implement
        return false;
    }

    /** Sets values for the parameters of the layer, which the map and every other request for its data then use */
    setBindings(bindings: Bindings): void {
        void this.projectService.setLayerBindings(this.layer(), bindings);
    }

    showProvenance(layer: Layer): void {
        this.sheetService.show({
            name: computed(() => 'Provenance of ' + (this.projectService.layerState(layer.id)?.layer().name ?? layer.name)),
            component: PANELS.provenanceTable,
            // the latest version of the layer, so that the provenance follows its bindings
            bindings: [inputBinding('layer', () => this.projectService.layerState(layer.id)?.layer() ?? layer)],
            id: layer.id,
            isRemoved: computed(() => this.projectService.layerState(layer.id) === undefined),
        });
        this.layoutService.setLayerDetailViewVisibility(true);
    }

    showDatatable(layer: Layer): void {
        openLayerDatatable(this.sheetService, this.projectService, layer);
        this.layoutService.setLayerDetailViewVisibility(true);
    }

    showSymbologyEditor(layer: Layer): void {
        this.layoutService.setPanel({component: PANELS.symbologyEditor, bindings: [inputBinding('layer', () => layer)]});
    }

    copyWorkflowIdToClipboard(layer: Layer): void {
        this.clipboard.copy(layer.workflowId);
        this.notificationService.info('Copied processing graph id to clipboard');
    }

    async downloadMetadata(layer: Layer): Promise<void> {
        this.notificationService.info(`Downloading metadata for layer ${layer.name}`);

        try {
            const {blob, headers} = await this.processingGraphsService.getMetadataZip(layer.workflowId, layer.bindings);

            const zipArchive = new File([blob], filenameFromHttpHeaders(headers) ?? 'metadata.zip');
            const url = window.URL.createObjectURL(zipArchive);

            // trigger download
            const anchor = document.createElement('a');
            anchor.href = url;
            anchor.download = zipArchive.name;
            anchor.click();
        } catch (error) {
            this.notificationService.error(`File download failed: ${(error as Error).message}`);
        }
    }

    showDownload(layer: Layer): void {
        this.layoutService.setPanel({component: PANELS.downloadLayer, bindings: [inputBinding('layer', () => layer)]});
    }
}

/** The icon of a layer: the style of a vector icon or the symbology of a raster icon, by the type of the symbology */
type LayerIcon =
    | {readonly type: SymbologyType.POINT; readonly style: PointIconStyle}
    | {readonly type: SymbologyType.LINE; readonly style: LineIconStyle}
    | {readonly type: SymbologyType.POLYGON; readonly style: PolygonIconStyle}
    | {readonly type: SymbologyType.RASTER; readonly symbology: RasterSymbology};

function layerIcon(layer: Layer): LayerIcon | undefined {
    const symbology = layer.symbology;
    if (symbology instanceof PointSymbology || symbology instanceof ClusteredPointSymbology) {
        return {type: SymbologyType.POINT, style: symbology.getIconStyle()};
    }
    if (symbology instanceof LineSymbology) {
        return {type: SymbologyType.LINE, style: symbology.getIconStyle()};
    }
    if (symbology instanceof PolygonSymbology) {
        return {type: SymbologyType.POLYGON, style: symbology.getIconStyle()};
    }
    if (symbology instanceof RasterSymbology) {
        return {type: SymbologyType.RASTER, symbology};
    }
    return undefined;
}
