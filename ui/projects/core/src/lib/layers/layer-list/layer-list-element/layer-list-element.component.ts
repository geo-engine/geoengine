import {Clipboard} from '@angular/cdk/clipboard';
import {CdkDragHandle} from '@angular/cdk/drag-drop';
import {Component, ChangeDetectionStrategy, ChangeDetectorRef, computed, inject, input, inputBinding} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatDialog} from '@angular/material/dialog';
import {MatDivider} from '@angular/material/divider';
import {MatIcon} from '@angular/material/icon';
import {MatMenu, MatMenuItem, MatMenuTrigger} from '@angular/material/menu';
import {MatProgressBar} from '@angular/material/progress-bar';
import {MatTooltip} from '@angular/material/tooltip';
import {
    Layer,
    NotificationService,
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
} from '@geoengine/common';
import {CoreConfig} from '../../../config.service';
import {openLayerDatatable} from '../../../datatable/layer-datatable';
import {DownloadLayerComponent} from '../../../download-layer/download-layer.component';
import {LayoutService} from '../../../layout.service';
import {MapService} from '../../../map/map.service';
import {ReadStatusService} from '../../../map/read-status.service';
import {LoadingState} from '../../../project/loading-state.model';
import {ProjectService} from '../../../project/project.service';
import {LineageGraphComponent} from '../../../provenance/lineage-graph/lineage-graph.component';
import {ProvenanceTableComponent} from '../../../provenance/table/provenance-table.component';
import {SheetService} from '../../../sheet/sheet.service';
import {filenameFromHttpHeaders} from '../../../util/http';
import {RasterLegendComponent} from '../../legend/legend-raster/raster-legend.component';
import {VectorLegendComponent} from '../../legend/legend-vector/vector-legend.component';
import {RenameLayerComponent} from '../../rename-layer/rename-layer.component';
import {SymbologyEditorComponent} from '../../symbology/symbology-editor/symbology-editor.component';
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

    /** Whether the tiles of this layer are loading; only raster layers read tiles. */
    private readonly tilesLoading = computed(
        () => this.layer().layerType === 'raster' && this.state()?.dataStatus() === LoadingState.LOADING,
    );

    readonly iconStyle = computed(() => this.layer().symbology.getIconStyle());

    /** Whether the tiles of this raster layer wait for reads that their data source rate limits. */
    readonly rateLimited = this.readStatusService.throttled(
        this.tilesLoading,
        computed(() => this.layer().workflowId),
    );

    readonly LayoutService = LayoutService;
    readonly ST = SymbologyType;
    readonly LoadingState = LoadingState;
    readonly RenameLayerComponent = RenameLayerComponent;
    readonly LineageGraphComponent = LineageGraphComponent;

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

    showProvenance(layer: Layer): void {
        this.sheetService.show({
            name: computed(() => 'Provenance of ' + (this.projectService.layerState(layer.id)?.layer().name ?? layer.name)),
            component: ProvenanceTableComponent,
            bindings: [inputBinding('layer', () => layer)],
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
        this.layoutService.setPanel({component: SymbologyEditorComponent, bindings: [inputBinding('layer', () => layer)]});
    }

    copyWorkflowIdToClipboard(layer: Layer): void {
        this.clipboard.copy(layer.workflowId);
        this.notificationService.info('Copied processing graph id to clipboard');
    }

    async downloadMetadata(layer: Layer): Promise<void> {
        this.notificationService.info(`Downloading metadata for layer ${layer.name}`);

        try {
            const {blob, headers} = await this.processingGraphsService.getMetadataZip(layer.workflowId);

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
        this.layoutService.setPanel({component: DownloadLayerComponent, bindings: [inputBinding('layer', () => layer)]});
    }

    rasterSymbology(layer: Layer): RasterSymbology {
        return layer.symbology as RasterSymbology;
    }
}
