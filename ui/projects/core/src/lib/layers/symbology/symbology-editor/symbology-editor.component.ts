import {ChangeDetectionStrategy, Component, DestroyRef, OnInit, computed, inject, input, signal, viewChild} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {
    Layer,
    RasterLayer,
    RasterSymbology,
    RasterSymbologyEditorComponent,
    SymbologyQueryParams,
    SymbologyWorkflow,
    VectorLayer,
    VectorSymbology,
    extentToBboxDict,
    VectorSymbologyEditorComponent,
} from '@geoengine/common';
import {CoreConfig} from '../../../config.service';
import {DialogHelpComponent} from '../../../dialogs/dialog-help/dialog-help.component';
import {MapService} from '../../../map/map.service';
import {PanelHeaderComponent} from '../../../panel/panel-header/panel-header.component';
import {ProjectService} from '../../../project/project.service';

/** A vector symbology change that waits for the debounce */
interface PendingVectorSymbologyChange {
    readonly layer: Layer;
    readonly symbology: VectorSymbology;
    readonly timeout: ReturnType<typeof setTimeout>;
}

@Component({
    selector: 'geoengine-symbology-editor',
    templateUrl: './symbology-editor.component.html',
    styleUrl: './symbology-editor.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [PanelHeaderComponent, DialogHelpComponent, MatButton, RasterSymbologyEditorComponent, VectorSymbologyEditorComponent],
})
export class SymbologyEditorComponent implements OnInit {
    private readonly projectService = inject(ProjectService);
    private readonly mapService = inject(MapService);
    private readonly config = inject(CoreConfig);

    readonly layer = input.required<Layer>();

    readonly rasterSymbologyEditorComponent = viewChild(RasterSymbologyEditorComponent);

    readonly rasterSymbologyWorkflow = signal<SymbologyWorkflow<RasterSymbology> | undefined>(undefined);
    readonly vectorSymbologyWorkflow = signal<SymbologyWorkflow<VectorSymbology> | undefined>(undefined);

    /** The view of the map, e.g., for the histogram of a raster */
    readonly queryParams = computed((): SymbologyQueryParams | undefined => {
        const time = this.projectService.time();
        const spatialReference = this.projectService.spatialReference();
        const viewport = this.mapService.viewportSize();
        if (!time || !spatialReference) return undefined;
        return {
            time,
            bbox: extentToBboxDict(viewport.extent),
            resolution: {x: viewport.resolution, y: viewport.resolution},
            spatialReference,
        };
    });

    unappliedRasterChanges = false;

    rasterSymbology?: RasterSymbology = undefined;

    /**
     * Vector symbology changes are applied while editing. Every change stores the project and
     * reloads the layer, so they are debounced.
     */
    private pendingVectorChange?: PendingVectorSymbologyChange;

    constructor() {
        // closing the editor must not lose the last change
        inject(DestroyRef).onDestroy(() => this.applyPendingVectorChange());
    }

    ngOnInit(): void {
        this.setUp();
    }

    applyRasterChanges(): void {
        if (!this.rasterSymbology) {
            return;
        }
        const layer = this.layer();
        void this.projectService.changeLayer(layer, {symbology: this.rasterSymbology});
        this.rasterSymbologyWorkflow.set({workflowId: layer.workflowId, bindings: layer.bindings, symbology: this.rasterSymbology});
        this.unappliedRasterChanges = false;
    }

    resetRasterChanges(): void {
        const rasterSymbologyEditorComponent = this.rasterSymbologyEditorComponent();
        if (rasterSymbologyEditorComponent) {
            rasterSymbologyEditorComponent.resetChanges();
            this.unappliedRasterChanges = false;
        }
    }

    changeRasterSymbology(rasterSymbology: RasterSymbology): void {
        this.rasterSymbology = rasterSymbology;
        this.unappliedRasterChanges = true;
    }

    changeVectorSymbology(vectorSymbology: VectorSymbology): void {
        clearTimeout(this.pendingVectorChange?.timeout);
        // the change belongs to the edited layer, even if the editor shows another one when it is applied
        this.pendingVectorChange = {
            layer: this.layer(),
            symbology: vectorSymbology,
            timeout: setTimeout(() => this.applyPendingVectorChange(), this.config.DELAYS.DEBOUNCE),
        };
    }

    private applyPendingVectorChange(): void {
        const change = this.pendingVectorChange;
        if (!change) return;
        clearTimeout(change.timeout);
        this.pendingVectorChange = undefined;
        void this.projectService.changeLayer(change.layer, {symbology: change.symbology});
    }

    private setUp(): void {
        const layer = this.layer();
        if (layer instanceof RasterLayer) {
            this.rasterSymbologyWorkflow.set({
                symbology: layer.symbology,
                workflowId: layer.workflowId,
                bindings: layer.bindings,
            });
        }

        if (layer instanceof VectorLayer) {
            this.vectorSymbologyWorkflow.set({
                symbology: layer.symbology,
                workflowId: layer.workflowId,
                bindings: layer.bindings,
            });
        }
    }
}
