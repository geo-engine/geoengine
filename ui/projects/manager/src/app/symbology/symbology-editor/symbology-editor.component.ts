import {Component, OnChanges, SimpleChanges, inject, input, model, viewChild, ChangeDetectionStrategy} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {MatSnackBar} from '@angular/material/snack-bar';
import {
    DatasetsService,
    RasterSymbology,
    RasterSymbologyEditorComponent,
    SymbologyWorkflow,
    UUID,
    VectorSymbology,
    VectorSymbologyEditorComponent,
    CommonModule,
    GeoEngineError,
} from '@geoengine/common';
import {AppConfig} from '../../app-config.service';

@Component({
    selector: 'geoengine-manager-symbology-editor',
    templateUrl: './symbology-editor.component.html',
    styleUrl: './symbology-editor.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [CommonModule, MatButton],
})
export class SymbologyEditorComponent implements OnChanges {
    private readonly datasetsService = inject(DatasetsService);
    private readonly snackBar = inject(MatSnackBar);
    private readonly config = inject(AppConfig);

    readonly workflowId = input.required<UUID>();
    readonly datasetName = input<string>();
    readonly rasterSymbology = model<RasterSymbology>();
    readonly vectorSymbology = model<VectorSymbology>();

    readonly rasterSymbologyEditorComponent = viewChild(RasterSymbologyEditorComponent);
    readonly vectorSymbologyEditorComponent = viewChild(VectorSymbologyEditorComponent);

    rasterSymbologyWorkflow?: SymbologyWorkflow<RasterSymbology> = undefined;
    vectorSymbologyWorkflow?: SymbologyWorkflow<VectorSymbology> = undefined;

    unappliedChanges = false;

    ngOnChanges(changes: SimpleChanges): void {
        if (changes.workflowId || changes.rasterSymbology || changes.vectorSymbology) {
            this.setUp();
        }
    }

    setUp(): void {
        const rasterSymbology = this.rasterSymbology();
        if (rasterSymbology) {
            this.rasterSymbologyWorkflow = {symbology: rasterSymbology, workflowId: this.workflowId()};
        } else {
            this.rasterSymbologyWorkflow = undefined;
        }

        const vectorSymbology = this.vectorSymbology();
        if (vectorSymbology) {
            this.vectorSymbologyWorkflow = {symbology: vectorSymbology, workflowId: this.workflowId()};
        } else {
            this.vectorSymbologyWorkflow = undefined;
        }
        this.unappliedChanges = false;
    }

    applyChanges(): void {
        if (this.rasterSymbology()) {
            void this.updateRasterSymbology();
        }

        if (this.vectorSymbology()) {
            void this.updateVectorSymbology();
        }
    }

    resetChanges(): void {
        const rasterSymbologyEditorComponent = this.rasterSymbologyEditorComponent();
        if (rasterSymbologyEditorComponent) {
            rasterSymbologyEditorComponent.resetChanges();
            this.unappliedChanges = false;
        }
    }

    changeRasterSymbology(symbology: RasterSymbology): void {
        this.rasterSymbology.set(symbology);
        this.unappliedChanges = true;
    }

    changeVectorSymbology(symbology: VectorSymbology): void {
        this.vectorSymbology.set(symbology);
        this.unappliedChanges = true;
    }

    async updateRasterSymbology(): Promise<void> {
        const datasetName = this.datasetName();
        const rasterSymbology = this.rasterSymbology();
        if (datasetName && rasterSymbology) {
            try {
                await this.datasetsService.updateSymbology(datasetName, rasterSymbology.toDict());

                this.rasterSymbologyWorkflow = {symbology: rasterSymbology, workflowId: this.workflowId()};

                this.unappliedChanges = false;
                this.snackBar.open('Symbology successfully updated.', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            } catch (error) {
                const errorMessage = await GeoEngineError.toText(error, 'Updating symbology failed.');
                this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
            }
        }
    }

    async updateVectorSymbology(): Promise<void> {
        const datasetName = this.datasetName();
        const vectorSymbology = this.vectorSymbology();
        if (datasetName && vectorSymbology) {
            try {
                await this.datasetsService.updateSymbology(datasetName, vectorSymbology.toDict());

                this.vectorSymbologyWorkflow = {symbology: vectorSymbology, workflowId: this.workflowId()};

                this.unappliedChanges = false;
                this.snackBar.open('Symbology successfully updated.', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            } catch (error) {
                const errorMessage = await GeoEngineError.toText(error, 'Updating symbology failed.');
                this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
            }
        }
    }
}
