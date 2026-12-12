import {Component, inject, input, linkedSignal, viewChild, ChangeDetectionStrategy} from '@angular/core';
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
    GeoEngineError,
} from '@geoengine/common';
import {AppConfig} from '../../app-config.service';

@Component({
    selector: 'geoengine-manager-symbology-editor',
    templateUrl: './symbology-editor.component.html',
    styleUrl: './symbology-editor.component.scss',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatButton, RasterSymbologyEditorComponent, VectorSymbologyEditorComponent],
})
export class SymbologyEditorComponent {
    private readonly datasetsService = inject(DatasetsService);
    private readonly snackBar = inject(MatSnackBar);
    private readonly config = inject(AppConfig);

    readonly workflowId = input.required<UUID>();
    readonly datasetName = input<string>();
    readonly rasterSymbology = input<RasterSymbology>();
    readonly vectorSymbology = input<VectorSymbology>();

    readonly rasterSymbologyEditorComponent = viewChild(RasterSymbologyEditorComponent);
    readonly vectorSymbologyEditorComponent = viewChild(VectorSymbologyEditorComponent);

    /** The symbologies with the changes of the user, which start again from the inputs when they change */
    private readonly editedRasterSymbology = linkedSignal(() => this.rasterSymbology());
    private readonly editedVectorSymbology = linkedSignal(() => this.vectorSymbology());

    /** The symbologies the editors start from: the input or the last applied one */
    readonly rasterSymbologyWorkflow = linkedSignal((): SymbologyWorkflow<RasterSymbology> | undefined => {
        const symbology = this.rasterSymbology();
        return symbology ? {symbology, workflowId: this.workflowId()} : undefined;
    });
    readonly vectorSymbologyWorkflow = linkedSignal((): SymbologyWorkflow<VectorSymbology> | undefined => {
        const symbology = this.vectorSymbology();
        return symbology ? {symbology, workflowId: this.workflowId()} : undefined;
    });

    readonly unappliedChanges = linkedSignal(() => {
        this.workflowId();
        this.rasterSymbology();
        this.vectorSymbology();
        return false;
    });

    applyChanges(): void {
        if (this.editedRasterSymbology()) {
            void this.updateRasterSymbology();
        }

        if (this.editedVectorSymbology()) {
            void this.updateVectorSymbology();
        }
    }

    resetChanges(): void {
        const rasterSymbologyEditorComponent = this.rasterSymbologyEditorComponent();
        if (rasterSymbologyEditorComponent) {
            rasterSymbologyEditorComponent.resetChanges();
            this.editedRasterSymbology.set(this.rasterSymbologyWorkflow()?.symbology);
            this.unappliedChanges.set(false);
        }
    }

    changeRasterSymbology(symbology: RasterSymbology): void {
        this.editedRasterSymbology.set(symbology);
        this.unappliedChanges.set(true);
    }

    changeVectorSymbology(symbology: VectorSymbology): void {
        this.editedVectorSymbology.set(symbology);
        this.unappliedChanges.set(true);
    }

    async updateRasterSymbology(): Promise<void> {
        const datasetName = this.datasetName();
        const rasterSymbology = this.editedRasterSymbology();
        if (datasetName && rasterSymbology) {
            try {
                await this.datasetsService.updateSymbology(datasetName, rasterSymbology.toDict());

                this.rasterSymbologyWorkflow.set({symbology: rasterSymbology, workflowId: this.workflowId()});

                this.unappliedChanges.set(false);
                this.snackBar.open('Symbology successfully updated.', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            } catch (error) {
                const errorMessage = await GeoEngineError.toText(error, 'Updating symbology failed.');
                this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
            }
        }
    }

    async updateVectorSymbology(): Promise<void> {
        const datasetName = this.datasetName();
        const vectorSymbology = this.editedVectorSymbology();
        if (datasetName && vectorSymbology) {
            try {
                await this.datasetsService.updateSymbology(datasetName, vectorSymbology.toDict());

                this.vectorSymbologyWorkflow.set({symbology: vectorSymbology, workflowId: this.workflowId()});

                this.unappliedChanges.set(false);
                this.snackBar.open('Symbology successfully updated.', 'Close', {duration: this.config.DEFAULTS.SNACKBAR_DURATION});
            } catch (error) {
                const errorMessage = await GeoEngineError.toText(error, 'Updating symbology failed.');
                this.snackBar.open(errorMessage, 'Close', {panelClass: ['error-snackbar']});
            }
        }
    }
}
