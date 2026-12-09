import {CdkScrollable} from '@angular/cdk/scrolling';
import {Component, OnInit, ChangeDetectionStrategy, inject} from '@angular/core';
import {FormControl, FormGroup, NonNullableFormBuilder, Validators, FormsModule, ReactiveFormsModule} from '@angular/forms';
import {MatButton} from '@angular/material/button';
import {MAT_DIALOG_DATA, MatDialogRef, MatDialogContent, MatDialogActions} from '@angular/material/dialog';
import {MatFormField, MatInput} from '@angular/material/input';
import {Layer, NotificationService, errorMessage} from '@geoengine/common';
import {DialogHeaderComponent} from '../../dialogs/dialog-header/dialog-header.component';
import {ProjectService} from '../../project/project.service';

@Component({
    selector: 'geoengine-rename-layer',
    templateUrl: './rename-layer.component.html',
    styleUrls: ['./rename-layer.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [
        DialogHeaderComponent,
        FormsModule,
        ReactiveFormsModule,
        CdkScrollable,
        MatDialogContent,
        MatFormField,
        MatInput,
        MatDialogActions,
        MatButton,
    ],
})
export class RenameLayerComponent implements OnInit {
    private projectService = inject(ProjectService);
    private formBuilder = inject(NonNullableFormBuilder);
    private dialogRef = inject<MatDialogRef<RenameLayerComponent>>(MatDialogRef);
    private notificationService = inject(NotificationService);
    private config = inject<{
        layer?: Layer;
    }>(MAT_DIALOG_DATA);

    form: FormGroup<{layerName: FormControl<string | undefined>}>;

    private layer?: Layer;

    constructor() {
        this.form = this.formBuilder.group({
            layerName: this.formBuilder.control<string | undefined>(undefined, Validators.required),
        });
    }

    ngOnInit(): void {
        this.layer = this.config.layer;
        this.form.controls.layerName.setValue(this.layer?.name);
    }

    /**
     * Save the layer name and close the dialog.
     */
    async save(): Promise<void> {
        if (!this.layer || !this.form) return;

        const layerName = this.form.controls.layerName.value;
        if (layerName === undefined || layerName === this.layer.name) return;

        try {
            await this.projectService.changeLayer(this.layer, {name: layerName});
        } catch (error) {
            this.notificationService.error(`Could not rename the layer: ${errorMessage(error)}`);
        } finally {
            this.dialogRef.close();
        }
    }
}
