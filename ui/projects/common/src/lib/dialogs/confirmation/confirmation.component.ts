import {CdkScrollable} from '@angular/cdk/scrolling';
import {Component, inject, ChangeDetectionStrategy} from '@angular/core';
import {MatButton} from '@angular/material/button';
import {MAT_DIALOG_DATA, MatDialogRef, MatDialogTitle, MatDialogContent, MatDialogActions, MatDialogClose} from '@angular/material/dialog';

/**
 * What the confirmation dialog asks and the action that confirms it, e.g. `Delete` instead of `Ok`, as Material 3
 * recommends. Open the dialog with `ConfirmationService`, which derives these texts from the action.
 */
export interface ConfirmationData {
    /** The question, e.g. `Delete dataset?` */
    title: string;
    /** What follows from the action, e.g. `This cannot be undone.` */
    message: string;
    confirmLabel: string;
}

@Component({
    selector: 'geoengine-confirmation-dialog',
    templateUrl: './confirmation.component.html',
    styleUrl: './confirmation.component.css',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatDialogTitle, CdkScrollable, MatDialogContent, MatDialogActions, MatButton, MatDialogClose],
})
export class ConfirmationComponent {
    dialogRef = inject<MatDialogRef<ConfirmationComponent>>(MatDialogRef);
    readonly data = inject<ConfirmationData>(MAT_DIALOG_DATA);
}
