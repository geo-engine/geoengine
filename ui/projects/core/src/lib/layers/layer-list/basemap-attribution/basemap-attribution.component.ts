import {Component, ChangeDetectionStrategy, inject} from '@angular/core';
import {MAT_DIALOG_DATA, MatDialogContent} from '@angular/material/dialog';
import {DialogHeaderComponent} from '../../../dialogs/dialog-header/dialog-header.component';
import {attributionHtml} from './attribution';

export interface BasemapAttributionData {
    readonly name: string;
    /** The `ATTRIBUTION` of the basemap, which may contain HTML */
    readonly attribution: string;
}

/**
 * The attribution of a basemap in a dialog.
 */
@Component({
    selector: 'geoengine-basemap-attribution',
    template: `
        <geoengine-dialog-header>Attribution of {{ data.name }}</geoengine-dialog-header>
        <mat-dialog-content>
            <p [innerHTML]="attribution"></p>
        </mat-dialog-content>
    `,
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [DialogHeaderComponent, MatDialogContent],
})
export class BasemapAttributionComponent {
    readonly data = inject<BasemapAttributionData>(MAT_DIALOG_DATA);

    /** The attribution with clickable links */
    readonly attribution = attributionHtml(this.data.attribution);
}
