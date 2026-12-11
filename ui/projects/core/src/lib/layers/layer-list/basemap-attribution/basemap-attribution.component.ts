import {Component, ChangeDetectionStrategy, inject} from '@angular/core';
import {MAT_DIALOG_DATA, MatDialogContent} from '@angular/material/dialog';
import {DialogHeaderComponent} from '../../../dialogs/dialog-header/dialog-header.component';

export interface BasemapAttributionData {
    readonly name: string;
    readonly attribution: string;
}

/**
 * The attribution of a basemap in a dialog.
 */
@Component({
    selector: 'geoengine-basemap-attribution',
    templateUrl: './basemap-attribution.component.html',
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [DialogHeaderComponent, MatDialogContent],
})
export class BasemapAttributionComponent {
    readonly data = inject<BasemapAttributionData>(MAT_DIALOG_DATA);
}
