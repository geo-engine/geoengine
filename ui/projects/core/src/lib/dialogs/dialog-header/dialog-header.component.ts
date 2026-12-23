import {Component, ChangeDetectionStrategy} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatDialogClose, MatDialogTitle} from '@angular/material/dialog';
import {MatIcon} from '@angular/material/icon';

@Component({
    selector: 'geoengine-dialog-header',
    templateUrl: './dialog-header.component.html',
    styleUrls: ['./dialog-header.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatDialogTitle, MatIconButton, MatDialogClose, MatIcon],
})
export class DialogHeaderComponent {}
