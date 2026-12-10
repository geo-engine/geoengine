import {CdkScrollable} from '@angular/cdk/scrolling';
import {Component, ChangeDetectionStrategy} from '@angular/core';
import {MatDialogContent} from '@angular/material/dialog';
import {DialogHeaderComponent, DialogSplashCheckboxComponent} from '@geoengine/core';

@Component({
    selector: 'geoengine-vat-splash-dialog',
    templateUrl: './splash-dialog.component.html',
    styleUrls: ['./splash-dialog.component.scss'],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [CdkScrollable, MatDialogContent, DialogHeaderComponent, DialogSplashCheckboxComponent],
})
export class SplashDialogComponent {
    static SPLASH_DIALOG_NAME = 'showStartupSplashScreen';

    get splashName(): string {
        return SplashDialogComponent.SPLASH_DIALOG_NAME;
    }
}
