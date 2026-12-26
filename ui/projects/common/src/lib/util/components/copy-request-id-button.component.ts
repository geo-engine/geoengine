import {ChangeDetectionStrategy, Component, inject, input} from '@angular/core';
import {MatIconButton} from '@angular/material/button';
import {MatIcon} from '@angular/material/icon';
import {MatTooltip} from '@angular/material/tooltip';
import {NotificationService} from '../../notification.service';

/**
 * A small button next to an error message that copies the request id of the error to the clipboard, for errors that ask the
 * user to report it, see {@link GeoEngineError#reportableRequestId}.
 * Its size follows the font size of the message.
 */
@Component({
    selector: 'geoengine-copy-request-id-button',
    template: `
        <button
            type="button"
            mat-icon-button
            aria-label="Copy request id"
            [matTooltip]="'Copy request id ' + requestId()"
            (click)="copyRequestId()"
        >
            <mat-icon>content_copy</mat-icon>
        </button>
    `,
    styles: [
        `
            :host {
                display: inline-block;
                vertical-align: middle;
            }

            button {
                width: 1.5em;
                height: 1.5em;
                padding: 0;
                color: inherit;
                --mat-icon-button-state-layer-size: 1.5em;
            }

            mat-icon {
                width: 1em;
                height: 1em;
                font-size: 1em;
            }
        `,
    ],
    changeDetection: ChangeDetectionStrategy.OnPush,
    imports: [MatIconButton, MatIcon, MatTooltip],
})
export class CopyRequestIdButtonComponent {
    private readonly notificationService = inject(NotificationService);

    readonly requestId = input.required<string>();

    protected copyRequestId(): void {
        this.notificationService.copyRequestId(this.requestId());
    }
}
