import {Clipboard} from '@angular/cdk/clipboard';
import {Injectable, inject} from '@angular/core';
import {MatSnackBar, MatSnackBarConfig} from '@angular/material/snack-bar';
import {CommonConfig} from './config.service';
import {GeoEngineError} from './util/errors';

export enum NotificationType {
    Info,
    Error,
}

export interface Notification {
    type: NotificationType;
    message: string;
    /** The request id that the user should report, see {@link GeoEngineError#reportableRequestId} */
    requestId?: string;
}

/** The label of the action of an error notification that copies the request id of the error */
export const COPY_REQUEST_ID_ACTION = 'Copy request id';

@Injectable()
export class NotificationService {
    private readonly snackBar = inject(MatSnackBar);
    private readonly clipboard = inject(Clipboard);
    private readonly config = inject(CommonConfig);

    public notifications: Array<Notification> = [];
    info(message: string): void {
        const notification: Notification = {type: NotificationType.Info, message};
        this.snackBar.open(message, undefined, {
            duration: 3000,
        });
        this.notifications.unshift(notification);
    }

    /**
     * Shows an error message.
     * If `error` asks the user to report its request id, the notification offers to copy it, see {@link NotificationService#openErrorSnackBar}.
     */
    error(message: string, error?: GeoEngineError): void {
        const notification: Notification = {type: NotificationType.Error, message, requestId: error?.reportableRequestId};
        this.openErrorSnackBar(message, error, {duration: 5000});
        this.notifications.unshift(notification);
    }

    /**
     * Shows the text of any error, e.g., of a request to the backend, see {@link GeoEngineError#toText}.
     * `context` precedes the text, e.g., `Could not add layer “NDVI”: …`.
     */
    async errorOf(error: unknown, defaultMessage: string, context?: string): Promise<void> {
        const geoEngineError = await GeoEngineError.from(error);
        const text = geoEngineError.toText(defaultMessage);
        this.error(context ? `${context}: ${text}` : text, geoEngineError);
    }

    /**
     * Opens a snack bar with an error message.
     *
     * If `error` asks the user to report its request id, the action of the snack bar copies the id, and the snack bar stays
     * open for `DELAYS.REPORTABLE_ERROR_NOTIFICATION` of the config, so that there is time to copy it.
     * Otherwise, it has `dismissAction` and the duration of `config`.
     */
    openErrorSnackBar(message: string, error: GeoEngineError | undefined, config: MatSnackBarConfig = {}, dismissAction?: string): void {
        const requestId = error?.reportableRequestId;
        if (requestId === undefined) {
            this.snackBar.open(message, dismissAction, config);
            return;
        }

        const snackBar = this.snackBar.open(message, COPY_REQUEST_ID_ACTION, {
            ...config,
            duration: this.config.DELAYS.REPORTABLE_ERROR_NOTIFICATION,
        });
        snackBar.onAction().subscribe(() => this.copyRequestId(requestId));
    }

    /** Copies a request id to the clipboard and confirms it */
    copyRequestId(requestId: string): void {
        if (this.clipboard.copy(requestId)) {
            this.info(`Copied the request id ${requestId} to the clipboard`);
        } else {
            this.snackBar.open(`Could not copy the request id ${requestId} to the clipboard`, undefined, {duration: 5000});
        }
    }
}
