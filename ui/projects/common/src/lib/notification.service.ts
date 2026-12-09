import {Injectable, inject} from '@angular/core';
import {MatSnackBar} from '@angular/material/snack-bar';

export enum NotificationType {
    Info,
    Error,
}

export interface Notification {
    type: NotificationType;
    message: string;
}

@Injectable()
export class NotificationService {
    private snackBar = inject(MatSnackBar);

    public notifications: Array<Notification> = [];
    info(message: string): void {
        const notification: Notification = {type: NotificationType.Info, message};
        this.snackBar.open(message, undefined, {
            duration: 3000,
        });
        this.notifications.unshift(notification);
    }

    error(message: string): void {
        const notification: Notification = {type: NotificationType.Error, message};
        this.snackBar.open(message, undefined, {
            duration: 5000,
        });
        this.notifications.unshift(notification);
    }
}
