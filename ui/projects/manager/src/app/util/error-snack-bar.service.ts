import {Injectable, inject} from '@angular/core';
import {GeoEngineError, NotificationService} from '@geoengine/common';

/** Shows the errors of the manager in a red snack bar */
@Injectable({providedIn: 'root'})
export class ErrorSnackBarService {
    private readonly notificationService = inject(NotificationService);

    /**
     * Shows the text of an error, see {@link GeoEngineError#toText}, until the user closes it.
     * An error that asks the user to report its request id offers to copy it instead, see {@link NotificationService#openErrorSnackBar}.
     */
    async open(error: unknown, defaultMessage: string): Promise<void> {
        const geoEngineError = await GeoEngineError.from(error);
        this.notificationService.openErrorSnackBar(
            geoEngineError.toText(defaultMessage),
            geoEngineError,
            {panelClass: ['error-snackbar']},
            'Close',
        );
    }
}
