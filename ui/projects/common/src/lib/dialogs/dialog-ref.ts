import {MatDialogRef} from '@angular/material/dialog';

/** The result of the dialog once it is closed: `undefined` if it closes without one, e.g., with the escape key. */
export function dialogClosed<R>(dialogRef: MatDialogRef<unknown, R>): Promise<R | undefined> {
    return new Promise((resolve) => {
        dialogRef.afterClosed().subscribe((result) => resolve(result));
    });
}

/**
 * Calls `handler` when the user tries to dismiss the dialog with a click on its backdrop or with the escape key,
 * e.g., to ask before discarding changes. The dialog needs `disableClose`, so that it stays open meanwhile.
 */
export function onDialogDismiss(dialogRef: MatDialogRef<unknown>, handler: (event: MouseEvent | KeyboardEvent) => void): void {
    dialogRef.backdropClick().subscribe(handler);
    dialogRef.keydownEvents().subscribe((event) => {
        if (event.key === 'Escape') {
            handler(event);
        }
    });
}
