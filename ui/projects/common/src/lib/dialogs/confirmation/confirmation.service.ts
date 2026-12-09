import {Injectable, inject} from '@angular/core';
import {MatDialog} from '@angular/material/dialog';
import {ConfirmationComponent, ConfirmationData} from './confirmation.component';

/** An action that needs a confirmation. `subject` names what it applies to, e.g. `dataset`, without an article. */
export type ConfirmationAction =
    /** Deletes the subject for good. `note` tells what else happens, e.g. that it disappears from all collections. */
    | {action: 'delete'; subject: string; note?: string}
    /** Removes the subject from a container, e.g. `parent collection`, without deleting it. */
    | {action: 'remove'; subject: string; from: string}
    /** Discards the unsaved changes of the subject, e.g. `new dataset`. */
    | {action: 'discard'; subject: string};

/** The texts of the confirmation dialog of an action, the same for all actions of a kind. */
export function confirmationData(confirmation: ConfirmationAction): ConfirmationData {
    switch (confirmation.action) {
        case 'delete':
            return {
                title: `Delete ${confirmation.subject}?`,
                message: [confirmation.note, 'This cannot be undone.'].filter((text) => text !== undefined).join(' '),
                confirmLabel: 'Delete',
            };
        case 'remove':
            return {
                title: `Remove ${confirmation.subject}?`,
                message: `The ${confirmation.subject} will be removed from the ${confirmation.from}.`,
                confirmLabel: 'Remove',
            };
        case 'discard':
            return {
                title: `Discard ${confirmation.subject}?`,
                message: 'All changes will be lost.',
                confirmLabel: 'Discard',
            };
    }
}

/** Asks the user to confirm an action, with a dialog whose title, text and button follow from the kind of the action. */
@Injectable({providedIn: 'root'})
export class ConfirmationService {
    private readonly dialog = inject(MatDialog);

    /** Whether the user confirmed the action. Closing the dialog in another way counts as cancelling it. */
    confirm(confirmation: ConfirmationAction): Promise<boolean> {
        const dialogRef = this.dialog.open<ConfirmationComponent, ConfirmationData, boolean>(ConfirmationComponent, {
            data: confirmationData(confirmation),
        });
        return new Promise((resolve) => {
            dialogRef.afterClosed().subscribe((confirmed) => resolve(confirmed === true));
        });
    }
}
