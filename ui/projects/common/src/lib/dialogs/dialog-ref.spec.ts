import {MatDialogRef} from '@angular/material/dialog';
import {Subject} from 'rxjs';
import {describe, expect, it} from 'vitest';
import {dialogClosed} from './dialog-ref';

describe('dialogClosed', () => {
    it('resolves with the result of the dialog', async () => {
        const afterClosed = new Subject<string | undefined>();
        const dialogRef = {afterClosed: () => afterClosed} as unknown as MatDialogRef<unknown, string>;

        const result = dialogClosed(dialogRef);
        afterClosed.next('layer');
        afterClosed.complete();

        expect(await result).toBe('layer');
    });

    it('resolves without a result if the dialog closes without one', async () => {
        const afterClosed = new Subject<string | undefined>();
        const dialogRef = {afterClosed: () => afterClosed} as unknown as MatDialogRef<unknown, string>;

        const result = dialogClosed(dialogRef);
        afterClosed.next(undefined);
        afterClosed.complete();

        expect(await result).toBeUndefined();
    });
});
