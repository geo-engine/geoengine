import {describe, expect, it} from 'vitest';
import {confirmationData} from './confirmation.service';

describe('confirmation dialog', () => {
    it('asks whether to delete something for good, with a note on what else happens', () => {
        expect(confirmationData({action: 'delete', subject: 'dataset'})).toEqual({
            title: 'Delete dataset?',
            message: 'This cannot be undone.',
            confirmLabel: 'Delete',
        });
        expect(confirmationData({action: 'delete', subject: 'layer', note: 'It will be removed from ALL collections.'}).message).toBe(
            'It will be removed from ALL collections. This cannot be undone.',
        );
    });

    it('asks whether to remove something from a container, without deleting it', () => {
        expect(confirmationData({action: 'remove', subject: 'layer', from: 'parent collection'})).toEqual({
            title: 'Remove layer?',
            message: 'The layer will be removed from the parent collection.',
            confirmLabel: 'Remove',
        });
    });

    it('asks whether to discard unsaved changes', () => {
        expect(confirmationData({action: 'discard', subject: 'new dataset'})).toEqual({
            title: 'Discard new dataset?',
            message: 'All changes will be lost.',
            confirmLabel: 'Discard',
        });
    });
});
