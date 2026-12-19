import {Clipboard} from '@angular/cdk/clipboard';
import {TestBed} from '@angular/core/testing';
import {MatSnackBar} from '@angular/material/snack-bar';
import {Subject} from 'rxjs';
import {beforeEach, describe, expect, it, vi} from 'vitest';
import {ProblemDetails} from '@geoengine/api-client';
import {CommonConfig, DEFAULT_COMMON_CONFIG} from './config.service';
import {COPY_REQUEST_ID_ACTION, NotificationService, NotificationType} from './notification.service';
import {GeoEngineError} from './util/errors';

const REQUEST_ID = 'a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d';

const problem = (status: number, detail: string): ProblemDetails => ({
    type: 'https://geoengine.io/errors/#test',
    title: 'Test',
    status,
    detail,
    retryable: false,
    requestId: REQUEST_ID,
});

describe('NotificationService', () => {
    let actions: Subject<void>;
    let snackBar: {open: ReturnType<typeof vi.fn>};
    let clipboard: {copy: ReturnType<typeof vi.fn>};
    let notificationService: NotificationService;

    beforeEach(() => {
        actions = new Subject<void>();
        snackBar = {open: vi.fn(() => ({onAction: (): Subject<void> => actions}))};
        clipboard = {copy: vi.fn(() => true)};
        TestBed.configureTestingModule({
            providers: [
                NotificationService,
                {provide: MatSnackBar, useValue: snackBar},
                {provide: Clipboard, useValue: clipboard},
                {provide: CommonConfig, useValue: {DELAYS: {...DEFAULT_COMMON_CONFIG.DELAYS, REPORTABLE_ERROR_NOTIFICATION: 12345}}},
            ],
        });
        notificationService = TestBed.inject(NotificationService);
    });

    it('offers to copy the request id of an internal error, and copies the one of the error shown', () => {
        const error = GeoEngineError.fromProblem(problem(500, 'An internal error occurred.'));

        notificationService.error(error.text, error);

        expect(snackBar.open).toHaveBeenCalledWith('An internal error occurred.', COPY_REQUEST_ID_ACTION, {duration: 12345});
        expect(notificationService.notifications[0]).toEqual({
            type: NotificationType.Error,
            message: 'An internal error occurred.',
            requestId: REQUEST_ID,
        });

        actions.next();

        expect(clipboard.copy).toHaveBeenCalledExactlyOnceWith(REQUEST_ID);
        expect(snackBar.open).toHaveBeenLastCalledWith(`Copied the request id ${REQUEST_ID} to the clipboard`, undefined, {
            duration: 3000,
        });
    });

    it('does not offer the request id of an error that the user can fix', () => {
        const error = GeoEngineError.fromProblem(problem(401, 'User does not exist or password is wrong.'));

        notificationService.error(error.text, error);

        expect(snackBar.open).toHaveBeenCalledExactlyOnceWith('User does not exist or password is wrong.', undefined, {duration: 5000});
        expect(notificationService.notifications[0].requestId).toBeUndefined();
    });

    it('shows a multi-line cause in one line', async () => {
        const error = GeoEngineError.fromProblem({
            ...problem(400, 'The variable `y` was not defined. Available variables: `x`'),
            causes: [' --> 1:5\n  |\n1 | x + y\n  |     ^'],
        });

        await notificationService.errorOf(error, 'Could not add the layer');

        expect(snackBar.open).toHaveBeenCalledExactlyOnceWith(
            'The variable `y` was not defined. Available variables: `x`: --> 1:5 | 1 | x + y | ^',
            undefined,
            {duration: 5000},
        );
    });

    it('names a failed operator below the root of the processing graph, but not the root operator', async () => {
        const nested = GeoEngineError.fromProblem({
            ...problem(400, 'Unknown band nir'),
            operator: {name: 'GdalSource', path: [0, 0], ancestors: [{name: 'RasterTypeConversion'}, {name: 'Expression'}]},
        });
        const root = GeoEngineError.fromProblem({
            ...problem(400, 'Unknown band nir'),
            operator: {name: 'Expression', path: [], ancestors: []},
        });

        await notificationService.errorOf(nested, 'Unknown error');
        await notificationService.errorOf(root, 'Unknown error');

        expect(snackBar.open).toHaveBeenNthCalledWith(
            1,
            'Unknown band nir (Failed operator: RasterTypeConversion → Expression → GdalSource)',
            undefined,
            {duration: 5000},
        );
        expect(snackBar.open).toHaveBeenNthCalledWith(2, 'Unknown band nir', undefined, {duration: 5000});
    });

    it('shows any error with a context', async () => {
        await notificationService.errorOf(new Error('tainted canvas'), 'Unknown error', 'The map image could not be created');

        expect(snackBar.open).toHaveBeenCalledExactlyOnceWith('The map image could not be created: tainted canvas', undefined, {
            duration: 5000,
        });
    });

    it('keeps the dismiss action and the config of an error that offers no request id', () => {
        notificationService.openErrorSnackBar('Deleting failed.', undefined, {panelClass: ['error-snackbar']}, 'Close');

        expect(snackBar.open).toHaveBeenCalledExactlyOnceWith('Deleting failed.', 'Close', {panelClass: ['error-snackbar']});
    });
});
